"""Daily Tier-2 polling and weekly OpenAlex maintenance sweeps."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace

from labpaper.acquire.openalex import (
    AUTHOR_WORKS_BATCH_SIZE,
    AUTHOR_WORKS_PER_PAGE,
    OpenAlexClient,
    OpenAlexWork,
    short_openalex_id,
)
from labpaper.acquire.pubmed import PubMed
from labpaper.authors.guard import (
    CAREER_GRACE_YEARS,
    AuthorDossier,
    GuardDecision,
    evaluate_work_for_author,
    match_authorship_affiliation,
)
from labpaper.authors.tier1 import ingest_tier1_from_openalex
from labpaper.curation.curation import add_source
from labpaper.keys import new_local_key, normalize_orcid
from labpaper.keys import paper_key as canonical_paper_key
from labpaper.store.layout import utc_stamp
from labpaper.store.tables import PaperTables

#: Maximum OpenAlex author IDs joined per batched ``/works`` filter request.
POLL_AUTHOR_BATCH_SIZE = AUTHOR_WORKS_BATCH_SIZE

#: Maximum works requested per page during OpenAlex polling.
POLL_PER_PAGE = AUTHOR_WORKS_PER_PAGE


@dataclass(frozen=True, slots=True)
class PollResult:
    """Summary of one batched Tier-2 daily polling pass."""

    works_fetched: int
    truncated_recovered: int
    passed: int
    excluded: int
    needs_review: int
    added_papers: tuple[str, ...]
    review_items: tuple[GuardDecision, ...]


@dataclass(frozen=True, slots=True)
class MergedAuthorAlert:
    """An included OpenAlex author ID that merged into a different canonical ID."""

    author_id: str
    old_openalex_id: str
    new_openalex_id: str


@dataclass(frozen=True, slots=True)
class DeletedAuthorAlert:
    """An included OpenAlex author ID that returned HTTP 404."""

    author_id: str
    openalex_id: str


@dataclass(frozen=True, slots=True)
class SplinterAlert:
    """An OpenAlex profile matching a curated ORCID not in included or excluded IDs."""

    author_id: str
    orcid: str
    openalex_id: str
    display_name: str | None = None
    works_count: int | None = None


@dataclass(frozen=True, slots=True)
class ReclamationCandidate:
    """A work on an excluded homonym OpenAlex ID matching the curated author's career."""

    author_id: str
    work_id: str
    doi: str | None
    title: str | None
    stolen_by: str
    match_reason: str


@dataclass(frozen=True, slots=True)
class SweepReport:
    """Structured findings from :func:`weekly_author_sweep`."""

    merged_ids: tuple[MergedAuthorAlert, ...] = ()
    deleted_ids: tuple[DeletedAuthorAlert, ...] = ()
    untracked_splinters: tuple[SplinterAlert, ...] = ()
    reclamation_candidates: tuple[ReclamationCandidate, ...] = ()


def _resolve_work_paper_key(tables: PaperTables, work: OpenAlexWork) -> str:
    if work.pmid:
        existing = tables.resolve_key(work.pmid)
        return existing or canonical_paper_key(work.pmid)
    if work.doi:
        existing = tables.resolve_key(work.doi)
        return existing or canonical_paper_key(work.doi)
    for key, row in tables.papers.items():
        if row.get("openalex") == work.id:
            return key
    return new_local_key()


def _upsert_work_into_store(
    tables: PaperTables,
    pkey: str,
    work: OpenAlexWork,
    *,
    dossier: AuthorDossier,
    today: dt.date,
    now: str,
) -> None:
    existing = dict(tables.papers.get(pkey) or {})
    pmid_val = int(work.pmid) if work.pmid and work.pmid.isdigit() else existing.get("pmid")
    if pmid_val is None and pkey.isdigit():
        pmid_val = int(pkey)
    tables.put_paper(
        {
            **existing,
            "paper": pkey,
            "pmid": pmid_val,
            "pmcid": work.pmcid or existing.get("pmcid"),
            "doi": work.doi or existing.get("doi"),
            "openalex": work.id or existing.get("openalex"),
            "published": work.published or existing.get("published"),
            "added": existing.get("added") or today,
            "looked_up": today,
            "work_type": work.work_type or existing.get("work_type"),
            "openalex_pdf": bool(work.has_pdf) or bool(existing.get("openalex_pdf")),
            "host_pdf_urls": list(work.host_pdf_urls) or existing.get("host_pdf_urls"),
            "retracted": bool(work.is_retracted) or bool(existing.get("retracted")),
            "priority": True,
        }
    )

    if pkey not in tables.info:
        author_structs = [
            {
                "name": au.display_name,
                "affiliations": list(au.raw_affiliation_strings),
            }
            for au in work.authorships
            if au.display_name
        ]
        tables.put_info(
            {
                "paper": pkey,
                "pmid": pmid_val,
                "pmcid": work.pmcid,
                "doi": work.doi,
                "title": work.title,
                "published": work.published,
                "authors": author_structs or None,
                "abstract": work.abstract,
            }
        )

    add_source(
        tables,
        pkey,
        "tier2_author",
        source_ref=dossier.author_id,
        active=True,
        actor="tier2_poll",
        today=today,
        now=now,
    )
    # Work authorships are already recovered when truncated, so zero extra API calls occur.
    ingest_tier1_from_openalex(tables, pkey, work, openalex=None)


def _work_matches_dossier_candidate(work: OpenAlexWork, dossier: AuthorDossier) -> bool:
    inc_ids = {short_openalex_id(a) or a for a in dossier.included_openalex_ids}
    inc_papers = {short_openalex_id(p) or p for p in dossier.included_papers}
    if work.id in inc_papers:
        return True
    dossier_orcids = {o for raw in dossier.orcids if (o := normalize_orcid(raw))}
    for au in work.authorships:
        if au.author_id and short_openalex_id(au.author_id) in inc_ids:
            return True
        if normalize_orcid(au.raw_orcid) in dossier_orcids:
            return True
        if normalize_orcid(au.orcid) in dossier_orcids:
            return True
    return False


def poll_tier2_daily(
    tables: PaperTables,
    dossiers: Sequence[AuthorDossier],
    openalex: OpenAlexClient,
    *,
    from_publication_date: dt.date,
    pubmed: PubMed | None = None,
    crossref_corroborator: Callable[[str], tuple[str, ...]] | None = None,
    today: dt.date | None = None,
    now: str | None = None,
) -> PollResult:
    """Run batched daily OpenAlex polling for active Tier-2 curated authors.

    Routes every OpenAlex query through ``openalex`` so multi-account rotation,
    ``X-RateLimit-Reset`` backoff, and :class:`Traffic` accounting apply uniformly.
    Recovers ``is_authors_truncated == true`` via one singleton call per truncated work,
    evaluates each candidate with :func:`evaluate_work_for_author`, inserts passing works
    into ``papers`` / ``paper_sources`` (``tier2_author``, ``priority=True``) / Tier-1
    author tables, and logs ``needs_review`` items to ``curation_notes``. Never modifies
    ``curated_authors`` or ``curated_author_links``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    dossiers : sequence of AuthorDossier
        Tier-2 author dossiers to poll (inactive dossiers are skipped).
    openalex : OpenAlexClient
        OpenAlex client executing batched works queries and singleton truncation recovery.
    from_publication_date : datetime.date
        Lower bound for ``from_publication_date`` (typically 60-90 days prior to today).
    pubmed : PubMed, optional
        Optional PubMed client for ``affil_empty`` corroboration.
    crossref_corroborator : callable, optional
        Optional Crossref callback for ``affil_empty`` corroboration.
    today : datetime.date, optional
        UTC date stamp for added/looked_up fields; defaults to UTC today.
    now : str, optional
        UTC ISO-8601 timestamp override for review notes.

    Returns
    -------
    PollResult
        Counts of fetched, recovered, passed, excluded, and review works.
    """
    active_dossiers = [d for d in dossiers if d.active]
    all_author_ids = [aid for d in active_dossiers for aid in d.included_openalex_ids]
    if not active_dossiers or not all_author_ids:
        return PollResult(0, 0, 0, 0, 0, (), ())

    day = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()

    raw_works = openalex.fetch_author_works(
        all_author_ids,
        from_publication_date=from_publication_date,
        batch_size=POLL_AUTHOR_BATCH_SIZE,
        per_page=POLL_PER_PAGE,
        recover_truncated=False,
    )

    truncated_recovered = 0
    resolved_works: list[OpenAlexWork] = []
    for work in raw_works:
        if work.is_authors_truncated and work.id:
            full = openalex.fetch_work_authorships(work.id)
            if full:
                work = replace(work, authorships=full, is_authors_truncated=False)
                truncated_recovered += 1
        resolved_works.append(work)

    passed = 0
    excluded = 0
    added_papers: list[str] = []
    seen_added: set[str] = set()
    review_items: list[GuardDecision] = []

    for work in resolved_works:
        for dossier in active_dossiers:
            if not _work_matches_dossier_candidate(work, dossier):
                continue
            decision = evaluate_work_for_author(
                work,
                dossier,
                pubmed=pubmed,
                crossref_corroborator=crossref_corroborator,
            )
            if decision.outcome == "pass":
                pkey = _resolve_work_paper_key(tables, work)
                _upsert_work_into_store(tables, pkey, work, dossier=dossier, today=day, now=ts)
                passed += 1
                if pkey not in seen_added:
                    seen_added.add(pkey)
                    added_papers.append(pkey)
            elif decision.outcome == "needs_review":
                review_items.append(decision)
                note_paper = _resolve_work_paper_key(tables, work)
                tables.put_curation_note(
                    {
                        "paper": note_paper,
                        "note_id": f"needs_review:{dossier.author_id}:{work.id}",
                        "kind": "needs_review",
                        "value": json.dumps(
                            {
                                "author_id": dossier.author_id,
                                "work_id": work.id,
                                "doi": work.doi,
                                "pmid": work.pmid,
                                "title": work.title,
                                "reason": decision.reason,
                            },
                            sort_keys=True,
                        ),
                        "author": "tier2_poll",
                        "updated_at": ts,
                        "deleted": False,
                    }
                )
            else:
                excluded += 1

    return PollResult(
        works_fetched=len(resolved_works),
        truncated_recovered=truncated_recovered,
        passed=passed,
        excluded=excluded,
        needs_review=len(review_items),
        added_papers=tuple(added_papers),
        review_items=tuple(review_items),
    )


def weekly_author_sweep(
    dossiers: Sequence[AuthorDossier],
    openalex: OpenAlexClient,
    *,
    from_publication_date: dt.date | None = None,
) -> SweepReport:
    """Run weekly OpenAlex maintenance checks across active Tier-2 dossiers.

    Routes all requests through ``openalex`` (inheriting multi-account rotation,
    ``X-RateLimit-Reset`` backoff, and :class:`Traffic` accounting) to perform three
    sweeps per active dossier:

    1. :meth:`OpenAlexClient.get_author` for each ``included_openalex_ids`` entry to
       detect ``meta.merged_ids`` / redirected canonical ID rewrites and ``404`` deletions.
    2. :meth:`OpenAlexClient.search_authors_by_orcid` for each ORCID to discover untracked
       splinter profiles not listed in ``included_openalex_ids | excluded_openalex_ids``.
    3. Reverse homonym-reclamation via :meth:`OpenAlexClient.fetch_author_works` on
       ``excluded_openalex_ids``, flagging in-scope works whose excluded authorship matches
       ``career_timeline`` and carries either ``raw_orcid is None`` or
       ``raw_orcid in dossier.orcids``.

    Parameters
    ----------
    dossiers : sequence of AuthorDossier
        Tier-2 author dossiers to sweep (inactive dossiers are skipped).
    openalex : OpenAlexClient
        OpenAlex client executing all author and works queries.
    from_publication_date : datetime.date, optional
        Optional lower bound applied to the reverse reclamation works query.

    Returns
    -------
    SweepReport
        Merged-ID, deleted-ID, untracked-splinter, and reclamation findings.
    """
    merged_alerts: list[MergedAuthorAlert] = []
    deleted_alerts: list[DeletedAuthorAlert] = []
    splinter_alerts: list[SplinterAlert] = []
    reclamation_hits: list[ReclamationCandidate] = []

    for dossier in dossiers:
        if not dossier.active:
            continue

        inc_ids = {short_openalex_id(a) or a for a in dossier.included_openalex_ids}
        exc_ids = {short_openalex_id(a) or a for a in dossier.excluded_openalex_ids}
        known_ids = inc_ids | exc_ids
        inc_papers = {short_openalex_id(p) or p for p in dossier.included_papers}
        exc_papers = {short_openalex_id(p) or p for p in dossier.excluded_papers}
        dossier_orcids = {o for raw in dossier.orcids if (o := normalize_orcid(raw))}
        include_types = set(dossier.include_types)

        # 1. Merge / 404 check on included OpenAlex IDs
        for aid in sorted(inc_ids):
            profile = openalex.get_author(aid)
            if profile is None:
                deleted_alerts.append(DeletedAuthorAlert(dossier.author_id, aid))
                continue
            if profile.merged_into:
                merged_alerts.append(MergedAuthorAlert(dossier.author_id, aid, profile.merged_into))

        # 2. Untracked ORCID splinter check
        seen_splinters: set[str] = set()
        for orcid in sorted(dossier_orcids):
            for cand in openalex.search_authors_by_orcid(orcid, per_page=25):
                cand_id = cand.id
                if not cand_id or cand_id in known_ids or cand_id in seen_splinters:
                    continue
                seen_splinters.add(cand_id)
                splinter_alerts.append(
                    SplinterAlert(
                        author_id=dossier.author_id,
                        orcid=orcid,
                        openalex_id=cand_id,
                        display_name=cand.display_name,
                        works_count=cand.works_count,
                    )
                )

        # 3. Reverse homonym-reclamation on excluded OpenAlex IDs
        if exc_ids:
            exc_works = openalex.fetch_author_works(
                sorted(exc_ids),
                from_publication_date=from_publication_date,
                batch_size=POLL_AUTHOR_BATCH_SIZE,
                per_page=POLL_PER_PAGE,
                recover_truncated=False,
            )
            for work in exc_works:
                if include_types and (work.work_type or "") not in include_types:
                    continue
                if work.id in exc_papers or work.id in inc_papers:
                    continue
                if work.is_authors_truncated and work.id:
                    full = openalex.fetch_work_authorships(work.id)
                    if full:
                        work = replace(work, authorships=full, is_authors_truncated=False)
                pub_year = work.published.year if work.published is not None else None
                for au in work.authorships:
                    stolen_by = short_openalex_id(au.author_id)
                    if not stolen_by or stolen_by not in exc_ids:
                        continue
                    raw_orc = normalize_orcid(au.raw_orcid)
                    if raw_orc is not None and raw_orc not in dossier_orcids:
                        continue
                    aff_ok, aff_reason = match_authorship_affiliation(
                        au,
                        dossier.career_timeline,
                        pub_year,
                        grace_years=CAREER_GRACE_YEARS,
                    )
                    if aff_ok:
                        reclamation_hits.append(
                            ReclamationCandidate(
                                author_id=dossier.author_id,
                                work_id=work.id,
                                doi=work.doi,
                                title=work.title,
                                stolen_by=stolen_by,
                                match_reason=aff_reason,
                            )
                        )
                        break

    return SweepReport(
        merged_ids=tuple(merged_alerts),
        deleted_ids=tuple(deleted_alerts),
        untracked_splinters=tuple(splinter_alerts),
        reclamation_candidates=tuple(reclamation_hits),
    )
