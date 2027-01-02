"""Metadata enrichment and priority-asset orchestration built on ``acquire`` and ``curation``."""

from __future__ import annotations

import datetime as dt
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from labpaper.acquire.http import RateLimiter, Traffic, Transport
from labpaper.acquire.ladder import EMBARGO_DAYS, settle
from labpaper.acquire.openalex import OpenAlexClient, OpenAlexWork
from labpaper.acquire.publishers import (
    RouteResult,
    fetch_biorxiv_assets,
    fetch_elife_assets,
    fetch_plos_assets,
)
from labpaper.acquire.pubmed import PubMed, PubMedArticle
from labpaper.acquire.repositories import (
    DataCiteSupplement,
    discover_datacite_supplements,
    fetch_repository_supplements,
)
from labpaper.authors.tier1 import ingest_tier1_from_openalex, ingest_tier1_from_pubmed
from labpaper.curation.assets import expand_bundle_items, upgrade_degraded_figures
from labpaper.curation.verify import ZIP_CONTAINER_EXTS
from labpaper.keys import is_local_key, is_placeholder, norm_doi, paper_key
from labpaper.store.layout import open_plain
from labpaper.store.release import is_priority_paper
from labpaper.store.tables import PaperTables

#: Item states representing unresolved missing or degraded figures and supplements.
OPEN_ITEM_STATES: frozenset[str] = frozenset({"degraded", "declared_unavailable", "lost"})

_ELIFE_DOI_RE = re.compile(r"^10\.7554/elife\.(\d+)(?:\.\d+)?$", re.IGNORECASE)
_PLOS_DOI_RE = re.compile(r"^10\.1371/journal\.([a-z]+)\.\d+$", re.IGNORECASE)
_PLOS_JOURNAL_SLUGS: Mapping[str, str] = {
    "pbio": "plosbiology",
    "pone": "plosone",
    "pgen": "plosgenetics",
    "pcbi": "ploscompbiol",
    "pmed": "plosmedicine",
    "ppat": "plospathogens",
    "pntd": "plosntds",
}
_ZENODO_ID_RE = re.compile(r"(?:zenodo\.|/records?/)(\d+)", re.IGNORECASE)
_FIGSHARE_ID_RE = re.compile(r"(?:figshare\.|/articles/(?:[^/]+/)*)(\d+)", re.IGNORECASE)
_SUPPORTED_REPOSITORIES: frozenset[str] = frozenset({"zenodo", "figshare", "dryad"})


@dataclass(frozen=True, slots=True)
class EnrichResult:
    """Summary of one :func:`enrich_metadata` pass."""

    processed: int
    pubmed_enriched: int
    openalex_enriched: int
    rekeyed: int
    authors_ingested: int
    skipped_local: int
    rekeyed_map: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PriorityAssetsResult:
    """Summary of one :func:`run_priority_assets` orchestration pass."""

    processed_papers: tuple[str, ...]
    skipped_non_priority: int
    skipped_complete: int
    publisher_routes: tuple[RouteResult, ...]
    repository_routes: tuple[RouteResult, ...]
    bundles_expanded: int
    figures_upgraded: int


def _is_priority(tables: PaperTables, key: str) -> bool:
    sources = tables.sources_for(key)
    if sources:
        return is_priority_paper(key, sources)
    return bool(tables.papers.get(key, {}).get("priority"))


def _resolve_candidates(
    tables: PaperTables,
    paper_keys: Iterable[str] | None,
) -> list[str]:
    if paper_keys is None:
        keys = list(tables.papers)
    else:
        seen: set[str] = set()
        keys = []
        for raw in paper_keys:
            resolved = tables.resolve_key(raw) or paper_key(raw)
            if resolved in tables.papers and resolved not in seen:
                seen.add(resolved)
                keys.append(resolved)
    keys.sort(key=lambda k: (0 if _is_priority(tables, k) else 1, k))
    return keys


def _pmid_str(key: str, row: Mapping[str, Any]) -> str | None:
    if key.isdigit():
        return key
    raw = row.get("pmid")
    if raw is not None:
        text = str(raw).strip()
        if text.isdigit():
            return text
    return None


def _doi_str(key: str, row: Mapping[str, Any]) -> str | None:
    raw = row.get("doi")
    if isinstance(raw, str) and raw.strip():
        return norm_doi(raw)
    if not key.isdigit() and not is_local_key(key):
        return norm_doi(key)
    return None


def _apply_pubmed_metadata(
    tables: PaperTables,
    key: str,
    article: PubMedArticle,
) -> None:
    existing = dict(tables.papers[key])
    pmid_val = int(article.pmid) if article.pmid.isdigit() else existing.get("pmid")
    doi_val = norm_doi(article.doi) if article.doi else existing.get("doi")
    pmcid_val = article.pmcid or existing.get("pmcid")
    published_val = article.published or existing.get("published")
    tables.put_paper(
        {
            **existing,
            "paper": key,
            "pmid": pmid_val,
            "pmcid": pmcid_val,
            "doi": doi_val,
            "published": published_val,
        }
    )

    existing_info = dict(tables.info.get(key) or {})
    authors_list = [
        {"name": au.name, "affiliations": list(au.affiliations)} for au in article.authors
    ]
    tables.put_info(
        {
            **existing_info,
            "paper": key,
            "pmid": pmid_val,
            "pmcid": pmcid_val or existing_info.get("pmcid"),
            "doi": doi_val or existing_info.get("doi"),
            "title": article.title or existing_info.get("title"),
            "journal": article.journal or existing_info.get("journal"),
            "published": published_val or existing_info.get("published"),
            "authors": authors_list or existing_info.get("authors"),
            "abstract": article.abstract or existing_info.get("abstract"),
            "publication_type": (
                list(article.publication_types)
                if article.publication_types
                else existing_info.get("publication_type")
            ),
        }
    )


def _apply_openalex_metadata(
    tables: PaperTables,
    key: str,
    work: OpenAlexWork,
) -> None:
    existing = dict(tables.papers[key])
    pmid_val = int(work.pmid) if (work.pmid and work.pmid.isdigit()) else existing.get("pmid")
    if pmid_val is None and key.isdigit():
        pmid_val = int(key)
    pmcid_val = work.pmcid or existing.get("pmcid")
    doi_val = norm_doi(work.doi) if work.doi else existing.get("doi")
    published_val = work.published or existing.get("published")
    host_urls = list(work.host_pdf_urls) if work.host_pdf_urls else existing.get("host_pdf_urls")
    tables.put_paper(
        {
            **existing,
            "paper": key,
            "pmid": pmid_val,
            "pmcid": pmcid_val,
            "doi": doi_val,
            "openalex": work.id or existing.get("openalex"),
            "published": published_val,
            "work_type": work.work_type or existing.get("work_type"),
            "openalex_pdf": bool(work.has_pdf) or bool(existing.get("openalex_pdf")),
            "host_pdf_urls": host_urls,
            "retracted": bool(work.is_retracted) or bool(existing.get("retracted")),
        }
    )

    existing_info = dict(tables.info.get(key) or {})
    oa_authors = [
        {"name": au.display_name, "affiliations": list(au.raw_affiliation_strings)}
        for au in work.authorships
        if au.display_name
    ]
    tables.put_info(
        {
            **existing_info,
            "paper": key,
            "pmid": pmid_val,
            "pmcid": pmcid_val or existing_info.get("pmcid"),
            "doi": doi_val or existing_info.get("doi"),
            "title": existing_info.get("title") or work.title,
            "published": existing_info.get("published") or published_val,
            "authors": existing_info.get("authors") or oa_authors or None,
            "abstract": existing_info.get("abstract") or work.abstract,
        }
    )


def enrich_metadata(
    tables: PaperTables,
    today: dt.date,
    *,
    pubmed: PubMed | None = None,
    openalex: OpenAlexClient | None = None,
    paper_keys: Iterable[str] | None = None,
    force: bool = False,
    embargo_days: int = EMBARGO_DAYS,
) -> EnrichResult:
    """Resolve unenriched papers via PubMed and OpenAlex, ingest Tier-1 authors, and rekey forward.

    Unlinked ``local:`` manuscripts (carrying neither a DOI nor a PMID) are excluded from
    automated polling and left untouched. Linked ``local:`` and DOI-keyed papers that resolve
    to a PMID are rekeyed forward through :meth:`PaperTables.rekey`.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    today : datetime.date
        UTC date stamped on ``papers.looked_up`` and used for ladder settling.
    pubmed : PubMed, optional
        PubMed client for ``idconv`` and ``efetch`` XML lookups.
    openalex : OpenAlexClient, optional
        OpenAlex client for ``lookup_works`` metadata and authorship lookups.
    paper_keys : iterable of str, optional
        Optional subset of paper keys to enrich; defaults to all unenriched papers.
    force : bool
        When True, re-enriches eligible papers even if ``looked_up`` is already set.
    embargo_days : int
        Publication embargo window in days; ``0`` disables the embargo wait.

    Returns
    -------
    EnrichResult
        Counts of processed, enriched, rekeyed, author-ingested, and skipped-local papers.
    """
    candidates: list[str] = []
    skipped_local = 0
    for key in _resolve_candidates(tables, paper_keys):
        row = tables.papers[key]
        if is_local_key(key) and row.get("pmid") is None and not row.get("doi"):
            skipped_local += 1
            continue
        if not force and row.get("looked_up") is not None:
            continue
        candidates.append(key)

    if not candidates:
        return EnrichResult(0, 0, 0, 0, 0, skipped_local, {})

    origin_of: dict[str, str] = {key: key for key in candidates}
    rekeyed_map: dict[str, str] = {}

    def _rekey(current_key: str, target_key: str, own_doi: str | None = None) -> str:
        if current_key == target_key:
            return current_key
        new_key = tables.rekey(current_key, target_key, own_doi=own_doi)
        orig = origin_of.pop(current_key, current_key)
        origin_of[new_key] = orig
        if orig != new_key:
            rekeyed_map[orig] = new_key
        else:
            rekeyed_map.pop(orig, None)
        return new_key

    # Rekey linked local: papers that already carry a numeric PMID.
    working: list[str] = []
    for key in candidates:
        row = tables.papers[key]
        if is_local_key(key) and (existing_pmid := _pmid_str(key, row)) is not None:
            key = _rekey(key, existing_pmid, own_doi=_doi_str(key, row))
        working.append(key)

    # Step 1: Convert DOIs lacking a PMID via PMC idconv.
    if pubmed is not None:
        doi_to_keys: dict[str, list[str]] = {}
        for key in working:
            row = tables.papers[key]
            if _pmid_str(key, row) is None and (doi := _doi_str(key, row)) is not None:
                doi_to_keys.setdefault(doi, []).append(key)
        if doi_to_keys:
            conv = pubmed.idconv(doi_to_keys.keys(), idtype="doi")
            updated_working: list[str] = []
            for key in working:
                row = tables.papers[key]
                doi = _doi_str(key, row)
                rec = conv.get(doi) if doi else None
                if (
                    rec is not None
                    and rec.pmid
                    and rec.pmid.isdigit()
                    and not is_placeholder(rec.pmid, ("idconv",))
                ):
                    if rec.pmcid and not row.get("pmcid"):
                        tables.put_paper({**row, "pmcid": rec.pmcid})
                    key = _rekey(key, rec.pmid, own_doi=rec.doi or doi)
                updated_working.append(key)
            working = updated_working

    # Deduplicate after any rekeys that merged into an existing canonical key.
    working = list(dict.fromkeys(working))

    # Step 2: PubMed efetch for all candidates with a PMID.
    pubmed_articles: dict[str, PubMedArticle] = {}
    if pubmed is not None:
        pmids_to_fetch = [
            pmid for key in working if (pmid := _pmid_str(key, tables.papers[key])) is not None
        ]
        if pmids_to_fetch:
            fetched = pubmed.efetch(pmids_to_fetch)
            for key in working:
                pmid = _pmid_str(key, tables.papers[key])
                if pmid and pmid in fetched:
                    pubmed_articles[key] = fetched[pmid]
                    _apply_pubmed_metadata(tables, key, fetched[pmid])

    # Step 3: OpenAlex lookup_works (batched by PMID and DOI, with DOI fallback for PMID misses).
    openalex_works: dict[str, OpenAlexWork] = {}
    newly_resolved_pmids: list[str] = []
    if openalex is not None:
        pmid_keys: list[tuple[str, str]] = []
        doi_keys: list[tuple[str, str]] = []
        for key in working:
            row = tables.papers[key]
            pmid = _pmid_str(key, row)
            if pmid is not None:
                pmid_keys.append((key, pmid))
            elif (doi := _doi_str(key, row)) is not None:
                doi_keys.append((key, doi))

        by_pmid = (
            openalex.lookup_works([p for _, p in pmid_keys], id_type="pmid") if pmid_keys else {}
        )
        fallback_dois: list[tuple[str, str]] = []
        for key, pmid in pmid_keys:
            work = by_pmid.get(pmid)
            if work is not None:
                openalex_works[key] = work
            elif (doi := _doi_str(key, tables.papers[key])) is not None:
                fallback_dois.append((key, doi))

        all_doi_queries = [*doi_keys, *fallback_dois]
        if all_doi_queries:
            by_doi = openalex.lookup_works([d for _, d in all_doi_queries], id_type="doi")
            updated_working = []
            doi_lookup_map = dict(all_doi_queries)
            for key in working:
                doi = doi_lookup_map.get(key)
                work = by_doi.get(doi) if doi is not None else None
                if work is not None:
                    if (
                        not key.isdigit()
                        and work.pmid
                        and work.pmid.isdigit()
                        and not is_placeholder(work.pmid, ("openalex",))
                    ):
                        old_key = key
                        key = _rekey(old_key, work.pmid, own_doi=work.doi or doi)
                        if old_key in pubmed_articles:
                            pubmed_articles[key] = pubmed_articles.pop(old_key)
                        elif pubmed is not None:
                            newly_resolved_pmids.append(key)
                    openalex_works[key] = work
                updated_working.append(key)
            working = list(dict.fromkeys(updated_working))

        # Fetch PubMed XML for papers whose PMID was newly discovered via OpenAlex.
        if pubmed is not None and newly_resolved_pmids:
            extra_articles = pubmed.efetch(newly_resolved_pmids)
            for key in newly_resolved_pmids:
                if key in extra_articles:
                    pubmed_articles[key] = extra_articles[key]
                    _apply_pubmed_metadata(tables, key, extra_articles[key])

    # Rekey any remaining linked local: paper with a DOI forward to its normalized DOI.
    final_working: list[str] = []
    for key in working:
        row = tables.papers[key]
        if is_local_key(key) and (doi := _doi_str(key, row)) is not None:
            old_key = key
            key = _rekey(old_key, doi, own_doi=doi)
            if old_key in openalex_works:
                openalex_works[key] = openalex_works.pop(old_key)
            if old_key in pubmed_articles:
                pubmed_articles[key] = pubmed_articles.pop(old_key)
        final_working.append(key)
    working = list(dict.fromkeys(final_working))

    # Step 4: Apply OpenAlex metadata, ingest Tier-1 authors (OpenAlex first, then PubMed), stamp looked_up.
    authors_ingested = 0
    for key in working:
        work = openalex_works.get(key)
        article = pubmed_articles.get(key)
        if work is not None:
            _apply_openalex_metadata(tables, key, work)
            authors_ingested += ingest_tier1_from_openalex(tables, key, work, openalex=openalex)
        if article is not None:
            count = ingest_tier1_from_pubmed(tables, key, article)
            if work is None:
                authors_ingested += count

        row = dict(tables.papers[key])
        if pubmed is not None or openalex is not None:
            row["looked_up"] = today
            tables.put_paper(row)

    settle(tables, today, embargo_days=embargo_days)
    return EnrichResult(
        processed=len(working),
        pubmed_enriched=len(pubmed_articles),
        openalex_enriched=len(openalex_works),
        rekeyed=len(rekeyed_map),
        authors_ingested=authors_ingested,
        skipped_local=skipped_local,
        rekeyed_map=rekeyed_map,
    )


def _elife_article_id(doi: str) -> str | None:
    match = _ELIFE_DOI_RE.match(norm_doi(doi))
    return match.group(1) if match else None


def _plos_journal_slug(doi: str) -> str | None:
    match = _PLOS_DOI_RE.match(norm_doi(doi))
    if not match:
        return None
    return _PLOS_JOURNAL_SLUGS.get(match.group(1).lower())


def _is_biorxiv_doi(doi: str) -> bool:
    return norm_doi(doi).startswith(("10.1101/", "10.64898/"))


def _extract_repository_record_id(supp: DataCiteSupplement) -> str | None:
    repo = supp.repository.strip().lower()
    if repo == "zenodo":
        for text in (supp.doi, supp.url or ""):
            match = _ZENODO_ID_RE.search(text)
            if match:
                return match.group(1)
        return None
    if repo == "figshare":
        for text in (supp.doi, supp.url or ""):
            match = _FIGSHARE_ID_RE.search(text)
            if match:
                return match.group(1)
        return None
    if repo == "dryad":
        raw_doi = supp.doi.strip()
        if raw_doi:
            return raw_doi if raw_doi.lower().startswith("doi:") else f"doi:{raw_doi}"
        if supp.url and "doi:" in supp.url:
            return "doi:" + supp.url.split("doi:", 1)[1].strip("/")
    return None


def _has_open_items(tables: PaperTables, key: str) -> bool:
    return any(row.get("state") in OPEN_ITEM_STATES for row in tables.items_for(key))


def _has_degraded_upgradable_figures(tables: PaperTables, key: str) -> bool:
    return any(
        row.get("item_type") in ("main_fig", "extended_data") and row.get("state") == "degraded"
        for row in tables.items_for(key)
    )


def run_priority_assets(
    tables: PaperTables,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    paper_keys: Iterable[str] | None = None,
    supplement_max_bytes: int | None = None,
    dpi: int = 300,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
) -> PriorityAssetsResult:
    """Orchestrate publisher, repository, bundle, and 300-DPI figure curation for priority papers.

    Runs strictly on :term:`priority paper`s that have at least one open missing or degraded
    item (state in ``{"degraded", "declared_unavailable", "lost"}``), skipping bulk GEO papers
    and already-complete priority papers. For each eligible paper it runs:

    1. Local bundle expansion (:func:`labpaper.curation.assets.expand_bundle_items`) on held
       PDF/ZIP supplements.
    2. Publisher adapter (``eLife``, ``PLOS``, or ``bioRxiv``) when DOI matches and open items
       remain.
    3. Local 300-DPI degraded-figure upgrade
       (:func:`labpaper.curation.assets.upgrade_degraded_figures`) from any held article PDF.
    4. DataCite supplement discovery and repository download (``Zenodo``, ``Figshare``,
       ``Dryad``) when open items still remain.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    transport : Transport
        HTTP transport for publisher, DataCite, and repository calls.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched or upgraded files.
    paper_keys : iterable of str, optional
        Optional subset of paper keys to evaluate; defaults to all papers in ``tables``.
    supplement_max_bytes : int, optional
        Override non-video supplement download size cap in bytes.
    dpi : int
        Target DPI for degraded figure PDF rendering (default 300).
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    sleep : callable
        Backoff sleep function forwarded to adapters.

    Returns
    -------
    PriorityAssetsResult
        Counts of processed/skipped papers, route summaries, expanded items, and upgraded figures.
    """
    processed: list[str] = []
    skipped_non_priority = 0
    skipped_complete = 0
    publisher_routes: list[RouteResult] = []
    repository_routes: list[RouteResult] = []
    bundles_expanded = 0
    figures_upgraded = 0

    for key in _resolve_candidates(tables, paper_keys):
        if not _is_priority(tables, key):
            skipped_non_priority += 1
            continue
        if not _has_open_items(tables, key):
            skipped_complete += 1
            continue

        processed.append(key)

        # 1. Local bundle expansion on already-held PDF/ZIP supplements.
        for frow in list(tables.files_for(key, kind="supplement")):
            if frow.get("state") != "held" or not frow.get("path"):
                continue
            fname = str(frow["name"])
            ext = Path(fname).suffix.lower()
            if ext != ".pdf" and ext not in ZIP_CONTAINER_EXTS:
                continue
            stored = tables.root / str(frow["path"])
            if not stored.is_file():
                continue
            with open_plain(stored) as fh:
                bundle_bytes = fh.read()
            bundles_expanded += len(
                expand_bundle_items(tables, key, fname, bundle_bytes, file_kind="supplement")
            )

        doi = _doi_str(key, tables.papers[key])

        # 2. Publisher adapter (eLife, PLOS, bioRxiv) when open items remain.
        if doi and _has_open_items(tables, key):
            if (elife_id := _elife_article_id(doi)) is not None:
                publisher_routes.append(
                    fetch_elife_assets(
                        tables,
                        key,
                        elife_id,
                        transport,
                        limiter,
                        today,
                        supplement_max_bytes=supplement_max_bytes,
                        traffic=traffic,
                        timeout=timeout,
                        sleep=sleep,
                    )
                )
            elif (plos_slug := _plos_journal_slug(doi)) is not None:
                publisher_routes.append(
                    fetch_plos_assets(
                        tables,
                        key,
                        doi,
                        plos_slug,
                        transport,
                        limiter,
                        today,
                        supplement_max_bytes=supplement_max_bytes,
                        traffic=traffic,
                        timeout=timeout,
                        sleep=sleep,
                    )
                )
            elif _is_biorxiv_doi(doi):
                raw_pmcid = tables.papers[key].get("pmcid")
                publisher_routes.append(
                    fetch_biorxiv_assets(
                        tables,
                        key,
                        doi,
                        transport,
                        limiter,
                        today,
                        pmcid=str(raw_pmcid) if raw_pmcid else None,
                        traffic=traffic,
                        timeout=timeout,
                        sleep=sleep,
                    )
                )

        # 3. Local 300-DPI degraded-figure upgrade from any held article PDF.
        if _has_degraded_upgradable_figures(tables, key):
            for frow in list(tables.files_for(key, kind="pdf")):
                if frow.get("state") != "held" or not frow.get("path"):
                    continue
                stored = tables.root / str(frow["path"])
                if not stored.is_file():
                    continue
                with open_plain(stored) as fh:
                    pdf_bytes = fh.read()
                upgraded = upgrade_degraded_figures(tables, key, pdf_bytes, today, dpi=dpi)
                figures_upgraded += len(upgraded)
                if upgraded:
                    break

        # 4. DataCite + repository supplement discovery and download (Zenodo, Figshare, Dryad).
        if doi and _has_open_items(tables, key):
            hits = discover_datacite_supplements(
                doi,
                transport,
                limiter,
                traffic=traffic,
                timeout=timeout,
                sleep=sleep,
            )
            seen_records: set[tuple[str, str]] = set()
            for hit in hits:
                if hit.repository not in _SUPPORTED_REPOSITORIES:
                    continue
                rec_id = _extract_repository_record_id(hit)
                if not rec_id or (hit.repository, rec_id) in seen_records:
                    continue
                seen_records.add((hit.repository, rec_id))
                repository_routes.append(
                    fetch_repository_supplements(
                        tables,
                        key,
                        hit.repository,
                        rec_id,
                        transport,
                        limiter,
                        today,
                        supplement_max_bytes=supplement_max_bytes,
                        traffic=traffic,
                        timeout=timeout,
                        sleep=sleep,
                    )
                )

    return PriorityAssetsResult(
        processed_papers=tuple(processed),
        skipped_non_priority=skipped_non_priority,
        skipped_complete=skipped_complete,
        publisher_routes=tuple(publisher_routes),
        repository_routes=tuple(repository_routes),
        bundles_expanded=bundles_expanded,
        figures_upgraded=figures_upgraded,
    )
