"""Tier-2 author onboarding, approval, merged-ID rewrites, and non-destructive retirement."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from labpaper.acquire.http import PacedClient, RateLimiter, Transport
from labpaper.acquire.openalex import (
    Account,
    OpenAlexAuthorProfile,
    OpenAlexClient,
    OpenAlexInstitution,
    short_openalex_id,
)
from labpaper.authors.guard import (
    DEFAULT_INCLUDE_TYPES,
    VALID_POSITION_FILTERS,
    AuthorDossier,
    CareerEntry,
    career_entry_from_mapping,
    career_entry_to_dict,
    norm_ror,
    validate_dossier,
)
from labpaper.authors.monitor import SweepReport
from labpaper.curation.curation import (
    NON_GEO_SOURCES,
    emit_curation_batch,
    finalize_demotion,
    new_curation_batch_id,
    read_gcs_release_tables,
)
from labpaper.keys import normalize_orcid
from labpaper.store.layout import utc_stamp
from labpaper.store.schemas import CURATED_AUTHORS, PAPER_ITEMS, PAPER_SOURCES
from labpaper.store.tables import PaperTables
from labpaper.sync.gcs import GcsBackend
from labpaper.sync.inbox import DeltaOp, upload_inbox_batch, write_local_batch

#: ORCID Public API v3.0 base URL.
ORCID_API = "https://pub.orcid.org/v3.0"

_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slugify(name: str) -> str:
    slug = _SLUG_RE.sub("-", name.strip().lower()).strip("-")
    return slug or "author"


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _parse_iso_date(value: Any) -> dt.date | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def _fetch_orcid_employments(orcid: str, client: PacedClient) -> list[CareerEntry]:
    url = f"{ORCID_API}/{orcid}/employments"
    payload = client.get_json(url, headers={"Accept": "application/json"}, allow_404=True)
    if not payload:
        return []

    entries: list[CareerEntry] = []
    seen: set[tuple[str, int | None, int | None]] = set()
    for grp in payload.get("affiliation-group") or ():
        if not isinstance(grp, Mapping):
            continue
        for summ in grp.get("summaries") or ():
            if not isinstance(summ, Mapping):
                continue
            es = summ.get("employment-summary")
            if not isinstance(es, Mapping):
                continue
            org = _as_mapping(es.get("organization"))
            org_name = str(org.get("name") or "").strip()
            if not org_name:
                continue
            ror: str | None = None
            disambig = org.get("disambiguated-organization")
            if isinstance(disambig, Mapping) and (
                str(disambig.get("disambiguation-source") or "").strip().upper() == "ROR"
            ):
                ror = norm_ror(str(disambig.get("disambiguated-organization-identifier") or ""))

            start_date = _as_mapping(es.get("start-date"))
            end_date = _as_mapping(es.get("end-date"))
            s_yr_raw = _as_mapping(start_date.get("year")).get("value")
            e_yr_raw = _as_mapping(end_date.get("year")).get("value")
            start_year = int(s_yr_raw) if s_yr_raw and str(s_yr_raw).isdigit() else None
            end_year = int(e_yr_raw) if e_yr_raw and str(e_yr_raw).isdigit() else None
            role = str(es.get("role-title") or "").strip() or None

            dedup_key = (org_name.lower(), start_year, end_year)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            entries.append(
                CareerEntry(
                    institution=org_name,
                    ror=ror,
                    openalex_lineage_ids=(),
                    raw_affiliation_keywords=(),
                    start_year=start_year,
                    end_year=end_year,
                    role=role,
                    source="orcid_v3",
                )
            )
    return entries


def _merge_career_entries(
    orcid_entries: list[CareerEntry],
    seed_insts: Sequence[OpenAlexInstitution],
) -> tuple[CareerEntry, ...]:
    merged: list[CareerEntry] = []
    matched_inst_ids: set[str] = set()

    for entry in orcid_entries:
        lineages = list(entry.openalex_lineage_ids)
        ror = entry.ror
        source = entry.source
        entry_low = entry.institution.lower()
        for inst in seed_insts:
            inst_ror = norm_ror(inst.ror)
            inst_name = (inst.display_name or "").lower()
            same_ror = bool(ror and inst_ror and ror == inst_ror)
            same_name = bool(inst_name and (entry_low in inst_name or inst_name in entry_low))
            if same_ror or same_name:
                if inst.id and inst.id not in lineages:
                    lineages.append(inst.id)
                    matched_inst_ids.add(inst.id)
                for lin in inst.lineage:
                    if lin not in lineages:
                        lineages.append(lin)
                if not ror and inst_ror:
                    ror = inst_ror
                source = "orcid_v3_plus_openalex"
        merged.append(
            CareerEntry(
                institution=entry.institution,
                ror=ror,
                openalex_lineage_ids=tuple(lineages),
                raw_affiliation_keywords=entry.raw_affiliation_keywords,
                start_year=entry.start_year,
                end_year=entry.end_year,
                role=entry.role,
                source=source,
            )
        )

    seen_extra: set[str] = set(matched_inst_ids)
    for inst in seed_insts:
        if not inst.display_name:
            continue
        key = inst.id or inst.display_name.lower()
        if key in seen_extra:
            continue
        seen_extra.add(key)
        lids = tuple(dict.fromkeys([*(x for x in (inst.id,) if x), *inst.lineage]))
        merged.append(
            CareerEntry(
                institution=inst.display_name,
                ror=norm_ror(inst.ror),
                openalex_lineage_ids=lids,
                raw_affiliation_keywords=(),
                start_year=None,
                end_year=None,
                role=None,
                source="openalex_profile",
            )
        )

    return tuple(merged)


def propose_author(
    canonical_name: str,
    *,
    orcid: str | None = None,
    openalex: OpenAlexClient | None = None,
    orcid_client: PacedClient | None = None,
    transport: Transport | None = None,
    limiter: RateLimiter | None = None,
    research_focus: str = "",
    since_year: int | None = None,
    position_filter: str = "any",
    accounts: Sequence[Account] = (),
    sleep: Callable[[float], None] = time.sleep,
) -> AuthorDossier:
    """Draft a verifiable candidate :class:`AuthorDossier` from ORCID v3 and OpenAlex.

    Queries ORCID Public API v3 (``/employments``) via :class:`PacedClient` when ``orcid``
    is given, queries OpenAlex via :meth:`OpenAlexClient.search_authors_by_orcid` and
    :meth:`OpenAlexClient.search_authors`, and classifies candidate OpenAlex author IDs
    into ``included_openalex_ids`` (matching ORCID or career lineage/ROR) vs
    ``excluded_openalex_ids`` (homonyms). Never writes to store tables.

    Parameters
    ----------
    canonical_name : str
        Researcher's canonical display name.
    orcid : str, optional
        Researcher's ORCID (raw or URL form).
    openalex : OpenAlexClient, optional
        OpenAlex client to reuse for author queries; constructed from ``transport`` and
        ``limiter`` when omitted.
    orcid_client : PacedClient, optional
        Paced HTTP client for ORCID v3 queries; constructed from ``transport`` and
        ``limiter`` when omitted.
    transport : Transport, optional
        HTTP transport used when constructing default OpenAlex or ORCID clients.
    limiter : RateLimiter, optional
        Rate limiter paired with ``transport`` when constructing default clients.
    research_focus : str
        Optional short description of research topics.
    since_year : int, optional
        Optional earliest publication year to track.
    position_filter : str
        One of ``"any"`` or ``"first_or_last"``.
    accounts : sequence of Account
        Optional OpenAlex credentials used when constructing a default :class:`OpenAlexClient`.
    sleep : callable
        Backoff sleep function used when constructing default clients.

    Returns
    -------
    AuthorDossier
        Draft dossier with ``curation_status="draft"``.

    Raises
    ------
    ValueError
        If ``canonical_name`` is blank, ``position_filter`` is invalid, ``orcid`` is malformed,
        or required HTTP clients/transport are missing.
    """
    cleaned_name = canonical_name.strip()
    if not cleaned_name:
        raise ValueError("canonical_name cannot be empty")
    if position_filter not in VALID_POSITION_FILTERS:
        raise ValueError(
            f"invalid position_filter {position_filter!r}; expected one of "
            f"{sorted(VALID_POSITION_FILTERS)}"
        )

    norm_orc: str | None = None
    if orcid is not None and orcid.strip():
        norm_orc = normalize_orcid(orcid)
        if norm_orc is None:
            raise ValueError(f"invalid ORCID: {orcid!r}")

    if openalex is not None:
        oa_client = openalex
    elif transport is not None and limiter is not None:
        oa_client = OpenAlexClient(transport, limiter, accounts=accounts, sleep=sleep)
    else:
        raise ValueError("propose_author requires openalex or both transport and limiter")

    orcid_entries: list[CareerEntry] = []
    orcid_profiles: tuple[OpenAlexAuthorProfile, ...] = ()
    if norm_orc is not None:
        if orcid_client is not None:
            orcid_http = orcid_client
        elif transport is not None and limiter is not None:
            orcid_http = PacedClient(transport, limiter, traffic=oa_client.traffic, sleep=sleep)
        else:
            raise ValueError("orcid_client or both transport and limiter required with orcid")
        orcid_entries = _fetch_orcid_employments(norm_orc, orcid_http)
        orcid_profiles = oa_client.search_authors_by_orcid(norm_orc, per_page=25)

    search_profiles = oa_client.search_authors(cleaned_name, per_page=15)

    included_ids: list[str] = []
    excluded_ids: list[str] = []
    seen_ids: set[str] = set()
    name_variants: list[str] = []
    seen_variants: set[str] = {cleaned_name.lower()}
    seed_insts: list[OpenAlexInstitution] = []

    def _collect_variants(profile: OpenAlexAuthorProfile) -> None:
        for raw_name in (profile.display_name, *profile.display_name_alternatives):
            text = str(raw_name or "").strip()
            if text and text.lower() not in seen_variants:
                seen_variants.add(text.lower())
                name_variants.append(text)

    for prof in orcid_profiles:
        if prof.id and prof.id not in seen_ids:
            seen_ids.add(prof.id)
            included_ids.append(prof.id)
            _collect_variants(prof)
            seed_insts.extend(prof.all_institutions)

    timeline = _merge_career_entries(orcid_entries, seed_insts)
    career_lineages = {
        short
        for entry in timeline
        for item in entry.openalex_lineage_ids
        if (short := short_openalex_id(item))
    }
    career_rors = {ror for entry in timeline if (ror := norm_ror(entry.ror))}
    career_names = [entry.institution.lower() for entry in timeline if entry.institution]

    for prof in search_profiles:
        if not prof.id or prof.id in seen_ids:
            continue
        seen_ids.add(prof.id)

        cand_insts = prof.all_institutions
        cand_lineages = {
            lid for inst in cand_insts for lid in (inst.id, *inst.lineage) if lid is not None
        }
        cand_rors = {ror for inst in cand_insts if (ror := norm_ror(inst.ror))}
        cand_inst_names = [
            (inst.display_name or "").lower() for inst in cand_insts if inst.display_name
        ]

        matches_orcid = norm_orc is not None and prof.orcid == norm_orc
        matches_lineage = bool(cand_lineages & career_lineages)
        matches_ror = bool(cand_rors & career_rors)
        matches_name = any(
            cn and iname and (cn in iname or iname in cn)
            for cn in career_names
            for iname in cand_inst_names
        )

        if matches_orcid or matches_lineage or matches_ror or matches_name:
            included_ids.append(prof.id)
            _collect_variants(prof)
            if not timeline and cand_insts:
                timeline = _merge_career_entries(orcid_entries, cand_insts)
        else:
            excluded_ids.append(prof.id)

    return AuthorDossier(
        author_id=f"t2:{_slugify(cleaned_name)}",
        canonical_name=cleaned_name,
        name_variants=tuple(name_variants),
        orcids=(norm_orc,) if norm_orc is not None else (),
        research_focus=research_focus,
        career_timeline=timeline,
        included_openalex_ids=tuple(included_ids),
        excluded_openalex_ids=tuple(excluded_ids),
        included_papers=(),
        excluded_papers=(),
        active=True,
        since_year=since_year,
        position_filter=position_filter,
        include_types=DEFAULT_INCLUDE_TYPES,
        curation_status="draft",
        reviewed_at=None,
        notes="",
    )


def approve_author(
    dossier: AuthorDossier,
    *,
    tables: PaperTables | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
    actor: str = "curator",
    now: str | None = None,
) -> Path | None:
    """Validate an :class:`AuthorDossier`, update Tier-2 tables, and emit an inbox curation batch.

    Parameters
    ----------
    dossier : AuthorDossier
        Reviewed Tier-2 author dossier to approve.
    tables : PaperTables, optional
        Local store tables to update in place (non-clobbered ``curated_authors``,
        ``curated_author_links``, and ``curation_audit``).
    inbox_root : pathlib.Path, optional
        Root path where ``inbox/<site>/<batch_id>/{delta.jsonl,_READY.json}`` is emitted.
    gcs_backend : GcsBackend, optional
        Optional GCS backend to upload the curation batch directly via ``upload_inbox_batch``.
    site : str
        Producer site identifier (default ``"lims"``).
    batch_id : str, optional
        Explicit batch identifier; auto-generated UTC timestamp + random hex when omitted.
    actor : str
        Curator approving this dossier.
    now : str, optional
        Optional ISO-8601 UTC timestamp override.

    Returns
    -------
    pathlib.Path or None
        Path to the emitted inbox batch directory, or ``None`` when ``inbox_root`` is omitted.

    Raises
    ------
    ValueError
        If required fields are missing or invalid.
    """
    orcids, inc_ids, exc_ids, inc_papers, exc_papers = validate_dossier(dossier)
    ts = now or utc_stamp()
    reviewed_date = (
        _parse_iso_date(dossier.reviewed_at)
        or _parse_iso_date(ts)
        or dt.datetime.now(dt.UTC).date()
    )
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = (
        batch_id or f"{dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')}-{os.urandom(3).hex()}"
    )

    author_id = dossier.author_id.strip()
    author_row: dict[str, Any] = {
        "author_id": author_id,
        "canonical_name": dossier.canonical_name.strip(),
        "name_variants": list(dossier.name_variants),
        "orcids": list(orcids),
        "research_focus": dossier.research_focus or None,
        "career_timeline_json": json.dumps(
            [career_entry_to_dict(entry) for entry in dossier.career_timeline],
            sort_keys=True,
        ),
        "active": bool(dossier.active),
        "since_year": dossier.since_year,
        "position_filter": dossier.position_filter,
        "include_types": list(dossier.include_types or DEFAULT_INCLUDE_TYPES),
        "status": "approved",
        "reviewed_at": reviewed_date,
        "reviewed_by": actor,
        "notes": dossier.notes or None,
        "updated_at": ts,
    }

    link_rows: list[dict[str, Any]] = []
    for link_kind, targets in (
        ("included_openalex_id", inc_ids),
        ("excluded_openalex_id", exc_ids),
        ("included_paper", inc_papers),
        ("excluded_paper", exc_papers),
    ):
        for target_id in targets:
            link_rows.append(
                {
                    "author_id": author_id,
                    "link_kind": link_kind,
                    "target_id": target_id,
                    "doi": None,
                    "reason": None,
                    "added_at": ts,
                    "added_by": actor,
                }
            )

    audit_row: dict[str, Any] = {
        "timestamp": ts,
        "actor": actor,
        "role": "human",
        "site": site,
        "batch_id": resolved_batch_id if emit_batch else None,
        "target_table": "curated_authors",
        "target_key": author_id,
        "action": "approve_author",
        "detail_json": json.dumps(
            {
                "orcids": list(orcids),
                "included_openalex_ids": list(inc_ids),
                "excluded_openalex_ids": list(exc_ids),
                "included_papers": list(inc_papers),
                "excluded_papers": list(exc_papers),
            },
            sort_keys=True,
        ),
    }

    new_link_keys = {
        (link["author_id"], link["link_kind"], link["target_id"]) for link in link_rows
    }
    removed_links: list[dict[str, Any]] = []
    if tables is not None:
        stale_links = [
            dict(existing)
            for existing in list(tables.curated_author_links)
            if str(existing["author_id"]) == author_id
            and (
                str(existing["author_id"]),
                str(existing["link_kind"]),
                str(existing["target_id"]),
            )
            not in new_link_keys
        ]
        for stale in stale_links:
            tables.drop_curated_author_link(
                str(stale["author_id"]),
                str(stale["link_kind"]),
                str(stale["target_id"]),
            )
            removed_links.append(stale)
        tables.put_curated_author(author_row)
        for link in link_rows:
            tables.put_curated_author_link(link)
        tables.append_audit(audit_row)

    if not emit_batch:
        return None

    delta_ops: list[DeltaOp] = [
        DeltaOp(
            op="upsert",
            table="curated_authors",
            role="human",
            ts=ts,
            actor=actor,
            row=author_row,
        ),
        *[
            DeltaOp(
                op="delete",
                table="curated_author_links",
                role="human",
                ts=ts,
                actor=actor,
                row=stale,
            )
            for stale in removed_links
        ],
        *[
            DeltaOp(
                op="upsert",
                table="curated_author_links",
                role="human",
                ts=ts,
                actor=actor,
                row=link,
            )
            for link in link_rows
        ],
        DeltaOp(
            op="append",
            table="curation_audit",
            role="human",
            ts=ts,
            actor=actor,
            row=audit_row,
        ),
    ]

    batch_dir: Path | None = None
    if inbox_root is not None:
        root_path = Path(inbox_root)
        inbox_base = root_path if root_path.name == "inbox" else root_path / "inbox"
        batch_dir = write_local_batch(
            inbox_base / site / resolved_batch_id,
            site,
            resolved_batch_id,
            delta_ops,
            role="human",
            created_at=ts,
        )
    if gcs_backend is not None:
        upload_inbox_batch(
            gcs_backend,
            site,
            resolved_batch_id,
            delta_ops,
            role="human",
            created_at=ts,
        )
    return batch_dir


def apply_merged_id_rewrites(
    tables: PaperTables,
    report: SweepReport,
    *,
    actor: str = "bot",
    now: str | None = None,
) -> int:
    """Rewrite merged ``included_openalex_id`` links in ``curated_author_links`` from a sweep.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    report : SweepReport
        Findings returned by :func:`labpaper.authors.monitor.weekly_author_sweep`.
    actor : str
        Actor recorded on rewritten links and ``curation_audit`` entries.
    now : str, optional
        Optional ISO-8601 UTC timestamp override.

    Returns
    -------
    int
        Number of merged OpenAlex ID links rewritten.
    """
    ts = now or utc_stamp()
    rewritten = 0
    for alert in report.merged_ids:
        aid = alert.author_id
        old_id = short_openalex_id(alert.old_openalex_id) or alert.old_openalex_id
        new_id = short_openalex_id(alert.new_openalex_id) or alert.new_openalex_id
        if not old_id or not new_id or old_id == new_id:
            continue
        existing = tables.drop_curated_author_link(aid, "included_openalex_id", old_id)
        if existing is None:
            continue
        already_present = any(
            str(lnk["author_id"]) == aid
            and str(lnk["link_kind"]) == "included_openalex_id"
            and str(lnk["target_id"]) == new_id
            for lnk in tables.curated_author_links
        )
        if not already_present:
            tables.put_curated_author_link(
                {
                    **existing,
                    "target_id": new_id,
                    "reason": f"merged_from:{old_id}",
                    "added_at": ts,
                    "added_by": actor,
                }
            )
        tables.append_audit(
            {
                "timestamp": ts,
                "actor": actor,
                "role": "bot" if actor == "bot" else "human",
                "site": "local",
                "batch_id": None,
                "target_table": "curated_author_links",
                "target_key": f"{aid}:included_openalex_id:{new_id}",
                "action": "rewrite_merged_openalex_id",
                "detail_json": json.dumps(
                    {
                        "author_id": aid,
                        "old_openalex_id": old_id,
                        "new_openalex_id": new_id,
                    },
                    sort_keys=True,
                ),
            }
        )
        rewritten += 1
    return rewritten


def load_curated_dossiers(
    tables: PaperTables,
    *,
    active_only: bool = True,
) -> list[AuthorDossier]:
    """Reconstruct :class:`AuthorDossier` objects from ``curated_authors`` and ``curated_author_links``."""
    links_by_author: dict[str, dict[str, list[str]]] = {}
    for link in tables.curated_author_links:
        aid = str(link["author_id"])
        kind = str(link["link_kind"])
        target = str(link["target_id"])
        links_by_author.setdefault(aid, {}).setdefault(kind, []).append(target)

    out: list[AuthorDossier] = []
    for aid in sorted(tables.curated_authors):
        row = tables.curated_authors[aid]
        is_active = row.get("active") is not False
        if active_only and not is_active:
            continue
        raw_timeline = (
            json.loads(row["career_timeline_json"]) if row.get("career_timeline_json") else []
        )
        timeline = tuple(
            career_entry_from_mapping(entry) for entry in raw_timeline if isinstance(entry, Mapping)
        )
        author_links = links_by_author.get(aid, {})
        reviewed_raw = row.get("reviewed_at")
        reviewed_str = (
            reviewed_raw.isoformat()
            if isinstance(reviewed_raw, (dt.date, dt.datetime))
            else (str(reviewed_raw) if reviewed_raw else None)
        )
        out.append(
            AuthorDossier(
                author_id=aid,
                canonical_name=str(row["canonical_name"]),
                name_variants=tuple(row.get("name_variants") or ()),
                orcids=tuple(row.get("orcids") or ()),
                research_focus=str(row.get("research_focus") or ""),
                career_timeline=timeline,
                included_openalex_ids=tuple(sorted(author_links.get("included_openalex_id", ()))),
                excluded_openalex_ids=tuple(sorted(author_links.get("excluded_openalex_id", ()))),
                included_papers=tuple(sorted(author_links.get("included_paper", ()))),
                excluded_papers=tuple(sorted(author_links.get("excluded_paper", ()))),
                active=is_active,
                since_year=int(row["since_year"]) if row.get("since_year") is not None else None,
                position_filter=str(row.get("position_filter") or "any"),
                include_types=tuple(row.get("include_types") or DEFAULT_INCLUDE_TYPES),
                curation_status=str(row.get("status") or "approved"),
                reviewed_at=reviewed_str,
                notes=str(row.get("notes") or ""),
            )
        )
    return out


def retire_curated_author(
    tables: PaperTables | None,
    author_id: str,
    *,
    actor: str,
    note: str | None = None,
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> int:
    """Non-destructively retire a Tier-2 curated author without deleting downloaded files.

    Marks ``curated_authors.active = False``, deactivates ``paper_sources`` rows owned by
    ``author_id``, closes open ``lost`` items on papers with no remaining active non-GEO
    source (via :func:`labpaper.curation.curation.finalize_demotion` locally, or matching
    ``DeltaOp`` rows in metadata-only GCS mode), and appends a ``curation_audit`` record.

    Parameters
    ----------
    tables : PaperTables or None
        Loaded mutable store tables updated in place, or ``None`` for metadata-only GCS mode.
    author_id : str
        Tier-2 ``curated_authors.author_id`` to retire.
    actor : str
        Curator retiring the author.
    note : str, optional
        Optional retirement note stored on closed items and the audit record.
    now : str, optional
        Optional ISO-8601 UTC timestamp override.
    inbox_root : pathlib.Path, optional
        Optional root directory for emitting an inbox batch.
    gcs_backend : GcsBackend, optional
        Optional GCS backend for reading snapshot state (when ``tables`` is ``None``) and
        uploading the retirement inbox batch.
    site : str
        Producer site identifier for emitted inbox batches (default ``"lims"``).
    batch_id : str, optional
        Explicit inbox batch ID; auto-generated when an inbox target is set and omitted.

    Returns
    -------
    int
        Number of open ``lost`` rows closed in ``paper_items``.

    Raises
    ------
    KeyError
        If ``author_id`` is not found in ``curated_authors``.
    ValueError
        If ``tables`` is ``None`` and ``gcs_backend`` is not provided.
    """
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("retire") if emit_batch else None)
    reason_note = (
        f"author retired ({author_id}): {note}" if note else f"author retired ({author_id})"
    )

    deactivated_sources: list[dict[str, Any]] = []
    closed_item_rows: list[dict[str, Any]] = []
    affected_papers: set[str] = set()
    closed_lost = 0

    if tables is not None:
        if author_id not in tables.curated_authors:
            raise KeyError(f"curated author {author_id!r} does not exist")
        existing = dict(tables.curated_authors[author_id])
        updated_author: dict[str, Any] = {
            **existing,
            "active": False,
            "notes": note if note is not None else existing.get("notes"),
            "updated_at": ts,
        }
        tables.put_curated_author(updated_author)

        for src in list(tables.sources):
            if (
                src["source_type"] == "tier2_author"
                and src["source_id"] == author_id
                and src.get("active") is not False
            ):
                updated_src = {**src, "active": False, "note": note or src.get("note")}
                tables.put_source(updated_src)
                deactivated_sources.append(updated_src)
                affected_papers.add(str(src["paper"]))

        for pkey in sorted(affected_papers):
            lost_before = {
                str(i["item_id"]) for i in tables.items_for(pkey) if i.get("state") == "lost"
            }
            still_priority, closed = finalize_demotion(tables, pkey, reason=reason_note)
            closed_lost += closed
            if not still_priority and closed:
                for item in tables.items_for(pkey):
                    if str(item["item_id"]) in lost_before:
                        closed_item_rows.append(dict(item))

        tables.append_audit(
            {
                "timestamp": ts,
                "actor": actor,
                "role": "human",
                "site": "local",
                "batch_id": None,
                "target_table": "curated_authors",
                "target_key": author_id,
                "action": "retire_author",
                "detail_json": json.dumps(
                    {
                        "affected_papers": len(affected_papers),
                        "closed_lost_items": closed_lost,
                        "note": note,
                    },
                    sort_keys=True,
                ),
            }
        )
    else:
        if gcs_backend is None:
            raise ValueError("retire_curated_author requires tables or gcs_backend")
        _, gcs_tables = read_gcs_release_tables(
            gcs_backend,
            (CURATED_AUTHORS, PAPER_SOURCES, PAPER_ITEMS),
        )
        authors_by_id = {str(r["author_id"]): dict(r) for r in gcs_tables[CURATED_AUTHORS.name]}
        if author_id not in authors_by_id:
            raise KeyError(f"curated author {author_id!r} does not exist")
        existing = authors_by_id[author_id]
        updated_author = {
            **existing,
            "active": False,
            "notes": note if note is not None else existing.get("notes"),
            "updated_at": ts,
        }

        sources_by_paper: dict[str, list[dict[str, Any]]] = {}
        for src in gcs_tables[PAPER_SOURCES.name]:
            pkey = str(src["paper"])
            if (
                src["source_type"] == "tier2_author"
                and src["source_id"] == author_id
                and src.get("active") is not False
            ):
                updated_src = {**src, "active": False, "note": note or src.get("note")}
                deactivated_sources.append(updated_src)
                affected_papers.add(pkey)
                sources_by_paper.setdefault(pkey, []).append(updated_src)
            else:
                sources_by_paper.setdefault(pkey, []).append(dict(src))

        demoted_papers = {
            pkey
            for pkey in affected_papers
            if not any(
                s["source_type"] in NON_GEO_SOURCES and s.get("active") is not False
                for s in sources_by_paper.get(pkey, ())
            )
        }
        for item in gcs_tables[PAPER_ITEMS.name]:
            if str(item["paper"]) in demoted_papers and item.get("state") == "lost":
                closed_item_rows.append({**item, "state": "superseded", "note": reason_note})
                closed_lost += 1

    if emit_batch:
        assert resolved_batch_id is not None
        audit_row: dict[str, Any] = {
            "timestamp": ts,
            "actor": actor,
            "role": "human",
            "site": site,
            "batch_id": resolved_batch_id,
            "target_table": "curated_authors",
            "target_key": author_id,
            "action": "retire_author",
            "detail_json": json.dumps(
                {
                    "affected_papers": len(affected_papers),
                    "closed_lost_items": closed_lost,
                    "note": note,
                },
                sort_keys=True,
            ),
        }
        ops: list[DeltaOp] = [
            DeltaOp(
                op="upsert",
                table="curated_authors",
                role="human",
                ts=ts,
                actor=actor,
                row=updated_author,
            ),
            *[
                DeltaOp(
                    op="upsert",
                    table="paper_sources",
                    role="human",
                    ts=ts,
                    actor=actor,
                    row=src_row,
                )
                for src_row in deactivated_sources
            ],
            *[
                DeltaOp(
                    op="upsert",
                    table="paper_items",
                    role="human",
                    ts=ts,
                    actor=actor,
                    row=item_row,
                )
                for item_row in closed_item_rows
            ],
            DeltaOp(
                op="append",
                table="curation_audit",
                role="human",
                ts=ts,
                actor=actor,
                row=audit_row,
            ),
        ]
        emit_curation_batch(
            ops,
            inbox_root=inbox_root,
            gcs_backend=gcs_backend,
            site=site,
            batch_id=resolved_batch_id,
            role="human",
            created_at=ts,
        )

    return closed_lost
