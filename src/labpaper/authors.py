"""Two-tier author registry, onboarding dossier workflow, polling, and homonym guards."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import time
import urllib.parse
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Annotated, Any

import typer
import yaml

from labpaper._gcs import GcsBackend
from labpaper._http import (
    RETRY_STATUSES,
    USER_AGENT,
    GaveUp,
    HttpTransport,
    RateLimiter,
    Transport,
    TryAgain,
    parse_retry_after,
    retry,
)
from labpaper.curation import add_source, is_priority
from labpaper.errors import LabPaperError
from labpaper.inbox import DeltaOp, upload_inbox_batch, write_local_batch
from labpaper.keys import new_local_key, norm_doi
from labpaper.keys import paper_key as canonical_paper_key
from labpaper.lock import store_lock
from labpaper.openalex import (
    API as OPENALEX_API,
)
from labpaper.openalex import (
    Account,
    OpenAlexAuthorship,
    OpenAlexClient,
    OpenAlexInstitution,
    OpenAlexWork,
    load_accounts,
    reconstruct_abstract,
    short_openalex_id,
)
from labpaper.paths import utc_stamp, write_atomic
from labpaper.pubmed import PubMed, PubMedArticle, normalize_orcid
from labpaper.tables import PaperTables

#: ORCID Public API v3.0 base URL.
ORCID_API = "https://pub.orcid.org/v3.0"

#: Maximum OpenAlex author IDs joined per batched ``/works`` filter request.
POLL_AUTHOR_BATCH_SIZE = 50

#: Maximum works requested per page during OpenAlex polling.
POLL_PER_PAGE = 100

#: Default OpenAlex work types included in a Tier-2 author's bibliography.
DEFAULT_INCLUDE_TYPES: tuple[str, ...] = ("article", "review", "preprint")

#: Allowed values for ``AuthorDossier.position_filter``.
VALID_POSITION_FILTERS: frozenset[str] = frozenset({"any", "first_or_last"})

#: Post-``end_year`` grace window (in years) for delayed collaborative publications.
CAREER_GRACE_YEARS = 5

#: Schema version tag written into serialized author dossier files.
DOSSIER_SCHEMA_VERSION = "1.0"

_WORK_SELECT = (
    "id,doi,ids,type,title,publication_date,is_retracted,has_content,"
    "locations,primary_location,abstract_inverted_index,is_authors_truncated,authorships"
)


def _norm_ror(value: str | None) -> str | None:
    if not value:
        return None
    cleaned = value.strip().rstrip("/").lower()
    return cleaned or None


def _institution_dicts(institutions: tuple[OpenAlexInstitution, ...]) -> list[dict[str, Any]]:
    return [
        {
            "id": short_openalex_id(inst.id),
            "name": inst.display_name,
            "ror": _norm_ror(inst.ror),
            "lineage": [
                short for item in inst.lineage if (short := short_openalex_id(item)) is not None
            ],
        }
        for inst in institutions
    ]


def _institution_rors(institutions: tuple[OpenAlexInstitution, ...]) -> list[str]:
    rors: list[str] = []
    seen: set[str] = set()
    for inst in institutions:
        ror = _norm_ror(inst.ror)
        if ror and ror not in seen:
            seen.add(ror)
            rors.append(ror)
    return rors


def _upsert_author_t1(
    tables: PaperTables,
    *,
    author_key: str,
    openalex_id: str | None,
    orcid: str | None,
    display_name: str | None,
    institutions: list[dict[str, Any]] | None,
) -> None:
    existing = dict(tables.authors_t1.get(author_key) or {})
    tables.put_author_t1(
        {
            "author_key": author_key,
            "openalex_id": openalex_id or existing.get("openalex_id"),
            "orcid": orcid or existing.get("orcid"),
            "display_name": display_name or existing.get("display_name"),
            "last_known_institutions": (
                institutions if institutions else existing.get("last_known_institutions")
            ),
            "hydrated_at": existing.get("hydrated_at"),
        }
    )


def _author_key_from_authorship(
    au: OpenAlexAuthorship,
) -> tuple[str | None, str | None, str | None]:
    oa_id = short_openalex_id(au.author_id)
    raw_orcid = normalize_orcid(au.raw_orcid)
    orcid = normalize_orcid(au.orcid)
    effective_orcid = raw_orcid or orcid
    if oa_id:
        return oa_id, oa_id, effective_orcid
    if effective_orcid:
        return f"orcid:{effective_orcid}", None, effective_orcid
    return None, None, None


def ingest_tier1_from_openalex(
    tables: PaperTables,
    paper_key: str,
    work: OpenAlexWork,
    *,
    openalex: OpenAlexClient | None = None,
) -> int:
    """Populate Tier-1 ``authors_t1`` and ``paper_authors`` from an OpenAlex work.

    Makes zero per-author API calls. When ``work.is_authors_truncated`` is true and
    ``openalex`` is provided, recovers the full author list with one free singleton
    ``GET /works/{id}?select=authorships`` call. Unlinked rows (``author_id is None``
    and no ORCID) are never merged by raw name into ``authors_t1``. Never modifies
    Tier-2 ``curated_authors`` or ``curated_author_links``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    paper_key : str
        Canonical or raw paper key.
    work : OpenAlexWork
        Parsed OpenAlex work payload.
    openalex : OpenAlexClient, optional
        Client used only when ``work.is_authors_truncated`` is true.

    Returns
    -------
    int
        Number of ``paper_authors`` rows written for this paper.
    """
    pkey = tables.resolve_key(paper_key) or canonical_paper_key(paper_key)
    authorships = work.authorships
    if work.is_authors_truncated and openalex is not None and work.id:
        recovered = openalex.fetch_work_authorships(work.id)
        if recovered:
            authorships = recovered

    existing_by_pos = {
        int(row["position"]): row for row in tables.paper_authors if row["paper"] == pkey
    }

    for pos, au in enumerate(authorships, start=1):
        author_key, oa_id, effective_orcid = _author_key_from_authorship(au)
        inst_dicts = _institution_dicts(au.institutions)
        inst_rors = _institution_rors(au.institutions)

        if author_key is not None:
            _upsert_author_t1(
                tables,
                author_key=author_key,
                openalex_id=oa_id,
                orcid=effective_orcid,
                display_name=au.display_name,
                institutions=inst_dicts or None,
            )

        existing = existing_by_pos.get(pos)
        prev_source = str(existing.get("source") or "") if existing else ""
        source = "openalex+pubmed" if prev_source in {"pubmed", "openalex+pubmed"} else "openalex"
        raw_affs = list(au.raw_affiliation_strings) or (
            list(existing.get("raw_affiliations") or ()) if existing else []
        )
        raw_orcid = normalize_orcid(au.raw_orcid) or (
            existing.get("raw_orcid") if existing else None
        )
        orcid = (
            normalize_orcid(au.orcid) or raw_orcid or (existing.get("orcid") if existing else None)
        )

        tables.put_paper_author(
            {
                "paper": pkey,
                "position": pos,
                "author_key": author_key,
                "display_name": au.display_name
                or (existing.get("display_name") if existing else None),
                "orcid": orcid,
                "raw_orcid": raw_orcid,
                "author_position": au.author_position,
                "is_corresponding": bool(au.is_corresponding),
                "equal_contrib": existing.get("equal_contrib") if existing else None,
                "institutions": inst_dicts,
                "institution_rors": inst_rors,
                "raw_affiliations": raw_affs,
                "source": source,
            }
        )

    return len(authorships)


def ingest_tier1_from_pubmed(
    tables: PaperTables,
    paper_key: str,
    article: PubMedArticle,
) -> int:
    """Populate or enrich Tier-1 ``authors_t1`` and ``paper_authors`` from PubMed XML.

    Extracts author ORCIDs, ``equal_contrib``, and affiliations without making any API
    calls. Inserts into ``authors_t1`` only when an ORCID is present (never merging
    unlinked names), enriches existing OpenAlex byline rows cleanly, and never touches
    Tier-2 curated tables.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    paper_key : str
        Canonical or raw paper key.
    article : PubMedArticle
        Parsed PubMed ``efetch`` XML article.

    Returns
    -------
    int
        Number of author entries processed.
    """
    pkey = tables.resolve_key(paper_key) or canonical_paper_key(paper_key)
    existing_by_pos = {
        int(row["position"]): row for row in tables.paper_authors if row["paper"] == pkey
    }
    existing_by_orcid: dict[str, int] = {}
    for pos, row in existing_by_pos.items():
        for col in ("raw_orcid", "orcid"):
            norm = normalize_orcid(row.get(col))
            if norm and norm not in existing_by_orcid:
                existing_by_orcid[norm] = pos

    total = len(article.authors)
    for idx, pm_au in enumerate(article.authors, start=1):
        norm_orc = normalize_orcid(pm_au.orcid)
        target_pos = existing_by_orcid.get(norm_orc, idx) if norm_orc else idx
        existing = existing_by_pos.get(target_pos)

        author_key: str | None = (
            str(existing["author_key"])
            if existing and existing.get("author_key")
            else (f"orcid:{norm_orc}" if norm_orc else None)
        )

        if author_key is not None and norm_orc is not None:
            existing_t1 = tables.authors_t1.get(author_key)
            _upsert_author_t1(
                tables,
                author_key=author_key,
                openalex_id=existing_t1.get("openalex_id") if existing_t1 else None,
                orcid=norm_orc,
                display_name=(existing_t1.get("display_name") if existing_t1 else None)
                or pm_au.name,
                institutions=None,
            )

        if existing is not None:
            prev_source = str(existing.get("source") or "")
            source = (
                "openalex+pubmed" if prev_source in {"openalex", "openalex+pubmed"} else "pubmed"
            )
            merged_affs = list(existing.get("raw_affiliations") or ()) or list(pm_au.affiliations)
            merged_equal = bool(existing.get("equal_contrib")) or bool(pm_au.equal_contrib)
            merged_raw_orcid = existing.get("raw_orcid") or norm_orc
            merged_orcid = existing.get("orcid") or norm_orc
            updated = {
                **existing,
                "author_key": author_key,
                "orcid": merged_orcid,
                "raw_orcid": merged_raw_orcid,
                "equal_contrib": merged_equal,
                "raw_affiliations": merged_affs,
                "source": source,
            }
            tables.put_paper_author(updated)
            existing_by_pos[target_pos] = updated
        else:
            if idx == 1:
                au_pos = "first"
            elif idx == total:
                au_pos = "last"
            else:
                au_pos = "middle"
            created = {
                "paper": pkey,
                "position": target_pos,
                "author_key": author_key,
                "display_name": pm_au.name,
                "orcid": norm_orc,
                "raw_orcid": norm_orc,
                "author_position": au_pos,
                "is_corresponding": None,
                "equal_contrib": bool(pm_au.equal_contrib),
                "institutions": [],
                "institution_rors": [],
                "raw_affiliations": list(pm_au.affiliations),
                "source": "pubmed",
            }
            tables.put_paper_author(created)
            existing_by_pos[target_pos] = created

    return total


@dataclass(frozen=True, slots=True)
class CareerEntry:
    """One dated institutional affiliation in a Tier-2 curated author's career timeline."""

    institution: str
    ror: str | None = None
    openalex_lineage_ids: tuple[str, ...] = ()
    raw_affiliation_keywords: tuple[str, ...] = ()
    start_year: int | None = None
    end_year: int | None = None
    role: str | None = None
    source: str = "manual"


@dataclass(frozen=True, slots=True)
class AuthorDossier:
    """Human-curated Tier-2 author profile with career timeline and explicit overrides."""

    author_id: str
    canonical_name: str
    name_variants: tuple[str, ...] = ()
    orcids: tuple[str, ...] = ()
    research_focus: str = ""
    career_timeline: tuple[CareerEntry, ...] = ()
    included_openalex_ids: tuple[str, ...] = ()
    excluded_openalex_ids: tuple[str, ...] = ()
    included_papers: tuple[str, ...] = ()
    excluded_papers: tuple[str, ...] = ()
    active: bool = True
    since_year: int | None = None
    position_filter: str = "any"
    include_types: tuple[str, ...] = DEFAULT_INCLUDE_TYPES
    curation_status: str = "draft"
    reviewed_at: str | None = None
    notes: str = ""


@dataclass(frozen=True, slots=True)
class GuardDecision:
    """Outcome of evaluating one OpenAlex work against a Tier-2 author dossier."""

    outcome: str
    reason: str
    work_id: str
    author_id: str
    matched_authorship: OpenAlexAuthorship | None = None


def _career_entry_to_dict(entry: CareerEntry) -> dict[str, Any]:
    return {
        "institution": entry.institution,
        "ror": _norm_ror(entry.ror),
        "openalex_lineage_ids": [
            short for item in entry.openalex_lineage_ids if (short := short_openalex_id(item))
        ],
        "raw_affiliation_keywords": list(entry.raw_affiliation_keywords),
        "start_year": entry.start_year,
        "end_year": entry.end_year,
        "role": entry.role,
        "source": entry.source,
    }


def _career_entry_from_mapping(raw: Mapping[str, Any]) -> CareerEntry:
    start_raw = raw.get("start_year")
    end_raw = raw.get("end_year")
    return CareerEntry(
        institution=str(raw.get("institution") or "").strip(),
        ror=_norm_ror(str(raw["ror"])) if raw.get("ror") else None,
        openalex_lineage_ids=tuple(
            short
            for item in (raw.get("openalex_lineage_ids") or ())
            if (short := short_openalex_id(str(item))) is not None
        ),
        raw_affiliation_keywords=tuple(
            str(k).strip() for k in (raw.get("raw_affiliation_keywords") or ()) if str(k).strip()
        ),
        start_year=int(start_raw) if start_raw is not None and str(start_raw).strip() else None,
        end_year=int(end_raw) if end_raw is not None and str(end_raw).strip() else None,
        role=str(raw["role"]).strip() if raw.get("role") else None,
        source=str(raw.get("source") or "manual").strip() or "manual",
    )


def _extract_id_tuple(raw_items: Iterable[Any]) -> tuple[str, ...]:
    out: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        val = item.get("id") if isinstance(item, Mapping) else item
        short = short_openalex_id(str(val)) if val is not None else None
        if short and short not in seen:
            seen.add(short)
            out.append(short)
    return tuple(out)


def dossier_to_dict(dossier: AuthorDossier) -> dict[str, Any]:
    """Convert an :class:`AuthorDossier` into a YAML/JSON-serializable dictionary."""
    return {
        "schema_version": DOSSIER_SCHEMA_VERSION,
        "author_id": dossier.author_id,
        "canonical_name": dossier.canonical_name,
        "name_variants": list(dossier.name_variants),
        "orcids": [o for raw in dossier.orcids if (o := normalize_orcid(raw))],
        "research_focus": dossier.research_focus,
        "career_timeline": [_career_entry_to_dict(entry) for entry in dossier.career_timeline],
        "included_openalex_ids": list(dossier.included_openalex_ids),
        "excluded_openalex_ids": list(dossier.excluded_openalex_ids),
        "included_papers": list(dossier.included_papers),
        "excluded_papers": list(dossier.excluded_papers),
        "active": bool(dossier.active),
        "since_year": dossier.since_year,
        "position_filter": dossier.position_filter,
        "include_types": list(dossier.include_types),
        "curation_status": dossier.curation_status,
        "reviewed_at": dossier.reviewed_at,
        "notes": dossier.notes,
    }


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def dossier_from_dict(raw: Mapping[str, Any]) -> AuthorDossier:
    """Parse an :class:`AuthorDossier` from a flat or prototype-nested mapping."""
    tracking = _as_mapping(raw.get("tracking"))
    curation = _as_mapping(raw.get("curation"))

    active_val = raw["active"] if "active" in raw else tracking.get("active", True)
    since_raw = raw["since_year"] if "since_year" in raw else tracking.get("since_year")
    pos_filter = str(raw.get("position_filter") or tracking.get("position_filter") or "any").strip()
    raw_types = raw.get("include_types") or tracking.get("include_types") or DEFAULT_INCLUDE_TYPES
    include_types = tuple(str(t).strip() for t in raw_types if str(t).strip())

    curation_status = str(raw.get("curation_status") or curation.get("status") or "draft").strip()
    reviewed_raw = raw.get("reviewed_at") if "reviewed_at" in raw else curation.get("reviewed_at")
    reviewed_at = str(reviewed_raw).strip() if reviewed_raw else None
    notes_raw = raw.get("notes") if "notes" in raw else curation.get("notes")
    notes = str(notes_raw or "")

    timeline = tuple(
        _career_entry_from_mapping(entry)
        for entry in (raw.get("career_timeline") or ())
        if isinstance(entry, Mapping)
    )

    orcids = tuple(
        dict.fromkeys(
            norm
            for item in (raw.get("orcids") or ())
            if (norm := normalize_orcid(str(item))) is not None
        )
    )

    return AuthorDossier(
        author_id=str(raw.get("author_id") or "").strip(),
        canonical_name=str(raw.get("canonical_name") or "").strip(),
        name_variants=tuple(
            str(v).strip() for v in (raw.get("name_variants") or ()) if str(v).strip()
        ),
        orcids=orcids,
        research_focus=str(raw.get("research_focus") or ""),
        career_timeline=timeline,
        included_openalex_ids=_extract_id_tuple(raw.get("included_openalex_ids") or ()),
        excluded_openalex_ids=_extract_id_tuple(raw.get("excluded_openalex_ids") or ()),
        included_papers=_extract_id_tuple(raw.get("included_papers") or ()),
        excluded_papers=_extract_id_tuple(raw.get("excluded_papers") or ()),
        active=bool(active_val),
        since_year=int(since_raw) if since_raw is not None and str(since_raw).strip() else None,
        position_filter=pos_filter,
        include_types=include_types or DEFAULT_INCLUDE_TYPES,
        curation_status=curation_status,
        reviewed_at=reviewed_at,
        notes=notes,
    )


def dump_dossier(dossier: AuthorDossier, path: Path) -> Path:
    """Serialize ``dossier`` atomically as YAML (or JSON when ``path`` ends in ``.json``)."""
    payload = dossier_to_dict(dossier)
    if path.suffix.lower() == ".json":
        text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    else:
        text = yaml.safe_dump(payload, sort_keys=False, allow_unicode=True)
    write_atomic(path, text)
    return path


def load_dossier(path: Path) -> AuthorDossier:
    """Load an :class:`AuthorDossier` from a YAML or JSON file."""
    text = path.read_text(encoding="utf-8")
    parsed = json.loads(text) if path.suffix.lower() == ".json" else yaml.safe_load(text)
    if not isinstance(parsed, Mapping):
        raise ValueError(f"{path}: dossier file must contain a mapping")
    return dossier_from_dict(parsed)


def _entry_active_for_year(
    entry: CareerEntry,
    pub_year: int | None,
    *,
    grace_years: int = CAREER_GRACE_YEARS,
) -> bool:
    if pub_year is None:
        return True
    if entry.start_year is not None and pub_year < entry.start_year:
        return False
    return not (entry.end_year is not None and pub_year > entry.end_year + grace_years)


def _match_raw_affiliations(
    raw_affs: Sequence[str],
    timeline: Sequence[CareerEntry],
    pub_year: int | None,
    *,
    grace_years: int = CAREER_GRACE_YEARS,
) -> str | None:
    lowered = [s.lower() for s in raw_affs if s and s.strip()]
    if not lowered:
        return None
    for entry in timeline:
        if not _entry_active_for_year(entry, pub_year, grace_years=grace_years):
            continue
        kws = tuple(k.lower() for k in entry.raw_affiliation_keywords if k.strip())
        for raw in lowered:
            if any(kw in raw for kw in kws):
                return entry.institution
            inst_low = entry.institution.strip().lower()
            if len(inst_low) >= 4 and inst_low in raw:
                return entry.institution
    return None


def _match_authorship_affiliation(
    authorship: OpenAlexAuthorship,
    timeline: Sequence[CareerEntry],
    pub_year: int | None,
    *,
    grace_years: int = CAREER_GRACE_YEARS,
) -> tuple[bool, str]:
    if not authorship.institutions and not authorship.raw_affiliation_strings:
        return False, "affil_empty"

    raw_lower = [s.lower() for s in authorship.raw_affiliation_strings if s and s.strip()]
    for entry in timeline:
        if not _entry_active_for_year(entry, pub_year, grace_years=grace_years):
            continue
        entry_lineages = {
            short for item in entry.openalex_lineage_ids if (short := short_openalex_id(item))
        }
        entry_ror = _norm_ror(entry.ror)
        for inst in authorship.institutions:
            inst_id = short_openalex_id(inst.id)
            inst_ror = _norm_ror(inst.ror)
            inst_lin = {short for item in inst.lineage if (short := short_openalex_id(item))}
            if (
                (inst_id and inst_id in entry_lineages)
                or bool(inst_lin & entry_lineages)
                or (entry_ror is not None and inst_ror == entry_ror)
            ):
                return True, f"lineage:{entry.institution}"

        entry_kws = tuple(k.lower() for k in entry.raw_affiliation_keywords if k.strip())
        for raw in raw_lower:
            if any(kw in raw for kw in entry_kws):
                return True, f"raw_kw:{entry.institution}"
            inst_low = entry.institution.strip().lower()
            if not entry_kws and len(inst_low) >= 4 and inst_low in raw:
                return True, f"raw_inst:{entry.institution}"

    return False, "affil_mismatch"


def _name_tokens(name: str) -> list[str]:
    cleaned = "".join(ch if ch.isalnum() else " " for ch in name.lower())
    return [tok for tok in cleaned.split() if tok]


def _pubmed_author_affiliations(
    article: PubMedArticle,
    dossier: AuthorDossier,
    dossier_orcids: set[str],
) -> tuple[str, ...]:
    for au in article.authors:
        if au.orcid and normalize_orcid(au.orcid) in dossier_orcids and au.affiliations:
            return au.affiliations

    candidate_names = (dossier.canonical_name, *dossier.name_variants)
    surnames = {toks[-1] for name in candidate_names if (toks := _name_tokens(name))}
    first_initials = {
        toks[0][0] for name in candidate_names if len(toks := _name_tokens(name)) >= 2
    }
    for au in article.authors:
        toks = _name_tokens(au.name)
        if not toks:
            continue
        # PubMed parses "<LastName> <ForeName>" so surname is typically toks[0] or toks[-1].
        if toks[0] in surnames or toks[-1] in surnames:
            other = [t for t in toks if t not in surnames]
            if (
                not other or not first_initials or any(t[0] in first_initials for t in other)
            ) and au.affiliations:
                return au.affiliations
    return ()


def _locate_authorship(
    work: OpenAlexWork,
    inc_ids: set[str],
    exc_ids: set[str],
    dossier_orcids: set[str],
) -> tuple[int, OpenAlexAuthorship] | None:
    for idx, au in enumerate(work.authorships):
        oa_id = short_openalex_id(au.author_id)
        if oa_id and oa_id in inc_ids:
            return idx, au
    for idx, au in enumerate(work.authorships):
        oa_id = short_openalex_id(au.author_id)
        if oa_id and oa_id in exc_ids:
            continue
        if normalize_orcid(au.raw_orcid) in dossier_orcids:
            return idx, au
    # Fallback only to locate the authorship row; author.orcid is NEVER trusted to pass!
    for idx, au in enumerate(work.authorships):
        oa_id = short_openalex_id(au.author_id)
        if oa_id and oa_id in exc_ids:
            continue
        if normalize_orcid(au.orcid) in dossier_orcids:
            return idx, au
    return None


def _is_first_or_last(idx: int, total: int, au: OpenAlexAuthorship) -> bool:
    if au.author_position in {"first", "last"}:
        return True
    if au.author_position == "middle":
        return False
    return idx == 0 or idx == total - 1


def evaluate_work_for_author(
    work: OpenAlexWork,
    dossier: AuthorDossier,
    *,
    pubmed: PubMed | None = None,
    crossref_corroborator: Callable[[str], tuple[str, ...]] | None = None,
) -> GuardDecision:
    """Evaluate one OpenAlex work against a Tier-2 dossier using the ``raw_orcid`` homonym guard.

    Never trusts ``authorship.orcid`` (OpenAlex's merged profile ORCID) to pass a work:
    only paper-level ``authorship.raw_orcid`` or a matching career affiliation (within the
    5-year post-``end_year`` grace window) passes. Works with empty OpenAlex affiliations
    are corroborated via ``pubmed`` or ``crossref_corroborator`` before routing to
    ``needs_review(reason="affil_empty")``.

    Parameters
    ----------
    work : OpenAlexWork
        Candidate OpenAlex work (with full authorships if truncated).
    dossier : AuthorDossier
        Curated Tier-2 author profile.
    pubmed : PubMed, optional
        PubMed client used to corroborate empty OpenAlex affiliations when ``work.pmid`` exists.
    crossref_corroborator : callable, optional
        Callback mapping a DOI to raw affiliation strings when OpenAlex affiliations are empty.

    Returns
    -------
    GuardDecision
        Decision with ``outcome`` in ``{"pass", "exclude", "needs_review"}`` and machine-readable
        ``reason``.
    """
    wid = short_openalex_id(work.id) or work.id
    exc_papers = {short_openalex_id(p) or p for p in dossier.excluded_papers}
    inc_papers = {short_openalex_id(p) or p for p in dossier.included_papers}
    inc_ids = {short_openalex_id(a) or a for a in dossier.included_openalex_ids}
    exc_ids = {short_openalex_id(a) or a for a in dossier.excluded_openalex_ids}
    dossier_orcids = {o for raw in dossier.orcids if (o := normalize_orcid(raw))}

    located = _locate_authorship(work, inc_ids, exc_ids, dossier_orcids)
    matched_au = located[1] if located is not None else None

    if wid in exc_papers:
        return GuardDecision("exclude", "excluded_paper", wid, dossier.author_id, matched_au)
    if wid in inc_papers:
        return GuardDecision("pass", "included_paper", wid, dossier.author_id, matched_au)

    if dossier.include_types and (work.work_type or "") not in set(dossier.include_types):
        return GuardDecision(
            "exclude",
            f"work_type:{work.work_type or 'unknown'}",
            wid,
            dossier.author_id,
            matched_au,
        )

    pub_year = work.published.year if work.published is not None else None
    if dossier.since_year is not None and pub_year is not None and pub_year < dossier.since_year:
        return GuardDecision("exclude", "before_since_year", wid, dossier.author_id, matched_au)

    if located is None:
        return GuardDecision("needs_review", "author_row_missing", wid, dossier.author_id, None)

    au_idx, au = located
    if dossier.position_filter == "first_or_last" and not _is_first_or_last(
        au_idx, len(work.authorships), au
    ):
        return GuardDecision("exclude", "position_filtered", wid, dossier.author_id, au)

    # CRITICAL: check paper-level raw_orcid ONLY — NEVER authorship.orcid (profile ORCID).
    raw_orc = normalize_orcid(au.raw_orcid)
    if raw_orc and raw_orc in dossier_orcids:
        return GuardDecision("pass", "raw_orcid_match", wid, dossier.author_id, au)

    aff_ok, aff_reason = _match_authorship_affiliation(
        au, dossier.career_timeline, pub_year, grace_years=CAREER_GRACE_YEARS
    )
    if aff_ok:
        return GuardDecision("pass", aff_reason, wid, dossier.author_id, au)

    if aff_reason == "affil_empty":
        corroborated: tuple[str, ...] = ()
        source_tag = ""
        if pubmed is not None and work.pmid:
            articles = pubmed.efetch([work.pmid])
            article = articles.get(work.pmid)
            if article is not None:
                corroborated = _pubmed_author_affiliations(article, dossier, dossier_orcids)
                if corroborated:
                    source_tag = "pubmed_corroborated"
        if not corroborated and crossref_corroborator is not None and work.doi:
            corroborated = tuple(crossref_corroborator(work.doi))
            if corroborated:
                source_tag = "crossref_corroborated"

        if corroborated:
            matched_inst = _match_raw_affiliations(
                corroborated,
                dossier.career_timeline,
                pub_year,
                grace_years=CAREER_GRACE_YEARS,
            )
            if matched_inst is not None:
                return GuardDecision(
                    "pass", f"{source_tag}:{matched_inst}", wid, dossier.author_id, au
                )
            return GuardDecision("needs_review", "affil_mismatch", wid, dossier.author_id, au)
        return GuardDecision("needs_review", "affil_empty", wid, dossier.author_id, au)

    return GuardDecision("needs_review", "affil_mismatch", wid, dossier.author_id, au)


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


def _http_get_json(
    transport: Transport,
    limiter: RateLimiter,
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    allow_404: bool = False,
    timeout: float = 30.0,
    tries: int = 5,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any] | None:
    req_headers = {"User-Agent": USER_AGENT, "Accept": "application/json", **(dict(headers or {}))}

    def attempt() -> dict[str, Any] | None:
        with (
            limiter.turn(),
            transport.open("GET", url, headers=req_headers, timeout=timeout) as resp,
        ):
            data = resp.read()
            if resp.status == 200:
                parsed = json.loads(data.decode("utf-8", errors="replace"))
                return parsed if isinstance(parsed, dict) else {}
            if resp.status == 404 and allow_404:
                return None
            if resp.status in RETRY_STATUSES:
                if resp.status in {429, 503}:
                    limiter.halve()
                wait = parse_retry_after(resp.getheader("Retry-After"))
                raise TryAgain(f"HTTP {resp.status}", wait=wait)
            raise GaveUp(f"HTTP {resp.status} from {urllib.parse.urlsplit(url).netloc}")

    return retry(attempt, tries=tries, sleep=sleep)


def _oa_get_json(
    transport: Transport,
    limiter: RateLimiter,
    path: str,
    *,
    params: Mapping[str, str] | None = None,
    account: Account | None = None,
    allow_404: bool = False,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any] | None:
    query = dict(params or {})
    headers: dict[str, str] = {}
    if account is not None:
        headers["Authorization"] = f"Bearer {account.key}"
        query["mailto"] = account.email
    qs = urllib.parse.urlencode(query)
    url = f"{OPENALEX_API}{path}?{qs}" if qs else f"{OPENALEX_API}{path}"
    return _http_get_json(
        transport,
        limiter,
        url,
        headers=headers,
        allow_404=allow_404,
        sleep=sleep,
    )


def _parse_iso_date(value: Any) -> dt.date | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def _parse_oa_work(raw: Mapping[str, Any]) -> OpenAlexWork:
    work_id = short_openalex_id(raw.get("id")) or ""
    raw_ids = _as_mapping(raw.get("ids"))
    raw_doi = raw.get("doi") or raw_ids.get("doi")
    doi = norm_doi(str(raw_doi)) if isinstance(raw_doi, str) and raw_doi.strip() else None

    pmid: str | None = None
    raw_pmid = raw_ids.get("pmid")
    if isinstance(raw_pmid, str) and raw_pmid.strip():
        tail = raw_pmid.strip().rstrip("/").rsplit("/", 1)[-1]
        if tail.isdigit():
            pmid = tail

    pmcid: str | None = None
    raw_pmcid = raw_ids.get("pmcid")
    if isinstance(raw_pmcid, str) and raw_pmcid.strip():
        tail = raw_pmcid.strip().rstrip("/").rsplit("/", 1)[-1].upper()
        if tail.startswith("PMC"):
            pmcid = tail

    has_content = _as_mapping(raw.get("has_content"))
    host_urls: list[str] = []
    seen_urls: set[str] = set()
    locs: list[Any] = []
    if isinstance(raw.get("primary_location"), Mapping):
        locs.append(raw["primary_location"])
    if isinstance(raw.get("locations"), list):
        locs.extend(raw["locations"])
    for loc in locs:
        if not isinstance(loc, Mapping):
            continue
        pdf_url = loc.get("pdf_url")
        if isinstance(pdf_url, str) and pdf_url.strip():
            cleaned = pdf_url.strip()
            if (
                urllib.parse.urlsplit(cleaned).netloc.lower() != "content.openalex.org"
                and cleaned not in seen_urls
            ):
                seen_urls.add(cleaned)
                host_urls.append(cleaned)

    authorships: list[OpenAlexAuthorship] = []
    for raw_au in raw.get("authorships") or ():
        if not isinstance(raw_au, Mapping):
            continue
        author = _as_mapping(raw_au.get("author"))
        insts = tuple(
            OpenAlexInstitution(
                id=short_openalex_id(inst.get("id")),
                display_name=str(inst["display_name"]).strip()
                if inst.get("display_name")
                else None,
                ror=_norm_ror(str(inst["ror"])) if inst.get("ror") else None,
                lineage=tuple(
                    s
                    for item in (inst.get("lineage") or ())
                    if (s := short_openalex_id(str(item))) is not None
                ),
            )
            for inst in (raw_au.get("institutions") or ())
            if isinstance(inst, Mapping)
        )
        raw_affs = tuple(
            str(s).strip() for s in (raw_au.get("raw_affiliation_strings") or ()) if str(s).strip()
        )
        authorships.append(
            OpenAlexAuthorship(
                author_id=short_openalex_id(author.get("id")),
                display_name=(
                    str(author["display_name"]).strip() if author.get("display_name") else None
                ),
                orcid=normalize_orcid(author.get("orcid")),
                raw_orcid=normalize_orcid(raw_au.get("raw_orcid")),
                author_position=(
                    str(raw_au["author_position"]).strip()
                    if raw_au.get("author_position")
                    else None
                ),
                is_corresponding=bool(raw_au.get("is_corresponding")),
                institutions=insts,
                raw_affiliation_strings=raw_affs,
            )
        )

    abstract_idx = raw.get("abstract_inverted_index")
    abstract = reconstruct_abstract(abstract_idx) if isinstance(abstract_idx, Mapping) else None

    return OpenAlexWork(
        id=work_id,
        doi=doi,
        pmid=pmid,
        pmcid=pmcid,
        work_type=str(raw["type"]).strip() if raw.get("type") else None,
        title=str(raw["title"]).strip() if raw.get("title") else None,
        published=_parse_iso_date(raw.get("publication_date")),
        is_retracted=bool(raw.get("is_retracted")),
        has_pdf=bool(has_content.get("pdf")),
        host_pdf_urls=tuple(host_urls),
        abstract=abstract,
        is_authors_truncated=bool(raw.get("is_authors_truncated")),
        authorships=tuple(authorships),
    )


def _fetch_works_for_author_ids(
    author_ids: Sequence[str],
    transport: Transport,
    limiter: RateLimiter,
    *,
    from_publication_date: dt.date | None = None,
    account: Account | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[OpenAlexWork]:
    unique_ids = sorted({short for raw in author_ids if (short := short_openalex_id(raw))})
    if not unique_ids:
        return []

    by_id: dict[str, OpenAlexWork] = {}
    for start in range(0, len(unique_ids), POLL_AUTHOR_BATCH_SIZE):
        chunk = unique_ids[start : start + POLL_AUTHOR_BATCH_SIZE]
        filter_parts = [f"authorships.author.id:{'|'.join(chunk)}"]
        if from_publication_date is not None:
            filter_parts.append(f"from_publication_date:{from_publication_date.isoformat()}")
        filter_expr = ",".join(filter_parts)

        cursor: str | None = None
        while True:
            params = {
                "filter": filter_expr,
                "select": _WORK_SELECT,
                "per-page": str(POLL_PER_PAGE),
            }
            if cursor is not None:
                params["cursor"] = cursor
            payload = _oa_get_json(
                transport,
                limiter,
                "/works",
                params=params,
                account=account,
                sleep=sleep,
            )
            results = (payload or {}).get("results") or ()
            for raw_work in results:
                if isinstance(raw_work, Mapping):
                    work = _parse_oa_work(raw_work)
                    if work.id:
                        by_id[work.id] = work
            meta = (payload or {}).get("meta")
            next_cursor = meta.get("next_cursor") if isinstance(meta, Mapping) else None
            if not next_cursor or len(results) < POLL_PER_PAGE:
                break
            cursor = str(next_cursor)

    return list(by_id.values())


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
    transport: Transport,
    limiter: RateLimiter,
    *,
    from_publication_date: dt.date,
    openalex: OpenAlexClient | None = None,
    pubmed: PubMed | None = None,
    crossref_corroborator: Callable[[str], tuple[str, ...]] | None = None,
    today: dt.date | None = None,
    now: str | None = None,
) -> PollResult:
    """Run batched daily OpenAlex polling for active Tier-2 curated authors.

    Queries ``authorships.author.id:{A1|A2|...},from_publication_date:{YYYY-MM-DD}``,
    recovers ``is_authors_truncated == true`` via one free singleton call per truncated
    work, evaluates each candidate with :func:`evaluate_work_for_author`, inserts passing
    works into ``papers`` / ``paper_sources`` (``tier2_author``, ``priority=True``) /
    Tier-1 author tables, and logs ``needs_review`` items to ``curation_notes`` with
    ``kind="needs_review"``. Never modifies ``curated_authors`` or ``curated_author_links``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    dossiers : sequence of AuthorDossier
        Tier-2 author dossiers to poll (inactive dossiers are skipped).
    transport : Transport
        HTTP transport for OpenAlex requests.
    limiter : RateLimiter
        Rate limiter pacing OpenAlex calls.
    from_publication_date : datetime.date
        Lower bound for ``from_publication_date`` (typically 60-90 days prior to today).
    openalex : OpenAlexClient, optional
        Existing client reused for singleton truncation recovery and credentials.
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

    oa_client = openalex if openalex is not None else OpenAlexClient(transport, limiter)
    account = oa_client.accounts[0] if oa_client.accounts else None
    day = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()

    raw_works = _fetch_works_for_author_ids(
        all_author_ids,
        transport,
        limiter,
        from_publication_date=from_publication_date,
        account=account,
    )

    truncated_recovered = 0
    resolved_works: list[OpenAlexWork] = []
    for work in raw_works:
        if work.is_authors_truncated and work.id:
            full = oa_client.fetch_work_authorships(work.id)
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


def _extract_meta_merged_ids(meta: Any) -> dict[str, str]:
    if not isinstance(meta, Mapping):
        return {}
    raw = meta.get("merged_ids")
    out: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for old_id, new_id in raw.items():
            o = short_openalex_id(str(old_id))
            n = short_openalex_id(str(new_id))
            if o and n and o != n:
                out[o] = n
    elif isinstance(raw, list):
        for item in raw:
            if not isinstance(item, Mapping):
                continue
            o = short_openalex_id(str(item.get("old_id") or ""))
            n = short_openalex_id(str(item.get("new_id") or ""))
            if o and n and o != n:
                out[o] = n
    return out


def weekly_author_sweep(
    dossiers: Sequence[AuthorDossier],
    transport: Transport,
    limiter: RateLimiter,
    *,
    from_publication_date: dt.date | None = None,
    openalex: OpenAlexClient | None = None,
) -> SweepReport:
    """Run weekly OpenAlex maintenance checks across active Tier-2 dossiers.

    Performs three sweeps per active dossier:
    1. ``GET /authors/{aid}`` for each ``included_openalex_ids`` entry to detect
       ``meta.merged_ids`` / redirected canonical ID rewrites and ``404`` deletions.
    2. ``GET /authors?filter=orcid:{orcid}`` for each ORCID to discover untracked
       splinter profiles not listed in ``included_openalex_ids | excluded_openalex_ids``.
    3. Reverse homonym-reclamation on ``excluded_openalex_ids``, flagging in-scope works
       whose excluded authorship matches ``career_timeline`` and carries either
       ``raw_orcid is None`` or ``raw_orcid in dossier.orcids``.

    Parameters
    ----------
    dossiers : sequence of AuthorDossier
        Tier-2 author dossiers to sweep (inactive dossiers are skipped).
    transport : Transport
        HTTP transport for OpenAlex requests.
    limiter : RateLimiter
        Rate limiter pacing OpenAlex calls.
    from_publication_date : datetime.date, optional
        Optional lower bound applied to the reverse reclamation works query.
    openalex : OpenAlexClient, optional
        Optional client supplying accounts and singleton truncation recovery.

    Returns
    -------
    SweepReport
        Merged-ID, deleted-ID, untracked-splinter, and reclamation findings.
    """
    oa_client = openalex if openalex is not None else OpenAlexClient(transport, limiter)
    account = oa_client.accounts[0] if oa_client.accounts else None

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
            payload = _oa_get_json(
                transport,
                limiter,
                f"/authors/{urllib.parse.quote(aid, safe='')}",
                account=account,
                allow_404=True,
            )
            if payload is None:
                deleted_alerts.append(DeletedAuthorAlert(dossier.author_id, aid))
                continue
            resolved = short_openalex_id(payload.get("id"))
            meta_merged = _extract_meta_merged_ids(payload.get("meta"))
            if aid in meta_merged:
                merged_alerts.append(MergedAuthorAlert(dossier.author_id, aid, meta_merged[aid]))
            elif resolved and resolved != aid:
                merged_alerts.append(MergedAuthorAlert(dossier.author_id, aid, resolved))

        # 2. Untracked ORCID splinter check
        seen_splinters: set[str] = set()
        for orcid in sorted(dossier_orcids):
            payload = _oa_get_json(
                transport,
                limiter,
                "/authors",
                params={"filter": f"orcid:{orcid}", "per-page": "25"},
                account=account,
            )
            for cand in (payload or {}).get("results") or ():
                if not isinstance(cand, Mapping):
                    continue
                cand_id = short_openalex_id(cand.get("id"))
                if not cand_id or cand_id in known_ids or cand_id in seen_splinters:
                    continue
                seen_splinters.add(cand_id)
                works_count_raw = cand.get("works_count")
                splinter_alerts.append(
                    SplinterAlert(
                        author_id=dossier.author_id,
                        orcid=orcid,
                        openalex_id=cand_id,
                        display_name=(
                            str(cand["display_name"]).strip() if cand.get("display_name") else None
                        ),
                        works_count=int(works_count_raw) if works_count_raw is not None else None,
                    )
                )

        # 3. Reverse homonym-reclamation on excluded OpenAlex IDs
        if exc_ids:
            exc_works = _fetch_works_for_author_ids(
                sorted(exc_ids),
                transport,
                limiter,
                from_publication_date=from_publication_date,
                account=account,
            )
            for work in exc_works:
                if include_types and (work.work_type or "") not in include_types:
                    continue
                if work.id in exc_papers or work.id in inc_papers:
                    continue
                if work.is_authors_truncated and work.id:
                    full = oa_client.fetch_work_authorships(work.id)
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
                    aff_ok, aff_reason = _match_authorship_affiliation(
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


_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slugify(name: str) -> str:
    slug = _SLUG_RE.sub("-", name.strip().lower()).strip("-")
    return slug or "author"


def _fetch_orcid_employments(
    orcid: str,
    transport: Transport,
    limiter: RateLimiter,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> list[CareerEntry]:
    url = f"{ORCID_API}/{orcid}/employments"
    payload = _http_get_json(
        transport,
        limiter,
        url,
        headers={"Accept": "application/json"},
        allow_404=True,
        sleep=sleep,
    )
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
                ror = _norm_ror(str(disambig.get("disambiguated-organization-identifier") or ""))

            start_date = _as_mapping(es.get("start-date"))
            end_date = _as_mapping(es.get("end-date"))
            s_yr_map = _as_mapping(start_date.get("year"))
            e_yr_map = _as_mapping(end_date.get("year"))
            s_yr_raw = s_yr_map.get("value")
            e_yr_raw = e_yr_map.get("value")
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


def _profile_institutions(raw_profile: Mapping[str, Any]) -> list[OpenAlexInstitution]:
    insts: list[OpenAlexInstitution] = []
    for raw in raw_profile.get("last_known_institutions") or ():
        if not isinstance(raw, Mapping):
            continue
        insts.append(
            OpenAlexInstitution(
                id=short_openalex_id(raw.get("id")),
                display_name=str(raw["display_name"]).strip() if raw.get("display_name") else None,
                ror=_norm_ror(str(raw["ror"])) if raw.get("ror") else None,
                lineage=tuple(
                    s
                    for item in (raw.get("lineage") or ())
                    if (s := short_openalex_id(str(item))) is not None
                ),
            )
        )
    for aff in raw_profile.get("affiliations") or ():
        if not isinstance(aff, Mapping):
            continue
        raw_inst = aff.get("institution")
        if not isinstance(raw_inst, Mapping):
            continue
        insts.append(
            OpenAlexInstitution(
                id=short_openalex_id(raw_inst.get("id")),
                display_name=(
                    str(raw_inst["display_name"]).strip() if raw_inst.get("display_name") else None
                ),
                ror=_norm_ror(str(raw_inst["ror"])) if raw_inst.get("ror") else None,
                lineage=tuple(
                    s
                    for item in (raw_inst.get("lineage") or ())
                    if (s := short_openalex_id(str(item))) is not None
                ),
            )
        )
    return insts


def _merge_career_entries(
    orcid_entries: list[CareerEntry],
    seed_insts: list[OpenAlexInstitution],
) -> tuple[CareerEntry, ...]:
    merged: list[CareerEntry] = []
    matched_inst_ids: set[str] = set()

    for entry in orcid_entries:
        lineages = list(entry.openalex_lineage_ids)
        ror = entry.ror
        source = entry.source
        entry_low = entry.institution.lower()
        for inst in seed_insts:
            inst_ror = _norm_ror(inst.ror)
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
                ror=_norm_ror(inst.ror),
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
    transport: Transport,
    limiter: RateLimiter,
    research_focus: str = "",
    since_year: int | None = None,
    position_filter: str = "any",
    accounts: Sequence[Account] = (),
    sleep: Callable[[float], None] = time.sleep,
) -> AuthorDossier:
    """Draft a verifiable candidate :class:`AuthorDossier` from ORCID v3 and OpenAlex.

    Queries ORCID Public API v3 (``/employments``) when ``orcid`` is given, queries OpenAlex
    ``filter=orcid:{orcid}`` and ``search={canonical_name}``, and classifies candidate OpenAlex
    author IDs into ``included_openalex_ids`` (matching ORCID or career lineage/ROR) vs
    ``excluded_openalex_ids`` (homonyms). Never writes to store tables.

    Parameters
    ----------
    canonical_name : str
        Researcher's canonical display name.
    orcid : str, optional
        Researcher's ORCID (raw or URL form).
    transport : Transport
        HTTP transport for ORCID and OpenAlex requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    research_focus : str
        Optional short description of research topics.
    since_year : int, optional
        Optional earliest publication year to track.
    position_filter : str
        One of ``"any"`` or ``"first_or_last"``.
    accounts : sequence of Account
        Optional OpenAlex credentials.
    sleep : callable
        Backoff sleep function.

    Returns
    -------
    AuthorDossier
        Draft dossier with ``curation_status="draft"``.

    Raises
    ------
    ValueError
        If ``canonical_name`` is blank, ``position_filter`` is invalid, or ``orcid`` is malformed.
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

    account = accounts[0] if accounts else None

    orcid_entries: list[CareerEntry] = []
    orcid_profiles: list[Mapping[str, Any]] = []
    if norm_orc is not None:
        orcid_entries = _fetch_orcid_employments(norm_orc, transport, limiter, sleep=sleep)
        orcid_resp = _oa_get_json(
            transport,
            limiter,
            "/authors",
            params={"filter": f"orcid:{norm_orc}", "per-page": "25"},
            account=account,
            sleep=sleep,
        )
        orcid_profiles = [
            p for p in ((orcid_resp or {}).get("results") or ()) if isinstance(p, Mapping)
        ]

    search_resp = _oa_get_json(
        transport,
        limiter,
        "/authors",
        params={"search": cleaned_name, "per-page": "15"},
        account=account,
        sleep=sleep,
    )
    search_profiles = [
        p for p in ((search_resp or {}).get("results") or ()) if isinstance(p, Mapping)
    ]

    included_ids: list[str] = []
    excluded_ids: list[str] = []
    seen_ids: set[str] = set()
    name_variants: list[str] = []
    seen_variants: set[str] = {cleaned_name.lower()}
    seed_insts: list[OpenAlexInstitution] = []

    def _collect_variants(profile: Mapping[str, Any]) -> None:
        for raw_name in (
            profile.get("display_name"),
            *(profile.get("display_name_alternatives") or ()),
        ):
            text = str(raw_name or "").strip()
            if text and text.lower() not in seen_variants:
                seen_variants.add(text.lower())
                name_variants.append(text)

    for prof in orcid_profiles:
        aid = short_openalex_id(prof.get("id"))
        if aid and aid not in seen_ids:
            seen_ids.add(aid)
            included_ids.append(aid)
            _collect_variants(prof)
            seed_insts.extend(_profile_institutions(prof))

    timeline = _merge_career_entries(orcid_entries, seed_insts)
    career_lineages = {
        short
        for entry in timeline
        for item in entry.openalex_lineage_ids
        if (short := short_openalex_id(item))
    }
    career_rors = {ror for entry in timeline if (ror := _norm_ror(entry.ror))}
    career_names = [entry.institution.lower() for entry in timeline if entry.institution]

    for prof in search_profiles:
        aid = short_openalex_id(prof.get("id"))
        if not aid or aid in seen_ids:
            continue
        seen_ids.add(aid)

        cand_orc = normalize_orcid(prof.get("orcid"))
        cand_insts = _profile_institutions(prof)
        cand_lineages = {
            lid for inst in cand_insts for lid in (inst.id, *inst.lineage) if lid is not None
        }
        cand_rors = {ror for inst in cand_insts if (ror := _norm_ror(inst.ror))}
        cand_inst_names = [
            (inst.display_name or "").lower() for inst in cand_insts if inst.display_name
        ]

        matches_orcid = norm_orc is not None and cand_orc == norm_orc
        matches_lineage = bool(cand_lineages & career_lineages)
        matches_ror = bool(cand_rors & career_rors)
        matches_name = any(
            cn and iname and (cn in iname or iname in cn)
            for cn in career_names
            for iname in cand_inst_names
        )

        if matches_orcid or matches_lineage or matches_ror or matches_name:
            included_ids.append(aid)
            _collect_variants(prof)
            if not timeline and cand_insts:
                timeline = _merge_career_entries(orcid_entries, cand_insts)
        else:
            excluded_ids.append(aid)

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


def _validate_dossier(
    dossier: AuthorDossier,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    if not dossier.author_id.strip():
        raise ValueError("dossier author_id cannot be empty")
    if not dossier.canonical_name.strip():
        raise ValueError("dossier canonical_name cannot be empty")
    if dossier.position_filter not in VALID_POSITION_FILTERS:
        raise ValueError(
            f"invalid position_filter {dossier.position_filter!r}; expected one of "
            f"{sorted(VALID_POSITION_FILTERS)}"
        )

    orcids: list[str] = []
    for raw in dossier.orcids:
        norm = normalize_orcid(raw)
        if norm is None:
            raise ValueError(f"invalid ORCID in dossier: {raw!r}")
        if norm not in orcids:
            orcids.append(norm)

    inc_ids = _extract_id_tuple(dossier.included_openalex_ids)
    exc_ids = _extract_id_tuple(dossier.excluded_openalex_ids)
    inc_papers = _extract_id_tuple(dossier.included_papers)
    exc_papers = _extract_id_tuple(dossier.excluded_papers)

    if not orcids and not inc_ids:
        raise ValueError("dossier requires at least one ORCID or included OpenAlex ID")
    if overlap := (set(inc_ids) & set(exc_ids)):
        raise ValueError(f"OpenAlex IDs cannot be both included and excluded: {sorted(overlap)}")
    if overlap_papers := (set(inc_papers) & set(exc_papers)):
        raise ValueError(f"papers cannot be both included and excluded: {sorted(overlap_papers)}")

    return tuple(orcids), inc_ids, exc_ids, inc_papers, exc_papers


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
    orcids, inc_ids, exc_ids, inc_papers, exc_papers = _validate_dossier(dossier)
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
            [_career_entry_to_dict(entry) for entry in dossier.career_timeline],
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
        Findings returned by :func:`weekly_author_sweep`.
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
            _career_entry_from_mapping(entry)
            for entry in raw_timeline
            if isinstance(entry, Mapping)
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
    tables: PaperTables,
    author_id: str,
    *,
    actor: str,
    note: str | None = None,
    now: str | None = None,
) -> int:
    """Non-destructively retire a Tier-2 curated author without deleting downloaded files.

    Marks ``curated_authors.active = False``, deactivates ``paper_sources`` rows owned by
    ``author_id``, refreshes each affected paper's ``priority`` flag, closes open ``lost``
    items in ``paper_items`` (marking them ``superseded``) when no other active priority
    source remains, and appends a ``curation_audit`` record.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    author_id : str
        Tier-2 ``curated_authors.author_id`` to retire.
    actor : str
        Curator retiring the author.
    note : str, optional
        Optional retirement note stored on closed items and the audit record.
    now : str, optional
        Optional ISO-8601 UTC timestamp override.

    Returns
    -------
    int
        Number of open ``lost`` rows closed in ``paper_items``.

    Raises
    ------
    KeyError
        If ``author_id`` is not found in ``curated_authors``.
    """
    if author_id not in tables.curated_authors:
        raise KeyError(f"curated author {author_id!r} does not exist")
    ts = now or utc_stamp()
    existing = dict(tables.curated_authors[author_id])
    tables.put_curated_author(
        {
            **existing,
            "active": False,
            "notes": note if note is not None else existing.get("notes"),
            "updated_at": ts,
        }
    )

    affected_papers: set[str] = set()
    for src in list(tables.sources):
        if (
            src["source_type"] == "tier2_author"
            and src["source_id"] == author_id
            and src.get("active") is not False
        ):
            tables.put_source({**src, "active": False, "note": note or src.get("note")})
            affected_papers.add(str(src["paper"]))

    closed_lost = 0
    reason_note = (
        f"author retired ({author_id}): {note}" if note else f"author retired ({author_id})"
    )
    for pkey in sorted(affected_papers):
        still_priority = is_priority(tables, pkey)
        if pkey in tables.papers:
            tables.papers[pkey]["priority"] = still_priority
        if not still_priority:
            for item in list(tables.items):
                if item["paper"] == pkey and item.get("state") == "lost":
                    tables.put_item({**item, "state": "superseded", "note": reason_note})
                    closed_lost += 1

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
    return closed_lost


#: Typer sub-application exposing ``propose-author`` and ``approve-author`` CLI commands.
authors_app = typer.Typer(
    help="Manage Tier-2 curated authors and onboarding dossiers.",
    no_args_is_help=True,
)


@authors_app.command("propose-author")
def propose_author_cmd(
    name: Annotated[str, typer.Argument(help="Canonical researcher name.")],
    output: Annotated[Path, typer.Option("--out", "-o", help="Output YAML or JSON dossier path.")],
    orcid: Annotated[
        str | None, typer.Option("--orcid", help="Researcher ORCID identifier.")
    ] = None,
    research_focus: Annotated[
        str, typer.Option("--focus", help="Short research focus summary.")
    ] = "",
    since_year: Annotated[
        int | None, typer.Option("--since-year", help="Earliest publication year to track.")
    ] = None,
    position_filter: Annotated[
        str,
        typer.Option("--position-filter", help="Authorship position filter: any or first_or_last."),
    ] = "any",
) -> None:
    """Draft a verifiable Tier-2 author dossier from ORCID v3 and OpenAlex."""
    try:
        with HttpTransport() as transport:
            dossier = propose_author(
                name,
                orcid=orcid,
                transport=transport,
                limiter=RateLimiter(5.0, inflight=2),
                research_focus=research_focus,
                since_year=since_year,
                position_filter=position_filter,
                accounts=load_accounts(),
            )
        dump_dossier(dossier, output)
    except (LabPaperError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(str(output))


@authors_app.command("approve-author")
def approve_author_cmd(
    dossier_path: Annotated[
        Path, typer.Argument(help="Path to a reviewed author dossier YAML or JSON file.")
    ],
    root: Annotated[
        Path | None, typer.Option("--root", help="Optional local paper store root to update.")
    ] = None,
    inbox_root: Annotated[
        Path | None,
        typer.Option("--inbox-root", help="Optional root directory for emitting an inbox batch."),
    ] = None,
    site: Annotated[
        str, typer.Option("--site", help="Producer site name for inbox batches.")
    ] = "lims",
    batch_id: Annotated[
        str | None, typer.Option("--batch-id", help="Optional explicit inbox batch ID.")
    ] = None,
    actor: Annotated[str, typer.Option("--actor", help="Curator identifier.")] = "curator",
) -> None:
    """Validate an approved author dossier, update Tier-2 tables, and emit an inbox batch."""
    try:
        dossier = load_dossier(dossier_path)
        batch_dir: Path | None = None
        if root is not None:
            today = dt.datetime.now(dt.UTC).date()
            with store_lock(root, "approve-author"):
                tables = PaperTables.load(root, today)
                batch_dir = approve_author(
                    dossier,
                    tables=tables,
                    inbox_root=inbox_root,
                    site=site,
                    batch_id=batch_id,
                    actor=actor,
                )
                tables.save(today)
        else:
            batch_dir = approve_author(
                dossier,
                tables=None,
                inbox_root=inbox_root,
                site=site,
                batch_id=batch_id,
                actor=actor,
            )
    except (LabPaperError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(str(batch_dir) if batch_dir is not None else dossier.author_id)
