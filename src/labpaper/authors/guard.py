"""Tier-2 curated author dossier schema, serialization, validation, and pure homonym guard."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from labpaper.acquire.openalex import OpenAlexAuthorship, OpenAlexWork, short_openalex_id
from labpaper.keys import normalize_orcid
from labpaper.store.layout import write_atomic

if TYPE_CHECKING:
    from labpaper.acquire.pubmed import PubMed, PubMedArticle

#: Default OpenAlex work types included in a Tier-2 author's bibliography.
DEFAULT_INCLUDE_TYPES: tuple[str, ...] = ("article", "review", "preprint")

#: Allowed values for ``AuthorDossier.position_filter``.
VALID_POSITION_FILTERS: frozenset[str] = frozenset({"any", "first_or_last"})

#: Post-``end_year`` grace window (in years) for delayed collaborative publications.
CAREER_GRACE_YEARS = 5

#: Schema version tag written into serialized author dossier files.
DOSSIER_SCHEMA_VERSION = "1.0"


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


def norm_ror(value: str | None) -> str | None:
    """Normalize a ROR URL or identifier to trimmed lowercase without a trailing slash."""
    if not value:
        return None
    cleaned = value.strip().rstrip("/").lower()
    return cleaned or None


def career_entry_to_dict(entry: CareerEntry) -> dict[str, Any]:
    """Serialize one :class:`CareerEntry` to a plain JSON/YAML mapping."""
    return {
        "institution": entry.institution,
        "ror": norm_ror(entry.ror),
        "openalex_lineage_ids": [
            short for item in entry.openalex_lineage_ids if (short := short_openalex_id(item))
        ],
        "raw_affiliation_keywords": list(entry.raw_affiliation_keywords),
        "start_year": entry.start_year,
        "end_year": entry.end_year,
        "role": entry.role,
        "source": entry.source,
    }


def career_entry_from_mapping(raw: Mapping[str, Any]) -> CareerEntry:
    """Parse one :class:`CareerEntry` from a raw mapping."""
    start_raw = raw.get("start_year")
    end_raw = raw.get("end_year")
    return CareerEntry(
        institution=str(raw.get("institution") or "").strip(),
        ror=norm_ror(str(raw["ror"])) if raw.get("ror") else None,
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


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def dossier_to_dict(dossier: AuthorDossier) -> dict[str, Any]:
    """Convert an :class:`AuthorDossier` into a YAML/JSON-serializable dictionary."""
    return {
        "schema_version": DOSSIER_SCHEMA_VERSION,
        "author_id": dossier.author_id,
        "canonical_name": dossier.canonical_name,
        "name_variants": list(dossier.name_variants),
        "orcids": [o for raw in dossier.orcids if (o := normalize_orcid(raw))],
        "research_focus": dossier.research_focus,
        "career_timeline": [career_entry_to_dict(entry) for entry in dossier.career_timeline],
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
        career_entry_from_mapping(entry)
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


def validate_dossier(
    dossier: AuthorDossier,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    """Validate an :class:`AuthorDossier` and return normalized identifier tuples.

    Returns
    -------
    tuple of five tuples of str
        ``(orcids, included_openalex_ids, excluded_openalex_ids, included_papers, excluded_papers)``.

    Raises
    ------
    ValueError
        If required fields are blank, ``position_filter`` or an ORCID is invalid, neither an
        ORCID nor an included OpenAlex ID is present, or included/excluded sets overlap.
    """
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


def match_authorship_affiliation(
    authorship: OpenAlexAuthorship,
    timeline: Sequence[CareerEntry],
    pub_year: int | None,
    *,
    grace_years: int = CAREER_GRACE_YEARS,
) -> tuple[bool, str]:
    """Match an OpenAlex authorship against a dated career timeline within ``grace_years``."""
    if not authorship.institutions and not authorship.raw_affiliation_strings:
        return False, "affil_empty"

    raw_lower = [s.lower() for s in authorship.raw_affiliation_strings if s and s.strip()]
    for entry in timeline:
        if not _entry_active_for_year(entry, pub_year, grace_years=grace_years):
            continue
        entry_lineages = {
            short for item in entry.openalex_lineage_ids if (short := short_openalex_id(item))
        }
        entry_ror = norm_ror(entry.ror)
        for inst in authorship.institutions:
            inst_id = short_openalex_id(inst.id)
            inst_ror = norm_ror(inst.ror)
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
    # Fallback only to locate the authorship row; author.orcid is NEVER trusted to pass.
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

    # Check paper-level raw_orcid ONLY — NEVER authorship.orcid (merged profile ORCID).
    raw_orc = normalize_orcid(au.raw_orcid)
    if raw_orc and raw_orc in dossier_orcids:
        return GuardDecision("pass", "raw_orcid_match", wid, dossier.author_id, au)

    aff_ok, aff_reason = match_authorship_affiliation(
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
