"""Tier-1 zero-API author byline ingestion from OpenAlex and PubMed."""

from __future__ import annotations

from typing import Any

from labpaper.acquire.openalex import (
    OpenAlexAuthorship,
    OpenAlexClient,
    OpenAlexInstitution,
    OpenAlexWork,
    short_openalex_id,
)
from labpaper.acquire.pubmed import PubMedArticle
from labpaper.authors.guard import norm_ror
from labpaper.keys import normalize_orcid
from labpaper.keys import paper_key as canonical_paper_key
from labpaper.store.tables import PaperTables


def _institution_dicts(institutions: tuple[OpenAlexInstitution, ...]) -> list[dict[str, Any]]:
    return [
        {
            "id": short_openalex_id(inst.id),
            "name": inst.display_name,
            "ror": norm_ror(inst.ror),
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
        ror = norm_ror(inst.ror)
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
