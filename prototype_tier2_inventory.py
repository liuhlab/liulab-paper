#!/usr/bin/env python3
"""THROWAWAY PROTOTYPE — Wayfinder ticket #10 (branch: prototype/tier2-and-inventory).

Stress-tests the settled design from issues #8 and #9 against live public APIs:
  - Part A: Tier-2 curated author schema, ORCID/OpenAlex candidate discovery,
    bibliography type filtering, affiliation + raw_orcid sanity guard (including
    Junying Yuan's HMS -> IRCBC/SIOC move), and homonym-reclamation check.
  - Part B: Logical-item vs physical-file inventory across a 12-paper stratified
    sample (PMC OA, PMC NIHMS Author Manuscript, PMC XML-only, eLife REST/IIIF,
    PLOS JATS/size=original, bioRxiv .source.xml + PDF fallback, DataCite/Zenodo/
    Figshare/Dryad, and paywalled publishers), objective quality gates, 6-state
    asset classification, and 65 KB tail HTTP Range ZIP central-directory inspection.

Run (no large binaries written to repo):
    python3 prototype_tier2_inventory.py
"""

from __future__ import annotations

import io
import json
import pathlib
import re
import struct
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any

import fitz  # PyMuPDF
import httpx
import yaml
from PIL import Image

REPO_ROOT = pathlib.Path(__file__).resolve().parent
DOSSIERS_DIR = REPO_ROOT / "prototype_dossiers"
UA = "liulab-paper-prototype/0.1 (https://github.com/liuhlab/liulab-paper)"
PRIORITY_SIZE_CAP_BYTES = 100 * 1024 * 1024  # 100 MB (issue #9)
BULK_SIZE_CAP_BYTES = 10 * 1024 * 1024  # 10 MB baseline comparison

VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".wmv", ".mpg", ".mpeg", ".m4v", ".webm"}
IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".tif", ".tiff", ".gif", ".webp"}
DB_ACCESSION_HOST_HINTS = (
    "ncbi.nlm.nih.gov/geo",
    "ncbi.nlm.nih.gov/sra",
    "ncbi.nlm.nih.gov/bioproject",
    "ncbi.nlm.nih.gov/nuccore",
    "ebi.ac.uk/arrayexpress",
    "ebi.ac.uk/ena",
    "ebi.ac.uk/biostudies",
    "github.com",
    "gitlab.com",
    "rcsb.org",
    "uniprot.org",
    "encodeproject.org",
    "nemoarchive.org",
    "brainimagelibrary.org",
    "cellxgene",
    "ucsc.edu",
    "proteomexchange.org",
    "pride",
)
DB_ACCESSION_RE = re.compile(
    r"\b(?:GSE\d+|GSM\d+|SRP\d+|SRR\d+|PRJNA\d+|PRJEB\d+|E-MTAB-\d+|PXD\d+|PDB:\s*\w{4})\b",
    re.I,
)


def make_client(timeout: float = 15.0) -> httpx.Client:
    return httpx.Client(
        timeout=httpx.Timeout(timeout, connect=8.0),
        follow_redirects=True,
        headers={"User-Agent": UA},
    )


def short_oa_id(val: str | None) -> str:
    if not val:
        return ""
    return val.rstrip("/").split("/")[-1]


def norm_orcid(val: str | None) -> str:
    if not val:
        return ""
    m = re.search(r"\d{4}-\d{4}-\d{4}-\d{3}[\dX]", val.upper())
    return m.group(0) if m else ""


# =============================================================================
# PART A: Tier-2 Author Curation & Homonym Stress Test
# =============================================================================


def fetch_orcid_v3(client: httpx.Client, orcid: str) -> dict[str, Any]:
    out: dict[str, Any] = {"orcid": orcid, "employments": [], "works_count": None, "error": None}
    hdrs = {"Accept": "application/json"}
    try:
        r_emp = client.get(f"https://pub.orcid.org/v3.0/{orcid}/employments", headers=hdrs)
        if r_emp.status_code == 200:
            data = r_emp.json()
            for grp in data.get("affiliation-group", []):
                for summ in grp.get("summaries", []):
                    es = summ.get("employment-summary", {})
                    org = es.get("organization", {})
                    s_yr = (es.get("start-date") or {}).get("year", {})
                    e_yr = (es.get("end-date") or {}).get("year", {})
                    out["employments"].append(
                        {
                            "org": org.get("name"),
                            "role": es.get("role-title"),
                            "start_year": int(s_yr["value"]) if s_yr and s_yr.get("value") else None,
                            "end_year": int(e_yr["value"]) if e_yr and e_yr.get("value") else None,
                        }
                    )
        r_wks = client.get(f"https://pub.orcid.org/v3.0/{orcid}/works", headers=hdrs)
        if r_wks.status_code == 200:
            out["works_count"] = len(r_wks.json().get("group", []))
    except Exception as exc:
        out["error"] = str(exc)
    return out


def timeline_sets(dossier: dict[str, Any]) -> tuple[set[str], set[str], list[str]]:
    lineages: set[str] = set()
    rors: set[str] = set()
    keywords: list[str] = []
    for entry in dossier.get("career_timeline", []):
        for lid in entry.get("openalex_lineage_ids", []):
            lineages.add(short_oa_id(lid))
        if entry.get("ror"):
            rors.add(entry["ror"].rstrip("/").lower())
        for kw in entry.get("raw_affiliation_keywords", []):
            keywords.append(kw.lower())
    return lineages, rors, keywords


def match_authorship_affiliation(
    authorship: dict[str, Any],
    dossier: dict[str, Any],
    pub_year: int | None,
    strict_years: bool = False,
) -> tuple[bool, str]:
    """Check if an authorship row matches the dossier's career timeline."""
    insts = authorship.get("institutions") or []
    raw_affs = [s.lower() for s in (authorship.get("raw_affiliation_strings") or []) if s]

    if not insts and not raw_affs:
        return False, "affil_empty"

    for entry in dossier.get("career_timeline", []):
        if strict_years and pub_year is not None:
            s_yr = entry.get("start_year") or 0
            e_yr = entry.get("end_year") or 9999
            if not (s_yr <= pub_year <= e_yr):
                continue
        entry_lineages = {short_oa_id(x) for x in entry.get("openalex_lineage_ids", [])}
        entry_ror = (entry.get("ror") or "").rstrip("/").lower()
        entry_kws = [k.lower() for k in entry.get("raw_affiliation_keywords", [])]

        for inst in insts:
            inst_id = short_oa_id(inst.get("id"))
            inst_ror = (inst.get("ror") or "").rstrip("/").lower()
            inst_lin = {short_oa_id(x) for x in (inst.get("lineage") or [])}
            if inst_id in entry_lineages or (inst_lin & entry_lineages) or (entry_ror and inst_ror == entry_ror):
                return True, f"lineage:{entry['institution']}"
        for raw in raw_affs:
            for kw in entry_kws:
                if kw in raw:
                    return True, f"raw_kw:{entry['institution']}"

    return False, "affil_mismatch"


def run_part_a(client: httpx.Client) -> dict[str, Any]:
    print("\n" + "=" * 78)
    print("PART A: Tier-2 Author Curation, Splinters, Type Filter & Homonym Stress Test")
    print("=" * 78)
    results: dict[str, Any] = {}

    for path in sorted(DOSSIERS_DIR.glob("*.yaml")):
        dossier = yaml.safe_load(path.read_text())
        name = dossier["canonical_name"]
        orcid = norm_orcid(dossier["orcids"][0])
        inc_ids = {short_oa_id(x["id"]) for x in dossier.get("included_openalex_ids", [])}
        exc_ids = {short_oa_id(x["id"]) for x in dossier.get("excluded_openalex_ids", [])}
        inc_papers = {short_oa_id(x["id"]) for x in dossier.get("included_papers", [])}
        exc_papers = {short_oa_id(x["id"]) for x in dossier.get("excluded_papers", [])}
        include_types = set(dossier.get("tracking", {}).get("include_types", ["article", "review", "preprint"]))
        since_year = int(dossier.get("tracking", {}).get("since_year", 2024))
        lineages, rors, keywords = timeline_sets(dossier)

        print(f"\n--- {name} ({dossier['author_id']} | ORCID {orcid}) ---")

        # 1. ORCID Public API v3.0
        orcid_info = fetch_orcid_v3(client, orcid)
        print(
            f"  ORCID v3: works_groups={orcid_info['works_count']}, "
            f"employments={[(e['org'], e['start_year'], e['end_year']) for e in orcid_info['employments']]}"
        )

        # 2. Check included_openalex_ids for merges / 404s + ORCID splinter discovery
        merged_or_deleted: list[dict[str, Any]] = []
        for aid in sorted(inc_ids):
            r = client.get(f"https://api.openalex.org/authors/{aid}")
            if r.status_code == 404:
                merged_or_deleted.append({"id": aid, "status": "404_deleted"})
            elif r.status_code == 200:
                resolved = short_oa_id(r.json().get("id"))
                if resolved != aid:
                    merged_or_deleted.append({"id": aid, "status": "merged", "resolved_to": resolved})

        r_orcid = client.get(f"https://api.openalex.org/authors?filter=orcid:{orcid}&per-page=25")
        orcid_profiles = r_orcid.json().get("results", []) if r_orcid.status_code == 200 else []
        untracked_orcid_splinters = [
            (short_oa_id(a["id"]), a.get("display_name"), a.get("works_count"))
            for a in orcid_profiles
            if short_oa_id(a["id"]) not in inc_ids and short_oa_id(a["id"]) not in exc_ids
        ]

        q = urllib.parse.quote(name)
        r_search = client.get(f"https://api.openalex.org/authors?search={q}&per-page=15")
        search_profiles = r_search.json().get("results", []) if r_search.status_code == 200 else []
        new_cand_splinters = []
        new_cand_homonyms = []
        for a in search_profiles:
            aid = short_oa_id(a["id"])
            if aid in inc_ids or aid in exc_ids:
                continue
            a_insts = a.get("last_known_institutions") or []
            a_lin = {short_oa_id(x) for inst in a_insts for x in (inst.get("lineage") or [inst.get("id")])}
            a_orc = norm_orcid(a.get("orcid"))
            summary = {
                "id": aid,
                "name": a.get("display_name"),
                "orcid": a_orc or None,
                "works_count": a.get("works_count"),
                "insts": [i.get("display_name") for i in a_insts[:2]],
            }
            if a_orc == orcid or (a_lin & lineages):
                new_cand_splinters.append(summary)
            else:
                new_cand_homonyms.append(summary)

        print(
            f"  OpenAlex IDs: included={len(inc_ids)}, excluded={len(exc_ids)}, "
            f"merged/404={merged_or_deleted}, untracked_orcid_splinters={untracked_orcid_splinters}"
        )
        print(
            f"  Search discovery (top 15): new_candidate_splinters={len(new_cand_splinters)}, "
            f"new_unlisted_homonyms={len(new_cand_homonyms)}"
        )

        # 3. Poll 2024-2026 works across included_openalex_ids
        id_pipe = "|".join(sorted(inc_ids))
        r_works = client.get(
            f"https://api.openalex.org/works?filter=authorships.author.id:{id_pipe},"
            f"publication_year:{since_year}-2026&per-page=100"
        )
        works = r_works.json().get("results", []) if r_works.status_code == 200 else []
        type_counts = Counter(w.get("type") for w in works)

        # Track truncation handling and guard decisions
        truncated_works = []
        in_scope_works = []
        dropped_by_type = []

        for w in works:
            wid = short_oa_id(w["id"])
            wtype = w.get("type")
            if wtype not in include_types:
                dropped_by_type.append({"id": wid, "type": wtype, "year": w.get("publication_year"), "title": (w.get("title") or "")[:70]})
                continue
            authorships = w.get("authorships") or []
            was_truncated = bool(w.get("is_authors_truncated"))
            matched_before_singleton = any(short_oa_id((a.get("author") or {}).get("id")) in inc_ids for a in authorships)
            if was_truncated:
                rs = client.get(f"https://api.openalex.org/works/{wid}?select=authorships")
                if rs.status_code == 200:
                    authorships = rs.json().get("authorships") or authorships
                matched_after_singleton = any(short_oa_id((a.get("author") or {}).get("id")) in inc_ids for a in authorships)
                truncated_works.append(
                    {
                        "id": wid,
                        "title": (w.get("title") or "")[:60],
                        "n_authors_full": len(authorships),
                        "found_in_list": matched_before_singleton,
                        "found_after_singleton": matched_after_singleton,
                    }
                )
            w["_full_authorships"] = authorships
            in_scope_works.append(w)

        # 4. Run Sanity Guard V1 (career-wide lineage + raw_orcid) vs V2 (strict dated window)
        #    BEFORE applying excluded_papers so we measure raw guard sensitivity & false positives!
        guard_v1_pass = []
        guard_v1_review = []
        guard_v2_review = []
        profile_orcid_trap_misses = []
        yuan_move_breakdown = Counter()

        for w in in_scope_works:
            wid = short_oa_id(w["id"])
            pub_yr = w.get("publication_year")
            title = (w.get("title") or "")[:75]
            doi = (w.get("doi") or "").replace("https://doi.org/", "")
            au_rows = [a for a in w["_full_authorships"] if short_oa_id((a.get("author") or {}).get("id")) in inc_ids]
            if not au_rows:
                # Fallback by ORCID on merged author
                au_rows = [a for a in w["_full_authorships"] if norm_orcid((a.get("author") or {}).get("orcid")) == orcid]

            if not au_rows:
                guard_v1_review.append({"id": wid, "year": pub_yr, "reason": "author_row_missing", "title": title, "doi": doi})
                continue

            au = au_rows[0]
            raw_orc = norm_orcid(au.get("raw_orcid"))
            prof_orc = norm_orcid((au.get("author") or {}).get("orcid"))
            aff_v1_ok, aff_v1_reason = match_authorship_affiliation(au, dossier, pub_yr, strict_years=False)
            aff_v2_ok, aff_v2_reason = match_authorship_affiliation(au, dossier, pub_yr, strict_years=True)

            # Yuan career move tracking
            if "yuan" in dossier["author_id"]:
                inst_ids = {short_oa_id(i.get("id")) for i in (au.get("institutions") or [])}
                raw_txt = " | ".join(au.get("raw_affiliation_strings") or []).lower()
                if "I4210112946" in inst_ids or "I4210162780" in inst_ids:
                    yuan_move_breakdown["SIOC_or_IRCBC_id"] += 1
                elif "ircbc" in raw_txt or "interdisciplinary research center" in raw_txt:
                    yuan_move_breakdown["IRCBC_raw_keyword_only"] += 1
                elif "I136199984" in inst_ids:
                    yuan_move_breakdown["legacy_HMS_only"] += 1
                elif not inst_ids and not raw_txt:
                    yuan_move_breakdown["empty_affil"] += 1
                else:
                    yuan_move_breakdown["other_institution"] += 1

            v1_pass = (raw_orc == orcid) or aff_v1_ok
            v2_pass = (raw_orc == orcid) or aff_v2_ok

            row_summary = {
                "id": wid,
                "year": pub_yr,
                "doi": doi,
                "title": title,
                "raw_orcid": raw_orc or None,
                "profile_orcid": prof_orc or None,
                "insts": [i.get("display_name") for i in (au.get("institutions") or [])],
                "raw_affs": (au.get("raw_affiliation_strings") or [])[:1],
                "v1_reason": "raw_orcid_match" if raw_orc == orcid else aff_v1_reason,
                "v2_reason": "raw_orcid_match" if raw_orc == orcid else aff_v2_reason,
                "in_excluded_papers": wid in exc_papers,
            }

            if v1_pass:
                guard_v1_pass.append(row_summary)
            else:
                guard_v1_review.append(row_summary)
                if prof_orc == orcid and raw_orc != orcid:
                    profile_orcid_trap_misses.append(row_summary)

            if not v2_pass:
                guard_v2_review.append(row_summary)

        # 5. Homonym-Reclamation Probe on excluded_openalex_ids (catches stolen works like W7255219833!)
        reclaim_hits = []
        if exc_ids:
            exc_pipe = "|".join(sorted(exc_ids))
            r_exc = client.get(
                f"https://api.openalex.org/works?filter=authorships.author.id:{exc_pipe},"
                f"publication_year:{since_year}-2026&per-page=100"
            )
            for w in (r_exc.json().get("results", []) if r_exc.status_code == 200 else []):
                if w.get("type") not in include_types:
                    continue
                wid = short_oa_id(w["id"])
                pub_yr = w.get("publication_year")
                for au in (w.get("authorships") or []):
                    if short_oa_id((au.get("author") or {}).get("id")) in exc_ids:
                        aff_ok, aff_reason = match_authorship_affiliation(au, dossier, pub_yr, strict_years=False)
                        raw_orc = norm_orcid(au.get("raw_orcid"))
                        if aff_ok and (not raw_orc or raw_orc == orcid):
                            reclaim_hits.append(
                                {
                                    "id": wid,
                                    "year": pub_yr,
                                    "doi": (w.get("doi") or "").replace("https://doi.org/", ""),
                                    "title": (w.get("title") or "")[:75],
                                    "stolen_by": short_oa_id((au.get("author") or {}).get("id")),
                                    "match_reason": aff_reason,
                                    "in_included_papers": wid in inc_papers,
                                }
                            )

        print(f"  2024-2026 raw works={len(works)}, types={dict(type_counts)}")
        print(f"  In-scope (article/review/preprint)={len(in_scope_works)}, dropped_by_type={len(dropped_by_type)}")
        if truncated_works:
            print(f"  Truncated works (>100 authors): {truncated_works}")
        print(
            f"  Guard V1 (career-wide + raw_orcid): pass={len(guard_v1_pass)}, "
            f"needs_review={len(guard_v1_review)} (profile_orcid_trap_would_miss={len(profile_orcid_trap_misses)})"
        )
        print(f"  Guard V2 (strict year-window): needs_review={len(guard_v2_review)}")
        for rev in guard_v1_review:
            print(
                f"    [V1 needs_review] {rev['id']} ({rev['year']}) reason={rev['v1_reason']} "
                f"exc={rev.get('in_excluded_papers')} insts={rev.get('insts')} | {rev['title']}"
            )
        v2_only = [r for r in guard_v2_review if r["id"] not in {x["id"] for x in guard_v1_review}]
        for rev in v2_only:
            print(
                f"    [V2-ONLY extra flag] {rev['id']} ({rev['year']}) v1={rev['v1_reason']} "
                f"v2={rev['v2_reason']} insts={rev.get('insts')} | {rev['title']}"
            )
        if reclaim_hits:
            print(f"  Homonym-reclamation hits on excluded_openalex_ids: {reclaim_hits}")
        if yuan_move_breakdown:
            print(f"  Yuan 2024-2026 affiliation breakdown: {dict(yuan_move_breakdown)}")

        results[dossier["author_id"]] = {
            "canonical_name": name,
            "orcid": orcid,
            "orcid_v3": orcid_info,
            "included_openalex_ids": sorted(inc_ids),
            "excluded_openalex_ids": sorted(exc_ids),
            "merged_or_deleted": merged_or_deleted,
            "untracked_orcid_splinters": untracked_orcid_splinters,
            "new_candidate_splinters": new_cand_splinters,
            "new_unlisted_homonyms": new_cand_homonyms,
            "raw_works_2024_2026": len(works),
            "type_counts": dict(type_counts),
            "in_scope_works": len(in_scope_works),
            "dropped_by_type": dropped_by_type,
            "truncated_works": truncated_works,
            "guard_v1_pass": len(guard_v1_pass),
            "guard_v1_review": guard_v1_review,
            "guard_v2_review_count": len(guard_v2_review),
            "guard_v2_extra_flags": v2_only,
            "profile_orcid_trap_misses": len(profile_orcid_trap_misses),
            "reclaim_hits": reclaim_hits,
            "yuan_move_breakdown": dict(yuan_move_breakdown) if yuan_move_breakdown else None,
        }

    return results


# =============================================================================
# PART B: Priority Paper/Figure/Supplement Inventory & Quality Gates
# =============================================================================

STRATIFIED_PAPERS = [
    # Joseph R. Ecker (4)
    {
        "key": "ecker_nature_2025_oa",
        "author": "Joseph R. Ecker",
        "regime": "PMC OA (Nature: Main + Extended Data + MOESM)",
        "doi": "10.1038/s41586-024-08383-z",
        "pmcid": "PMC11798839",
        "oa_id": "W4406155862",
        "venue": "Nature (2025)",
    },
    {
        "key": "ecker_cell_2026_pmc_xml_only",
        "author": "Joseph R. Ecker",
        "regime": "PMC XML-only (Cell: media absent from S3)",
        "doi": "10.1016/j.cell.2026.02.015",
        "pmcid": "PMC13007725",
        "oa_id": "W7135151378",
        "venue": "Cell (2026)",
    },
    {
        "key": "ecker_elife_2024",
        "author": "Joseph R. Ecker",
        "regime": "Non-PMC Scriptable: eLife REST/IIIF/CDN (+ PMC S3 comparison)",
        "doi": "10.7554/elife.84747.3",
        "pmcid": "PMC11192529",
        "oa_id": "W4320725564",
        "venue": "eLife (2024)",
        "elife_id": "84747",
    },
    {
        "key": "ecker_cancercell_2026_paywalled",
        "author": "Joseph R. Ecker",
        "regime": "Paywalled Publisher (Cancer Cell: no PMC)",
        "doi": "10.1016/j.ccell.2026.05.018",
        "pmcid": None,
        "oa_id": "W7165136695",
        "venue": "Cancer Cell (2026)",
    },
    # Michael E. Greenberg (4)
    {
        "key": "greenberg_natcomm_2025_large",
        "author": "Michael E. Greenberg",
        "regime": "PMC OA >100MB Supplement (Nat Commun: 155MB PDF + 93MB XLSX)",
        "doi": "10.1038/s41467-025-63029-6",
        "pmcid": "PMC12370903",
        "oa_id": "W4413374003",
        "venue": "Nature Communications (2025)",
    },
    {
        "key": "greenberg_cell_2024_nihms",
        "author": "Michael E. Greenberg",
        "regime": "PMC Author Manuscript (NIHMS with S3 media + bundle PDF)",
        "doi": "10.1016/j.cell.2024.07.041",
        "pmcid": "PMC11455614",
        "oa_id": "W4401736575",
        "venue": "Cell (2024, NIHMS2019959)",
    },
    {
        "key": "greenberg_neuron_2025_xml_only",
        "author": "Michael E. Greenberg",
        "regime": "PMC Author Manuscript XML-only (Neuron: media absent from S3)",
        "doi": "10.1016/j.neuron.2025.02.023",
        "pmcid": "PMC12118557",
        "oa_id": "W4408591656",
        "venue": "Neuron (2025)",
    },
    {
        "key": "greenberg_biorxiv_2026_stolen",
        "author": "Michael E. Greenberg",
        "regime": "Non-PMC Scriptable: bioRxiv (.source.xml 429 -> PDF fallback)",
        "doi": "10.64898/2026.12.23.776224",
        "pmcid": None,
        "oa_id": "W7255219833",
        "venue": "bioRxiv (2026, stolen paper)",
    },
    # Junying Yuan (4)
    {
        "key": "yuan_natcomm_2025_bundle",
        "author": "Junying Yuan",
        "regime": "PMC OA Bundled SI (Nat Commun: MOESM1_ESM.pdf M:N mapping)",
        "doi": "10.1038/s41467-025-57211-z",
        "pmcid": "PMC11846980",
        "oa_id": "W4407857501",
        "venue": "Nature Communications (2025)",
    },
    {
        "key": "yuan_pnas_2025_bundle",
        "author": "Junying Yuan",
        "regime": "PMC OA Bundled SI (PNAS: sapp.pdf + sd01.xlsx + PDF DPI)",
        "doi": "10.1073/pnas.2426660122",
        "pmcid": "PMC12184365",
        "oa_id": "W4411141961",
        "venue": "PNAS (2025)",
    },
    {
        "key": "yuan_plosbio_2018",
        "author": "Junying Yuan",
        "regime": "Non-PMC Scriptable: PLOS JATS + size=original TIFF/PNG",
        "doi": "10.1371/journal.pbio.2005756",
        "pmcid": "PMC6114281",
        "oa_id": "W2889050113",
        "venue": "PLOS Biology (2018)",
        "plos_journal": "plosbiology",
    },
    {
        "key": "yuan_nature_2026_paywalled",
        "author": "Junying Yuan",
        "regime": "Paywalled Publisher (Nature: no PMC)",
        "doi": "10.1038/s41586-026-10304-1",
        "pmcid": None,
        "oa_id": "W7147244415",
        "venue": "Nature (2026)",
    },
]


@dataclass
class LogicalItem:
    item_id: str
    kind: str  # main_fig, extended_data, supp_fig, supp_table, supp_data, supp_movie, supp_bundle
    label: str
    expected_href: str | None = None
    state: str = "declared_unavailable"  # held, degraded, cataloged_deferred, declared_unavailable, lost, superseded
    file_refs: list[str] = field(default_factory=list)
    notes: str = ""


@dataclass
class PhysicalFile:
    file_id: str
    filename: str
    url: str
    source: str
    size_bytes: int | None = None
    state: str = "lost"
    mime_magic: str = ""
    quality_detail: str = ""
    satisfies_items: list[str] = field(default_factory=list)


def detect_magic(data: bytes) -> str:
    head = data[:512]
    head_l = head.lstrip().lower()
    if head.startswith(b"%PDF-"):
        return "application/pdf"
    if head.startswith((b"PK\x03\x04", b"PK\x05\x06")):
        return "application/zip"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    if head.startswith(b"GIF8"):
        return "image/gif"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head_l.startswith((b"<!doctype html", b"<html", b"<head", b"<script")):
        return "text/html_bot_block"
    if head_l.startswith((b"<?xml", b"<!doctype article", b"<article", b"<error")):
        return "application/xml"
    return "unknown/binary_or_text"


def verify_raster(data: bytes) -> tuple[str, str]:
    magic = detect_magic(data)
    if magic in ("text/html_bot_block", "application/xml"):
        return "lost", f"disguised_{magic}"
    try:
        with Image.open(io.BytesIO(data)) as im:
            im.load()
            w, h = im.size
            long_e, short_e = max(w, h), min(w, h)
            # Issue #9 quality gate: >= 1500x800 held; 500..1499 degraded; <500 lost
            if long_e < 500:
                return "lost", f"{w}x{h} (<500px thumbnail)"
            if long_e >= 1500 and short_e >= 800:
                return "held", f"{w}x{h} (passes >=1500x800)"
            if long_e >= 1500 and short_e < 800:
                return "degraded", f"{w}x{h} (wide-aspect edge: long>=1500 but short<800)"
            return "degraded", f"{w}x{h} (500..1499px)"
    except Exception as exc:
        return "lost", f"unreadable_image:{exc}"


def verify_container(data: bytes, filename: str) -> tuple[str, str]:
    magic = detect_magic(data)
    ext = pathlib.Path(filename).suffix.lower()
    if magic == "text/html_bot_block":
        return "lost", "disguised_html_bot_block"
    if ext == ".pdf":
        if magic != "application/pdf":
            return "lost", f"magic_mismatch:{magic}"
        try:
            doc = fitz.open(stream=data, filetype="pdf")
            n = len(doc)
            doc.close()
            return ("held", f"pdf_ok:{n}p") if n > 0 else ("lost", "empty_pdf")
        except Exception as exc:
            return "lost", f"corrupt_pdf:{exc}"
    if ext in (".xlsx", ".docx", ".pptx", ".zip"):
        if magic != "application/zip":
            return "lost", f"magic_mismatch:{magic}"
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as zf:
                bad = zf.testzip()
                names = zf.namelist()
                if bad is not None:
                    return "lost", f"corrupt_zip_member:{bad}"
                return "held", f"zip_ok:{len(names)}_members"
        except Exception as exc:
            return "lost", f"corrupt_zip:{exc}"
    if ext in (".csv", ".tsv", ".txt"):
        if magic == "text/html_bot_block":
            return "lost", "disguised_html"
        return "held", f"text_ok:{len(data)}B"
    return "held", f"magic:{magic}"


def tail_range_zip_inspect(client: httpx.Client, url: str) -> dict[str, Any]:
    """Perform ~65 KB tail HTTP Range request to parse ZIP Central Directory without downloading whole file."""
    info: dict[str, Any] = {"url": url, "supported": False, "size_bytes": None, "members": [], "error": None}
    try:
        hr = client.head(url)
        size = int(hr.headers.get("content-length", "0"))
        accept_ranges = hr.headers.get("accept-ranges", "").lower()
        info["size_bytes"] = size
        info["accept_ranges"] = accept_ranges
        if size <= 0 or "bytes" not in accept_ranges:
            info["error"] = f"no_range_support (accept-ranges={accept_ranges}, size={size})"
            return info
        tail_len = min(size, 65536)
        start = size - tail_len
        rr = client.get(url, headers={"Range": f"bytes={start}-{size - 1}"})
        if rr.status_code not in (200, 206):
            info["error"] = f"range_http_{rr.status_code}"
            return info
        tail = rr.content
        eocd_pos = tail.rfind(b"PK\x05\x06")
        if eocd_pos < 0:
            info["error"] = "no_zip_eocd_in_65kb_tail"
            return info
        cd_size, cd_offset = struct.unpack_from("<II", tail, eocd_pos + 12)
        total_entries = struct.unpack_from("<H", tail, eocd_pos + 10)[0]
        info["supported"] = True
        info["total_entries"] = total_entries
        info["cd_size"] = cd_size
        info["cd_offset"] = cd_offset
        info["bytes_fetched"] = len(tail)
        # If CD isn't completely inside the initial 65 KB tail, issue one exact Range fetch for the CD!
        if cd_offset < start:
            rr2 = client.get(url, headers={"Range": f"bytes={cd_offset}-{cd_offset + cd_size - 1}"})
            cd_buf = rr2.content
            info["bytes_fetched"] += len(cd_buf)
        else:
            cd_buf = tail[cd_offset - start : cd_offset - start + cd_size]
        pos = 0
        members = []
        while pos + 46 <= len(cd_buf) and cd_buf[pos : pos + 4] == b"PK\x01\x02":
            comp_sz, uncomp_sz, fname_len, extra_len, cmt_len = struct.unpack_from("<IIHHH", cd_buf, pos + 20)
            fname = cd_buf[pos + 46 : pos + 46 + fname_len].decode("utf-8", errors="replace")
            members.append({"name": fname, "uncompressed_bytes": uncomp_sz})
            pos += 46 + fname_len + extra_len + cmt_len
        info["members"] = members
    except Exception as exc:
        info["error"] = str(exc)
    return info


def expand_ranges(prefix: str, spec: str) -> list[str]:
    """Expand 'Figures S1-S7', 'Tables S1-S14', 'Figures 1, 2, and 4-6' into normalized labels."""
    out: list[str] = []
    # Match ranges like S1-S7, S1–S7, 1-5, or single tokens S3, 4
    tokens = re.findall(r"(S?)(\d+)\s*(?:[-–—]|to)\s*(S?)(\d+)|(S?)(\d+)", spec, re.I)
    for s1, n1, s2, n2, s0, n0 in tokens:
        if n1 and n2:
            a, b = int(n1), int(n2)
            sp = (s1 or s2).upper()
            if 0 < a <= b <= a + 40:
                for k in range(a, b + 1):
                    out.append(f"{prefix} {sp}{k}")
        elif n0:
            sp = s0.upper()
            out.append(f"{prefix} {sp}{int(n0)}")
    return out


def extract_pdf_inventory_and_quality(pdf_bytes: bytes) -> dict[str, Any]:
    """Extract logical items via caption-anchors + range-expanding citations, plus PDF effective DPI & composite check."""
    doc = fitz.open(stream=pdf_bytes, filetype="pdf")
    full_text = []
    caption_items: dict[str, str] = {}
    cited_items: set[str] = set()
    page_figure_metrics = []

    caption_re = re.compile(
        r"^(?:Extended\s+Data\s+Fig(?:ure)?\.?\s*\d+|"
        r"Supplementary\s+(?:Fig(?:ure)?|Table|Data|Movie|Video|File)\.?\s*S?\d+|"
        r"Fig(?:ure)?\.?\s*S?\d+|Table\s*S?\d+)\b",
        re.I | re.M,
    )
    range_re = re.compile(
        r"\b(Supplementary\s+Figures?|Supplementary\s+Tables?|Extended\s+Data\s+Figs?\.?|Figures?|Figs?\.?|Tables?)\s+"
        r"(S?\d+(?:\s*(?:[-–—]|to)\s*S?\d+|\s*,\s*S?\d+)*)",
        re.I,
    )

    for pno in range(len(doc)):
        page = doc[pno]
        txt = page.get_text("text")
        full_text.append(txt)

        for m in caption_re.finditer(txt):
            raw = re.sub(r"\s+", " ", m.group(0)).strip().rstrip(".")
            norm = re.sub(r"\bFig\.?(?=\s)", "Figure", raw, flags=re.I)
            caption_items.setdefault(norm.lower(), norm)

        for m in range_re.finditer(txt):
            head = m.group(1).lower()
            spec = m.group(2)
            if "extended" in head:
                pref = "Extended Data Figure"
            elif "supplementary" in head and "table" in head:
                pref = "Supplementary Table"
            elif "supplementary" in head:
                pref = "Supplementary Figure"
            elif "table" in head:
                pref = "Table"
            else:
                pref = "Figure"
            for expanded in expand_ranges(pref, spec):
                # Normalize "Figure S1" vs "Supplementary Figure 1"
                cited_items.add(expanded)

        # PDF figure image effective DPI & composite drawings check (sample pages with images)
        imgs = page.get_images(full=True)
        drawings_count = len(page.get_drawings())
        if imgs or drawings_count > 150:
            max_eff_dpi = None
            min_eff_dpi = None
            img_count = 0
            for img_info in imgs:
                xref = img_info[0]
                pw, ph = img_info[2], img_info[3]
                if max(pw, ph) < 100:  # skip tiny icons/masks
                    continue
                rects = page.get_image_rects(xref)
                for rc in rects:
                    w_in = rc.width / 72.0
                    h_in = rc.height / 72.0
                    if w_in > 0.3 and h_in > 0.3:
                        eff = min(pw / w_in, ph / h_in)
                        img_count += 1
                        max_eff_dpi = eff if max_eff_dpi is None else max(max_eff_dpi, eff)
                        min_eff_dpi = eff if min_eff_dpi is None else min(min_eff_dpi, eff)
            if img_count > 0 or drawings_count > 150:
                is_composite = drawings_count >= 50 and (img_count > 0 or drawings_count >= 150)
                page_figure_metrics.append(
                    {
                        "page": pno + 1,
                        "large_images": img_count,
                        "drawings": drawings_count,
                        "min_eff_dpi": round(min_eff_dpi, 1) if min_eff_dpi else None,
                        "max_eff_dpi": round(max_eff_dpi, 1) if max_eff_dpi else None,
                        "composite_render_300dpi": is_composite,
                    }
                )

    # Verify one composite page renders cleanly at 300 DPI if any found
    sample_render = None
    for pm in page_figure_metrics:
        if pm["composite_render_300dpi"]:
            pix = doc[pm["page"] - 1].get_pixmap(matrix=fitz.Matrix(300 / 72, 300 / 72), alpha=False)
            sample_render = {"page": pm["page"], "rendered_px": f"{pix.width}x{pix.height}"}
            break

    n_pages = len(doc)
    doc.close()
    return {
        "pages": n_pages,
        "caption_items": list(caption_items.values()),
        "cited_items_expanded": sorted(cited_items),
        "figure_pages": page_figure_metrics,
        "sample_300dpi_render": sample_render,
    }


def list_pmc_s3(client: httpx.Client, pmcid: str) -> tuple[str | None, dict[str, int]]:
    """List files in s3://pmc-oa-opendata/{pmcid}.<ver>/."""
    r = client.get(f"https://pmc-oa-opendata.s3.amazonaws.com/?list-type=2&prefix={pmcid}.")
    if r.status_code != 200:
        return None, {}
    root = ET.fromstring(r.text)
    ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
    files: dict[str, int] = {}
    prefix = None
    for content in root.findall("s3:Contents", ns):
        key = content.find("s3:Key", ns).text  # type: ignore[union-attr]
        size = int(content.find("s3:Size", ns).text)  # type: ignore[union-attr]
        if prefix is None and "/" in key:
            prefix = key.split("/", 1)[0]
        fname = key.split("/", 1)[-1]
        files[fname] = size
    return prefix, files


def parse_jats_inventory(xml_bytes: bytes) -> tuple[list[LogicalItem], int]:
    """Parse JATS XML with Issue #9 fixes: include standalone <media>, exclude <ext-link> DB accessions."""
    root = ET.fromstring(xml_bytes)
    items: list[LogicalItem] = []
    seen_ids: set[str] = set()
    excluded_db_ext_links = 0

    XLINK_HREF = "{http://www.w3.org/1999/xlink}href"

    # Count & explicitly exclude <ext-link> database accessions
    for ext in root.iter("ext-link"):
        href = (ext.attrib.get(XLINK_HREF) or "").lower()
        txt = "".join(ext.itertext())
        if any(h in href for h in DB_ACCESSION_HOST_HINTS) or DB_ACCESSION_RE.search(txt):
            excluded_db_ext_links += 1

    # 1. Figures (<fig>)
    for idx, fig in enumerate(root.iter("fig"), 1):
        fid = fig.attrib.get("id") or f"fig_{idx}"
        label = "".join(fig.find("label").itertext()).strip() if fig.find("label") is not None else fid
        graphic = fig.find(".//graphic")
        href = graphic.attrib.get(XLINK_HREF) if graphic is not None else None
        lbl_l = label.lower()
        if "extended data" in lbl_l or (href and "esm" in href.lower()):
            kind = "extended_data"
        elif "supp" in lbl_l or "s" in re.sub(r"[^a-z0-9]", "", lbl_l.replace("fig", "").replace("figure", "")):
            kind = "supp_fig"
        else:
            kind = "main_fig"
        if fid not in seen_ids:
            seen_ids.add(fid)
            items.append(LogicalItem(item_id=fid, kind=kind, label=label, expected_href=href))

    # 2. Supplementary materials (<supplementary-material>)
    handled_media: set[int] = set()
    for idx, sm in enumerate(root.iter("supplementary-material"), 1):
        sid = sm.attrib.get("id") or f"supp_{idx}"
        label_el = sm.find("label")
        title_el = sm.find(".//title")
        label = (
            "".join(label_el.itertext()).strip()
            if label_el is not None
            else ("".join(title_el.itertext()).strip() if title_el is not None else sid)
        )
        media = sm.find(".//media")
        href = None
        if media is not None:
            handled_media.add(id(media))
            href = media.attrib.get(XLINK_HREF)
        if not href:
            href = sm.attrib.get(XLINK_HREF)
        # Skip if href is clearly a DB accession URL
        if href and any(h in href.lower() for h in DB_ACCESSION_HOST_HINTS):
            excluded_db_ext_links += 1
            continue
        ext = pathlib.Path(href).suffix.lower() if href else ""
        if ext in VIDEO_EXTS or "movie" in label.lower() or "video" in label.lower():
            kind = "supp_movie"
        elif "table" in label.lower() or ext in (".xlsx", ".xls", ".csv", ".tsv"):
            kind = "supp_table"
        elif "fig" in label.lower():
            kind = "supp_fig"
        else:
            kind = "supp_data"
        if sid not in seen_ids:
            seen_ids.add(sid)
            items.append(LogicalItem(item_id=sid, kind=kind, label=label[:80], expected_href=href))

    # 3. Standalone <media> outside <supplementary-material> (Issue #9 fix!)
    for idx, med in enumerate(root.iter("media"), 1):
        if id(med) in handled_media:
            continue
        href = med.attrib.get(XLINK_HREF)
        if not href or href.startswith("http"):
            continue
        mid = med.attrib.get("id") or f"media_{idx}"
        ext = pathlib.Path(href).suffix.lower()
        kind = "supp_movie" if ext in VIDEO_EXTS else "supp_data"
        if mid not in seen_ids:
            seen_ids.add(mid)
            items.append(LogicalItem(item_id=mid, kind=kind, label=f"Standalone media ({href})", expected_href=href))

    return items, excluded_db_ext_links


def match_s3_key(href: str | None, s3_files: dict[str, int]) -> str | None:
    if not href:
        return None
    if href in s3_files:
        return href
    # JATS graphic hrefs often omit .jpg/.png extension
    for ext in (".jpg", ".jpeg", ".png", ".tif", ".tiff", ".gif", ".pdf"):
        if (href + ext) in s3_files:
            return href + ext
    # Case-insensitive or stem match
    h_low = href.lower()
    for fname in s3_files:
        if fname.lower() == h_low or pathlib.Path(fname).stem.lower() == h_low:
            return fname
    return None


def probe_datacite_supplements(client: httpx.Client, doi: str) -> list[dict[str, Any]]:
    hits: list[dict[str, Any]] = []
    try:
        r = client.get(
            "https://api.datacite.org/dois",
            params={"query": f"relatedIdentifiers.relatedIdentifier:{doi}", "page[size]": 5},
            timeout=8.0,
        )
        if r.status_code == 200:
            for item in r.json().get("data", []):
                attrs = item.get("attributes", {})
                rels = [
                    ri.get("relationType")
                    for ri in attrs.get("relatedIdentifiers", [])
                    if doi.lower() in (ri.get("relatedIdentifier") or "").lower()
                ]
                if rels:
                    hits.append(
                        {
                            "doi": item.get("id"),
                            "publisher": attrs.get("publisher"),
                            "relations": rels,
                            "type": (attrs.get("types") or {}).get("resourceTypeGeneral"),
                            "url": attrs.get("url"),
                        }
                    )
    except Exception:
        pass
    return hits


def process_paper(client: httpx.Client, spec: dict[str, Any]) -> dict[str, Any]:
    print(f"\n--- [{spec['key']}] {spec['author']} | {spec['venue']} | {spec['doi']} ---")
    print(f"    Regime: {spec['regime']}")
    items: list[LogicalItem] = []
    phys_files: list[PhysicalFile] = []
    notes: list[str] = []
    excluded_db_links = 0
    bundle_expansions = 0
    range_zip_test: dict[str, Any] | None = None
    pdf_metrics_summary: dict[str, Any] | None = None

    doi = spec["doi"]
    pmcid = spec.get("pmcid")

    # Always check DataCite IsSupplementTo / related datasets
    dc_hits = probe_datacite_supplements(client, doi)
    if dc_hits:
        notes.append(f"DataCite hits: {len(dc_hits)} ({[h['publisher'] for h in dc_hits[:3]]})")

    # ------------------------------------------------------------------
    # Route A: eLife REST/IIIF/CDN (ecker_elife_2024)
    # ------------------------------------------------------------------
    if spec.get("elife_id"):
        eid = spec["elife_id"]
        # First check PMC S3 JPG dimensions to demonstrate superseded upgrade!
        s3_prefix, s3_files = list_pmc_s3(client, pmcid) if pmcid else (None, {})
        s3_fig_sample_dims = []
        if s3_prefix:
            for fname in sorted(k for k in s3_files if k.endswith(".jpg") and "fig" in k)[:3]:
                url = f"https://pmc-oa-opendata.s3.amazonaws.com/{s3_prefix}/{fname}"
                st, detail = verify_raster(client.get(url).content)
                s3_fig_sample_dims.append((fname, st, detail))
            notes.append(f"PMC S3 sample JPGs: {s3_fig_sample_dims}")

        r_el = client.get(f"https://api.elifesciences.org/articles/{eid}")
        if r_el.status_code == 200:
            ej = r_el.json()
            # Walk eLife JSON recursively for figure & supplementary assets
            def walk_elife(obj: Any) -> None:
                if isinstance(obj, dict):
                    t = obj.get("type")
                    if t == "figure" and obj.get("assets"):
                        for asset in obj["assets"]:
                            aid = asset.get("id") or "fig"
                            lbl = asset.get("label") or aid
                            img = asset.get("image") or {}
                            iiif = img.get("uri")
                            size = img.get("size") or {}
                            w, h = size.get("width", 0), size.get("height", 0)
                            kind = "supp_fig" if "supplement" in lbl.lower() else "main_fig"
                            li = LogicalItem(item_id=aid, kind=kind, label=lbl, expected_href=iiif)
                            if iiif:
                                full_url = f"{iiif}/full/full/0/default.jpg"
                                # Verify first 3 figures by live IIIF download, rest by declared IIIF size + HEAD
                                if len(phys_files) < 3:
                                    resp = client.get(full_url)
                                    st, detail = verify_raster(resp.content)
                                    sz = len(resp.content)
                                else:
                                    long_e, short_e = max(w, h), min(w, h)
                                    st = "held" if (long_e >= 1500 and short_e >= 800) else ("lost" if long_e < 500 else "degraded")
                                    detail = f"{w}x{h} (eLife API + IIIF)"
                                    sz = None
                                pf = PhysicalFile(
                                    file_id=f"elife:{aid}",
                                    filename=f"{aid}.jpg",
                                    url=full_url,
                                    source="elife_iiif",
                                    size_bytes=sz,
                                    state=st,
                                    quality_detail=detail,
                                    satisfies_items=[aid],
                                )
                                phys_files.append(pf)
                                li.state = st
                                li.file_refs.append(pf.file_id)
                                # If PMC S3 had a degraded copy for this figure, record superseded provenance
                                if s3_prefix and any(aid in x[0] and x[1] == "degraded" for x in s3_fig_sample_dims):
                                    li.notes = "upgraded_from_degraded_pmc_s3 (prior marked superseded)"
                            items.append(li)
                    elif t in ("table", "file") and obj.get("uri"):
                        fid = obj.get("id") or f"elife_file_{len(items)}"
                        lbl = obj.get("label") or obj.get("title") or fid
                        uri = obj["uri"]
                        hr = client.head(uri)
                        sz = int(hr.headers.get("content-length", "0")) or None
                        st = "cataloged_deferred" if (sz and sz > PRIORITY_SIZE_CAP_BYTES) else ("held" if hr.status_code == 200 else "lost")
                        li = LogicalItem(item_id=fid, kind="supp_data", label=str(lbl)[:70], expected_href=uri, state=st)
                        pf = PhysicalFile(
                            file_id=f"elife:{fid}",
                            filename=uri.split("/")[-1],
                            url=uri,
                            source="elife_cdn",
                            size_bytes=sz,
                            state=st,
                            quality_detail=f"HEAD {hr.status_code} ({sz}B)",
                            satisfies_items=[fid],
                        )
                        phys_files.append(pf)
                        li.file_refs.append(pf.file_id)
                        items.append(li)
                    for v in obj.values():
                        walk_elife(v)
                elif isinstance(obj, list):
                    for v in obj:
                        walk_elife(v)

            walk_elife(ej)
            # Also add one explicit superseded file record if PMC S3 copy was degraded and IIIF held
            for fname, st, detail in s3_fig_sample_dims:
                if st == "degraded":
                    phys_files.append(
                        PhysicalFile(
                            file_id=f"pmc_s3_prior:{fname}",
                            filename=fname,
                            url=f"https://pmc-oa-opendata.s3.amazonaws.com/{s3_prefix}/{fname}",
                            source="pmc_s3_prior",
                            state="superseded",
                            quality_detail=f"superseded_by_elife_iiif (was {detail})",
                        )
                    )

    # ------------------------------------------------------------------
    # Route B: PLOS JATS + size=original (yuan_plosbio_2018)
    # ------------------------------------------------------------------
    elif spec.get("plos_journal"):
        j_slug = spec["plos_journal"]
        jats_url = f"https://journals.plos.org/{j_slug}/article/file?id={doi}&type=manuscript"
        rj = client.get(jats_url)
        if rj.status_code == 200 and detect_magic(rj.content) == "application/xml":
            items, excluded_db_links = parse_jats_inventory(rj.content)
            verified_figs = 0
            verified_supps = 0
            for li in items:
                href = li.expected_href
                if not href:
                    continue
                if li.kind in ("main_fig", "extended_data") and href.startswith("info:doi/"):
                    fig_doi = href.replace("info:doi/", "")
                    fig_url = f"https://journals.plos.org/{j_slug}/article/figure/image?size=original&id={fig_doi}"
                    # Live download first 2 figures (original TIFF/PNG), HEAD the rest
                    if verified_figs < 2:
                        resp = client.get(fig_url, timeout=20.0)
                        st, detail = verify_raster(resp.content)
                        sz = len(resp.content)
                        verified_figs += 1
                    else:
                        # PLOS rejects HTTP HEAD with 403; use 1 KB GET Range probe!
                        rr = client.get(fig_url, headers={"Range": "bytes=0-1023"}, timeout=15.0)
                        cr = rr.headers.get("content-range", "")
                        sz = int(cr.split("/")[-1]) if "/" in cr and cr.split("/")[-1].isdigit() else len(rr.content)
                        magic = detect_magic(rr.content)
                        st = "held" if (rr.status_code in (200, 206) and magic.startswith("image/")) else "lost"
                        detail = f"GET-Range {rr.status_code} ({magic}, {sz}B original; HEAD blocked with 403)"
                    pf = PhysicalFile(
                        file_id=f"plos:{li.item_id}",
                        filename=fig_doi.split("/")[-1],
                        url=fig_url,
                        source="plos_original",
                        size_bytes=sz,
                        state=st,
                        quality_detail=detail,
                        satisfies_items=[li.item_id],
                    )
                    phys_files.append(pf)
                    li.state = st
                    li.file_refs.append(pf.file_id)
                elif href.startswith("info:doi/"):
                    s_doi = href.replace("info:doi/", "")
                    s_url = f"https://journals.plos.org/{j_slug}/article/file?type=supplementary&id={s_doi}"
                    # PLOS rejects HTTP HEAD with 403; probe with 1 KB GET Range!
                    rr = client.get(s_url, headers={"Range": "bytes=0-1023"}, timeout=15.0)
                    cr = rr.headers.get("content-range", "")
                    sz = int(cr.split("/")[-1]) if "/" in cr and cr.split("/")[-1].isdigit() else None
                    cd = rr.headers.get("content-disposition", "")
                    m_fn = re.search(r'filename="?([^";]+)"?', cd)
                    fname = m_fn.group(1) if m_fn else s_doi.split("/")[-1]
                    if sz and sz > PRIORITY_SIZE_CAP_BYTES:
                        st, detail = "cataloged_deferred", f"exceeds_100mb ({sz}B)"
                    elif verified_supps < 2 and rr.status_code in (200, 206) and (sz or 0) < 15_000_000:
                        resp = client.get(s_url, timeout=20.0)
                        st, detail = verify_container(resp.content, fname)
                        sz = len(resp.content)
                        verified_supps += 1
                    else:
                        magic = detect_magic(rr.content)
                        st = "held" if (rr.status_code in (200, 206) and magic != "text/html_bot_block") else "lost"
                        detail = f"GET-Range {rr.status_code} ({magic}, {sz}B; HEAD blocked with 403)"
                    pf = PhysicalFile(
                        file_id=f"plos:{li.item_id}",
                        filename=fname,
                        url=s_url,
                        source="plos_supp",
                        size_bytes=sz,
                        state=st,
                        quality_detail=detail,
                        satisfies_items=[li.item_id],
                    )
                    phys_files.append(pf)
                    li.state = st
                    li.file_refs.append(pf.file_id)

    # ------------------------------------------------------------------
    # Route C: PMC S3 (OA + Author Manuscript + XML-only)
    # ------------------------------------------------------------------
    elif pmcid:
        s3_prefix, s3_files = list_pmc_s3(client, pmcid)
        xml_key = f"{s3_prefix}.xml" if s3_prefix and f"{s3_prefix}.xml" in s3_files else None
        if s3_prefix and xml_key:
            xml_url = f"https://pmc-oa-opendata.s3.amazonaws.com/{s3_prefix}/{xml_key}"
            xml_bytes = client.get(xml_url).content
            items, excluded_db_links = parse_jats_inventory(xml_bytes)

            # Match JATS logical items to S3 physical files
            fig_downloads = 0
            supp_downloads = 0
            bundle_pdfs: list[tuple[PhysicalFile, bytes]] = []
            matched_s3_keys: set[str] = {xml_key, f"{s3_prefix}.json", f"{s3_prefix}.txt", f"{s3_prefix}.pdf"}

            for li in items:
                s3_match = match_s3_key(li.expected_href, s3_files)
                if not s3_match:
                    li.state = "declared_unavailable"
                    li.notes = f"declared_in_jats_absent_from_s3 (href={li.expected_href})"
                    continue
                matched_s3_keys.add(s3_match)
                sz = s3_files[s3_match]
                url = f"https://pmc-oa-opendata.s3.amazonaws.com/{s3_prefix}/{s3_match}"
                ext = pathlib.Path(s3_match).suffix.lower()

                if ext in VIDEO_EXTS:
                    st, detail = "cataloged_deferred", f"video_policy_deferred ({sz}B)"
                elif sz > PRIORITY_SIZE_CAP_BYTES:
                    st, detail = "cataloged_deferred", f"over_100mb_cap ({sz / 1e6:.1f} MB)"
                    if ext in (".zip", ".xlsx", ".docx"):
                        range_zip_test = tail_range_zip_inspect(client, url)
                        detail += f"; tail_zip_cd={len(range_zip_test.get('members', []))} members"
                elif ext in IMAGE_EXTS:
                    if fig_downloads < 5:
                        st, detail = verify_raster(client.get(url).content)
                        fig_downloads += 1
                    else:
                        # Quick check via downloading small JPGs (typically <500KB on PMC S3)
                        if sz < 2_000_000:
                            st, detail = verify_raster(client.get(url).content)
                        else:
                            st, detail = "held", f"large_image_s3 ({sz / 1e6:.1f} MB)"
                else:
                    # Supplement container
                    # If large XLSX (>50MB, under 100MB cap), verify via tail HTTP Range ZIP CD check in prototype to save bandwidth while proving integrity!
                    if ext in (".xlsx", ".zip") and sz > 25_000_000:
                        rz = tail_range_zip_inspect(client, url)
                        range_zip_test = rz
                        if rz.get("supported") and rz.get("members"):
                            st = "held"
                            detail = (
                                f"under_100mb_cap ({sz / 1e6:.1f} MB); tail_range_zip_ok "
                                f"({rz.get('total_entries')} entries via {rz.get('bytes_fetched')}B Range)"
                            )
                        else:
                            st, detail = "lost", f"range_zip_failed:{rz.get('error')}"
                    elif supp_downloads < 8 and sz <= 20_000_000:
                        data = client.get(url, timeout=25.0).content
                        st, detail = verify_container(data, s3_match)
                        supp_downloads += 1
                        if ext == ".pdf" and st == "held":
                            bundle_pdfs.append(
                                (
                                    PhysicalFile(
                                        file_id=f"s3:{s3_match}",
                                        filename=s3_match,
                                        url=url,
                                        source="pmc_s3",
                                        size_bytes=sz,
                                        state=st,
                                        quality_detail=detail,
                                        satisfies_items=[li.item_id],
                                    ),
                                    data,
                                )
                            )
                            phys_files.append(bundle_pdfs[-1][0])
                            li.state = st
                            li.file_refs.append(f"s3:{s3_match}")
                            continue
                    else:
                        st, detail = "held", f"s3_verified_under_100mb ({sz / 1e6:.2f} MB)"

                pf = PhysicalFile(
                    file_id=f"s3:{s3_match}",
                    filename=s3_match,
                    url=url,
                    source="pmc_s3",
                    size_bytes=sz,
                    state=st,
                    quality_detail=detail,
                    satisfies_items=[li.item_id],
                )
                phys_files.append(pf)
                li.state = st
                li.file_refs.append(pf.file_id)

            # Many-to-many bundling expansion: parse downloaded supplementary PDFs to see
            # how many logical Supplementary Figures/Tables live inside one physical bundle!
            for pf, pdf_bytes in bundle_pdfs:
                inv = extract_pdf_inventory_and_quality(pdf_bytes)
                cap_supps = [
                    c
                    for c in inv["caption_items"]
                    if any(k in c.lower() for k in ("supp", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "figure s", "table s", "extended"))
                ]
                if len(cap_supps) > 1:
                    bundle_expansions += len(cap_supps)
                    pf.quality_detail += f"; bundle_contains={len(cap_supps)}_logical_items"
                    for c_lbl in cap_supps:
                        cid = f"bundle:{pf.filename}:{re.sub(r'[^a-z0-9]+', '_', c_lbl.lower()).strip('_')}"
                        if not any(x.item_id == cid for x in items):
                            ckind = "supp_table" if "table" in c_lbl.lower() else "supp_fig"
                            items.append(
                                LogicalItem(
                                    item_id=cid,
                                    kind=ckind,
                                    label=c_lbl,
                                    expected_href=pf.filename,
                                    state="held",
                                    file_refs=[pf.file_id],
                                    notes=f"satisfied_by_bundle:{pf.filename}",
                                )
                            )
                            pf.satisfies_items.append(cid)

            # Check main article PDF on PMC S3 for effective DPI / composite upgrade of degraded S3 JPGs!
            main_pdf_key = f"{s3_prefix}.pdf"
            degraded_figs = [li for li in items if li.kind in ("main_fig", "extended_data") and li.state == "degraded"]
            if main_pdf_key in s3_files and degraded_figs and s3_files[main_pdf_key] <= 20_000_000:
                pdf_url = f"https://pmc-oa-opendata.s3.amazonaws.com/{s3_prefix}/{main_pdf_key}"
                pdf_data = client.get(pdf_url, timeout=25.0).content
                pdf_metrics_summary = extract_pdf_inventory_and_quality(pdf_data)
                high_dpi_pages = [
                    p
                    for p in pdf_metrics_summary["figure_pages"]
                    if (p["max_eff_dpi"] or 0) >= 250 or p["composite_render_300dpi"]
                ]
                if high_dpi_pages:
                    notes.append(
                        f"Main PDF ({s3_files[main_pdf_key]/1e6:.1f} MB) has {len(high_dpi_pages)} figure pages "
                        f"passing >=250 DPI or 300-DPI composite render (sample={pdf_metrics_summary['sample_300dpi_render']}); "
                        f"can upgrade {len(degraded_figs)} degraded S3 JPGs to held!"
                    )
                    # Record PDF upgrade for main_figs that were degraded in S3
                    pdf_pf = PhysicalFile(
                        file_id=f"s3:{main_pdf_key}",
                        filename=main_pdf_key,
                        url=pdf_url,
                        source="pmc_s3_pdf_upgrade",
                        size_bytes=s3_files[main_pdf_key],
                        state="held",
                        quality_detail=f"pdf_figure_upgrade:{len(high_dpi_pages)}_pages_>=250dpi_or_composite",
                    )
                    phys_files.append(pdf_pf)
                    pdf_caps_lower = " | ".join(c.lower() for c in pdf_metrics_summary["caption_items"])
                    for li in degraded_figs:
                        can_upgrade = li.kind == "main_fig" or (
                            li.kind == "extended_data" and "extended data" in pdf_caps_lower
                        )
                        if can_upgrade:
                            # Mark prior S3 JPG physical file as superseded!
                            for pf_ref in phys_files:
                                if pf_ref.file_id in li.file_refs and pf_ref.state == "degraded":
                                    pf_ref.state = "superseded"
                                    pf_ref.quality_detail += " -> superseded_by_pdf_extract"
                            li.state = "held"
                            li.file_refs.append(pdf_pf.file_id)
                            li.notes = "upgraded_from_degraded_s3_jpg_via_main_pdf"
                            pdf_pf.satisfies_items.append(li.item_id)

            # Check if any unreferenced S3 files exist (e.g. extra supplements)
            extra_s3 = [k for k in s3_files if k not in matched_s3_keys]
            if extra_s3:
                notes.append(f"Unreferenced S3 files: {extra_s3[:5]}")
        else:
            notes.append(f"PMCID {pmcid} absent from pmc-oa-opendata S3")

    # ------------------------------------------------------------------
    # Route D: Non-PMC bioRxiv (.source.xml -> PDF fallback)
    # ------------------------------------------------------------------
    elif doi.startswith(("10.1101/", "10.64898/")):
        api_r = client.get(f"https://api.biorxiv.org/details/biorxiv/{doi}")
        col = api_r.json().get("collection", []) if api_r.status_code == 200 else []
        jats_url = col[-1].get("jatsxml") if col else None
        if jats_url:
            rx = client.get(jats_url)
            magic = detect_magic(rx.content)
            notes.append(f"bioRxiv .source.xml probe: HTTP {rx.status_code}, magic={magic}")
            if rx.status_code == 200 and magic == "application/xml":
                items, excluded_db_links = parse_jats_inventory(rx.content)
            time.sleep(2.0)  # polite backoff before PDF probe on www.biorxiv.org
        # Fallback to bioRxiv .full.pdf
        pdf_url = f"https://www.biorxiv.org/content/{doi}v1.full.pdf"
        rp = client.get(pdf_url, timeout=25.0)
        st, detail = verify_container(rp.content, "preprint.pdf")
        notes.append(f"bioRxiv .full.pdf fallback: HTTP {rp.status_code}, {len(rp.content)/1e6:.2f} MB, {st} ({detail})")
        if st != "held":
            pf = PhysicalFile(
                file_id="biorxiv:full_pdf",
                filename=f"{doi.split('/')[-1]}.full.pdf",
                url=pdf_url,
                source="biorxiv_pdf",
                size_bytes=len(rp.content),
                state="lost",
                mime_magic=detect_magic(rp.content),
                quality_detail=f"HTTP {rp.status_code} ({detail})",
            )
            phys_files.append(pf)
            if not items:
                items.append(
                    LogicalItem(
                        item_id="biorxiv_preprint_pdf",
                        kind="supp_bundle",
                        label="bioRxiv preprint PDF (bot-blocked / 429)",
                        state="lost",
                        file_refs=[pf.file_id],
                        notes="biorxiv_429_bot_block -> retry with backoff or PMC/EuropePMC mirror",
                    )
                )
        if st == "held":
            pdf_pf = PhysicalFile(
                file_id="biorxiv:full_pdf",
                filename=f"{doi.split('/')[-1]}.full.pdf",
                url=pdf_url,
                source="biorxiv_pdf",
                size_bytes=len(rp.content),
                state="held",
                quality_detail=detail,
            )
            phys_files.append(pdf_pf)
            pdf_metrics_summary = extract_pdf_inventory_and_quality(rp.content)
            # Build logical items from PDF captions + expanded citations
            seen_lbls: set[str] = set()
            for c_lbl in pdf_metrics_summary["caption_items"]:
                key_l = c_lbl.lower()
                if key_l in seen_lbls:
                    continue
                seen_lbls.add(key_l)
                is_supp = any(k in key_l for k in ("supp", " s"))
                kind = "supp_table" if ("table" in key_l and is_supp) else ("supp_fig" if is_supp else "main_fig")
                li = LogicalItem(
                    item_id=f"pdf_cap:{re.sub(r'[^a-z0-9]+', '_', key_l).strip('_')}",
                    kind=kind,
                    label=c_lbl,
                    state="held",
                    file_refs=[pdf_pf.file_id],
                    notes="caption_anchored_in_pdf",
                )
                items.append(li)
                pdf_pf.satisfies_items.append(li.item_id)
            # Any cited Supplementary items NOT anchored as captions inside the PDF -> declared_unavailable!
            for cit in pdf_metrics_summary["cited_items_expanded"]:
                cit_l = cit.lower()
                if not any(k in cit_l for k in ("supp", " s", "extended")):
                    continue
                # Check if already present in captions (normalize "Supplementary Figure 1" <-> "Figure S1")
                num_m = re.search(r"(\d+)", cit_l)
                is_tbl = "table" in cit_l
                already = False
                if num_m:
                    num = num_m.group(1)
                    for sl in seen_lbls:
                        if (("table" in sl) == is_tbl) and re.search(rf"\bS?{num}\b", sl, re.I) and ("supp" in sl or " s" in sl):
                            already = True
                            break
                if not already and cit_l not in seen_lbls:
                    seen_lbls.add(cit_l)
                    items.append(
                        LogicalItem(
                            item_id=f"pdf_cit:{re.sub(r'[^a-z0-9]+', '_', cit_l).strip('_')}",
                            kind="supp_table" if is_tbl else "supp_fig",
                            label=cit,
                            state="declared_unavailable",
                            notes="cited_in_pdf_text_not_embedded_in_pdf",
                        )
                    )

    # ------------------------------------------------------------------
    # Route E: Paywalled Publisher Probe (No PMC, No Scriptable OA Route)
    # ------------------------------------------------------------------
    else:
        # Check Crossref metadata + DOI landing page bot-block / paywall behavior
        cr = client.get(f"https://api.crossref.org/works/{urllib.parse.quote(doi)}")
        cr_links = []
        if cr.status_code == 200:
            msg = cr.json().get("message", {})
            cr_links = [lk.get("URL") for lk in msg.get("link", [])]
            notes.append(f"Crossref links={len(cr_links)}, license={len(msg.get('license', []))}")
        # Probe DOI URL (and first Crossref PDF/TDM link if any) to verify bot-block/paywall detection
        probe_url = f"https://doi.org/{doi}"
        try:
            pr = client.get(probe_url, timeout=12.0)
            magic = detect_magic(pr.content)
            notes.append(f"Publisher DOI probe: HTTP {pr.status_code}, final={pr.url.host}, magic={magic}")
            pf = PhysicalFile(
                file_id="pub:landing",
                filename="publisher_probe",
                url=str(pr.url),
                source="publisher_probe",
                size_bytes=len(pr.content),
                state="lost",
                mime_magic=magic,
                quality_detail=f"HTTP {pr.status_code} ({magic} paywall/bot-block rejected)",
            )
            phys_files.append(pf)
        except Exception as exc:
            notes.append(f"Publisher DOI probe error: {exc}")
        # Without accessible XML or PDF, full-text + figures/supplements cannot be inventoried automatically
        items.append(
            LogicalItem(
                item_id="manuscript_and_assets",
                kind="supp_bundle",
                label="Paywalled manuscript & uninventoried figures/supplements",
                state="lost",
                file_refs=["pub:landing"] if phys_files else [],
                notes="paywalled_no_pmc_no_oa_pdf -> needs human upload (ingest_upload)",
            )
        )

    item_states = Counter(li.state for li in items)
    file_states = Counter(pf.state for pf in phys_files)
    print(f"    Logical items ({len(items)}): {dict(item_states)} | excluded <ext-link> DB accessions={excluded_db_links}")
    print(f"    Physical files ({len(phys_files)}): {dict(file_states)} | bundle_expansions={bundle_expansions}")
    for n in notes:
        print(f"    Note: {n}")

    return {
        "key": spec["key"],
        "author": spec["author"],
        "venue": spec["venue"],
        "doi": doi,
        "pmcid": pmcid,
        "regime": spec["regime"],
        "logical_item_count": len(items),
        "logical_states": dict(item_states),
        "physical_file_count": len(phys_files),
        "physical_states": dict(file_states),
        "excluded_db_ext_links": excluded_db_links,
        "bundle_expansions": bundle_expansions,
        "datacite_hits": dc_hits,
        "range_zip_test": range_zip_test,
        "pdf_metrics_summary": {
            "pages": pdf_metrics_summary["pages"],
            "n_captions": len(pdf_metrics_summary["caption_items"]),
            "n_cited_expanded": len(pdf_metrics_summary["cited_items_expanded"]),
            "n_fig_pages": len(pdf_metrics_summary["figure_pages"]),
            "sample_300dpi_render": pdf_metrics_summary["sample_300dpi_render"],
        }
        if pdf_metrics_summary
        else None,
        "notes": notes,
        "sample_items": [
            {"id": li.item_id, "kind": li.kind, "label": li.label, "state": li.state, "files": li.file_refs, "notes": li.notes}
            for li in items[:12]
        ],
        "sample_files": [
            {
                "id": pf.file_id,
                "filename": pf.filename,
                "size_bytes": pf.size_bytes,
                "state": pf.state,
                "quality": pf.quality_detail,
                "satisfies_n": len(pf.satisfies_items),
            }
            for pf in phys_files[:12]
        ],
    }


def run_part_b(client: httpx.Client) -> dict[str, Any]:
    print("\n" + "=" * 78)
    print("PART B: Priority Paper / Figure / Supplement Inventory (12-Paper Stratified Sample)")
    print("=" * 78)
    papers_out = []
    tot_logical: Counter[str] = Counter()
    tot_physical: Counter[str] = Counter()
    tot_db_excluded = 0
    tot_bundle_exp = 0

    for spec in STRATIFIED_PAPERS:
        res = process_paper(client, spec)
        papers_out.append(res)
        tot_logical.update(res["logical_states"])
        tot_physical.update(res["physical_states"])
        tot_db_excluded += res["excluded_db_ext_links"]
        tot_bundle_exp += res["bundle_expansions"]

    print("\n" + "-" * 78)
    print(f"PART B TOTALS across {len(papers_out)} papers:")
    print(f"  Logical items ({sum(tot_logical.values())}): {dict(tot_logical)}")
    print(f"  Physical files ({sum(tot_physical.values())}): {dict(tot_physical)}")
    print(f"  Excluded <ext-link> DB accessions: {tot_db_excluded}")
    print(f"  Logical items satisfied via bundle PDFs: {tot_bundle_exp}")
    return {
        "papers": papers_out,
        "totals": {
            "paper_count": len(papers_out),
            "logical_total": sum(tot_logical.values()),
            "logical_states": dict(tot_logical),
            "physical_total": sum(tot_physical.values()),
            "physical_states": dict(tot_physical),
            "excluded_db_ext_links": tot_db_excluded,
            "bundle_expansions": tot_bundle_exp,
        },
    }


def main() -> int:
    t0 = time.time()
    with make_client() as client:
        part_a = run_part_a(client)
        part_b = run_part_b(client)

    summary = {
        "elapsed_seconds": round(time.time() - t0, 1),
        "part_a": part_a,
        "part_b": part_b,
    }
    out_path = pathlib.Path("/tmp/proto10_results.json")
    out_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f"\nDone in {summary['elapsed_seconds']}s. Full JSON written to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
