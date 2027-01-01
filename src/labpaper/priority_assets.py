"""Priority figure/supplement curation, non-PMC discovery routes, and bundle expansion."""

from __future__ import annotations

import datetime as dt
import io
import json
import re
import urllib.parse
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper._http import USER_AGENT, RateLimiter, Transport, get_following
from labpaper.keys import article_base, norm_doi, paper_key, safe_name
from labpaper.pmc import DB_ACCESSION_HOST_HINTS, VIDEO_EXTS, parse_jats_assets
from labpaper.tables import PaperTables
from labpaper.text import PdfDependencyError
from labpaper.verify import (
    ZIP_CONTAINER_EXTS,
    detect_magic,
    render_pdf_figure_pages,
    tail_range_zip_inspect,
    verify_asset,
    verify_pdf_quality,
    verify_raster,
)

#: Priority non-video supplement auto-download size cap (100 MiB).
PRIORITY_SUPPLEMENT_CAP_BYTES = 100 * 1024 * 1024

#: Bulk GEO non-video supplement auto-download size cap (10 MiB).
BULK_SUPPLEMENT_CAP_BYTES = 10 * 1024 * 1024

#: Curated DataCite repository allowlist for supplementary files (excludes PDB/GEO/SRA).
DATACITE_REPOSITORY_ALLOWLIST: frozenset[str] = frozenset(
    {
        "figshare",
        "zenodo",
        "dryad",
        "osf",
        "open science framework",
        "mendeley",
        "mendeley data",
        "dataverse",
        "harvard dataverse",
    }
)

#: Maximum span allowed when expanding numeric citation ranges (e.g. ``S1-S40``).
MAX_RANGE_EXPANSION = 40

_DATACITE_DB_EXCLUSIONS: tuple[str, ...] = (
    "rcsb",
    "worldwide protein data bank",
    "wwpdb",
    "pdb",
    "ncbi",
    "arrayexpress",
    "uniprot",
    "proteomexchange",
    "genbank",
    "ena",
)

_MIME_TO_EXT: Mapping[str, str] = {
    "image/tiff": ".tif",
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "application/pdf": ".pdf",
}

_CONTENT_DISPOSITION_RE = re.compile(r'filename="?([^";\r\n]+)"?', re.IGNORECASE)

_CAPTION_RE = re.compile(
    r"^(?:Extended\s+Data\s+Fig(?:ure)?\.?\s*\d+|"
    r"Supplementary\s+(?:Fig(?:ure)?|Table|Data|Movie|Video|File)\.?\s*S?\d+|"
    r"Fig(?:ure)?\.?\s*S?\d+|Table\s*S?\d+)\b",
    re.IGNORECASE | re.MULTILINE,
)

_RANGE_CITATION_RE = re.compile(
    r"\b(Supplementary\s+Figures?|Supplementary\s+Tables?|Extended\s+Data\s+Figs?\.?|"
    r"Figures?|Figs?\.?|Tables?)\s+"
    r"(S?\d+(?:\s*(?:[-\u2013\u2014]|to)\s*S?\d+|\s*,\s*S?\d+)*)",
    re.IGNORECASE,
)

_RANGE_TOKEN_RE = re.compile(
    r"(S?)(\d+)\s*(?:[-\u2013\u2014]|to)\s*(S?)(\d+)|(S?)(\d+)",
    re.IGNORECASE,
)

_TABLE_EXTS = frozenset({".xlsx", ".xls", ".csv", ".tsv", ".tab"})
_BUNDLE_SUPP_HINTS = (
    "supp",
    "figure s",
    "table s",
    "extended data",
)


@dataclass(frozen=True, slots=True)
class PdfInventoryResult:
    """Deterministic caption anchors and expanded citation references extracted from a PDF."""

    caption_items: tuple[str, ...]
    cited_items: tuple[str, ...]


def _normalize_label(raw: str) -> str:
    collapsed = re.sub(r"\s+", " ", raw).strip().rstrip(".")
    return re.sub(r"\bFig\.?(?=\s)", "Figure", collapsed, flags=re.IGNORECASE)


def _canonical_label_key(label: str) -> str:
    """Return a canonical comparison key bridging ``Fig. S1`` / ``Supplementary Figure S1``."""
    norm = _normalize_label(label).lower()
    norm = re.sub(r"\bsupplementary\s+figure\s+s?(\d+)\b", r"supp_fig_\1", norm)
    norm = re.sub(r"\bfigure\s+s(\d+)\b", r"supp_fig_\1", norm)
    norm = re.sub(r"\bsupplementary\s+table\s+s?(\d+)\b", r"supp_table_\1", norm)
    norm = re.sub(r"\btable\s+s(\d+)\b", r"supp_table_\1", norm)
    norm = re.sub(r"\bextended\s+data\s+figure\s+(\d+)\b", r"extended_data_\1", norm)
    norm = re.sub(r"\bfigure\s+(\d+)\b", r"main_fig_\1", norm)
    return re.sub(r"[^a-z0-9]+", "_", norm).strip("_")


def expand_ranges(prefix: str, spec: str) -> list[str]:
    """Expand a citation number list/range such as ``S1-S4, S6`` under a 40-item cap.

    Parameters
    ----------
    prefix : str
        Normalized label prefix (e.g. ``"Figure"``, ``"Supplementary Table"``).
    spec : str
        Numeric list or range expression extracted from manuscript text.

    Returns
    -------
    list of str
        Expanded labels in document order.
    """
    out: list[str] = []
    for s1, n1, s2, n2, s0, n0 in _RANGE_TOKEN_RE.findall(spec):
        if n1 and n2:
            start, end = int(n1), int(n2)
            s_pref = (s1 or s2).upper()
            if 0 < start <= end <= start + MAX_RANGE_EXPANSION:
                for num in range(start, end + 1):
                    out.append(f"{prefix} {s_pref}{num}")
        elif n0:
            out.append(f"{prefix} {s0.upper()}{int(n0)}")
    return out


def _pdf_bytes_to_text(pdf_bytes: bytes) -> str:
    try:
        import pymupdf
    except ImportError as exc:
        raise PdfDependencyError(
            "PDF caption extraction requires the optional PDF extra: install 'liulab-paper[pdf]'"
        ) from exc
    try:
        doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
    except Exception:
        return ""
    try:
        return "\n".join(str(page.get_text("text")) for page in doc)
    finally:
        doc.close()


def extract_pdf_captions_and_citations(pdf_bytes_or_text: bytes | str) -> PdfInventoryResult:
    """Extract caption-anchored items and range-expanded citations from PDF bytes or text.

    Parameters
    ----------
    pdf_bytes_or_text : bytes or str
        Raw PDF bytes (lazy-parsed via ``pymupdf``) or extracted plain text.

    Returns
    -------
    PdfInventoryResult
        Deduplicated caption anchors (document order) and sorted expanded citation labels.
    """
    text = (
        _pdf_bytes_to_text(pdf_bytes_or_text)
        if isinstance(pdf_bytes_or_text, bytes)
        else pdf_bytes_or_text
    )
    captions: dict[str, str] = {}
    cited: set[str] = set()

    for match in _CAPTION_RE.finditer(text):
        norm = _normalize_label(match.group(0))
        captions.setdefault(norm.lower(), norm)

    for match in _RANGE_CITATION_RE.finditer(text):
        head = match.group(1).lower()
        spec = match.group(2)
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
            cited.add(expanded)

    return PdfInventoryResult(
        caption_items=tuple(captions.values()),
        cited_items=tuple(sorted(cited)),
    )


def _classify_bundle_label(label: str) -> str:
    low = label.lower()
    if "extended data" in low:
        return "extended_data"
    if "table" in low:
        return "supp_table"
    if "movie" in low or "video" in low:
        return "supp_movie"
    if "data" in low:
        return "supp_data"
    if "fig" in low:
        return "supp_fig"
    return "supp_file"


def _classify_zip_member(member_name: str) -> str:
    low = member_name.lower()
    ext = Path(member_name).suffix.lower()
    if ext in VIDEO_EXTS or "movie" in low or "video" in low:
        return "supp_movie"
    if ext in _TABLE_EXTS or "table" in low:
        return "supp_table"
    if "fig" in low:
        return "supp_fig"
    return "supp_data"


def expand_bundle_items(
    tables: PaperTables,
    paper: str,
    physical_file_name: str,
    bundle_bytes: bytes,
    *,
    file_kind: str = "supplement",
) -> list[str]:
    """Expand a bundled supplementary PDF or ZIP into M:N logical items satisfied by one file.

    Parses captions from bundled PDFs (such as ``MOESM1_ESM.pdf`` or ``sapp.pdf``) or member
    entries from ZIP archives, updates matching pre-existing ``paper_items`` rows (preventing
    false ``lost``/``declared_unavailable`` alerts), creates missing logical items as
    ``held``, and links every covered item to ``physical_file_name`` in ``paper_item_files``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    physical_file_name : str
        Stored ``files.name`` of the physical bundle file.
    bundle_bytes : bytes
        Uncompressed bytes of the downloaded bundle PDF or ZIP archive.
    file_kind : str
        Physical file kind in ``files`` (default ``"supplement"``).

    Returns
    -------
    list of str
        Logical ``item_id`` values satisfied by ``physical_file_name``.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    magic = detect_magic(bundle_bytes)
    discovered: list[tuple[str, str, str]] = []  # (label, item_type, discovered_from)

    if magic == "application/pdf":
        inv = extract_pdf_captions_and_citations(bundle_bytes)
        for cap in inv.caption_items:
            low = cap.lower()
            if any(hint in low for hint in _BUNDLE_SUPP_HINTS):
                discovered.append((cap, _classify_bundle_label(cap), "bundle_pdf"))
    elif magic == "application/zip":
        try:
            with zipfile.ZipFile(io.BytesIO(bundle_bytes)) as zf:
                for member in zf.namelist():
                    if member.endswith("/") or member.startswith("__MACOSX/"):
                        continue
                    base = Path(member).name
                    if not base or base.startswith("."):
                        continue
                    discovered.append((member, _classify_zip_member(member), "bundle_zip"))
        except zipfile.BadZipFile:
            return []

    if not discovered:
        return []

    existing_by_canon: dict[str, dict[str, object]] = {}
    for row in tables.items:
        if row["paper"] != key:
            continue
        lbl = row.get("label")
        if isinstance(lbl, str) and lbl:
            existing_by_canon[_canonical_label_key(lbl)] = row

    satisfied: list[str] = []
    seen: set[str] = set()
    for label, item_type, discovered_from in discovered:
        canon = _canonical_label_key(label)
        existing = existing_by_canon.get(canon)
        if existing is not None:
            item_id = str(existing["item_id"])
            tables.put_item(
                {
                    **existing,
                    "state": "held",
                    "href": existing.get("href") or physical_file_name,
                    "note": f"satisfied_by_bundle:{physical_file_name}",
                }
            )
        else:
            slug = re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_") or "item"
            item_id = f"bundle:{physical_file_name}:{slug}"
            tables.put_item(
                {
                    "paper": key,
                    "item_id": item_id,
                    "item_type": item_type,
                    "label": label,
                    "caption": None,
                    "state": "held",
                    "href": physical_file_name,
                    "discovered_from": discovered_from,
                    "note": f"satisfied_by_bundle:{physical_file_name}",
                }
            )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": file_kind,
                "file_name": physical_file_name,
                "role": "bundle_member",
            }
        )
        if item_id not in seen:
            seen.add(item_id)
            satisfied.append(item_id)

    return satisfied


def _supersede_item_files(
    tables: PaperTables,
    key: str,
    item_id: str,
    new_file_kind: str,
    new_file_name: str,
) -> list[str]:
    linked_names = {
        (str(lnk["file_kind"]), str(lnk["file_name"]))
        for lnk in tables.item_files
        if lnk["paper"] == key and lnk["item_id"] == item_id
    }
    superseded: list[str] = []
    for row in list(tables.files):
        if row["paper"] != key:
            continue
        pair = (str(row["kind"]), str(row["name"]))
        if pair in linked_names and pair != (new_file_kind, new_file_name):
            tables.put_file(
                {
                    **row,
                    "state": "superseded",
                    "superseded_by": new_file_name,
                }
            )
            superseded.append(str(row["name"]))
    return superseded


def upgrade_degraded_figures(
    tables: PaperTables,
    paper: str,
    pdf_bytes: bytes,
    today: dt.date,
    *,
    dpi: int = 300,
) -> list[str]:
    """Upgrade degraded standalone figures (both ``main_fig`` and ``extended_data``) from a PDF.

    Verifies that ``pdf_bytes`` passes PDF quality checks, renders pages carrying matching
    main-figure or Extended Data captions at ``dpi`` (default 300 DPI), stores verified PNGs
    as ``held``, updates ``paper_items`` to ``held``, and marks replaced low-resolution copies
    ``superseded`` with ``superseded_by`` pointing to the rendered filename.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    pdf_bytes : bytes
        Article PDF bytes containing full-resolution or composite figure pages.
    today : datetime.date
        UTC date stamped on upgraded physical file records.
    dpi : int
        Target rasterization DPI (default 300).

    Returns
    -------
    list of str
        Logical ``item_id`` values upgraded from ``degraded`` to ``held``.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    report = verify_pdf_quality(pdf_bytes)
    if report.state != "held":
        return []

    degraded_items = [
        row
        for row in tables.items
        if row["paper"] == key
        and row.get("item_type") in ("main_fig", "extended_data")
        and row.get("state") == "degraded"
    ]
    if not degraded_items:
        return []

    rendered = render_pdf_figure_pages(pdf_bytes, dpi=dpi)
    if not rendered:
        return []
    rendered_by_canon = {
        _canonical_label_key(label): (label, png_bytes) for label, png_bytes in rendered.items()
    }

    upgraded: list[str] = []
    for item in degraded_items:
        item_id = str(item["item_id"])
        raw_label = str(item.get("label") or item_id)
        match = rendered_by_canon.get(_canonical_label_key(raw_label))
        if match is None:
            continue
        rendered_label, png_bytes = match
        ver = verify_raster(png_bytes)
        if ver.state != "held":
            continue
        safe_slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", item_id).strip("_") or "fig"
        new_name = f"{safe_slug}_{dpi}dpi.png"
        tables.write_file(
            key,
            "figure",
            new_name,
            png_bytes,
            tier="pmc",
            state="held",
            source="pdf_composite_render",
            label=item.get("label") or rendered_label,
            caption=item.get("caption"),
            fetched=today,
            width=ver.width,
            height=ver.height,
            effective_dpi=float(dpi),
            mime=ver.mime,
            note=f"upgraded_from_pdf_{dpi}dpi",
        )
        _supersede_item_files(tables, key, item_id, "figure", new_name)
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": "figure",
                "file_name": new_name,
                "role": "upgrade",
            }
        )
        tables.put_item(
            {
                **item,
                "state": "held",
                "note": f"upgraded_from_pdf_{dpi}dpi",
            }
        )
        upgraded.append(item_id)

    return upgraded


@dataclass(frozen=True, slots=True)
class RouteResult:
    """Summary of one non-PMC discovery and fetch route execution."""

    paper_key: str
    route: str
    held_items: int = 0
    degraded_items: int = 0
    deferred_items: int = 0
    unavailable_items: int = 0
    lost_items: int = 0
    upgraded_items: int = 0


@dataclass(frozen=True, slots=True)
class DataCiteSupplement:
    """One allowlisted ``IsSupplementTo`` repository link discovered via DataCite."""

    doi: str
    publisher: str
    repository: str
    relations: tuple[str, ...]
    resource_type: str | None
    url: str | None


def _as_dict(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _http_request(
    transport: Transport,
    limiter: RateLimiter,
    method: str,
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    timeout: float = 30.0,
) -> tuple[int, bytes, dict[str, str]]:
    req_headers = {"User-Agent": USER_AGENT, **dict(headers or {})}
    with (
        limiter.turn(),
        get_following(transport, url, method=method, headers=req_headers, timeout=timeout) as (
            _,
            resp,
        ),
    ):
        body = resp.read()
        resp_headers = {
            name: val
            for name in (
                "content-type",
                "content-length",
                "content-range",
                "content-disposition",
                "accept-ranges",
                "etag",
            )
            if (val := resp.getheader(name)) is not None
        }
        return resp.status, body, resp_headers


def _cap_for_paper(tables: PaperTables, key: str, override: int | None) -> int:
    if override is not None:
        return override
    row = tables.papers.get(key, {})
    return PRIORITY_SUPPLEMENT_CAP_BYTES if row.get("priority") else BULK_SUPPLEMENT_CAP_BYTES


def _parse_content_range_total(header: str | None) -> int | None:
    if not header or "/" not in header:
        return None
    tail = header.rsplit("/", 1)[-1].strip()
    return int(tail) if tail.isdigit() else None


def _parse_content_disposition_filename(header: str | None) -> str | None:
    if not header:
        return None
    match = _CONTENT_DISPOSITION_RE.search(header)
    if not match:
        return None
    name = Path(match.group(1).strip()).name
    return name if safe_name(name) else None


def _find_matching_item(
    tables: PaperTables,
    key: str,
    item_id: str,
    label: str | None,
) -> dict[str, Any] | None:
    canon = _canonical_label_key(label) if label else ""
    for row in tables.items:
        if row["paper"] != key:
            continue
        if row["item_id"] == item_id:
            return row
        existing_lbl = row.get("label")
        if canon and isinstance(existing_lbl, str) and _canonical_label_key(existing_lbl) == canon:
            return row
    return None


def _walk_elife_assets(
    node: Any,
    figures: list[dict[str, Any]],
    supplements: list[dict[str, Any]],
) -> None:
    if isinstance(node, dict):
        node_type = node.get("type")
        if node_type == "figure" and isinstance(node.get("assets"), list):
            for asset in node["assets"]:
                if isinstance(asset, dict):
                    figures.append(asset)
        elif node_type in ("table", "file") and isinstance(node.get("uri"), str):
            supplements.append(node)
        for val in node.values():
            _walk_elife_assets(val, figures, supplements)
    elif isinstance(node, list):
        for elem in node:
            _walk_elife_assets(elem, figures, supplements)


def fetch_elife_assets(
    tables: PaperTables,
    paper: str,
    elife_id: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    timeout: float = 30.0,
) -> RouteResult:
    """Fetch full-resolution IIIF figures and CDN supplements from the eLife REST API.

    Upgrades any degraded standalone PMC S3 figures matching an eLife figure item and marks
    replaced copies ``superseded``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    elife_id : str
        Numeric eLife article ID (e.g. ``"90001"``).
    transport : Transport
        HTTP transport for eLife REST, IIIF, and CDN calls.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    supplement_max_bytes : int, optional
        Override non-video supplement download size cap in bytes.
    timeout : float
        Per-request socket timeout in seconds.

    Returns
    -------
    RouteResult
        Counts of held, degraded, deferred, lost, and upgraded items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    cap_bytes = _cap_for_paper(tables, key, supplement_max_bytes)
    article_url = f"https://api.elifesciences.org/articles/{elife_id}"
    status, body, _ = _http_request(transport, limiter, "GET", article_url, timeout=timeout)
    if status != 200:
        return RouteResult(paper_key=key, route="elife", lost_items=1)
    try:
        payload = json.loads(body.decode("utf-8"))
    except ValueError:
        return RouteResult(paper_key=key, route="elife", lost_items=1)

    figures: list[dict[str, Any]] = []
    supplements: list[dict[str, Any]] = []
    _walk_elife_assets(payload, figures, supplements)

    held = degraded = deferred = lost = upgraded = 0

    for idx, asset in enumerate(figures, start=1):
        aid = str(asset.get("id") or f"elife_fig_{idx}")
        label = str(asset.get("label") or aid).strip().rstrip(".")
        image = _as_dict(asset.get("image"))
        iiif_uri = str(image.get("uri") or "")
        if not iiif_uri:
            continue
        full_url = f"{iiif_uri.rstrip('/')}/full/full/0/default.jpg"
        f_status, img_bytes, _ = _http_request(transport, limiter, "GET", full_url, timeout=timeout)
        if f_status != 200:
            lost += 1
            continue
        ver = verify_raster(img_bytes)
        if ver.state == "lost":
            lost += 1
            continue

        item_type = "supp_fig" if "supplement" in label.lower() else "main_fig"
        existing = _find_matching_item(tables, key, aid, label)
        target_item_id = str(existing["item_id"]) if existing is not None else aid
        was_degraded = existing is not None and existing.get("state") == "degraded"

        safe_slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", aid).strip("_") or f"fig_{idx}"
        fname = f"elife_{elife_id}_{safe_slug}_iiif.jpg"
        tables.write_file(
            key,
            "figure",
            fname,
            img_bytes,
            tier="host",
            state=ver.state,
            source="elife_iiif",
            url=full_url,
            label=label,
            fetched=today,
            width=ver.width,
            height=ver.height,
            mime=ver.mime,
        )
        superseded = _supersede_item_files(tables, key, target_item_id, "figure", fname)
        tables.put_item(
            {
                "paper": key,
                "item_id": target_item_id,
                "item_type": existing["item_type"] if existing is not None else item_type,
                "label": label,
                "caption": existing.get("caption") if existing is not None else None,
                "state": ver.state,
                "href": full_url,
                "discovered_from": "elife_api",
                "note": "upgraded_from_elife_iiif" if (was_degraded or superseded) else None,
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": target_item_id,
                "file_kind": "figure",
                "file_name": fname,
                "role": "upgrade" if (was_degraded or superseded) else "primary",
            }
        )
        if ver.state == "held":
            held += 1
            if was_degraded or superseded:
                upgraded += 1
        else:
            degraded += 1

    for idx, supp in enumerate(supplements, start=1):
        sid = str(supp.get("id") or f"elife_supp_{idx}")
        label = str(supp.get("label") or supp.get("title") or sid)
        uri = str(supp["uri"])
        fname = Path(urllib.parse.urlsplit(uri).path).name or f"{sid}.bin"
        if not safe_name(fname):
            fname = f"elife_{elife_id}_{idx}.bin"
        ext = Path(fname).suffix.lower()

        h_status, _, h_headers = _http_request(transport, limiter, "HEAD", uri, timeout=timeout)
        raw_len = h_headers.get("content-length") or "0"
        declared_size = int(raw_len) if raw_len.isdigit() else 0

        if ext in VIDEO_EXTS or (declared_size > cap_bytes):
            members: list[str] | None = None
            if declared_size > cap_bytes and ext in ZIP_CONTAINER_EXTS:
                inspected = tail_range_zip_inspect(uri, transport, timeout=timeout)
                if inspected is not None:
                    members = [m.name for m in inspected]
            reason = "video" if ext in VIDEO_EXTS else f"size>{cap_bytes}"
            tables.put_file(
                {
                    "paper": key,
                    "kind": "supplement",
                    "name": fname,
                    "path": None,
                    "size": declared_size or None,
                    "url": uri,
                    "tier": "host",
                    "label": label,
                    "state": "cataloged_deferred",
                    "source": "elife_cdn",
                    "note": reason,
                    "archive_members": members,
                }
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": sid,
                    "item_type": "supp_movie" if ext in VIDEO_EXTS else "supp_data",
                    "label": label,
                    "state": "cataloged_deferred",
                    "href": uri,
                    "discovered_from": "elife_api",
                    "note": reason,
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": sid,
                    "file_kind": "supplement",
                    "file_name": fname,
                    "role": "deferred",
                }
            )
            deferred += 1
            continue

        if h_status >= 400 and h_status != 405:
            lost += 1
            continue
        g_status, data, _ = _http_request(transport, limiter, "GET", uri, timeout=timeout)
        if g_status != 200:
            lost += 1
            continue
        ver = verify_asset(data, fname, "supplement")
        if ver.state == "lost":
            lost += 1
            continue
        tables.write_file(
            key,
            "supplement",
            fname,
            data,
            tier="host",
            state=ver.state,
            source="elife_cdn",
            url=uri,
            label=label,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": sid,
                "item_type": _classify_zip_member(fname),
                "label": label,
                "state": ver.state,
                "href": uri,
                "discovered_from": "elife_api",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": sid,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, data, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route="elife",
        held_items=held,
        degraded_items=degraded,
        deferred_items=deferred,
        lost_items=lost,
        upgraded_items=upgraded,
    )


def fetch_plos_assets(
    tables: PaperTables,
    paper: str,
    doi: str,
    journal_slug: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    timeout: float = 30.0,
) -> RouteResult:
    """Fetch PLOS JATS XML, ``size=original`` figures, and supplements via 1 KB ``Range`` probes.

    PLOS rejects ``HTTP HEAD`` with 403, so every asset probe uses ``GET`` with
    ``Range: bytes=0-1023`` instead of ``HEAD``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    doi : str
        PLOS article DOI (e.g. ``"10.1371/journal.pbio.2006001"``).
    journal_slug : str
        PLOS journal path slug (e.g. ``"plosbiology"``, ``"plosone"``).
    transport : Transport
        HTTP transport for PLOS requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    supplement_max_bytes : int, optional
        Override non-video supplement download size cap in bytes.
    timeout : float
        Per-request socket timeout in seconds.

    Returns
    -------
    RouteResult
        Counts of held, degraded, deferred, unavailable, and lost items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    cap_bytes = _cap_for_paper(tables, key, supplement_max_bytes)
    norm = norm_doi(doi)
    jats_url = f"https://journals.plos.org/{journal_slug}/article/file?id={norm}&type=manuscript"
    status, xml_bytes, _ = _http_request(transport, limiter, "GET", jats_url, timeout=timeout)
    if status != 200 or detect_magic(xml_bytes) != "application/xml":
        return RouteResult(paper_key=key, route="plos", lost_items=1)

    tables.write_file(
        key,
        "xml",
        f"{article_base(key)}.xml",
        xml_bytes,
        tier="host",
        state="held",
        source="plos",
        url=jats_url,
        fetched=today,
        mime="application/xml",
    )

    held = degraded = deferred = unavailable = lost = 0
    for asset in parse_jats_assets(xml_bytes):
        href = asset.href or ""
        if not href.startswith("info:doi/"):
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "declared_unavailable",
                    "href": asset.href,
                    "discovered_from": "plos_jats",
                }
            )
            unavailable += 1
            continue

        asset_doi = href.removeprefix("info:doi/")
        if asset.kind == "figure":
            fig_url = (
                f"https://journals.plos.org/{journal_slug}/article/figure/image"
                f"?size=original&id={asset_doi}"
            )
            p_status, p_head, _ = _http_request(
                transport,
                limiter,
                "GET",
                fig_url,
                headers={"Range": "bytes=0-1023"},
                timeout=timeout,
            )
            p_magic = detect_magic(p_head)
            if p_status not in (200, 206) or not p_magic.startswith("image/"):
                lost += 1
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "lost",
                        "href": fig_url,
                        "discovered_from": "plos_jats",
                        "note": f"probe_failed:{p_status}:{p_magic}",
                    }
                )
                continue

            g_status, img_bytes, _ = _http_request(
                transport, limiter, "GET", fig_url, timeout=timeout
            )
            ver = verify_raster(img_bytes) if g_status == 200 else verify_raster(b"")
            if ver.state == "lost":
                lost += 1
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "lost",
                        "href": fig_url,
                        "discovered_from": "plos_jats",
                        "note": ver.reason,
                    }
                )
                continue

            base_stem = asset_doi.rsplit("/", 1)[-1]
            ext = _MIME_TO_EXT.get(ver.mime or p_magic, ".tif")
            fname = base_stem if Path(base_stem).suffix.lower() == ext else f"{base_stem}{ext}"
            tables.write_file(
                key,
                "figure",
                fname,
                img_bytes,
                tier="host",
                state=ver.state,
                source="plos_original",
                url=fig_url,
                label=asset.label,
                caption=asset.caption,
                fetched=today,
                width=ver.width,
                height=ver.height,
                mime=ver.mime,
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": ver.state,
                    "href": fig_url,
                    "discovered_from": "plos_jats",
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "file_kind": "figure",
                    "file_name": fname,
                    "role": "primary",
                }
            )
            if ver.state == "held":
                held += 1
            else:
                degraded += 1
            continue

        supp_url = (
            f"https://journals.plos.org/{journal_slug}/article/file"
            f"?type=supplementary&id={asset_doi}"
        )
        p_status, p_head, p_headers = _http_request(
            transport,
            limiter,
            "GET",
            supp_url,
            headers={"Range": "bytes=0-1023"},
            timeout=timeout,
        )
        if p_status not in (200, 206) or detect_magic(p_head) == "text/html_bot_block":
            lost += 1
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "lost",
                    "href": supp_url,
                    "discovered_from": "plos_jats",
                    "note": f"probe_failed:{p_status}",
                }
            )
            continue

        fname = (
            _parse_content_disposition_filename(p_headers.get("content-disposition"))
            or asset_doi.rsplit("/", 1)[-1]
        )
        ext = Path(fname).suffix.lower()
        total_size = _parse_content_range_total(p_headers.get("content-range")) or len(p_head)
        if asset.item_type == "supp_movie" or ext in VIDEO_EXTS or total_size > cap_bytes:
            reason = (
                "video"
                if (asset.item_type == "supp_movie" or ext in VIDEO_EXTS)
                else f"size>{cap_bytes}"
            )
            tables.put_file(
                {
                    "paper": key,
                    "kind": "supplement",
                    "name": fname,
                    "path": None,
                    "size": total_size,
                    "url": supp_url,
                    "tier": "host",
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "cataloged_deferred",
                    "source": "plos_supp",
                    "note": reason,
                }
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "cataloged_deferred",
                    "href": supp_url,
                    "discovered_from": "plos_jats",
                    "note": reason,
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "file_kind": "supplement",
                    "file_name": fname,
                    "role": "deferred",
                }
            )
            deferred += 1
            continue

        g_status, data, _ = _http_request(transport, limiter, "GET", supp_url, timeout=timeout)
        ver = (
            verify_asset(data, fname, "supplement")
            if g_status == 200
            else verify_asset(b"", fname, "supplement")
        )
        if ver.state == "lost":
            lost += 1
            continue
        tables.write_file(
            key,
            "supplement",
            fname,
            data,
            tier="host",
            state=ver.state,
            source="plos_supp",
            url=supp_url,
            label=asset.label,
            caption=asset.caption,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": asset.item_id,
                "item_type": asset.item_type,
                "label": asset.label,
                "caption": asset.caption,
                "state": ver.state,
                "href": supp_url,
                "discovered_from": "plos_jats",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": asset.item_id,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, data, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route="plos",
        held_items=held,
        degraded_items=degraded,
        deferred_items=deferred,
        unavailable_items=unavailable,
        lost_items=lost,
    )


def fetch_biorxiv_assets(
    tables: PaperTables,
    paper: str,
    doi: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    pmcid: str | None = None,
    timeout: float = 30.0,
) -> RouteResult:
    """Fetch bioRxiv preprint full text via PMC/EuropePMC first, falling back to paced ``.full.pdf``.

    Supports ``10.1101/`` and ``10.64898/`` DOIs. Checks EuropePMC for a mirrored ``pmcid`` and
    full-text JATS XML before touching ``biorxiv.org``, and rejects HTTP 429 HTML bot blocks.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    doi : str
        bioRxiv preprint DOI.
    transport : Transport
        HTTP transport for EuropePMC and bioRxiv requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    pmcid : str, optional
        Known PMCID for the preprint if already resolved.
    timeout : float
        Per-request socket timeout in seconds.

    Returns
    -------
    RouteResult
        Result recording the winning route (``"europepmc"``, ``"biorxiv_pdf"``, or
        ``"biorxiv_blocked"`` / ``"biorxiv_failed"``).
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    norm = norm_doi(doi)

    resolved_pmcid = pmcid
    if not resolved_pmcid:
        query = urllib.parse.urlencode(
            {"query": f'DOI:"{norm}"', "format": "json", "resultType": "core"}
        )
        epmc_search = f"https://www.ebi.ac.uk/europepmc/webservices/rest/search?{query}"
        s_status, s_body, _ = _http_request(transport, limiter, "GET", epmc_search, timeout=timeout)
        if s_status == 200:
            try:
                s_json = json.loads(s_body.decode("utf-8"))
                results = (s_json.get("resultList") or {}).get("result") or []
                for entry in results:
                    if isinstance(entry, dict) and entry.get("pmcid"):
                        resolved_pmcid = str(entry["pmcid"])
                        break
            except ValueError:
                pass

    if resolved_pmcid:
        epmc_xml_url = (
            f"https://www.ebi.ac.uk/europepmc/webservices/rest/{resolved_pmcid}/fullTextXML"
        )
        x_status, x_bytes, _ = _http_request(
            transport, limiter, "GET", epmc_xml_url, timeout=timeout
        )
        if (
            x_status == 200
            and verify_asset(x_bytes, f"{article_base(key)}.xml", "xml").state == "held"
        ):
            tables.write_file(
                key,
                "xml",
                f"{article_base(key)}.xml",
                x_bytes,
                tier="pmc",
                state="held",
                source="europepmc",
                url=epmc_xml_url,
                fetched=today,
                mime="application/xml",
            )
            unavailable = 0
            for asset in parse_jats_assets(x_bytes):
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "declared_unavailable",
                        "href": asset.href,
                        "discovered_from": "europepmc_jats",
                    }
                )
                unavailable += 1
            return RouteResult(
                paper_key=key,
                route="europepmc",
                held_items=1,
                unavailable_items=unavailable,
            )

    # Fallback: paced bioRxiv metadata API + .full.pdf.
    version = "1"
    meta_url = f"https://api.biorxiv.org/details/biorxiv/{norm}"
    m_status, m_body, _ = _http_request(transport, limiter, "GET", meta_url, timeout=timeout)
    if m_status == 200:
        try:
            coll = json.loads(m_body.decode("utf-8")).get("collection") or []
            if coll and isinstance(coll[-1], dict) and coll[-1].get("version"):
                version = str(coll[-1]["version"])
        except ValueError:
            pass

    pdf_url = f"https://www.biorxiv.org/content/{norm}v{version}.full.pdf"
    p_status, p_bytes, _ = _http_request(transport, limiter, "GET", pdf_url, timeout=timeout)
    magic = detect_magic(p_bytes)
    if p_status == 429 or magic in ("text/html_bot_block", "application/xml_error"):
        limiter.halve()
        tables.attempt(
            {
                "paper": key,
                "tier": "host",
                "date": today,
                "outcome": "blocked",
                "detail": f"biorxiv:{p_status}:{magic}",
            }
        )
        return RouteResult(paper_key=key, route="biorxiv_blocked", lost_items=1)

    pdf_name = f"{article_base(key)}.pdf"
    ver = (
        verify_asset(p_bytes, pdf_name, "pdf")
        if p_status == 200
        else verify_asset(b"", pdf_name, "pdf")
    )
    if ver.state != "held":
        return RouteResult(paper_key=key, route="biorxiv_failed", lost_items=1)

    tables.write_file(
        key,
        "pdf",
        pdf_name,
        p_bytes,
        tier="host",
        state="held",
        source="biorxiv",
        url=pdf_url,
        fetched=today,
        mime="application/pdf",
    )
    inv = extract_pdf_captions_and_citations(p_bytes)
    caption_canon = {_canonical_label_key(c) for c in inv.caption_items}
    held = 0
    unavailable = 0
    for cap in inv.caption_items:
        item_id = _canonical_label_key(cap)
        tables.put_item(
            {
                "paper": key,
                "item_id": item_id,
                "item_type": _classify_bundle_label(cap)
                if ("supp" in cap.lower() or "extended" in cap.lower() or " s" in cap.lower())
                else "main_fig",
                "label": cap,
                "state": "held",
                "href": pdf_name,
                "discovered_from": "biorxiv_pdf",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": "pdf",
                "file_name": pdf_name,
                "role": "caption_anchor",
            }
        )
        held += 1
    for cited in inv.cited_items:
        canon = _canonical_label_key(cited)
        if canon in caption_canon:
            continue
        if not ("supp" in cited.lower() or " s" in cited.lower() or "extended" in cited.lower()):
            continue
        tables.put_item(
            {
                "paper": key,
                "item_id": canon,
                "item_type": _classify_bundle_label(cited),
                "label": cited,
                "state": "declared_unavailable",
                "discovered_from": "biorxiv_pdf_citation",
            }
        )
        unavailable += 1

    return RouteResult(
        paper_key=key,
        route="biorxiv_pdf",
        held_items=held,
        unavailable_items=unavailable,
    )


def _match_datacite_repository(publisher: str, url: str | None) -> str | None:
    combined = f"{publisher} {url or ''}".lower()
    if any(excl in combined for excl in _DATACITE_DB_EXCLUSIONS):
        return None
    if any(hint in combined for hint in DB_ACCESSION_HOST_HINTS):
        return None
    for repo in sorted(DATACITE_REPOSITORY_ALLOWLIST, key=len, reverse=True):
        if repo in combined:
            if "figshare" in repo:
                return "figshare"
            if "zenodo" in repo:
                return "zenodo"
            if "dryad" in repo:
                return "dryad"
            if "osf" in repo or "open science framework" in repo:
                return "osf"
            if "mendeley" in repo:
                return "mendeley"
            if "dataverse" in repo:
                return "dataverse"
            return repo
    return None


def discover_datacite_supplements(
    doi: str,
    transport: Transport,
    limiter: RateLimiter,
    *,
    timeout: float = 30.0,
) -> list[DataCiteSupplement]:
    """Discover allowlisted ``IsSupplementTo`` repository records for ``doi`` via DataCite.

    Filters strictly to ``relationType == "IsSupplementTo"`` records hosted on
    :data:`DATACITE_REPOSITORY_ALLOWLIST`, excluding database accessions such as Worldwide PDB
    (``rcsb.org``), GEO, and SRA.

    Parameters
    ----------
    doi : str
        Article DOI to query.
    transport : Transport
        HTTP transport for DataCite API requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    timeout : float
        Per-request socket timeout in seconds.

    Returns
    -------
    list of DataCiteSupplement
        Allowlisted supplementary repository records in API order.
    """
    norm = norm_doi(doi)
    query = urllib.parse.urlencode(
        {"query": f"relatedIdentifiers.relatedIdentifier:{norm}", "page[size]": "25"}
    )
    url = f"https://api.datacite.org/dois?{query}"
    status, body, _ = _http_request(transport, limiter, "GET", url, timeout=timeout)
    if status != 200:
        return []
    try:
        data = json.loads(body.decode("utf-8")).get("data") or []
    except ValueError:
        return []

    hits: list[DataCiteSupplement] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        attrs = _as_dict(entry.get("attributes"))
        related = attrs.get("relatedIdentifiers") or []
        matching_rels = [
            str(ri.get("relationType"))
            for ri in related
            if isinstance(ri, dict)
            and norm in str(ri.get("relatedIdentifier") or "").lower()
            and ri.get("relationType")
        ]
        if "IsSupplementTo" not in matching_rels:
            continue
        publisher = str(attrs.get("publisher") or "")
        target_url = str(attrs.get("url")) if attrs.get("url") else None
        repo = _match_datacite_repository(publisher, target_url)
        if repo is None:
            continue
        types_obj = _as_dict(attrs.get("types"))
        res_type = (
            str(types_obj["resourceTypeGeneral"]) if types_obj.get("resourceTypeGeneral") else None
        )
        hits.append(
            DataCiteSupplement(
                doi=str(entry.get("id") or ""),
                publisher=publisher,
                repository=repo,
                relations=tuple(matching_rels),
                resource_type=res_type,
                url=target_url,
            )
        )
    return hits


def _list_repository_files(
    repository: str,
    record_id: str,
    transport: Transport,
    limiter: RateLimiter,
    timeout: float,
) -> list[tuple[str, int, str]]:
    repo = repository.strip().lower()
    entries: list[tuple[str, int, str]] = []
    if repo == "zenodo":
        url = f"https://zenodo.org/api/records/{record_id}"
        status, body, _ = _http_request(transport, limiter, "GET", url, timeout=timeout)
        if status != 200:
            return []
        payload = json.loads(body.decode("utf-8"))
        for fobj in payload.get("files") or []:
            if not isinstance(fobj, dict):
                continue
            links = _as_dict(fobj.get("links"))
            dl = str(links.get("self") or links.get("download") or "")
            name = str(fobj.get("key") or fobj.get("filename") or "")
            size = int(fobj.get("size") or 0)
            if name and dl:
                entries.append((name, size, dl))
    elif repo == "figshare":
        url = f"https://api.figshare.com/v2/articles/{record_id}"
        status, body, _ = _http_request(transport, limiter, "GET", url, timeout=timeout)
        if status != 200:
            return []
        payload = json.loads(body.decode("utf-8"))
        for fobj in payload.get("files") or []:
            if not isinstance(fobj, dict):
                continue
            dl = str(fobj.get("download_url") or "")
            name = str(fobj.get("name") or "")
            size = int(fobj.get("size") or 0)
            if name and dl:
                entries.append((name, size, dl))
    elif repo == "dryad":
        encoded = urllib.parse.quote(record_id, safe="")
        url = f"https://datadryad.org/api/v2/datasets/{encoded}/files"
        status, body, _ = _http_request(transport, limiter, "GET", url, timeout=timeout)
        if status != 200:
            return []
        payload = json.loads(body.decode("utf-8"))
        embedded = _as_dict(payload.get("_embedded"))
        for fobj in embedded.get("stash:files") or []:
            if not isinstance(fobj, dict):
                continue
            links = _as_dict(fobj.get("_links"))
            dl_obj = _as_dict(links.get("stash:download"))
            href = str(dl_obj.get("href") or "")
            if href.startswith("/"):
                href = f"https://datadryad.org{href}"
            name = str(fobj.get("path") or "")
            size = int(fobj.get("size") or 0)
            if name and href:
                entries.append((name, size, href))
    else:
        raise ValueError(
            f"unsupported repository {repository!r}; expected figshare, zenodo, or dryad"
        )
    return entries


def fetch_repository_supplements(
    tables: PaperTables,
    paper: str,
    repository: str,
    record_id: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    timeout: float = 30.0,
) -> RouteResult:
    """Fetch or catalog supplements from Figshare, Zenodo, or Dryad under priority/bulk caps.

    Files within the paper's cap (100 MiB for priority papers, 10 MiB for bulk GEO papers)
    are downloaded, verified via :func:`labpaper.verify.verify_asset`, and expanded if they are
    PDF/ZIP bundles. Oversized ZIP/OOXML archives trigger ~65 KB tail HTTP ``Range``
    central-directory inspection and are recorded as ``cataloged_deferred`` with
    ``archive_members`` populated.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    repository : str
        One of ``"figshare"``, ``"zenodo"``, or ``"dryad"``.
    record_id : str
        Repository article/record ID (or Dryad dataset DOI).
    transport : Transport
        HTTP transport for repository API, file downloads, and ``Range`` inspection.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    supplement_max_bytes : int, optional
        Override non-video supplement download size cap in bytes.
    timeout : float
        Per-request socket timeout in seconds.

    Returns
    -------
    RouteResult
        Counts of held, deferred, and lost items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    repo = repository.strip().lower()
    cap_bytes = _cap_for_paper(tables, key, supplement_max_bytes)

    try:
        file_entries = _list_repository_files(repo, record_id, transport, limiter, timeout)
    except ValueError:
        raise
    except Exception:
        return RouteResult(paper_key=key, route=repo, lost_items=1)

    held = deferred = lost = 0
    for idx, (raw_name, size, dl_url) in enumerate(file_entries, start=1):
        fname = Path(raw_name).name
        if not safe_name(fname):
            fname = f"{repo}_{idx}.bin"
        ext = Path(fname).suffix.lower()
        item_id = f"{repo}:{record_id}:{fname}"

        if ext in VIDEO_EXTS or size > cap_bytes:
            members: list[str] | None = None
            if size > cap_bytes and ext in ZIP_CONTAINER_EXTS:
                inspected = tail_range_zip_inspect(dl_url, transport, timeout=timeout)
                if inspected is not None:
                    members = [m.name for m in inspected]
            reason = "video" if ext in VIDEO_EXTS else f"size>{cap_bytes}"
            tables.put_file(
                {
                    "paper": key,
                    "kind": "supplement",
                    "name": fname,
                    "path": None,
                    "size": size,
                    "url": dl_url,
                    "tier": "host",
                    "label": fname,
                    "state": "cataloged_deferred",
                    "source": repo,
                    "note": reason,
                    "archive_members": members,
                }
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": item_id,
                    "item_type": "supp_movie" if ext in VIDEO_EXTS else _classify_zip_member(fname),
                    "label": fname,
                    "state": "cataloged_deferred",
                    "href": dl_url,
                    "discovered_from": f"{repo}_api",
                    "note": reason,
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": item_id,
                    "file_kind": "supplement",
                    "file_name": fname,
                    "role": "deferred",
                }
            )
            deferred += 1
            continue

        status, data, _ = _http_request(transport, limiter, "GET", dl_url, timeout=timeout)
        ver = (
            verify_asset(data, fname, "supplement")
            if status == 200
            else verify_asset(b"", fname, "supplement")
        )
        if ver.state == "lost":
            lost += 1
            tables.put_item(
                {
                    "paper": key,
                    "item_id": item_id,
                    "item_type": _classify_zip_member(fname),
                    "label": fname,
                    "state": "lost",
                    "href": dl_url,
                    "discovered_from": f"{repo}_api",
                    "note": ver.reason,
                }
            )
            continue

        tables.write_file(
            key,
            "supplement",
            fname,
            data,
            tier="host",
            state=ver.state,
            source=repo,
            url=dl_url,
            label=fname,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": item_id,
                "item_type": _classify_zip_member(fname),
                "label": fname,
                "state": ver.state,
                "href": dl_url,
                "discovered_from": f"{repo}_api",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, data, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route=repo,
        held_items=held,
        deferred_items=deferred,
        lost_items=lost,
    )
