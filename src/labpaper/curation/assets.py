"""Shared curation asset policy: deferred cataloging, superseding, bundle expansion, PDF upgrades."""

from __future__ import annotations

import datetime as dt
import io
import re
import zipfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from labpaper.curation.verify import (
    ZIP_CONTAINER_EXTS,
    detect_magic,
    render_pdf_figure_pages,
    tail_range_zip_inspect,
    verify_pdf_quality,
    verify_raster,
)
from labpaper.errors import PdfDependencyError
from labpaper.keys import paper_key
from labpaper.store.release import is_priority_paper
from labpaper.store.tables import PaperTables

if TYPE_CHECKING:
    from labpaper.acquire.http import PacedClient, RateLimiter, Transport

#: Priority non-video supplement auto-download size cap (100 MiB).
PRIORITY_SUPPLEMENT_CAP_BYTES = 100 * 1024 * 1024

#: Bulk GEO non-video supplement auto-download size cap (10 MiB).
BULK_SUPPLEMENT_CAP_BYTES = 10 * 1024 * 1024

#: Video extensions cataloged as ``cataloged_deferred`` rather than downloaded.
VIDEO_EXTS: frozenset[str] = frozenset(
    {
        ".mp4",
        ".mov",
        ".avi",
        ".mkv",
        ".wmv",
        ".mpg",
        ".mpeg",
        ".m4v",
        ".webm",
        ".flv",
        ".ogv",
        ".3gp",
        ".ts",
        ".m2ts",
        ".vob",
        ".asf",
        ".rm",
    }
)

#: Maximum span allowed when expanding numeric citation ranges (e.g. ``S1-S40``).
MAX_RANGE_EXPANSION = 40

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


@dataclass(frozen=True, slots=True)
class DeferredAssetResult:
    """Outcome of recording a ``cataloged_deferred`` supplement or movie."""

    paper_key: str
    item_id: str
    file_name: str
    reason: str
    archive_members: tuple[str, ...] | None = None


def _normalize_label(raw: str) -> str:
    collapsed = re.sub(r"\s+", " ", raw).strip().rstrip(".")
    return re.sub(r"\bFig\.?(?=\s)", "Figure", collapsed, flags=re.IGNORECASE)


def canonical_label_key(label: str) -> str:
    """Return a canonical comparison key bridging ``Fig. S1`` and ``Supplementary Figure S1``."""
    norm = _normalize_label(label).lower()
    norm = re.sub(r"\bsupplementary\s+figure\s+s?(\d+)\b", r"supp_fig_\1", norm)
    norm = re.sub(r"\bfigure\s+s(\d+)\b", r"supp_fig_\1", norm)
    norm = re.sub(r"\bsupplementary\s+table\s+s?(\d+)\b", r"supp_table_\1", norm)
    norm = re.sub(r"\btable\s+s(\d+)\b", r"supp_table_\1", norm)
    norm = re.sub(r"\bextended\s+data\s+figure\s+(\d+)\b", r"extended_data_\1", norm)
    norm = re.sub(r"\bfigure\s+(\d+)\b", r"main_fig_\1", norm)
    return re.sub(r"[^a-z0-9]+", "_", norm).strip("_")


def classify_supplement_name(name: str) -> str:
    """Classify a supplementary filename or archive member into a logical ``item_type``."""
    low = name.lower()
    ext = Path(name).suffix.lower()
    if ext in VIDEO_EXTS or "movie" in low or "video" in low:
        return "supp_movie"
    if ext in _TABLE_EXTS or "table" in low:
        return "supp_table"
    if "fig" in low:
        return "supp_fig"
    return "supp_data"


def classify_bundle_label(label: str) -> str:
    """Classify a bundle caption or citation label into a logical ``item_type``."""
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


def _is_priority(tables: PaperTables, key: str) -> bool:
    sources = tables.sources_for(key)
    if sources:
        return is_priority_paper(key, sources)
    return bool(tables.papers.get(key, {}).get("priority"))


def supplement_cap_bytes(
    tables: PaperTables,
    paper: str,
    *,
    override: int | None = None,
) -> int:
    """Return the non-video supplement download cap in bytes for ``paper``.

    Returns ``override`` when set, :data:`PRIORITY_SUPPLEMENT_CAP_BYTES` (100 MiB) for a
    priority paper, and :data:`BULK_SUPPLEMENT_CAP_BYTES` (10 MiB) for bulk GEO papers.
    """
    if override is not None:
        return override
    key = tables.resolve_key(paper) or paper_key(paper)
    return PRIORITY_SUPPLEMENT_CAP_BYTES if _is_priority(tables, key) else BULK_SUPPLEMENT_CAP_BYTES


def defer_reason(
    tables: PaperTables,
    paper: str,
    file_name: str,
    *,
    size: int | None = None,
    item_type: str | None = None,
    kind: str = "supplement",
    supplement_max_bytes: int | None = None,
) -> str | None:
    """Return a deferral reason if an asset should be ``cataloged_deferred``, else ``None``.

    Video files (by ``item_type == "supp_movie"`` or extension in :data:`VIDEO_EXTS`) return
    ``"video"``. Supplements exceeding the paper's cap (100 MiB priority / 10 MiB bulk, or
    ``supplement_max_bytes``) return ``f"size>{cap}"``.
    """
    ext = Path(file_name).suffix.lower()
    if item_type == "supp_movie" or ext in VIDEO_EXTS:
        return "video"
    if kind == "supplement" and size is not None:
        cap = supplement_cap_bytes(tables, paper, override=supplement_max_bytes)
        if size > cap:
            return f"size>{cap}"
    return None


def record_deferred_asset(
    tables: PaperTables,
    paper: str,
    *,
    item_id: str,
    file_name: str,
    url: str,
    size: int | None = None,
    kind: str = "supplement",
    item_type: str | None = None,
    label: str | None = None,
    caption: str | None = None,
    href: str | None = None,
    tier: str = "host",
    source: str = "host",
    discovered_from: str = "host",
    etag: str | None = None,
    reason: str | None = None,
    supplement_max_bytes: int | None = None,
    client: PacedClient | None = None,
    transport: Transport | None = None,
    limiter: RateLimiter | None = None,
    timeout: float = 30.0,
    headers: Mapping[str, str] | None = None,
) -> DeferredAssetResult:
    """Record a ``cataloged_deferred`` asset across ``files``, ``paper_items``, and links.

    For oversized ZIP/OOXML supplements (extension in :data:`ZIP_CONTAINER_EXTS`), runs a
    64 KiB tail ``Range`` central-directory inspection via ``client`` or
    ``(transport, limiter)`` **only when ``paper`` is a priority paper**; bulk GEO papers
    skip extra ``Range`` probes and store ``archive_members=None``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    item_id : str
        Logical ``paper_items.item_id`` to record as ``cataloged_deferred``.
    file_name : str
        Remote asset filename stored in ``files.name``.
    url : str
        Remote download URL stored in ``files.url`` (and used for tail ``Range`` inspection).
    size : int, optional
        Declared remote size in bytes (stored as ``None`` when unknown or zero).
    kind : str
        Physical file kind (default ``"supplement"``).
    item_type : str, optional
        Logical item type; inferred from ``file_name`` when omitted.
    label : str, optional
        Human-readable label stored on ``files`` and ``paper_items``.
    caption : str, optional
        Caption text stored on ``files`` and ``paper_items``.
    href : str, optional
        Item ``href`` stored on ``paper_items`` (defaults to ``url``).
    tier : str
        Acquisition tier stamped on ``files`` (e.g. ``"pmc"`` or ``"host"``).
    source : str
        Source tag stamped on ``files`` (e.g. ``"pmc"``, ``"elife_cdn"``, ``"zenodo"``).
    discovered_from : str
        Provenance string stamped on ``paper_items.discovered_from``.
    etag : str, optional
        Optional remote ETag recorded on ``files``.
    reason : str, optional
        Explicit deferral note; computed from video/size policy when omitted.
    supplement_max_bytes : int, optional
        Optional cap override in bytes.
    client : PacedClient, optional
        Paced HTTP client used for priority tail ``Range`` ZIP inspection.
    transport : Transport, optional
        Raw HTTP transport used for priority tail ``Range`` ZIP inspection when ``client``
        is not supplied.
    limiter : RateLimiter, optional
        Optional rate limiter paired with ``transport``.
    timeout : float
        Socket timeout in seconds when ``client`` is not supplied.
    headers : mapping of str to str, optional
        Optional extra HTTP headers forwarded to tail ``Range`` ZIP inspection.

    Returns
    -------
    DeferredAssetResult
        Recorded paper key, item ID, filename, deferral reason, and any inspected ZIP members.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    cap = supplement_cap_bytes(tables, key, override=supplement_max_bytes)
    ext = Path(file_name).suffix.lower()
    is_video = item_type == "supp_movie" or ext in VIDEO_EXTS
    is_oversized = kind == "supplement" and size is not None and size > cap
    resolved_reason = reason or ("video" if is_video else f"size>{cap}")
    resolved_item_type = item_type or (
        "supp_movie" if is_video else classify_supplement_name(file_name)
    )

    archive_members: list[str] | None = None
    if is_oversized and not is_video and _is_priority(tables, key) and ext in ZIP_CONTAINER_EXTS:
        http_target: PacedClient | Transport | None = client if client is not None else transport
        if http_target is not None:
            inspected = tail_range_zip_inspect(
                url,
                http_target,
                known_size=size,
                limiter=None if client is not None else limiter,
                timeout=client.timeout if client is not None else timeout,
                headers=headers,
            )
            if inspected is not None:
                archive_members = [m.name for m in inspected]

    tables.put_file(
        {
            "paper": key,
            "kind": kind,
            "name": file_name,
            "path": None,
            "size": size if size else None,
            "url": url,
            "tier": tier,
            "label": label,
            "caption": caption,
            "etag": etag,
            "state": "cataloged_deferred",
            "source": source,
            "note": resolved_reason,
            "archive_members": archive_members,
        }
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": item_id,
            "item_type": resolved_item_type,
            "label": label,
            "caption": caption,
            "state": "cataloged_deferred",
            "href": href if href is not None else url,
            "discovered_from": discovered_from,
            "note": resolved_reason,
        }
    )
    tables.put_item_file(
        {
            "paper": key,
            "item_id": item_id,
            "file_kind": kind,
            "file_name": file_name,
            "role": "deferred",
        }
    )
    return DeferredAssetResult(
        paper_key=key,
        item_id=item_id,
        file_name=file_name,
        reason=resolved_reason,
        archive_members=tuple(archive_members) if archive_members is not None else None,
    )


def maybe_record_deferred_asset(
    tables: PaperTables,
    paper: str,
    *,
    item_id: str,
    file_name: str,
    url: str,
    size: int | None = None,
    kind: str = "supplement",
    item_type: str | None = None,
    label: str | None = None,
    caption: str | None = None,
    href: str | None = None,
    tier: str = "host",
    source: str = "host",
    discovered_from: str = "host",
    etag: str | None = None,
    supplement_max_bytes: int | None = None,
    client: PacedClient | None = None,
    transport: Transport | None = None,
    limiter: RateLimiter | None = None,
    timeout: float = 30.0,
    headers: Mapping[str, str] | None = None,
) -> DeferredAssetResult | None:
    """Check deferral policy for an asset and record it via :func:`record_deferred_asset` if deferred.

    Returns ``None`` when the asset is within policy and eligible for download.
    """
    reason = defer_reason(
        tables,
        paper,
        file_name,
        size=size,
        item_type=item_type,
        kind=kind,
        supplement_max_bytes=supplement_max_bytes,
    )
    if reason is None:
        return None
    return record_deferred_asset(
        tables,
        paper,
        item_id=item_id,
        file_name=file_name,
        url=url,
        size=size,
        kind=kind,
        item_type=item_type,
        label=label,
        caption=caption,
        href=href,
        tier=tier,
        source=source,
        discovered_from=discovered_from,
        etag=etag,
        reason=reason,
        supplement_max_bytes=supplement_max_bytes,
        client=client,
        transport=transport,
        limiter=limiter,
        timeout=timeout,
        headers=headers,
    )


def supersede_item_files(
    tables: PaperTables,
    paper: str,
    item_ids: Iterable[str],
    new_file_kind: str,
    new_file_name: str,
) -> list[dict[str, Any]]:
    """Mark prior physical files linked to ``item_ids`` as ``superseded`` by ``new_file_name``.

    Updates matching ``files`` rows in place without deleting files on disk, skipping
    ``(new_file_kind, new_file_name)`` itself. Shared by degraded-figure upgrades and human
    uploads.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    item_ids : iterable of str
        Logical ``paper_items.item_id`` values whose previously linked files are superseded.
    new_file_kind : str
        Physical kind of the replacement file.
    new_file_name : str
        Stored filename of the replacement file written to ``superseded_by``.

    Returns
    -------
    list of dict
        Updated ``files`` rows transitioned to ``state="superseded"``.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    target_items = {iid for iid in item_ids if iid}
    if not target_items:
        return []
    prior_file_pairs = {
        (str(lnk["file_kind"]), str(lnk["file_name"]))
        for lnk in tables.item_files
        if lnk["paper"] == key and str(lnk["item_id"]) in target_items
    }
    if not prior_file_pairs:
        return []

    superseded_rows: list[dict[str, Any]] = []
    for row in tables.files_for(key):
        pair = (str(row["kind"]), str(row["name"]))
        if pair in prior_file_pairs and pair != (new_file_kind, new_file_name):
            updated = {
                **row,
                "state": "superseded",
                "superseded_by": new_file_name,
            }
            tables.put_file(updated)
            superseded_rows.append(updated)
    return superseded_rows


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

    Degrades gracefully to an empty :class:`PdfInventoryResult` when passed PDF bytes and
    the optional ``[pdf]`` extra is absent.

    Parameters
    ----------
    pdf_bytes_or_text : bytes or str
        Raw PDF bytes (lazy-parsed via ``pymupdf``) or extracted plain text.

    Returns
    -------
    PdfInventoryResult
        Deduplicated caption anchors (document order) and sorted expanded citation labels.
    """
    if isinstance(pdf_bytes_or_text, bytes):
        try:
            text = _pdf_bytes_to_text(pdf_bytes_or_text)
        except PdfDependencyError:
            return PdfInventoryResult(caption_items=(), cited_items=())
    else:
        text = pdf_bytes_or_text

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
    Degrades gracefully to ``[]`` for PDF bundles when the optional ``[pdf]`` extra is absent.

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
        try:
            inv = extract_pdf_captions_and_citations(bundle_bytes)
        except PdfDependencyError:
            return []
        for cap in inv.caption_items:
            low = cap.lower()
            if any(hint in low for hint in _BUNDLE_SUPP_HINTS):
                discovered.append((cap, classify_bundle_label(cap), "bundle_pdf"))
    elif magic == "application/zip":
        try:
            with zipfile.ZipFile(io.BytesIO(bundle_bytes)) as zf:
                for member in zf.namelist():
                    if member.endswith("/") or member.startswith("__MACOSX/"):
                        continue
                    base = Path(member).name
                    if not base or base.startswith("."):
                        continue
                    discovered.append((member, classify_supplement_name(member), "bundle_zip"))
        except zipfile.BadZipFile:
            return []

    if not discovered:
        return []

    existing_by_canon: dict[str, dict[str, Any]] = {}
    for row in tables.items_for(key):
        lbl = row.get("label")
        if isinstance(lbl, str) and lbl:
            existing_by_canon[canonical_label_key(lbl)] = row

    satisfied: list[str] = []
    seen: set[str] = set()
    for label, item_type, discovered_from in discovered:
        canon = canonical_label_key(label)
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
    ``superseded`` with ``superseded_by`` pointing to the rendered filename. Returns ``[]``
    gracefully when the optional ``[pdf]`` extra is absent.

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
    try:
        report = verify_pdf_quality(pdf_bytes)
    except PdfDependencyError:
        return []
    if report.state != "held":
        return []

    degraded_items = [
        row
        for row in tables.items_for(key)
        if row.get("item_type") in ("main_fig", "extended_data") and row.get("state") == "degraded"
    ]
    if not degraded_items:
        return []

    try:
        rendered = render_pdf_figure_pages(pdf_bytes, dpi=dpi)
    except PdfDependencyError:
        return []
    if not rendered:
        return []
    rendered_by_canon = {
        canonical_label_key(label): (label, png_bytes) for label, png_bytes in rendered.items()
    }

    upgraded: list[str] = []
    for item in degraded_items:
        item_id = str(item["item_id"])
        raw_label = str(item.get("label") or item_id)
        match = rendered_by_canon.get(canonical_label_key(raw_label))
        if match is None:
            continue
        rendered_label, png_bytes = match
        try:
            ver = verify_raster(png_bytes)
        except PdfDependencyError:
            return upgraded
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
        supersede_item_files(tables, key, (item_id,), "figure", new_name)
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
