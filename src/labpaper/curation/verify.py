"""Objective 3-stage quality verifier for figures, supplements, and tail Range ZIP checks."""

from __future__ import annotations

import io
import re
import struct
import xml.etree.ElementTree as ET
import zipfile
import zlib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from labpaper.errors import PdfDependencyError

if TYPE_CHECKING:
    from labpaper.acquire.http import PacedClient, RateLimiter, Transport

#: Raster image extensions checked by the pixel-dimension gate.
IMAGE_EXTS: frozenset[str] = frozenset(
    {".jpg", ".jpeg", ".png", ".tif", ".tiff", ".gif", ".webp", ".bmp"}
)

#: ZIP-backed container extensions verified with :class:`zipfile.ZipFile`.
ZIP_CONTAINER_EXTS: frozenset[str] = frozenset({".zip", ".xlsx", ".docx", ".pptx"})

#: Plain-text/tabular supplement extensions checked for UTF-8 validity.
TEXT_EXTS: frozenset[str] = frozenset(
    {
        ".csv",
        ".tsv",
        ".txt",
        ".tab",
        ".json",
        ".md",
        ".bed",
        ".gff",
        ".gtf",
        ".vcf",
        ".fa",
        ".fasta",
    }
)

#: Minimum long-edge pixels for a canonical ``held`` standalone raster figure.
RASTER_HELD_LONG_PX = 1500

#: Minimum short-edge pixels for a canonical ``held`` standalone raster figure.
RASTER_HELD_SHORT_PX = 800

#: Minimum long-edge pixels below which a raster image is rejected as a thumbnail (``lost``).
RASTER_MIN_LONG_PX = 500

#: Minimum computed effective DPI for a canonical ``held`` PDF figure.
PDF_HELD_EFFECTIVE_DPI = 250.0

#: Minimum computed effective DPI below which a PDF figure is ``lost``.
PDF_DEGRADED_EFFECTIVE_DPI = 120.0

_DOCTYPE_RE = re.compile(rb"<!DOCTYPE\b(?:\[[^\]]*\]|[^>])*>", re.IGNORECASE)
_PDF_MAIN_OR_ED_CAPTION_RE = re.compile(
    r"^(Extended\s+Data\s+Fig(?:ure)?\.?\s*\d+|Fig(?:ure)?\.?\s*\d+)\b",
    re.IGNORECASE | re.MULTILINE,
)


@dataclass(frozen=True, slots=True)
class VerificationResult:
    """Outcome of objective magic-byte, container, and figure quality verification."""

    state: str
    mime: str | None
    reason: str | None = None
    width: int | None = None
    height: int | None = None
    effective_dpi: float | None = None
    is_vector: bool = False


@dataclass(frozen=True, slots=True)
class PdfPageQuality:
    """Per-page placed-image effective DPI and composite vector drawing metrics."""

    page: int
    large_images: int
    drawings: int
    min_effective_dpi: float | None
    max_effective_dpi: float | None
    is_composite: bool


@dataclass(frozen=True, slots=True)
class PdfQualityReport:
    """Aggregate quality report across all figure pages of a PDF document."""

    state: str
    pages: int
    max_effective_dpi: float | None
    min_effective_dpi: float | None
    has_composite: bool
    page_metrics: tuple[PdfPageQuality, ...]
    reason: str | None = None


def detect_magic(head: bytes) -> str:
    """Identify a file's magic MIME type from its leading bytes.

    Recognizes PDF, ZIP/OOXML, common raster formats, SVG, JATS XML (with or without an
    ``<?xml`` declaration), disguised HTML bot blocks (``text/html_bot_block``), and HTTP 200
    XML error payloads (``application/xml_error``).

    Parameters
    ----------
    head : bytes
        Leading file bytes (only the first 512 bytes are inspected).

    Returns
    -------
    str
        Detected MIME type or sentinel classifier string.
    """
    sample = head[:512]
    if not sample:
        return "application/x-empty"
    if sample.startswith(b"%PDF-"):
        return "application/pdf"
    if sample.startswith((b"PK\x03\x04", b"PK\x05\x06")):
        return "application/zip"
    if sample.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if sample.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if sample.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    if sample.startswith(b"GIF8"):
        return "image/gif"
    if sample[:4] == b"RIFF" and sample[8:12] == b"WEBP":
        return "image/webp"

    sample_l = sample.lstrip().lower()
    if sample_l.startswith((b"<!doctype html", b"<html", b"<head", b"<script")):
        return "text/html_bot_block"
    if sample_l.startswith(b"<error") or (sample_l.startswith(b"<?xml") and b"<error" in sample_l):
        return "application/xml_error"
    if sample_l.startswith(b"<svg") or (sample_l.startswith(b"<?xml") and b"<svg" in sample_l):
        return "image/svg+xml"
    if sample_l.startswith((b"<?xml", b"<!doctype article", b"<article")):
        return "application/xml"
    return "unknown/binary_or_text"


def verify_raster(data: bytes) -> VerificationResult:
    """Verify a standalone raster figure by decoding pixels and checking pixel dimensions.

    Ignores JFIF/EXIF DPI headers. Figures with long edge ``>= 1500`` and short edge
    ``>= 800`` pass as ``held``; long edge ``< 500`` fails as ``lost``; intermediate or
    narrow wide-aspect figures are ``degraded``.

    Parameters
    ----------
    data : bytes
        Raw image file bytes.

    Returns
    -------
    VerificationResult
        Verification outcome with decoded pixel dimensions.

    Raises
    ------
    PdfDependencyError
        If the optional ``[pdf]`` dependency (``pillow``) is not installed.
    """
    if not data:
        return VerificationResult("lost", None, reason="empty_file")
    magic = detect_magic(data)
    if magic == "text/html_bot_block":
        return VerificationResult("lost", magic, reason="html_bot_block")
    if magic == "application/xml_error":
        return VerificationResult("lost", magic, reason="xml_error")
    if magic == "application/xml":
        return VerificationResult("lost", magic, reason="disguised_xml")

    try:
        from PIL import Image
    except ImportError as exc:
        raise PdfDependencyError(
            "Raster verification requires the optional PDF extra: install 'liulab-paper[pdf]'"
        ) from exc

    try:
        with Image.open(io.BytesIO(data)) as im:
            im.load()
            width, height = im.size
    except Exception:
        return VerificationResult("lost", magic, reason="corrupt_image")

    long_edge = max(width, height)
    short_edge = min(width, height)
    if long_edge < RASTER_MIN_LONG_PX:
        return VerificationResult(
            "lost", magic, reason="thumbnail_too_small", width=width, height=height
        )
    if long_edge >= RASTER_HELD_LONG_PX and short_edge >= RASTER_HELD_SHORT_PX:
        return VerificationResult("held", magic, reason=None, width=width, height=height)
    return VerificationResult(
        "degraded", magic, reason="degraded_figure", width=width, height=height
    )


def _valid_xml(data: bytes) -> bool:
    stripped = data.lstrip()
    try:
        ET.fromstring(stripped)
        return True
    except ET.ParseError:
        cleaned = _DOCTYPE_RE.sub(b"", stripped, count=1)
        try:
            ET.fromstring(cleaned)
            return True
        except ET.ParseError:
            return False


def _import_pymupdf():
    try:
        import pymupdf
    except ImportError as exc:
        raise PdfDependencyError(
            "PDF verification requires the optional PDF extra: install 'liulab-paper[pdf]'"
        ) from exc
    return pymupdf


def _valid_pdf_container(data: bytes) -> bool:
    pymupdf = _import_pymupdf()
    try:
        doc = pymupdf.open(stream=data, filetype="pdf")
    except Exception:
        return False
    try:
        return len(doc) > 0
    finally:
        doc.close()


def _normalize_pdf_figure_label(raw: str) -> str:
    collapsed = re.sub(r"\s+", " ", raw).strip().rstrip(".")
    return re.sub(r"\bFig\.?(?=\s)", "Figure", collapsed, flags=re.IGNORECASE)


def verify_pdf_quality(pdf_bytes: bytes) -> PdfQualityReport:
    """Measure PDF figure quality from placed-image effective DPI and composite vector drawings.

    Computes effective DPI directly from each placed image's pixel dimensions and drawn page
    rectangle (ignoring embedded JFIF/PDF header DPI metadata), skipping tiny icons under
    100 px or 0.3 inches. Pages with ``>= 50`` drawings and either at least one large image
    or pure vector drawings are treated as composite figures eligible for 300-DPI rendering.

    Parameters
    ----------
    pdf_bytes : bytes
        Raw PDF document bytes.

    Returns
    -------
    PdfQualityReport
        Quality classification (``held``, ``degraded``, or ``lost``) and per-page metrics.

    Raises
    ------
    PdfDependencyError
        If the optional ``[pdf]`` dependency (``pymupdf``) is not installed.
    """
    if not pdf_bytes:
        return PdfQualityReport("lost", 0, None, None, False, (), reason="empty_file")
    magic = detect_magic(pdf_bytes)
    if magic == "text/html_bot_block":
        return PdfQualityReport("lost", 0, None, None, False, (), reason="html_bot_block")
    if magic != "application/pdf":
        return PdfQualityReport("lost", 0, None, None, False, (), reason="magic_mismatch")

    pymupdf = _import_pymupdf()
    try:
        doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
    except Exception:
        return PdfQualityReport("lost", 0, None, None, False, (), reason="corrupt_container")

    metrics: list[PdfPageQuality] = []
    total_large_images = 0
    total_drawings = 0
    total_text_chars = 0
    has_full_page_image = False
    has_single_full_page_xobject = False
    try:
        n_pages = len(doc)
        if n_pages == 0:
            return PdfQualityReport("lost", 0, None, None, False, (), reason="empty_pdf")

        for idx in range(n_pages):
            page = doc[idx]
            imgs = page.get_images(full=True)
            drawings = len(page.get_drawings())
            total_drawings += drawings
            total_text_chars += len(str(page.get_text("text")).strip())
            page_area = float(page.rect.width) * float(page.rect.height)
            max_eff: float | None = None
            min_eff: float | None = None
            img_count = 0
            page_has_full_page = False

            for img_info in imgs:
                xref = img_info[0]
                pw, ph = int(img_info[2]), int(img_info[3])
                if max(pw, ph) < 100:
                    continue
                for rc in page.get_image_rects(xref):
                    w_in = float(rc.width) / 72.0
                    h_in = float(rc.height) / 72.0
                    if w_in > 0.3 and h_in > 0.3:
                        eff = min(pw / w_in, ph / h_in)
                        img_count += 1
                        max_eff = eff if max_eff is None else max(max_eff, eff)
                        min_eff = eff if min_eff is None else min(min_eff, eff)
                        if (
                            page_area > 0
                            and (float(rc.width) * float(rc.height)) / page_area >= 0.5
                        ):
                            page_has_full_page = True

            total_large_images += img_count
            if page_has_full_page:
                has_full_page_image = True
            if img_count == 1 and page_has_full_page and drawings == 0:
                has_single_full_page_xobject = True

            if img_count > 0 or drawings > 0:
                is_composite = (drawings >= 50 and img_count > 0) or (
                    img_count == 0 and drawings > 0
                )
                metrics.append(
                    PdfPageQuality(
                        page=idx + 1,
                        large_images=img_count,
                        drawings=drawings,
                        min_effective_dpi=round(min_eff, 1) if min_eff is not None else None,
                        max_effective_dpi=round(max_eff, 1) if max_eff is not None else None,
                        is_composite=is_composite,
                    )
                )
    finally:
        doc.close()

    eff_max_vals = [m.max_effective_dpi for m in metrics if m.max_effective_dpi is not None]
    eff_min_vals = [m.min_effective_dpi for m in metrics if m.min_effective_dpi is not None]
    doc_max = max(eff_max_vals) if eff_max_vals else None
    doc_min = min(eff_min_vals) if eff_min_vals else None
    has_composite = any(m.is_composite for m in metrics)

    pure_vector = total_large_images == 0 and total_drawings > 0
    scanned_only = (
        total_large_images >= 1
        and total_text_chars < 20
        and total_drawings == 0
        and (has_full_page_image or (doc_max is not None and doc_max >= PDF_DEGRADED_EFFECTIVE_DPI))
    )
    unlabelled_full_page = (
        has_single_full_page_xobject
        and total_drawings == 0
        and (doc_max is None or doc_max < PDF_HELD_EFFECTIVE_DPI)
    )

    if pure_vector:
        state, reason = "held", "vector_figure"
        has_composite = True
    elif scanned_only or unlabelled_full_page:
        state, reason = "degraded", "scanned_pdf"
    elif has_composite or (doc_max is not None and doc_max >= PDF_HELD_EFFECTIVE_DPI):
        state, reason = "held", None
    elif doc_max is not None and doc_max >= PDF_DEGRADED_EFFECTIVE_DPI:
        state, reason = "degraded", "degraded_figure"
    else:
        state, reason = "lost", "low_effective_dpi"

    return PdfQualityReport(
        state=state,
        pages=n_pages,
        max_effective_dpi=doc_max,
        min_effective_dpi=doc_min,
        has_composite=has_composite,
        page_metrics=tuple(metrics),
        reason=reason,
    )


def render_pdf_figure_pages(pdf_bytes: bytes, *, dpi: int = 300) -> dict[str, bytes]:
    """Locate ``main_fig`` and ``extended_data`` figure pages in a PDF and render PNG bytes.

    Parameters
    ----------
    pdf_bytes : bytes
        Raw PDF document bytes.
    dpi : int
        Target rasterization resolution in dots per inch (default 300).

    Returns
    -------
    dict of str to bytes
        Mapping from normalized figure label (e.g. ``"Figure 1"``,
        ``"Extended Data Figure 1"``) to rendered PNG bytes.

    Raises
    ------
    PdfDependencyError
        If the optional ``[pdf]`` dependency (``pymupdf``) is not installed.
    """
    if not pdf_bytes or detect_magic(pdf_bytes) != "application/pdf":
        return {}
    pymupdf = _import_pymupdf()
    try:
        doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
    except Exception:
        return {}

    rendered: dict[str, bytes] = {}
    matrix = pymupdf.Matrix(dpi / 72.0, dpi / 72.0)
    try:
        for page in doc:
            text = str(page.get_text("text"))
            labels: list[str] = []
            for match in _PDF_MAIN_OR_ED_CAPTION_RE.finditer(text):
                label = _normalize_pdf_figure_label(match.group(1))
                if label not in rendered and label not in labels:
                    labels.append(label)
            if not labels:
                continue
            pix = page.get_pixmap(matrix=matrix, alpha=False)
            png_bytes = bytes(pix.tobytes("png"))
            for label in labels:
                rendered[label] = png_bytes
    finally:
        doc.close()
    return rendered


def verify_asset(data: bytes, filename: str, kind: str) -> VerificationResult:
    """Run the 3-stage magic-byte, container, and figure quality verifier on an asset.

    When the optional ``[pdf]`` extra (``pymupdf``/``pillow``) is absent, still rejects
    empty files, HTML bot blocks, XML errors, and magic-byte mismatches as ``lost``, and
    degrades gracefully to ``VerificationResult("held", mime, reason="pdf_extra_missing")``
    for PDF and raster payloads that pass magic-byte validation.

    Parameters
    ----------
    data : bytes
        Raw uncompressed asset bytes.
    filename : str
        Filename (used for extension-based container dispatch).
    kind : str
        Asset kind (``"xml"``, ``"pdf"``, ``"figure"``, or ``"supplement"``).

    Returns
    -------
    VerificationResult
        Objective quality verdict (``held``, ``degraded``, or ``lost``).
    """
    if not data:
        return VerificationResult("lost", None, reason="empty_file")

    magic = detect_magic(data)
    if magic == "text/html_bot_block":
        return VerificationResult("lost", magic, reason="html_bot_block")
    if magic == "application/xml_error":
        return VerificationResult("lost", magic, reason="xml_error")

    ext = Path(filename).suffix.lower()

    if ext == ".svg" or magic == "image/svg+xml":
        if _valid_xml(data):
            return VerificationResult("held", "image/svg+xml", is_vector=True)
        return VerificationResult("lost", magic, reason="corrupt_container")

    if kind == "figure" or ext in IMAGE_EXTS:
        if ext == ".pdf" or magic == "application/pdf":
            if magic != "application/pdf":
                return VerificationResult("lost", magic, reason="magic_mismatch")
            try:
                report = verify_pdf_quality(data)
            except PdfDependencyError:
                return VerificationResult("held", "application/pdf", reason="pdf_extra_missing")
            return VerificationResult(
                state=report.state,
                mime="application/pdf" if report.pages > 0 else magic,
                reason=report.reason,
                effective_dpi=report.max_effective_dpi,
                is_vector=report.has_composite,
            )
        try:
            return verify_raster(data)
        except PdfDependencyError:
            return VerificationResult("held", magic, reason="pdf_extra_missing")

    if kind == "xml" or ext == ".xml":
        if magic != "application/xml":
            return VerificationResult("lost", magic, reason="magic_mismatch")
        if not _valid_xml(data):
            return VerificationResult("lost", magic, reason="corrupt_container")
        return VerificationResult("held", "application/xml")

    if kind == "pdf" or ext == ".pdf":
        if magic != "application/pdf":
            return VerificationResult("lost", magic, reason="magic_mismatch")
        try:
            valid = _valid_pdf_container(data)
        except PdfDependencyError:
            return VerificationResult("held", "application/pdf", reason="pdf_extra_missing")
        if not valid:
            return VerificationResult("lost", magic, reason="corrupt_container")
        return VerificationResult("held", "application/pdf")

    if ext in ZIP_CONTAINER_EXTS:
        if magic != "application/zip":
            return VerificationResult("lost", magic, reason="magic_mismatch")
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as zf:
                if zf.testzip() is not None:
                    return VerificationResult("lost", magic, reason="corrupt_container")
        except (zipfile.BadZipFile, OSError, zlib.error):
            return VerificationResult("lost", magic, reason="corrupt_container")
        return VerificationResult("held", "application/zip")

    if ext in TEXT_EXTS:
        try:
            data.decode("utf-8")
        except UnicodeDecodeError:
            return VerificationResult("lost", magic, reason="corrupt_text")
        return VerificationResult("held", "text/plain")

    return VerificationResult("held", magic)


#: Tail byte window read for ZIP End-of-Central-Directory inspection (64 KiB).
TAIL_RANGE_BYTES = 65_536

#: Safety cap on a single central-directory Range read (16 MiB).
_MAX_CENTRAL_DIRECTORY_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class ZipMember:
    """One file entry parsed from a remote ZIP archive's Central Directory."""

    name: str
    compressed_size: int
    uncompressed_size: int


def _parse_central_directory(cd_buf: bytes) -> list[ZipMember]:
    members: list[ZipMember] = []
    pos = 0
    limit = len(cd_buf)
    while pos + 46 <= limit and cd_buf[pos : pos + 4] == b"PK\x01\x02":
        comp_sz, uncomp_sz, fname_len, extra_len, cmt_len = struct.unpack_from(
            "<IIHHH", cd_buf, pos + 20
        )
        name_end = pos + 46 + fname_len
        if name_end > limit:
            break
        name = cd_buf[pos + 46 : name_end].decode("utf-8", errors="replace")
        members.append(ZipMember(name=name, compressed_size=comp_sz, uncompressed_size=uncomp_sz))
        pos = name_end + extra_len + cmt_len
    return members


def _parse_content_range_total(header: str | None) -> int | None:
    if not header or "/" not in header:
        return None
    tail = header.rsplit("/", 1)[-1].strip()
    return int(tail) if tail.isdigit() else None


def _probe_request(
    transport: Transport | PacedClient,
    method: str,
    url: str,
    *,
    headers: Mapping[str, str],
    limiter: RateLimiter | None,
    timeout: float,
) -> tuple[int, str, bytes, dict[str, str]]:
    from labpaper.acquire.http import PacedClient, get_following

    if isinstance(transport, PacedClient):
        result = transport.fetch(
            method, url, headers=headers, follow_redirects=True, timeout=timeout
        )
        return result.status, result.url, result.body, result.headers
    if limiter is not None:
        paced = PacedClient(transport, limiter, timeout=timeout)
        result = paced.fetch(method, url, headers=headers, follow_redirects=True, timeout=timeout)
        return result.status, result.url, result.body, result.headers
    with get_following(transport, url, method=method, headers=headers, timeout=timeout) as (
        final_url,
        resp,
    ):
        body = resp.read()
        resp_headers = {
            name: val
            for name in ("content-length", "accept-ranges", "content-range")
            if (val := resp.getheader(name)) is not None
        }
        return resp.status, final_url, body, resp_headers


def tail_range_zip_inspect(
    url: str,
    transport: Transport | PacedClient,
    *,
    known_size: int | None = None,
    limiter: RateLimiter | None = None,
    timeout: float = 30.0,
    headers: Mapping[str, str] | None = None,
) -> list[ZipMember] | None:
    r"""Inspect a remote ZIP archive's members via ~65 KB tail HTTP ``Range`` requests.

    When ``known_size`` is positive, skips ``HEAD`` and requests the tail 64 KiB directly.
    Otherwise issues ``HEAD`` to confirm ``Content-Length > 0`` and ``Accept-Ranges: bytes``,
    falling back to a ``GET Range: bytes=0-0`` probe when a host rejects ``HEAD`` with HTTP
    403 or 405. Locates the ZIP End-of-Central-Directory (``PK\x05\x06``), fetches the exact
    Central Directory byte range if it extends before the tail window, and parses
    ``PK\x01\x02`` entries without downloading the full archive.

    Parameters
    ----------
    url : str
        Remote ZIP or OOXML archive URL.
    transport : Transport or PacedClient
        HTTP transport or paced client used for ``HEAD`` and ``Range`` ``GET`` calls.
    known_size : int, optional
        Pre-discovered remote archive byte length; when positive, skips ``HEAD``.
    limiter : RateLimiter, optional
        Optional rate limiter used when ``transport`` is a bare :class:`Transport`.
    timeout : float
        Per-request socket timeout in seconds.
    headers : mapping of str to str, optional
        Optional extra HTTP headers merged with ``User-Agent``.

    Returns
    -------
    list of ZipMember or None
        Parsed ZIP member entries, or ``None`` if the host does not support ``Range``
        requests or the remote object is not a valid ZIP archive.
    """
    from labpaper.acquire.http import USER_AGENT

    base_headers = {"User-Agent": USER_AGENT, **dict(headers or {})}
    final_url = url
    if known_size is not None and known_size > 0:
        size = known_size
    else:
        try:
            status, final_url, _, head_headers = _probe_request(
                transport,
                "HEAD",
                url,
                headers=base_headers,
                limiter=limiter,
                timeout=timeout,
            )
        except Exception:
            return None

        if status == 200:
            raw_len = head_headers.get("content-length") or "0"
            size = int(raw_len) if raw_len.isdigit() else 0
            accept_ranges = (head_headers.get("accept-ranges") or "").lower()
            if size <= 0 or "bytes" not in accept_ranges:
                return None
        elif status in (403, 405):
            try:
                p_status, final_url, _, p_headers = _probe_request(
                    transport,
                    "GET",
                    url,
                    headers={**base_headers, "Range": "bytes=0-0"},
                    limiter=limiter,
                    timeout=timeout,
                )
            except Exception:
                return None
            if p_status != 206:
                return None
            parsed_total = _parse_content_range_total(p_headers.get("content-range"))
            if parsed_total is None or parsed_total <= 0:
                return None
            size = parsed_total
        else:
            return None

    tail_len = min(size, TAIL_RANGE_BYTES)
    start = size - tail_len
    range_headers = {**base_headers, "Range": f"bytes={start}-{size - 1}"}
    try:
        t_status, final_url, tail, _ = _probe_request(
            transport,
            "GET",
            final_url,
            headers=range_headers,
            limiter=limiter,
            timeout=timeout,
        )
        if t_status not in (200, 206):
            return None
    except Exception:
        return None

    eocd_pos = tail.rfind(b"PK\x05\x06")
    if eocd_pos < 0 or eocd_pos + 22 > len(tail):
        return None

    total_entries = struct.unpack_from("<H", tail, eocd_pos + 10)[0]
    cd_size, cd_offset = struct.unpack_from("<II", tail, eocd_pos + 12)
    if cd_size == 0:
        return [] if total_entries == 0 else None
    if cd_size > _MAX_CENTRAL_DIRECTORY_BYTES or cd_offset + cd_size > size:
        return None

    window_start = 0 if (t_status == 200 and len(tail) == size) else start
    if cd_offset >= window_start and (cd_offset - window_start + cd_size) <= len(tail):
        cd_buf = tail[cd_offset - window_start : cd_offset - window_start + cd_size]
    else:
        cd_headers = {**base_headers, "Range": f"bytes={cd_offset}-{cd_offset + cd_size - 1}"}
        try:
            cd_status, _, cd_buf, _ = _probe_request(
                transport,
                "GET",
                final_url,
                headers=cd_headers,
                limiter=limiter,
                timeout=timeout,
            )
            if cd_status not in (200, 206):
                return None
        except Exception:
            return None

    return _parse_central_directory(cd_buf)
