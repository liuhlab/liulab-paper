"""Tests for priority figure/supplement curation, quality verifier, Range ZIP check, and upload."""

from __future__ import annotations

import datetime as dt
import io
import json
import struct
import subprocess
import sys
import zipfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pymupdf
import pytest
from PIL import Image

from labpaper.errors import UploadRejectedError
from labpaper.paths import init_store
from labpaper.tables import PaperTables


class _FakeResponse:
    """In-memory HTTP response implementing ``labpaper._http.Response``."""

    def __init__(
        self,
        body: bytes | str = b"",
        *,
        status: int = 200,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        self.status = status
        self._body = body.encode() if isinstance(body, str) else body
        self._headers = {k.lower(): v for k, v in (headers or {}).items()}
        self._pos = 0

    def getheader(self, name: str, default: str | None = None) -> str | None:
        return self._headers.get(name.lower(), default)

    def read(self, amt: int | None = None) -> bytes:
        if amt is None:
            chunk = self._body[self._pos :]
            self._pos = len(self._body)
            return chunk
        chunk = self._body[self._pos : self._pos + amt]
        self._pos += len(chunk)
        return chunk


class _FakeTransport:
    """Programmable in-memory ``labpaper._http.Transport`` recording calls."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    @contextmanager
    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> Iterator[_FakeResponse]:
        call = {
            "method": method,
            "url": url,
            "body": body,
            "headers": dict(headers or {}),
            "timeout": timeout,
        }
        self.calls.append(call)
        yield self._handler(method, url, body, call["headers"])


def _make_image_bytes(
    width: int,
    height: int,
    *,
    fmt: str = "PNG",
    dpi: tuple[int, int] | None = None,
) -> bytes:
    im = Image.new("RGB", (width, height), color=(120, 140, 160))
    buf = io.BytesIO()
    save_kwargs: dict[str, Any] = {}
    if dpi is not None:
        save_kwargs["dpi"] = dpi
    if fmt.upper() == "TIFF":
        save_kwargs["compression"] = "tiff_deflate"
    im.save(buf, format=fmt, **save_kwargs)
    return buf.getvalue()


def _make_zip_bytes(members: Mapping[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def test_verify_magic_container_raster_and_lazy_imports() -> None:
    from labpaper.verify import detect_magic, verify_asset, verify_raster

    # JATS XML without <?xml prolog must be accepted.
    doctype_jats = (
        b'<!DOCTYPE article PUBLIC "-//NLM//DTD JATS//EN" "jats.dtd"><article><body/></article>'
    )
    bare_article = b"<article><front/></article>"
    assert detect_magic(doctype_jats) == "application/xml"
    assert detect_magic(bare_article) == "application/xml"
    assert verify_asset(doctype_jats, "article.xml", "xml").state == "held"
    assert verify_asset(bare_article, "article.xml", "xml").state == "held"

    # Disguised HTML bot blocks and HTTP 200 XML <error responses are rejected.
    html_block = b"<!DOCTYPE html><html><head><title>429</title></head><body>Blocked</body></html>"
    xml_error = b'<?xml version="1.0"?><error code="403">Forbidden</error>'
    bare_xml_error = b"<error>Rate limited</error>"
    assert detect_magic(html_block) == "text/html_bot_block"
    assert detect_magic(xml_error) == "application/xml_error"
    assert detect_magic(bare_xml_error) == "application/xml_error"
    assert verify_asset(html_block, "fig1.jpg", "figure").state == "lost"
    assert verify_asset(html_block, "supp.pdf", "supplement").state == "lost"
    assert verify_asset(xml_error, "article.xml", "xml").state == "lost"

    # Container validation: valid ZIP/OOXML passes, corrupt ZIP fails, UTF-8 CSV passes.
    good_zip = _make_zip_bytes({"table1.csv": b"gene,fc\nTP53,2.1\n"})
    corrupt_zip = good_zip[:40] + b"\xff" * 20
    assert detect_magic(good_zip) == "application/zip"
    assert verify_asset(good_zip, "Table_S1.xlsx", "supplement").state == "held"
    assert verify_asset(corrupt_zip, "Table_S1.zip", "supplement").state == "lost"
    assert verify_asset(b"gene,score\nSOX2,9.5\n", "scores.csv", "supplement").state == "held"

    # Raster pixel gate ignores JFIF DPI header: >=1500x800 held, 500..1499 degraded, <500 lost.
    # Low 72 DPI header with 1600x900 pixels must still pass as held.
    hi_px_low_dpi = _make_image_bytes(1600, 900, fmt="JPEG", dpi=(72, 72))
    # High 600 DPI header with 400x300 pixels must still fail as lost thumbnail.
    thumb_hi_dpi = _make_image_bytes(400, 300, fmt="JPEG", dpi=(600, 600))
    # Mid-res 1200x800 and wide-aspect 1600x600 are degraded.
    mid_px = _make_image_bytes(1200, 800, fmt="PNG")
    wide_short = _make_image_bytes(1600, 600, fmt="PNG")

    res_hi = verify_raster(hi_px_low_dpi)
    assert res_hi.state == "held"
    assert (res_hi.width, res_hi.height) == (1600, 900)

    res_thumb = verify_raster(thumb_hi_dpi)
    assert res_thumb.state == "lost"
    assert res_thumb.reason == "thumbnail_too_small"

    assert verify_raster(mid_px).state == "degraded"
    assert verify_raster(wide_short).state == "degraded"

    # Lazy-import invariant: importing labpaper.verify must NOT import pymupdf or PIL.
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, labpaper.verify; "
                "bad = [m for m in ('pymupdf', 'fitz', 'PIL') if m in sys.modules]; "
                "assert not bad, f'eagerly imported: {bad}'"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


def _make_pdf_bytes(pages: list[dict[str, Any]]) -> bytes:
    """Create a real synthetic PDF via pymupdf for testing DPI, drawings, and captions."""
    doc = pymupdf.open()
    for spec in pages:
        page = doc.new_page(width=spec.get("width", 595), height=spec.get("height", 842))
        if text := spec.get("text"):
            page.insert_text((50, 60), text, fontsize=11)
        for img_spec in spec.get("images", ()):
            rect = pymupdf.Rect(*img_spec["rect"])
            page.insert_image(rect, stream=img_spec["bytes"])
        drawings = int(spec.get("drawings", 0))
        if drawings > 0:
            shape = page.new_shape()
            for i in range(drawings):
                y = 120 + (i % 60) * 3
                shape.draw_line((60, y), (260 + (i % 40), y))
                shape.finish(color=(0, 0, 0), width=0.5)
            shape.commit()
    raw = doc.tobytes()
    doc.close()
    return raw


def test_verify_pdf_effective_dpi_ignores_header_and_renders_main_and_extended_data() -> None:
    from labpaper.verify import render_pdf_figure_pages, verify_pdf_quality, verify_raster

    # 1. High-pixel (600x600) image stamped with 72 DPI JFIF header placed in a 2x2 inch box
    #    (144x144 pt) -> effective DPI = 600 / 2.0 = 300 >= 250 -> held!
    hi_img = _make_image_bytes(600, 600, fmt="JPEG", dpi=(72, 72))
    # Tiny 40x40 icon placed in 0.2x0.2 in box must be ignored.
    tiny_icon = _make_image_bytes(40, 40, fmt="PNG")
    hi_pdf = _make_pdf_bytes(
        [
            {
                "text": "Figure 1. Primary spatial map.\n",
                "images": [
                    {"rect": (72, 100, 216, 244), "bytes": hi_img},
                    {"rect": (10, 10, 24, 24), "bytes": tiny_icon},
                ],
                "drawings": 60,
            },
            {
                "text": "Extended Data Fig. 1. Validation cohorts.\n",
                "images": [{"rect": (72, 100, 216, 244), "bytes": hi_img}],
                "drawings": 60,
            },
        ]
    )
    report_hi = verify_pdf_quality(hi_pdf)
    assert report_hi.state == "held"
    assert report_hi.pages == 2
    assert report_hi.has_composite is True
    assert report_hi.max_effective_dpi is not None
    assert report_hi.max_effective_dpi == pytest.approx(300.0, abs=5.0)

    # 2. Degraded PDF: 300x300 px placed in 2x2 in box (150 DPI, 120..249) with no composite drawings.
    mid_img = _make_image_bytes(300, 300, fmt="JPEG", dpi=(600, 600))
    mid_pdf = _make_pdf_bytes([{"images": [{"rect": (72, 100, 216, 244), "bytes": mid_img}]}])
    report_mid = verify_pdf_quality(mid_pdf)
    assert report_mid.state == "degraded"
    assert report_mid.max_effective_dpi == pytest.approx(150.0, abs=5.0)

    # 3. Low-DPI PDF: 160x160 px placed in 2x2 in box (80 DPI < 120) -> lost.
    low_img = _make_image_bytes(160, 160, fmt="JPEG", dpi=(600, 600))
    low_pdf = _make_pdf_bytes([{"images": [{"rect": (72, 100, 216, 244), "bytes": low_img}]}])
    report_low = verify_pdf_quality(low_pdf)
    assert report_low.state == "lost"

    # 3b. Pure-vector PDF figure (0 images, <150 drawings) -> held (not lost).
    vec_pdf = _make_pdf_bytes([{"drawings": 20}])
    report_vec = verify_pdf_quality(vec_pdf)
    assert report_vec.state == "held"
    assert report_vec.has_composite is True or report_vec.reason == "vector_figure"

    # 3c. Scanned-only PDF (1+ large full-page image, <20 text chars, 0 drawings) -> degraded.
    scan_img = _make_image_bytes(1800, 2400, fmt="JPEG")
    scan_pdf = _make_pdf_bytes([{"images": [{"rect": (0, 0, 595, 842), "bytes": scan_img}]}])
    report_scan = verify_pdf_quality(scan_pdf)
    assert report_scan.state == "degraded"
    assert report_scan.reason == "scanned_pdf"

    # 3d. Full-page single-image XObject with OCR text and 0 drawings at <250 DPI -> degraded.
    ocr_scan_img = _make_image_bytes(1200, 1600, fmt="JPEG")
    ocr_scan_pdf = _make_pdf_bytes(
        [
            {
                "text": "Hidden OCR text layer exceeding twenty characters for a scanned page.",
                "images": [{"rect": (0, 0, 595, 842), "bytes": ocr_scan_img}],
            }
        ]
    )
    report_ocr_scan = verify_pdf_quality(ocr_scan_pdf)
    assert report_ocr_scan.state == "degraded"
    assert report_ocr_scan.reason == "scanned_pdf"

    # 4. 300-DPI composite render captures BOTH main_fig and extended_data captions as valid PNGs.
    rendered = render_pdf_figure_pages(hi_pdf, dpi=300)
    assert "Figure 1" in rendered
    assert "Extended Data Figure 1" in rendered
    for png_bytes in rendered.values():
        ver = verify_raster(png_bytes)
        assert ver.state == "held"
        assert ver.mime == "image/png"


def _make_virtual_large_zip(
    members: Mapping[str, bytes],
    *,
    virtual_size: int = 150 * 1024 * 1024,
) -> tuple[int, int, bytes]:
    """Return ``(virtual_size, tail_base_offset, patched_tail)`` simulating a >100 MB ZIP."""
    raw = bytearray(_make_zip_bytes(members))
    eocd = raw.rfind(b"PK\x05\x06")
    assert eocd >= 0
    cd_size, orig_cd_offset = struct.unpack_from("<II", raw, eocd + 12)
    base_offset = virtual_size - len(raw)
    patched_cd_offset = base_offset + orig_cd_offset
    struct.pack_into("<II", raw, eocd + 12, cd_size, patched_cd_offset)
    return virtual_size, base_offset, bytes(raw)


def test_tail_range_zip_inspect_parses_central_directory_without_full_download() -> None:
    from labpaper.verify import ZipMember, tail_range_zip_inspect

    virtual_size, base_offset, tail_blob = _make_virtual_large_zip(
        {
            "suppl/Table_S1.csv": b"gene,pvalue\nTP53,1e-9\n",
            "suppl/Table_S2.tsv": b"id\tcount\nA\t42\n",
        }
    )

    def handler(
        method: str, url: str, _body: bytes | None, headers: Mapping[str, str]
    ) -> _FakeResponse:
        if "no-range" in url:
            return _FakeResponse(b"", status=200, headers={"Content-Length": str(virtual_size)})
        if method == "HEAD":
            return _FakeResponse(
                b"",
                status=200,
                headers={"Content-Length": str(virtual_size), "Accept-Ranges": "bytes"},
            )
        range_hdr = headers.get("Range") or headers.get("range")
        assert range_hdr is not None, "must never download full archive"
        assert range_hdr.startswith("bytes="), "must never download full archive"
        start_s, end_s = range_hdr.removeprefix("bytes=").split("-", 1)
        start, end = int(start_s), int(end_s)
        length = end - start + 1
        assert length <= 65_536
        # Slice virtual file (zeros before base_offset, tail_blob after).
        out = bytearray(length)
        overlap_start = max(start, base_offset)
        overlap_end = min(end + 1, virtual_size)
        if overlap_start < overlap_end:
            out[overlap_start - start : overlap_end - start] = tail_blob[
                overlap_start - base_offset : overlap_end - base_offset
            ]
        return _FakeResponse(
            bytes(out),
            status=206,
            headers={"Content-Range": f"bytes {start}-{end}/{virtual_size}"},
        )

    transport = _FakeTransport(handler)
    members = tail_range_zip_inspect("https://repo.example/huge_bundle.zip", transport)
    assert members is not None
    assert [m.name for m in members] == ["suppl/Table_S1.csv", "suppl/Table_S2.tsv"]
    assert all(isinstance(m, ZipMember) and m.uncompressed_size > 0 for m in members)
    assert [c["method"] for c in transport.calls] == ["HEAD", "GET"]

    # Host without Accept-Ranges: bytes returns None cleanly.
    assert tail_range_zip_inspect("https://repo.example/no-range.zip", transport) is None


def test_pdf_caption_anchor_and_range_expanding_citations() -> None:
    from labpaper.priority_assets import extract_pdf_captions_and_citations

    sample_text = (
        "Figure 1. Main overview.\n"
        "Extended Data Fig. 1. Cohort validation.\n"
        "Supplementary Figure S1. QC plots.\n"
        "In this analysis we examine Figures S1-S4, Tables S1-S3, and Extended Data Figs. 1-2.\n"
        "An implausibly huge range Figures 1-99 must not explode.\n"
    )
    inv = extract_pdf_captions_and_citations(sample_text)
    assert "Figure 1" in inv.caption_items
    assert "Extended Data Figure 1" in inv.caption_items
    assert "Supplementary Figure S1" in inv.caption_items

    for expected in (
        "Figure S1",
        "Figure S2",
        "Figure S3",
        "Figure S4",
        "Table S1",
        "Table S2",
        "Table S3",
        "Extended Data Figure 1",
        "Extended Data Figure 2",
    ):
        assert expected in inv.cited_items
    assert "Figure 99" not in inv.cited_items

    # Also accepts raw PDF bytes via lazy pymupdf import.
    pdf_bytes = _make_pdf_bytes([{"text": sample_text}])
    inv_pdf = extract_pdf_captions_and_citations(pdf_bytes)
    assert "Supplementary Figure S1" in inv_pdf.caption_items
    assert "Table S3" in inv_pdf.cited_items


def test_bundle_pdf_mn_expansion_satisfies_all_logical_items(tmp_path: Path) -> None:
    from labpaper.priority_assets import expand_bundle_items

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    tables.add_paper({"paper": "39000001", "pmid": 39000001, "priority": True})
    # Seed one pre-existing declared_unavailable item that should be resolved by the bundle!
    tables.put_item(
        {
            "paper": "39000001",
            "item_id": "supp_fig_s2",
            "item_type": "supp_fig",
            "label": "Supplementary Figure S2",
            "state": "declared_unavailable",
            "discovered_from": "jats_xml",
        }
    )

    bundle_pdf = _make_pdf_bytes(
        [
            {"text": "Supplementary Figure S1. Pathway overview.\n"},
            {"text": "Supplementary Figure S2. Replicate correlation.\n"},
            {"text": "Supplementary Figure S3. Dose response.\n"},
        ]
    )
    tables.write_file(
        "39000001",
        "supplement",
        "MOESM1_ESM.pdf",
        bundle_pdf,
        state="held",
        source="pmc",
        fetched=today,
    )

    satisfied = expand_bundle_items(tables, "39000001", "MOESM1_ESM.pdf", bundle_pdf)
    assert len(satisfied) == 3

    items_by_id = {row["item_id"]: row for row in tables.items if row["paper"] == "39000001"}
    # Pre-existing declared_unavailable item was upgraded to held without creating a false lost row.
    assert items_by_id["supp_fig_s2"]["state"] == "held"
    assert all(items_by_id[iid]["state"] == "held" for iid in satisfied)
    assert not any(row["state"] == "lost" for row in items_by_id.values())

    links = [
        lnk
        for lnk in tables.item_files
        if lnk["paper"] == "39000001" and lnk["file_name"] == "MOESM1_ESM.pdf"
    ]
    assert {lnk["item_id"] for lnk in links} == set(satisfied)


def test_upgrade_degraded_figures_upgrades_main_and_extended_data_and_supersedes(
    tmp_path: Path,
) -> None:
    from labpaper.priority_assets import upgrade_degraded_figures

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    tables.add_paper({"paper": "39000002", "pmid": 39000002, "priority": True})

    # Seed degraded standalone PMC S3 JPEGs (<1500 px) for BOTH main_fig and extended_data.
    degraded_jpg = _make_image_bytes(900, 600, fmt="JPEG")
    for item_id, item_type, label, fname in (
        ("fig1", "main_fig", "Fig. 1", "fig1_s3.jpg"),
        ("ed_fig1", "extended_data", "Extended Data Fig. 1", "ed1_s3.jpg"),
    ):
        tables.write_file(
            "39000002",
            "figure",
            fname,
            degraded_jpg,
            state="degraded",
            source="pmc",
            width=900,
            height=600,
            mime="image/jpeg",
            fetched=today,
        )
        tables.put_item(
            {
                "paper": "39000002",
                "item_id": item_id,
                "item_type": item_type,
                "label": label,
                "state": "degraded",
                "discovered_from": "jats_xml",
            }
        )
        tables.put_item_file(
            {
                "paper": "39000002",
                "item_id": item_id,
                "file_kind": "figure",
                "file_name": fname,
                "role": "primary",
            }
        )

    hi_img = _make_image_bytes(600, 600, fmt="JPEG")
    composite_pdf = _make_pdf_bytes(
        [
            {
                "text": "Figure 1. High-resolution cortical atlas.\n",
                "images": [{"rect": (72, 100, 216, 244), "bytes": hi_img}],
                "drawings": 60,
            },
            {
                "text": "Extended Data Fig. 1. Replicate clustering.\n",
                "images": [{"rect": (72, 100, 216, 244), "bytes": hi_img}],
                "drawings": 60,
            },
        ]
    )

    upgraded = upgrade_degraded_figures(tables, "39000002", composite_pdf, today)
    assert set(upgraded) == {"fig1", "ed_fig1"}

    items_by_id = {row["item_id"]: row for row in tables.items if row["paper"] == "39000002"}
    assert items_by_id["fig1"]["state"] == "held"
    assert items_by_id["ed_fig1"]["state"] == "held"

    files_by_name = {row["name"]: row for row in tables.files if row["paper"] == "39000002"}
    for old_name in ("fig1_s3.jpg", "ed1_s3.jpg"):
        old_row = files_by_name[old_name]
        assert old_row["state"] == "superseded"
        new_name = old_row["superseded_by"]
        assert new_name is not None
        new_row = files_by_name[new_name]
        assert new_row["state"] == "held"
        assert new_row["effective_dpi"] == pytest.approx(300.0)
        assert (new_row["width"] or 0) >= 1500


def test_plos_route_uses_range_probe_never_head_and_fetches_original_tiff(
    tmp_path: Path,
) -> None:
    from labpaper._http import RateLimiter
    from labpaper.priority_assets import fetch_plos_assets

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    doi = "10.1371/journal.pbio.2006001"
    tables.add_paper({"paper": doi, "doi": doi, "priority": True})

    plos_jats = b"""<!DOCTYPE article PUBLIC "-//NLM//DTD JATS//EN" "jats.dtd">
<article xmlns:xlink="http://www.w3.org/1999/xlink">
  <body>
    <fig id="pbio-2006001-g001">
      <label>Fig 1</label>
      <graphic xlink:href="info:doi/10.1371/journal.pbio.2006001.g001"/>
    </fig>
    <supplementary-material id="pbio-2006001-s001">
      <label>S1 Table</label>
      <media xlink:href="info:doi/10.1371/journal.pbio.2006001.s001"/>
    </supplementary-material>
  </body>
</article>"""
    orig_tiff = _make_image_bytes(1600, 900, fmt="TIFF")
    supp_csv = b"gene,fold_change\nRIPK1,3.2\n"

    def handler(
        method: str, url: str, _body: bytes | None, headers: Mapping[str, str]
    ) -> _FakeResponse:
        if method == "HEAD":
            return _FakeResponse(b"Forbidden", status=403)
        if "type=manuscript" in url:
            return _FakeResponse(plos_jats, status=200, headers={"Content-Type": "application/xml"})
        if "size=original" in url:
            if headers.get("Range") == "bytes=0-1023":
                return _FakeResponse(
                    orig_tiff[:1024],
                    status=206,
                    headers={"Content-Range": f"bytes 0-1023/{len(orig_tiff)}"},
                )
            return _FakeResponse(orig_tiff, status=200, headers={"Content-Type": "image/tiff"})
        if "type=supplementary" in url:
            if headers.get("Range") == "bytes=0-1023":
                return _FakeResponse(
                    supp_csv[:1024],
                    status=206,
                    headers={
                        "Content-Range": f"bytes 0-{len(supp_csv) - 1}/{len(supp_csv)}",
                        "Content-Disposition": 'attachment; filename="S1_Table.csv"',
                    },
                )
            return _FakeResponse(
                supp_csv,
                status=200,
                headers={"Content-Disposition": 'attachment; filename="S1_Table.csv"'},
            )
        return _FakeResponse(b"not found", status=404)

    transport = _FakeTransport(handler)
    limiter = RateLimiter(1000.0, sleep=lambda _: None)
    result = fetch_plos_assets(tables, doi, doi, "plosbiology", transport, limiter, today)

    assert not any(c["method"] == "HEAD" for c in transport.calls)
    assert any(c["headers"].get("Range") == "bytes=0-1023" for c in transport.calls)
    assert result.held_items == 2
    files_by_kind = {(r["kind"], r["name"]): r for r in tables.files if r["paper"] == doi}
    assert files_by_kind[("figure", "journal.pbio.2006001.g001.tif")]["state"] == "held"
    assert files_by_kind[("supplement", "S1_Table.csv")]["state"] == "held"


def test_elife_route_upgrades_degraded_s3_jpeg_and_fetches_cdn_supplement(
    tmp_path: Path,
) -> None:
    from labpaper._http import RateLimiter
    from labpaper.priority_assets import fetch_elife_assets

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    key = "39000010"
    tables.add_paper({"paper": key, "pmid": 39000010, "priority": True})

    # Seed degraded PMC S3 JPEG for fig1.
    degraded_jpg = _make_image_bytes(900, 600, fmt="JPEG")
    tables.write_file(
        key,
        "figure",
        "elife-90001-fig1.jpg",
        degraded_jpg,
        state="degraded",
        source="pmc",
        fetched=today,
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "jats_xml",
        }
    )
    tables.put_item_file(
        {
            "paper": key,
            "item_id": "fig1",
            "file_kind": "figure",
            "file_name": "elife-90001-fig1.jpg",
            "role": "primary",
        }
    )

    hi_jpg = _make_image_bytes(1800, 1200, fmt="JPEG")
    supp_csv = b"cell_type,marker\nL2/3,CUX2\n"
    elife_json = {
        "id": "90001",
        "body": [
            {
                "type": "figure",
                "assets": [
                    {
                        "id": "fig1",
                        "label": "Figure 1.",
                        "image": {
                            "uri": "https://iiif.elifesciences.org/lax/90001/elife-90001-fig1.tif",
                            "size": {"width": 1800, "height": 1200},
                        },
                    }
                ],
            },
            {
                "type": "file",
                "id": "supp1",
                "label": "Supplementary file 1",
                "uri": "https://cdn.elifesciences.org/articles/90001/elife-90001-supp1.csv",
            },
        ],
    }

    def handler(
        method: str, url: str, _body: bytes | None, _headers: Mapping[str, str]
    ) -> _FakeResponse:
        if url == "https://api.elifesciences.org/articles/90001":
            return _FakeResponse(json.dumps(elife_json), status=200)
        if url.endswith("/full/full/0/default.jpg"):
            return _FakeResponse(hi_jpg, status=200, headers={"Content-Type": "image/jpeg"})
        if url.endswith("elife-90001-supp1.csv"):
            if method == "HEAD":
                return _FakeResponse(
                    b"", status=200, headers={"Content-Length": str(len(supp_csv))}
                )
            return _FakeResponse(supp_csv, status=200, headers={"Content-Type": "text/csv"})
        return _FakeResponse(b"", status=404)

    transport = _FakeTransport(handler)
    limiter = RateLimiter(1000.0, sleep=lambda _: None)
    result = fetch_elife_assets(tables, key, "90001", transport, limiter, today)

    assert result.held_items == 2
    assert result.upgraded_items == 1
    files_by_name = {r["name"]: r for r in tables.files if r["paper"] == key}
    assert files_by_name["elife-90001-fig1.jpg"]["state"] == "superseded"
    new_fig = files_by_name["elife-90001-fig1.jpg"]["superseded_by"]
    assert new_fig is not None
    assert files_by_name[new_fig]["state"] == "held"
    assert files_by_name[new_fig]["source"] == "elife_iiif"
    assert files_by_name["elife-90001-supp1.csv"]["state"] == "held"


def test_biorxiv_pmc_first_routing_and_429_html_bot_block_rejection(tmp_path: Path) -> None:
    from labpaper._http import RateLimiter
    from labpaper.priority_assets import fetch_biorxiv_assets

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    doi_pmc = "10.1101/2025.01.10.632001"
    doi_blocked = "10.64898/2026.02.11.701002"
    tables.add_paper({"paper": doi_pmc, "doi": doi_pmc, "priority": True})
    tables.add_paper({"paper": doi_blocked, "doi": doi_blocked, "priority": True})

    epmc_jats = b"<article><body><fig id='f1'><label>Figure 1</label></fig></body></article>"
    bot_html = (
        b"<!DOCTYPE html><html><head><title>Just a moment</title></head><body>429</body></html>"
    )

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: Mapping[str, str]
    ) -> _FakeResponse:
        if "europepmc" in url and "search" in url:
            if doi_pmc in url or "632001" in url:
                return _FakeResponse(
                    json.dumps({"resultList": {"result": [{"pmcid": "PMC1100001"}]}}), status=200
                )
            return _FakeResponse(json.dumps({"resultList": {"result": []}}), status=200)
        if "europepmc" in url and "PMC1100001/fullTextXML" in url:
            return _FakeResponse(epmc_jats, status=200, headers={"Content-Type": "application/xml"})
        if "api.biorxiv.org/details/biorxiv/" in url:
            return _FakeResponse(
                json.dumps({"collection": [{"doi": doi_blocked, "version": "1"}]}), status=200
            )
        if "biorxiv.org/content/" in url:
            return _FakeResponse(bot_html, status=429, headers={"Content-Type": "text/html"})
        return _FakeResponse(b"", status=404)

    transport = _FakeTransport(handler)
    limiter = RateLimiter(1000.0, sleep=lambda _: None)

    # 1. PMC/EuropePMC-first routing succeeds without touching biorxiv.org at all.
    res_pmc = fetch_biorxiv_assets(tables, doi_pmc, doi_pmc, transport, limiter, today)
    assert res_pmc.route == "europepmc"
    assert not any("biorxiv.org" in c["url"] for c in transport.calls)
    assert any(
        r["paper"] == doi_pmc and r["kind"] == "xml" and r["state"] == "held" for r in tables.files
    )

    # 2. Fallback to biorxiv.org rejects HTTP 429 HTML bot block and stores zero HTML files.
    res_blocked = fetch_biorxiv_assets(tables, doi_blocked, doi_blocked, transport, limiter, today)
    assert res_blocked.route == "biorxiv_blocked"
    assert not any(r["paper"] == doi_blocked for r in tables.files)


def test_datacite_is_supplement_to_allowlist_excludes_pdb() -> None:
    from labpaper._http import RateLimiter
    from labpaper.priority_assets import discover_datacite_supplements

    doi = "10.1038/s41586-025-00001-x"
    payload = {
        "data": [
            {
                "id": "10.2210/pdb8abc/pdb",
                "attributes": {
                    "publisher": "Worldwide Protein Data Bank",
                    "url": "https://www.rcsb.org/structure/8ABC",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [
                        {"relatedIdentifier": doi, "relationType": "IsSupplementTo"}
                    ],
                },
            },
            {
                "id": "10.5281/zenodo.999999",
                "attributes": {
                    "publisher": "Zenodo",
                    "url": "https://zenodo.org/records/999999",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [
                        {"relatedIdentifier": doi, "relationType": "IsSupplementTo"}
                    ],
                },
            },
            {
                "id": "10.6084/m9.figshare.123456",
                "attributes": {
                    "publisher": "figshare",
                    "url": "https://figshare.com/articles/dataset/123456",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [
                        {"relatedIdentifier": doi, "relationType": "IsSupplementTo"}
                    ],
                },
            },
            {
                "id": "10.5061/dryad.abc123",
                "attributes": {
                    "publisher": "Dryad",
                    "url": "https://datadryad.org/stash/dataset/doi:10.5061/dryad.abc123",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [
                        {"relatedIdentifier": doi, "relationType": "IsSupplementTo"}
                    ],
                },
            },
            {
                "id": "10.5281/zenodo.888888",
                "attributes": {
                    "publisher": "Zenodo",
                    "url": "https://zenodo.org/records/888888",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [{"relatedIdentifier": doi, "relationType": "Cites"}],
                },
            },
        ]
    }
    transport = _FakeTransport(lambda *_: _FakeResponse(json.dumps(payload), status=200))
    limiter = RateLimiter(1000.0, sleep=lambda _: None)

    hits = discover_datacite_supplements(doi, transport, limiter)
    assert [h.doi for h in hits] == [
        "10.5281/zenodo.999999",
        "10.6084/m9.figshare.123456",
        "10.5061/dryad.abc123",
    ]
    assert [h.repository for h in hits] == ["zenodo", "figshare", "dryad"]


def test_repository_fetcher_100mb_cap_and_tail_range_zip_deferred(tmp_path: Path) -> None:
    from labpaper._http import RateLimiter
    from labpaper.priority_assets import fetch_repository_supplements

    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)
    prio_key = "39000020"
    bulk_key = "39000021"
    tables.add_paper({"paper": prio_key, "pmid": 39000020, "priority": True})
    tables.add_paper({"paper": bulk_key, "pmid": 39000021, "priority": False})

    small_csv = b"gene,expr\nGAD1,88.1\n"
    virtual_size, base_offset, tail_blob = _make_virtual_large_zip(
        {"counts/matrix.tsv": b"a\tb\n1\t2\n", "counts/metadata.csv": b"id,group\n1,WT\n"},
        virtual_size=120 * 1024 * 1024,
    )

    zenodo_meta = {
        "files": [
            {
                "key": "Table_S1.csv",
                "size": len(small_csv),
                "links": {
                    "self": "https://zenodo.org/api/records/999999/files/Table_S1.csv/content"
                },
            },
            {
                "key": "Huge_Bundle.zip",
                "size": virtual_size,
                "links": {
                    "self": "https://zenodo.org/api/records/999999/files/Huge_Bundle.zip/content"
                },
            },
        ]
    }
    figshare_meta = {
        "files": [
            {
                "name": "Medium_Table.csv",
                "size": 25 * 1024 * 1024,  # 25 MB: >10 MB bulk cap, <100 MB priority cap!
                "download_url": "https://ndownloader.figshare.com/files/5555",
            }
        ]
    }

    def handler(
        method: str, url: str, _body: bytes | None, headers: Mapping[str, str]
    ) -> _FakeResponse:
        if url == "https://zenodo.org/api/records/999999":
            return _FakeResponse(json.dumps(zenodo_meta), status=200)
        if url.endswith("Table_S1.csv/content"):
            return _FakeResponse(small_csv, status=200)
        if url.endswith("Huge_Bundle.zip/content"):
            if method == "HEAD":
                return _FakeResponse(
                    b"",
                    status=200,
                    headers={"Content-Length": str(virtual_size), "Accept-Ranges": "bytes"},
                )
            range_hdr = headers.get("Range")
            assert range_hdr is not None, "must not full-download >100 MB ZIP"
            assert range_hdr.startswith("bytes="), "must not full-download >100 MB ZIP"
            start_s, end_s = range_hdr.removeprefix("bytes=").split("-", 1)
            start, end = int(start_s), int(end_s)
            out = bytearray(end - start + 1)
            overlap_start = max(start, base_offset)
            overlap_end = min(end + 1, virtual_size)
            if overlap_start < overlap_end:
                out[overlap_start - start : overlap_end - start] = tail_blob[
                    overlap_start - base_offset : overlap_end - base_offset
                ]
            return _FakeResponse(bytes(out), status=206)
        if url == "https://api.figshare.com/v2/articles/123456":
            return _FakeResponse(json.dumps(figshare_meta), status=200)
        return _FakeResponse(b"", status=404)

    transport = _FakeTransport(handler)
    limiter = RateLimiter(1000.0, sleep=lambda _: None)

    # Priority paper: downloads Table_S1.csv (<100 MB) and tail-inspects Huge_Bundle.zip (>100 MB).
    res_prio = fetch_repository_supplements(
        tables, prio_key, "zenodo", "999999", transport, limiter, today
    )
    assert res_prio.held_items == 1
    assert res_prio.deferred_items == 1
    prio_files = {r["name"]: r for r in tables.files if r["paper"] == prio_key}
    assert prio_files["Table_S1.csv"]["state"] == "held"
    assert prio_files["Huge_Bundle.zip"]["state"] == "cataloged_deferred"
    assert prio_files["Huge_Bundle.zip"]["archive_members"] == [
        "counts/matrix.tsv",
        "counts/metadata.csv",
    ]

    # Bulk paper: 25 MB Figshare file exceeds 10 MB bulk cap -> cataloged_deferred without download.
    res_bulk = fetch_repository_supplements(
        tables, bulk_key, "figshare", "123456", transport, limiter, today
    )
    assert res_bulk.deferred_items == 1
    assert not any("ndownloader.figshare.com" in c["url"] for c in transport.calls)


def test_ingest_upload_accepts_valid_asset_supersedes_and_emits_lims_batch(
    tmp_path: Path,
) -> None:
    import hashlib

    import zstandard

    from labpaper.upload import ingest_upload

    store_root = tmp_path / "store"
    inbox_root = tmp_path / "staging"
    init_store(store_root)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store_root, today)
    key = "39000030"
    tables.add_paper({"paper": key, "pmid": 39000030, "priority": True})

    # Seed prior degraded figure + missing supplement logical item.
    old_jpg = _make_image_bytes(800, 600, fmt="JPEG")
    tables.write_file(
        key, "figure", "old_fig1.jpg", old_jpg, state="degraded", source="pmc", fetched=today
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "jats_xml",
        }
    )
    tables.put_item_file(
        {
            "paper": key,
            "item_id": "fig1",
            "file_kind": "figure",
            "file_name": "old_fig1.jpg",
            "role": "primary",
        }
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "supp_table_1",
            "item_type": "supp_table",
            "label": "Supplementary Table 1",
            "state": "lost",
            "discovered_from": "jats_xml",
        }
    )

    # 1. Upload high-res PNG figure replacing old_fig1.jpg.
    hi_png = _make_image_bytes(1800, 1000, fmt="PNG")
    fig_path = tmp_path / "Figure_1_highres.png"
    fig_path.write_bytes(hi_png)

    res_fig = ingest_upload(
        tables,
        key,
        fig_path,
        "figure",
        ["fig1"],
        uploader="alice",
        source_note="Downloaded from publisher portal",
        today=today,
        inbox_root=inbox_root,
        batch_id="batch-fig-001",
        now="2026-06-01T12:00:00Z",
    )
    assert res_fig.paper_key == key
    assert res_fig.state == "held"
    assert res_fig.rel_path == "papers/39000nnn/39000030/fig/Figure_1_highres.png"
    assert res_fig.md5 == hashlib.md5(hi_png, usedforsecurity=False).hexdigest()
    assert res_fig.size == len(hi_png)
    assert res_fig.satisfied_items == ("fig1",)
    assert res_fig.superseded_files == ("old_fig1.jpg",)
    assert res_fig.batch_dir == inbox_root / "inbox" / "lims" / "batch-fig-001"

    files_by_name = {r["name"]: r for r in tables.files if r["paper"] == key}
    assert files_by_name["old_fig1.jpg"]["state"] == "superseded"
    assert files_by_name["old_fig1.jpg"]["superseded_by"] == "Figure_1_highres.png"
    assert files_by_name["Figure_1_highres.png"]["source"] == "human_upload"
    assert files_by_name["Figure_1_highres.png"]["uploader"] == "alice"

    items_by_id = {r["item_id"]: r for r in tables.items if r["paper"] == key}
    assert items_by_id["fig1"]["state"] == "held"
    assert any(
        a["action"] == "ingest_upload"
        and a["actor"] == "alice"
        and a["target_key"] == f"{key}:figure:Figure_1_highres.png"
        for a in tables.curation_audit
    )

    # Verify inbox/lims/<batch_id>/{payload/...,delta.jsonl,_READY.json} contract.
    batch_dir = res_fig.batch_dir
    assert batch_dir is not None
    payload_file = batch_dir / "payload" / res_fig.rel_path
    assert payload_file.read_bytes() == hi_png
    delta_bytes = (batch_dir / "delta.jsonl").read_bytes()
    delta_lines = [json.loads(line) for line in delta_bytes.decode("utf-8").splitlines() if line]
    assert len(delta_lines) >= 4
    assert all(line["role"] == "lims" and line["actor"] == "alice" for line in delta_lines)
    ready = json.loads((batch_dir / "_READY.json").read_text(encoding="utf-8"))
    assert ready["batch_id"] == "batch-fig-001"
    assert ready["site"] == "lims"
    assert ready["role"] == "lims"
    assert ready["delta_sha256"] == hashlib.sha256(delta_bytes).hexdigest()
    assert ready["op_count"] == len(delta_lines)
    assert ready["payloads"] == [res_fig.rel_path]

    # 2. Upload compressible CSV supplement -> stored as .csv.zst with uncompressed MD5/size.
    csv_raw = b"gene,log2fc\nBCL2,1.8\nMYC,-2.4\n"
    csv_path = tmp_path / "Table_S1.csv"
    csv_path.write_bytes(csv_raw)
    res_csv = ingest_upload(
        tables,
        key,
        csv_path,
        "supplement",
        ["supp_table_1"],
        uploader="bob",
        source_note="Author email",
        today=today,
        inbox_root=inbox_root,
        batch_id="batch-csv-002",
        now="2026-06-01T12:05:00Z",
    )
    assert res_csv.rel_path == "papers/39000nnn/39000030/suppl/Table_S1.csv.zst"
    assert res_csv.size == len(csv_raw)
    assert res_csv.md5 == hashlib.md5(csv_raw, usedforsecurity=False).hexdigest()
    assert res_csv.batch_dir is not None
    payload_zst = res_csv.batch_dir / "payload" / res_csv.rel_path
    assert zstandard.ZstdDecompressor().decompress(payload_zst.read_bytes()) == csv_raw


def test_ingest_upload_rejects_html_and_corrupt_files_unconditionally(tmp_path: Path) -> None:
    from labpaper.upload import ingest_upload

    store_root = tmp_path / "store"
    init_store(store_root)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store_root, today)
    key = "39000031"
    tables.add_paper({"paper": key, "pmid": 39000031, "priority": True})

    # Disguised HTML bot block rejected even with force_degraded=True.
    html_file = tmp_path / "fig1.jpg"
    html_file.write_bytes(b"<!DOCTYPE html><html><body>Cloudflare challenge</body></html>")
    with pytest.raises(UploadRejectedError) as exc_html:
        ingest_upload(
            tables, key, html_file, "figure", ["fig1"], "alice", "manual", force_degraded=True
        )
    assert exc_html.value.reason == "html_bot_block"

    # Corrupt ZIP rejected unconditionally.
    bad_zip = tmp_path / "Table_S1.xlsx"
    bad_zip.write_bytes(b"PK\x03\x04corrupt-payload-bytes")
    with pytest.raises(UploadRejectedError) as exc_zip:
        ingest_upload(
            tables, key, bad_zip, "supplement", ["s1"], "alice", "manual", force_degraded=True
        )
    assert exc_zip.value.reason == "corrupt_container"

    # <500 px thumbnail rejected unconditionally.
    thumb = tmp_path / "thumb.png"
    thumb.write_bytes(_make_image_bytes(320, 240, fmt="PNG"))
    with pytest.raises(UploadRejectedError) as exc_thumb:
        ingest_upload(
            tables, key, thumb, "figure", ["fig2"], "alice", "manual", force_degraded=True
        )
    assert exc_thumb.value.reason == "thumbnail_too_small"

    assert not any(r["paper"] == key for r in tables.files)


def test_ingest_upload_degraded_figure_requires_force_degraded_and_cli_command(
    tmp_path: Path,
) -> None:
    from typer.testing import CliRunner

    from labpaper.upload import ingest_upload, upload_app

    store_root = tmp_path / "store"
    inbox_root = tmp_path / "inbox_out"
    init_store(store_root)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store_root, today)
    key = "39000032"
    tables.add_paper({"paper": key, "pmid": 39000032, "priority": True})
    tables.save(today)

    degraded_file = tmp_path / "fig_mid.png"
    degraded_file.write_bytes(_make_image_bytes(1000, 700, fmt="PNG"))

    # Without force_degraded, degraded figure is rejected with reason="degraded_figure".
    with pytest.raises(UploadRejectedError) as exc_deg:
        ingest_upload(tables, key, degraded_file, "figure", ["fig1"], "alice", "manual")
    assert exc_deg.value.reason == "degraded_figure"

    # With force_degraded=True, accepted with state="degraded".
    res = ingest_upload(
        tables,
        key,
        degraded_file,
        "figure",
        ["fig1"],
        "alice",
        "only scan available",
        force_degraded=True,
        today=today,
    )
    assert res.state == "degraded"
    tables.save(today)

    # CLI helper app accepts valid upload and emits inbox batch.
    good_file = tmp_path / "fig_good.png"
    good_file.write_bytes(_make_image_bytes(1600, 900, fmt="PNG"))
    runner = CliRunner()
    cli_res = runner.invoke(
        upload_app,
        [
            "--root",
            str(store_root),
            "--paper",
            key,
            "--file",
            str(good_file),
            "--kind",
            "figure",
            "--item",
            "fig1",
            "--uploader",
            "carol",
            "--note",
            "Author high-res PNG",
            "--inbox-root",
            str(inbox_root),
            "--batch-id",
            "cli-batch-001",
        ],
    )
    assert cli_res.exit_code == 0, cli_res.output
    assert (inbox_root / "inbox" / "lims" / "cli-batch-001" / "_READY.json").is_file()

    # Mounted top-level `labpaper ingest-upload` on root CLI works identically.
    from _fake_gcs import FakeGcsBackend
    from labpaper.cli import app as root_app

    root_cli_res = runner.invoke(
        root_app,
        [
            "ingest-upload",
            "--root",
            str(store_root),
            "--paper",
            key,
            "--file",
            str(good_file),
            "--kind",
            "figure",
            "--item",
            "fig1",
            "--uploader",
            "dave",
            "--note",
            "Root CLI upload",
            "--inbox-root",
            str(inbox_root),
            "--batch-id",
            "cli-batch-root-002",
        ],
    )
    assert root_cli_res.exit_code == 0, root_cli_res.output
    assert (inbox_root / "inbox" / "lims" / "cli-batch-root-002" / "_READY.json").is_file()

    # Metadata-only LIMS VM mode: tables=None + gcs_backend uploads directly without local mirror.
    backend = FakeGcsBackend()
    gcs_res = ingest_upload(
        None,
        key,
        good_file,
        "figure",
        ["fig1"],
        uploader="erin",
        source_note="LIMS direct GCS upload",
        today=today,
        gcs_backend=backend,
        batch_id="lims-gcs-001",
        now="2026-06-01T14:00:00Z",
    )
    assert gcs_res.paper_key == key
    assert gcs_res.state == "held"
    assert gcs_res.rel_path == "papers/39000nnn/39000032/fig/fig_good.png"
    assert gcs_res.batch_dir is None
    assert backend.head("inbox/lims/lims-gcs-001/_READY.json") is not None
    ready_puts = [
        meta
        for op, name, meta in backend.ops
        if op == "put" and name == "inbox/lims/lims-gcs-001/_READY.json"
    ]
    assert ready_puts
    assert ready_puts[0]["if_generation_match"] == 0
    assert backend.get_bytes(f"inbox/lims/lims-gcs-001/payload/{gcs_res.rel_path}")[0] == (
        good_file.read_bytes()
    )
    delta_raw, _ = backend.get_bytes("inbox/lims/lims-gcs-001/delta.jsonl")
    ops_parsed = [json.loads(line) for line in delta_raw.decode("utf-8").splitlines() if line]
    assert {op["table"] for op in ops_parsed} == {
        "files",
        "paper_items",
        "paper_item_files",
        "curation_audit",
    }
    assert all(op["role"] == "lims" for op in ops_parsed)
