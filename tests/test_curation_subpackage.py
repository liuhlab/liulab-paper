"""Tests for the ``labpaper.curation`` subpackage (curation, verify, assets, upload)."""

from __future__ import annotations

import ast
import datetime as dt
import hashlib
import io
import json
import struct
import sys
import zipfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pymupdf
import pytest
from PIL import Image

from _fake_gcs import FakeGcsBackend
from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
from labpaper.acquire.http import PacedClient
from labpaper.errors import PreconditionFailedError, UploadRejectedError
from labpaper.store.layout import decompress_bytes, init_store, stored_rel_path
from labpaper.store.tables import PaperTables
from labpaper.sync.inbox import list_ready_batches, verify_local_batch


def _make_image_bytes(width: int, height: int, *, fmt: str = "PNG") -> bytes:
    im = Image.new("RGB", (width, height), color=(100, 120, 140))
    buf = io.BytesIO()
    im.save(buf, format=fmt)
    return buf.getvalue()


def _make_pdf_bytes(pages: list[dict[str, Any]]) -> bytes:
    doc = pymupdf.open()
    for spec in pages:
        page = doc.new_page(width=595, height=842)
        if text := spec.get("text"):
            page.insert_text((50, 60), text, fontsize=11)
        for img_spec in spec.get("images", ()):
            page.insert_image(pymupdf.Rect(*img_spec["rect"]), stream=img_spec["bytes"])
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


def _make_zip_bytes(members: Mapping[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def _make_virtual_large_zip(
    members: Mapping[str, bytes],
    *,
    virtual_size: int = 120 * 1024 * 1024,
) -> tuple[int, int, bytes]:
    raw = bytearray(_make_zip_bytes(members))
    eocd = raw.rfind(b"PK\x05\x06")
    assert eocd >= 0
    cd_size, orig_cd_offset = struct.unpack_from("<II", raw, eocd + 12)
    base_offset = virtual_size - len(raw)
    struct.pack_into("<II", raw, eocd + 12, cd_size, base_offset + orig_cd_offset)
    return virtual_size, base_offset, bytes(raw)


def test_curation_priority_derivation_and_reusable_non_destructive_demotion(
    tmp_path: Path,
) -> None:
    from labpaper.curation.curation import (
        add_source,
        demote_paper,
        finalize_demotion,
        is_priority,
        promote_paper,
    )

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "curation_store")
    tables = PaperTables.load(root, today)

    key = "39400001"
    tables.add_paper({"paper": key, "published": dt.date(2024, 5, 1)})
    add_source(tables, key, "geo_link", source_ref="GSE40001", actor="sync", today=today)
    assert is_priority(tables, key) is False
    assert tables.papers[key]["priority"] is False

    # Two active non-GEO sources: tier2_author + promoted_geo.
    add_source(tables, key, "tier2_author", source_ref="t2:author-a", actor="bot", today=today)
    promote_paper(tables, key, actor="alice", note="grant", today=today)
    assert is_priority(tables, key) is True
    assert tables.papers[key]["priority"] is True

    saved_pdf = tables.write_file(
        key, "pdf", f"{key}.pdf", b"%PDF-1.5 keep me", tier="openalex", fetched=today
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "fig_lost",
            "item_type": "main_fig",
            "label": "Figure 2",
            "state": "lost",
        }
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "fig_held",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "held",
        }
    )

    # Demoting only promoted_geo keeps priority=True because tier2_author is still active.
    closed_partial = demote_paper(
        tables, key, actor="alice", source_types=("promoted_geo",), note="unpromote"
    )
    assert closed_partial == 0
    assert is_priority(tables, key) is True
    assert tables.papers[key]["priority"] is True
    assert {i["item_id"]: i["state"] for i in tables.items_for(key)} == {
        "fig_lost": "lost",
        "fig_held": "held",
    }

    # Deactivating the remaining tier2_author source and calling finalize_demotion (as authors
    # retirement does) clears priority=False and closes open lost items without deleting files.
    for src in tables.sources_for(key):
        if src["source_type"] == "tier2_author":
            tables.put_source({**src, "active": False})

    still_prio, closed_final = finalize_demotion(tables, key, reason="author retired (t2:author-a)")
    assert still_prio is False
    assert closed_final == 1
    assert is_priority(tables, key) is False
    assert tables.papers[key]["priority"] is False

    items = {i["item_id"]: i for i in tables.items_for(key)}
    assert items["fig_lost"]["state"] == "superseded"
    assert items["fig_lost"]["note"] == "author retired (t2:author-a)"
    assert items["fig_held"]["state"] == "held"
    assert (root / str(saved_pdf["path"])).is_file()


def test_verify_module_imports_nothing_from_read_and_degrades_without_pdf_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from labpaper.curation import verify
    from labpaper.errors import PdfDependencyError

    # Static import check: curation/verify.py must not import labpaper.read or labpaper.text.
    tree = ast.parse(Path(verify.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    assert not any(
        mod == "labpaper.read" or mod.startswith("labpaper.read.") or mod == "labpaper.text"
        for mod in imported
    )
    assert verify.PdfDependencyError is PdfDependencyError

    # Block optional [pdf] dependencies (pymupdf and PIL) and verify graceful fallback.
    monkeypatch.setitem(sys.modules, "pymupdf", None)
    monkeypatch.setitem(sys.modules, "PIL", None)
    monkeypatch.setitem(sys.modules, "PIL.Image", None)

    # Low-level PDF/raster primitives still signal PdfDependencyError.
    with pytest.raises(PdfDependencyError):
        verify.verify_pdf_quality(b"%PDF-1.7 minimal")
    with pytest.raises(PdfDependencyError):
        verify.verify_raster(b"\x89PNG\r\n\x1a\nfake")

    # High-level verify_asset degrades gracefully on valid magic while still rejecting blocks.
    pdf_ver = verify.verify_asset(b"%PDF-1.7 minimal", "article.pdf", "pdf")
    assert pdf_ver.state == "held"
    assert pdf_ver.mime == "application/pdf"
    assert pdf_ver.reason == "pdf_extra_missing"

    fig_pdf_ver = verify.verify_asset(b"%PDF-1.7 figure", "fig1.pdf", "figure")
    assert fig_pdf_ver.state == "held"
    assert fig_pdf_ver.reason == "pdf_extra_missing"

    raster_ver = verify.verify_asset(b"\x89PNG\r\n\x1a\nfake", "fig1.png", "figure")
    assert raster_ver.state == "held"
    assert raster_ver.mime == "image/png"
    assert raster_ver.reason == "pdf_extra_missing"

    html_ver = verify.verify_asset(
        b"<!DOCTYPE html><html><body>Blocked</body></html>", "article.pdf", "pdf"
    )
    assert html_ver.state == "lost"
    assert html_ver.reason == "html_bot_block"

    mismatch_ver = verify.verify_asset(b"plain text not pdf", "article.pdf", "pdf")
    assert mismatch_ver.state == "lost"
    assert mismatch_ver.reason == "magic_mismatch"


def test_deferred_asset_policy_tail_range_zip_only_for_priority_papers(tmp_path: Path) -> None:
    from labpaper.acquire.repositories import fetch_repository_supplements
    from labpaper.curation.assets import (
        BULK_SUPPLEMENT_CAP_BYTES,
        PRIORITY_SUPPLEMENT_CAP_BYTES,
        maybe_record_deferred_asset,
        supplement_cap_bytes,
    )
    from labpaper.curation.curation import add_source

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "deferred_store")
    tables = PaperTables.load(root, today)

    prio_key = "39400010"
    bulk_key = "39400011"
    tables.add_paper({"paper": prio_key, "pmid": 39400010})
    tables.add_paper({"paper": bulk_key, "pmid": 39400011})
    add_source(tables, prio_key, "lab_curated", source_ref="manual:alice", today=today)
    add_source(tables, bulk_key, "geo_link", source_ref="GSE40011", today=today)

    assert supplement_cap_bytes(tables, prio_key) == PRIORITY_SUPPLEMENT_CAP_BYTES
    assert supplement_cap_bytes(tables, bulk_key) == BULK_SUPPLEMENT_CAP_BYTES

    virtual_size, base_offset, tail_blob = _make_virtual_large_zip(
        {"data/matrix.tsv": b"g\tv\nA\t1\n", "data/readme.txt": b"notes\n"},
        virtual_size=120 * 1024 * 1024,
    )

    def handler(
        method: str, url: str, _body: bytes | None, headers: Mapping[str, str]
    ) -> FakeResponse:
        if url.endswith("/records/777"):
            return json_response(
                {
                    "files": [
                        {
                            "key": "Bulk_Oversized.zip",
                            "size": virtual_size,
                            "links": {"self": "https://zenodo.org/files/Bulk_Oversized.zip"},
                        }
                    ]
                }
            )
        if method == "HEAD":
            return FakeResponse(
                b"",
                status=200,
                headers={"Content-Length": str(virtual_size), "Accept-Ranges": "bytes"},
            )
        range_hdr = headers.get("Range") or headers.get("range")
        assert range_hdr is not None
        assert range_hdr.startswith("bytes=")
        start_s, end_s = range_hdr.removeprefix("bytes=").split("-", 1)
        start, end = int(start_s), int(end_s)
        out = bytearray(end - start + 1)
        overlap_start = max(start, base_offset)
        overlap_end = min(end + 1, virtual_size)
        if overlap_start < overlap_end:
            out[overlap_start - start : overlap_end - start] = tail_blob[
                overlap_start - base_offset : overlap_end - base_offset
            ]
        return FakeResponse(bytes(out), status=206)

    # 1. Priority paper oversized .zip -> runs 64 KiB tail Range ZIP check via PacedClient.
    prio_transport = FakeTransport(handler)
    prio_client = PacedClient(prio_transport, fast_limiter())
    prio_res = maybe_record_deferred_asset(
        tables,
        prio_key,
        item_id="supp_bundle",
        file_name="Huge_Bundle.zip",
        url="https://repo.example/Huge_Bundle.zip",
        size=virtual_size,
        source="zenodo",
        discovered_from="zenodo_api",
        client=prio_client,
    )
    assert prio_res is not None
    assert prio_res.reason == f"size>{PRIORITY_SUPPLEMENT_CAP_BYTES}"
    assert prio_res.archive_members == ("data/matrix.tsv", "data/readme.txt")
    # Size is already known, so tail_range_zip_inspect skips HEAD and issues only the tail GET.
    assert [c["method"] for c in prio_transport.calls] == ["GET"]
    assert prio_client.traffic.requests.total() == 1

    # 2. Bulk GEO paper oversized .zip (even >100 MiB) -> deferred with ZERO Range probes.
    bulk_transport = FakeTransport(handler)
    bulk_client = PacedClient(bulk_transport, fast_limiter())
    bulk_res = maybe_record_deferred_asset(
        tables,
        bulk_key,
        item_id="bulk_bundle",
        file_name="Bulk_Bundle.zip",
        url="https://repo.example/Bulk_Bundle.zip",
        size=virtual_size,
        source="pmc",
        discovered_from="jats_xml",
        client=bulk_client,
    )
    assert bulk_res is not None
    assert bulk_res.reason == f"size>{BULK_SUPPLEMENT_CAP_BYTES}"
    assert bulk_res.archive_members is None
    assert bulk_transport.calls == []

    # 3. Video on priority paper -> deferred as supp_movie with ZERO Range probes.
    vid_transport = FakeTransport(handler)
    vid_res = maybe_record_deferred_asset(
        tables,
        prio_key,
        item_id="movie1",
        file_name="Movie_S1.mp4",
        url="https://repo.example/Movie_S1.mp4",
        size=virtual_size,
        source="elife_cdn",
        discovered_from="elife_api",
        transport=vid_transport,
        limiter=fast_limiter(),
    )
    assert vid_res is not None
    assert vid_res.reason == "video"
    assert vid_res.archive_members is None
    assert vid_transport.calls == []

    # 4. Priority-assets repository route delegates to shared policy: bulk GEO skips Range probe.
    repo_transport = FakeTransport(handler)
    route_res = fetch_repository_supplements(
        tables, bulk_key, "zenodo", "777", repo_transport, fast_limiter(), today
    )
    assert route_res.deferred_items == 1
    assert [c["url"] for c in repo_transport.calls] == ["https://zenodo.org/api/records/777"]
    bulk_files = {r["name"]: r for r in tables.files_for(bulk_key)}
    assert bulk_files["Bulk_Oversized.zip"]["state"] == "cataloged_deferred"
    assert bulk_files["Bulk_Oversized.zip"]["archive_members"] is None


def test_unified_file_superseding_across_assets_upgrade_and_human_upload(
    tmp_path: Path,
) -> None:
    from labpaper.curation.assets import upgrade_degraded_figures
    from labpaper.curation.upload import ingest_upload

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "supersede_store")
    inbox_root = tmp_path / "inbox_stage"
    tables = PaperTables.load(root, today)
    key = "39400020"
    tables.add_paper({"paper": key, "pmid": 39400020, "priority": True})

    # Seed degraded Figure 1 and unrelated Figure 2.
    low_jpg = _make_image_bytes(800, 600, fmt="JPEG")
    hi_png = _make_image_bytes(1600, 900, fmt="PNG")
    old_fig1 = tables.write_file(
        key, "figure", "fig1_s3.jpg", low_jpg, state="degraded", source="pmc", fetched=today
    )
    tables.write_file(
        key, "figure", "fig2_keep.png", hi_png, state="held", source="pmc", fetched=today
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
            "file_name": "fig1_s3.jpg",
            "role": "primary",
        }
    )
    tables.put_item(
        {
            "paper": key,
            "item_id": "fig2",
            "item_type": "main_fig",
            "label": "Figure 2",
            "state": "held",
            "discovered_from": "jats_xml",
        }
    )
    tables.put_item_file(
        {
            "paper": key,
            "item_id": "fig2",
            "file_kind": "figure",
            "file_name": "fig2_keep.png",
            "role": "primary",
        }
    )

    # 1. Upgrade degraded Figure 1 from a 300-DPI composite PDF -> supersedes fig1_s3.jpg.
    hi_img = _make_image_bytes(600, 600, fmt="JPEG")
    composite_pdf = _make_pdf_bytes(
        [
            {
                "text": "Figure 1. High-resolution overview.\n",
                "images": [{"rect": (72, 100, 216, 244), "bytes": hi_img}],
                "drawings": 60,
            }
        ]
    )
    upgraded = upgrade_degraded_figures(tables, key, composite_pdf, today)
    assert upgraded == ["fig1"]
    files = {r["name"]: r for r in tables.files_for(key)}
    assert files["fig1_s3.jpg"]["state"] == "superseded"
    assert files["fig1_s3.jpg"]["superseded_by"] == "fig1_300dpi.png"
    assert files["fig1_300dpi.png"]["state"] == "held"
    assert files["fig2_keep.png"]["state"] == "held"
    assert (root / str(old_fig1["path"])).is_file()

    # 2. Human upload replaces Figure 1 again -> supersedes prior linked files + emits delta op.
    upload_path = tmp_path / "Figure_1_author_master.png"
    upload_path.write_bytes(hi_png)
    res = ingest_upload(
        tables,
        key,
        upload_path,
        "figure",
        ["fig1"],
        uploader="alice",
        source_note="Author-supplied master",
        today=today,
        inbox_root=inbox_root,
        batch_id="batch-sup-01",
        now="2026-06-01T12:00:00Z",
    )
    assert set(res.superseded_files) == {"fig1_s3.jpg", "fig1_300dpi.png"}
    files_after = {r["name"]: r for r in tables.files_for(key)}
    assert files_after["fig1_300dpi.png"]["state"] == "superseded"
    assert files_after["fig1_300dpi.png"]["superseded_by"] == "Figure_1_author_master.png"
    assert files_after["fig2_keep.png"]["state"] == "held"

    assert res.batch_dir is not None
    delta_ops = [
        json.loads(line)
        for line in (res.batch_dir / "delta.jsonl").read_text(encoding="utf-8").splitlines()
        if line
    ]
    superseded_deltas = [
        op["row"]["name"]
        for op in delta_ops
        if op["table"] == "files" and op["row"].get("state") == "superseded"
    ]
    assert set(superseded_deltas) == {"fig1_s3.jpg", "fig1_300dpi.png"}


def test_assets_and_upload_degrade_gracefully_without_pdf_extra(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from labpaper.curation.assets import (
        PdfInventoryResult,
        expand_bundle_items,
        extract_pdf_captions_and_citations,
        upgrade_degraded_figures,
    )
    from labpaper.curation.upload import ingest_upload

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "no_pdf_store")
    tables = PaperTables.load(root, today)
    key = "39400030"
    tables.add_paper({"paper": key, "pmid": 39400030, "priority": True})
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

    sample_zip = _make_zip_bytes({"Table_S1.csv": b"gene,val\nTP53,1\n"})
    fake_pdf = b"%PDF-1.7\n% minimal header\n%%EOF\n"

    # Block pymupdf and PIL to simulate lean install without [pdf].
    monkeypatch.setitem(sys.modules, "pymupdf", None)
    monkeypatch.setitem(sys.modules, "PIL", None)
    monkeypatch.setitem(sys.modules, "PIL.Image", None)

    # 1. PDF caption extraction returns empty inventory on bytes, still parses plain text.
    assert extract_pdf_captions_and_citations(fake_pdf) == PdfInventoryResult((), ())
    text_inv = extract_pdf_captions_and_citations("Figure 1. Overview.\nSee Figures S1-S2.\n")
    assert text_inv.caption_items == ("Figure 1",)
    assert text_inv.cited_items == ("Figure 1", "Figure S1", "Figure S2")

    # 2. Bundle expansion skips PDF gracefully while still expanding ZIP archives.
    assert expand_bundle_items(tables, key, "MOESM1.pdf", fake_pdf) == []
    zip_items = expand_bundle_items(tables, key, "Archive_S1.zip", sample_zip)
    assert len(zip_items) == 1

    # 3. Degraded figure upgrade returns [] gracefully without touching degraded items.
    assert upgrade_degraded_figures(tables, key, fake_pdf, today) == []
    assert {i["item_id"]: i["state"] for i in tables.items_for(key)}["fig1"] == "degraded"

    # 4. Human upload accepts valid %PDF- gracefully, while still rejecting HTML bot blocks.
    pdf_file = tmp_path / "manuscript.pdf"
    pdf_file.write_bytes(fake_pdf)
    res = ingest_upload(
        tables,
        key,
        pdf_file,
        "pdf",
        ["supp_pdf"],
        uploader="alice",
        source_note="manual pdf",
        today=today,
    )
    assert res.state == "held"

    html_as_pdf = tmp_path / "blocked.pdf"
    html_as_pdf.write_bytes(b"<!DOCTYPE html><html><body>Cloudflare</body></html>")
    with pytest.raises(UploadRejectedError) as exc_info:
        ingest_upload(
            tables, key, html_as_pdf, "pdf", ["supp_bad"], uploader="alice", source_note="x"
        )
    assert exc_info.value.reason == "html_bot_block"


def test_curation_upload_is_typer_free_and_emits_inbox_batches_via_sync_seam(
    tmp_path: Path,
) -> None:
    from labpaper.curation import upload as upload_mod

    # Domain module must import zero typer.
    tree = ast.parse(Path(upload_mod.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    assert not any(mod == "typer" or mod.startswith("typer.") for mod in imported)

    today = dt.date(2026, 6, 1)
    key = "39400040"
    csv_raw = b"gene,score\nSOX2,4.2\nNANOG,3.9\n"
    csv_file = tmp_path / "Table_S1.csv"
    csv_file.write_bytes(csv_raw)

    inbox_root = tmp_path / "lims_staging"
    backend = FakeGcsBackend(bucket="liulab-test")

    # Metadata-only LIMS mode (tables=None) writes both local batch and GCS inbox batch.
    res = upload_mod.ingest_upload(
        None,
        key,
        csv_file,
        "supplement",
        ["supp_table_1"],
        uploader="carol",
        source_note="LIMS web upload",
        today=today,
        inbox_root=inbox_root,
        gcs_backend=backend,
        batch_id="lims-20260601-01",
        now="2026-06-01T15:00:00Z",
    )

    expected_rel = stored_rel_path(key, "supplement", "Table_S1.csv")
    assert res.rel_path == expected_rel
    assert res.rel_path.endswith(".csv.zst")
    assert res.size == len(csv_raw)
    assert res.md5 == hashlib.md5(csv_raw, usedforsecurity=False).hexdigest()
    assert res.batch_dir is not None

    # Local batch verifies cleanly via sync.inbox.verify_local_batch and zstd decompresses.
    verified = verify_local_batch(res.batch_dir, site="lims", batch_id="lims-20260601-01")
    assert verified.marker.payloads == (expected_rel,)
    local_payload = (res.batch_dir / "payload" / expected_rel).read_bytes()
    assert decompress_bytes(local_payload) == csv_raw

    # GCS inbox batch is listed as ready via sync.inbox.list_ready_batches.
    ready_batches = list_ready_batches(backend)
    assert len(ready_batches) == 1
    site, bid, marker = ready_batches[0]
    assert (site, bid) == ("lims", "lims-20260601-01")
    assert marker.payloads == (expected_rel,)
    gcs_payload, _ = backend.get_bytes(f"inbox/lims/lims-20260601-01/payload/{expected_rel}")
    assert decompress_bytes(gcs_payload) == csv_raw

    # Duplicate batch_id fails cleanly via ifGenerationMatch=0 CAS.
    with pytest.raises(PreconditionFailedError):
        upload_mod.ingest_upload(
            None,
            key,
            csv_file,
            "supplement",
            ["supp_table_1"],
            uploader="carol",
            source_note="duplicate batch",
            today=today,
            gcs_backend=backend,
            batch_id="lims-20260601-01",
            now="2026-06-01T15:01:00Z",
        )
