"""Tests for Ticket #37: acquire retrieval adapters (pmc, daily, publishers, repositories) and lifecycle."""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import urllib.parse
import zipfile
from collections.abc import Mapping
from pathlib import Path

import pytest

from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
from labpaper.acquire.http import RateLimiter, Traffic
from labpaper.acquire.openalex import Account, OpenAlexClient
from labpaper.curation.curation import add_source
from labpaper.errors import PdfDependencyError
from labpaper.store.layout import init_store
from labpaper.store.tables import PaperTables


def _make_zip_bytes(members: Mapping[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def _serve_range_zip(
    method: str,
    headers: Mapping[str, str],
    zip_bytes: bytes,
) -> FakeResponse:
    if method == "HEAD":
        return FakeResponse(
            b"",
            status=200,
            headers={"Content-Length": str(len(zip_bytes)), "Accept-Ranges": "bytes"},
        )
    range_hdr = headers.get("Range") or headers.get("range")
    if range_hdr and range_hdr.startswith("bytes="):
        start_s, end_s = range_hdr.removeprefix("bytes=").split("-", 1)
        start, end = int(start_s), min(int(end_s), len(zip_bytes) - 1)
        return FakeResponse(
            zip_bytes[start : end + 1],
            status=206,
            headers={"Content-Range": f"bytes {start}-{end}/{len(zip_bytes)}"},
        )
    return FakeResponse(zip_bytes, status=200)


def _s3_list_xml(prefix: str, entries: list[tuple[str, bytes]]) -> bytes:
    items = []
    for key, payload in entries:
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        items.append(
            f"<Contents><Key>{key}</Key><Size>{len(payload)}</Size><ETag>&quot;{etag}&quot;</ETag></Contents>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>"
        f"{''.join(items)}</ListBucketResult>"
    ).encode()


def _make_valid_pdf() -> bytes:
    """Build a minimal spec-compliant 1-page PDF-1.4 container in memory."""
    body_objs = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] >>\nendobj\n",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets: list[int] = [0]
    for obj in body_objs:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(offsets)}\n".encode("ascii"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode(
            "ascii"
        )
    )
    return bytes(out)


_VALID_PDF = _make_valid_pdf()


def test_daily_pass_rejects_corrupt_pdf_via_verify_asset(tmp_path: Path) -> None:
    from labpaper.acquire.daily import daily_pass

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "daily_corrupt")
    tables = PaperTables.load(root, today)

    # Paper 1: OpenAlex returns corrupt %PDF- header bytes -> rejected via verify_asset.
    tables.add_paper(
        {
            "paper": "410001",
            "openalex": "W410001",
            "published": dt.date(2024, 1, 1),
            "openalex_pdf": True,
        }
    )
    # Paper 2: OpenAlex returns valid PDF -> accepted.
    tables.add_paper(
        {
            "paper": "410002",
            "openalex": "W410002",
            "published": dt.date(2024, 1, 2),
            "openalex_pdf": True,
        }
    )
    # Paper 3: Host URL 1 returns 503 (halves limiter), URL 2 returns corrupt PDF -> failed.
    tables.add_paper(
        {
            "paper": "410003",
            "published": dt.date(2024, 1, 3),
            "openalex_pdf": False,
            "host_pdf_urls": [
                "https://host.example.org/410003_503.pdf",
                "https://host.example.org/410003_corrupt.pdf",
            ],
        }
    )
    # Paper 4: Host URL returns valid PDF -> accepted.
    tables.add_paper(
        {
            "paper": "410004",
            "published": dt.date(2024, 1, 4),
            "openalex_pdf": False,
            "host_pdf_urls": ["https://host.example.org/410004_valid.pdf"],
        }
    )

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        path = urllib.parse.urlsplit(url).path
        if path.endswith("/W410001.pdf"):
            return FakeResponse(b"%PDF-1.7 truncated-garbage-not-a-container")
        if path.endswith("/W410002.pdf"):
            return FakeResponse(_VALID_PDF)
        if path.endswith("/410003_503.pdf"):
            return FakeResponse(b"busy", status=503)
        if path.endswith("/410003_corrupt.pdf"):
            return FakeResponse(b"%PDF-1.4 broken-body")
        if path.endswith("/410004_valid.pdf"):
            return FakeResponse(_VALID_PDF)
        return FakeResponse(b"Not Found", status=404)

    transport = FakeTransport(handler)
    traffic = Traffic()
    host_limiter = RateLimiter(10.0, inflight=2, sleep=lambda _: None)
    oa = OpenAlexClient(
        transport,
        fast_limiter(),
        accounts=[Account(key="sk-test", email="qa@lab.org")],
        sleep=lambda _: None,
    )

    summary = daily_pass(
        tables,
        oa,
        transport,
        host_limiter,
        today,
        quota_per_account=10,
        traffic=traffic,
        sleep=lambda _: None,
    )

    assert summary.openalex_fetched == 1
    assert summary.host_fetched == 1
    assert summary.failed == 2
    assert not tables.files_for("410001")
    assert len(tables.files_for("410002", kind="pdf")) == 1
    assert not tables.files_for("410003")
    assert len(tables.files_for("410004", kind="pdf")) == 1

    # Corrupt OpenAlex and host PDFs record verify_asset's reason instead of accepting b"%PDF".
    oa_attempts = [a for a in tables.attempts_for("410001") if a["tier"] == "openalex"]
    assert oa_attempts[0]["outcome"] == "failed"
    assert oa_attempts[0]["detail"] == "corrupt_container"
    host_attempts = [a for a in tables.attempts_for("410003") if a["tier"] == "host"]
    assert host_attempts[0]["outcome"] == "failed"
    assert host_attempts[0]["detail"] == "corrupt_container"

    # Host fallback went through PacedClient: 503 halved host_limiter and traffic was recorded.
    assert host_limiter.rate == pytest.approx(5.0)
    assert traffic.requests["host.example.org 503"] == 1
    assert traffic.requests["host.example.org 200"] == 2


def test_daily_pass_graceful_fallback_when_pdf_extra_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from labpaper.acquire.daily import daily_pass
    from labpaper.curation import verify

    def _no_pymupdf() -> object:
        raise PdfDependencyError("pymupdf missing")

    monkeypatch.setattr(verify, "_import_pymupdf", _no_pymupdf)

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "daily_no_pdf_extra")
    tables = PaperTables.load(root, today)
    tables.add_paper(
        {
            "paper": "420001",
            "openalex": "W420001",
            "published": dt.date(2024, 1, 1),
            "openalex_pdf": True,
        }
    )
    tables.add_paper(
        {
            "paper": "420002",
            "openalex": "W420002",
            "published": dt.date(2024, 1, 2),
            "openalex_pdf": True,
        }
    )
    tables.add_paper(
        {
            "paper": "420003",
            "published": dt.date(2024, 1, 3),
            "openalex_pdf": False,
            "host_pdf_urls": ["https://host.example.org/420003.pdf"],
        }
    )

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "W420001.pdf" in url:
            return FakeResponse(b"%PDF-1.7 minimal-magic-only")
        if "W420002.pdf" in url:
            return FakeResponse(b"<!DOCTYPE html><html><body>Access Denied</body></html>")
        if "420003.pdf" in url:
            return FakeResponse(b"%PDF-1.7 host-magic-only")
        return FakeResponse(b"Not Found", status=404)

    transport = FakeTransport(handler)
    oa = OpenAlexClient(
        transport,
        fast_limiter(),
        accounts=[Account(key="sk-test", email="qa@lab.org")],
        sleep=lambda _: None,
    )

    summary = daily_pass(
        tables,
        oa,
        transport,
        fast_limiter(),
        today,
        quota_per_account=10,
        sleep=lambda _: None,
    )

    assert summary.openalex_fetched == 1
    assert summary.host_fetched == 1
    assert summary.failed == 1
    assert len(tables.files_for("420001", kind="pdf")) == 1
    assert not tables.files_for("420002")
    assert len(tables.files_for("420003", kind="pdf")) == 1
    failed_attempt = tables.attempts_for("420002")[0]
    assert failed_attempt["outcome"] == "failed"
    assert failed_attempt["detail"] == "html_bot_block"


def test_pmc_sync_uses_paced_client_and_priority_only_tail_range_zip(tmp_path: Path) -> None:
    from labpaper.acquire.pmc import pmc_sync

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "pmc_paced")
    tables = PaperTables.load(root, today)

    prio_key = "430001"
    bulk_key = "430002"
    tables.add_paper({"paper": prio_key, "pmcid": "PMC4301", "published": dt.date(2024, 1, 1)})
    tables.add_paper({"paper": bulk_key, "pmcid": "PMC4302", "published": dt.date(2024, 1, 1)})
    add_source(tables, prio_key, "lab_curated", source_ref="manual:alice", today=today)
    add_source(tables, bulk_key, "geo_link", source_ref="GSE4302", today=today)

    jats = b"""<article xmlns:xlink="http://www.w3.org/1999/xlink">
      <body>
        <supplementary-material id="SuppZip">
          <label>Supplementary Archive</label>
          <media xlink:href="oversized_bundle.zip"/>
        </supplementary-material>
        <supplementary-material id="SuppCsv">
          <label>Supplementary Table 1</label>
          <media xlink:href="small.csv"/>
        </supplementary-material>
      </body>
    </article>"""
    zip_bytes = _make_zip_bytes({"tables/S1.csv": b"a,b\n1,2\n" * 40})
    small_csv = b"gene,val\nTP53,1\n"

    s3_objects = {
        "PMC4301.1/PMC4301.xml": jats,
        "PMC4301.1/oversized_bundle.zip": zip_bytes,
        "PMC4301.1/small.csv": small_csv,
        "PMC4302.1/PMC4302.xml": jats,
        "PMC4302.1/oversized_bundle.zip": zip_bytes,
        "PMC4302.1/small.csv": small_csv,
    }
    first_list_503 = True

    def handler(
        method: str, url: str, _body: bytes | None, headers: dict[str, str]
    ) -> FakeResponse:
        nonlocal first_list_503
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            if first_list_503:
                first_list_503 = False
                return FakeResponse(b"SlowDown", status=503, headers={"Retry-After": "0"})
            prefix = qs["prefix"][0]
            matched = [(k, v) for k, v in s3_objects.items() if k.startswith(prefix)]
            return FakeResponse(_s3_list_xml(prefix, matched))
        key = parsed.path.lstrip("/")
        if key.endswith("oversized_bundle.zip"):
            return _serve_range_zip(method, headers, zip_bytes)
        payload = s3_objects[key]
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        return FakeResponse(payload, headers={"ETag": f'"{etag}"'})

    transport = FakeTransport(handler)
    limiter = RateLimiter(20.0, inflight=2, sleep=lambda _: None)
    traffic = Traffic()

    results = pmc_sync(
        tables,
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    assert len(results) == 2
    assert all(r.held_items == 1 and r.deferred_items == 1 for r in results)

    # PacedClient retried the 503, halved the limiter, and recorded traffic.
    assert limiter.rate == pytest.approx(10.0)
    assert traffic.requests["pmc-oa-opendata.s3.amazonaws.com 503"] == 1

    # Priority paper inspected oversized ZIP via tail Range; bulk GEO paper skipped Range probes.
    prio_zip = next(f for f in tables.files_for(prio_key) if f["name"] == "oversized_bundle.zip")
    bulk_zip = next(f for f in tables.files_for(bulk_key) if f["name"] == "oversized_bundle.zip")
    assert prio_zip["state"] == "cataloged_deferred"
    assert prio_zip["archive_members"] == ["tables/S1.csv"]
    assert bulk_zip["state"] == "cataloged_deferred"
    assert bulk_zip["archive_members"] is None
    assert not any("PMC4302.1/oversized_bundle.zip" in c["url"] for c in transport.calls)


def test_elife_and_plos_routes_use_paced_client_and_priority_only_tail_range_zip(
    tmp_path: Path,
) -> None:
    from labpaper.acquire.publishers import fetch_elife_assets, fetch_plos_assets

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "pub_routes")
    tables = PaperTables.load(root, today)

    elife_prio, elife_bulk = "440001", "440002"
    plos_prio = "10.1371/journal.pbio.4400001"
    plos_bulk = "10.1371/journal.pbio.4400002"
    for p in (elife_prio, elife_bulk):
        tables.add_paper({"paper": p, "pmid": int(p)})
    for d in (plos_prio, plos_bulk):
        tables.add_paper({"paper": d, "doi": d})
    add_source(tables, elife_prio, "lab_curated", source_ref="manual:alice", today=today)
    add_source(tables, elife_bulk, "geo_link", source_ref="GSE440002", today=today)
    add_source(tables, plos_prio, "promoted_geo", source_ref="promoted:pi", today=today)
    add_source(tables, plos_bulk, "geo_link", source_ref="GSE440003", today=today)

    zip_bytes = _make_zip_bytes({"bundle/table_s1.csv": b"x,y\n1,2\n" * 40})
    elife_json = {
        "id": "44001",
        "body": [
            {
                "type": "file",
                "id": "supp_zip",
                "label": "Supplementary archive",
                "uri": "https://cdn.elifesciences.org/articles/44001/archive.zip",
            }
        ],
    }
    plos_jats = b"""<article xmlns:xlink="http://www.w3.org/1999/xlink">
      <body>
        <supplementary-material id="s1">
          <label>S1 Archive</label>
          <media xlink:href="info:doi/10.1371/journal.pbio.4400001.s001"/>
        </supplementary-material>
      </body>
    </article>"""

    elife_first_503 = True

    def handler(
        method: str, url: str, _body: bytes | None, headers: dict[str, str]
    ) -> FakeResponse:
        nonlocal elife_first_503
        if url == "https://api.elifesciences.org/articles/44001":
            if elife_first_503:
                elife_first_503 = False
                return FakeResponse(b"retry", status=503, headers={"Retry-After": "0"})
            return json_response(elife_json)
        if url.endswith("/archive.zip"):
            return _serve_range_zip(method, headers, zip_bytes)
        if "type=manuscript" in url:
            return FakeResponse(plos_jats, headers={"Content-Type": "application/xml"})
        if "type=supplementary" in url:
            if method == "HEAD":
                return FakeResponse(b"Forbidden", status=403)
            if method == "GET" and headers.get("Range") == "bytes=0-1023":
                return FakeResponse(
                    zip_bytes[:1024],
                    status=206,
                    headers={
                        "Content-Range": f"bytes 0-{min(1023, len(zip_bytes) - 1)}/{len(zip_bytes)}",
                        "Content-Disposition": 'attachment; filename="plos_bundle.zip"',
                    },
                )
            return _serve_range_zip(method, headers, zip_bytes)
        return FakeResponse(b"Not Found", status=404)

    transport = FakeTransport(handler)
    limiter = RateLimiter(10.0, inflight=2, sleep=lambda _: None)
    traffic = Traffic()

    res_ep = fetch_elife_assets(
        tables,
        elife_prio,
        "44001",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    res_eb = fetch_elife_assets(
        tables,
        elife_bulk,
        "44001",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    assert res_ep.deferred_items == 1
    assert res_eb.deferred_items == 1
    assert limiter.rate == pytest.approx(5.0)
    assert traffic.requests["api.elifesciences.org 503"] == 1

    ep_file = next(f for f in tables.files_for(elife_prio) if f["name"] == "archive.zip")
    eb_file = next(f for f in tables.files_for(elife_bulk) if f["name"] == "archive.zip")
    assert ep_file["archive_members"] == ["bundle/table_s1.csv"]
    assert eb_file["archive_members"] is None

    res_pp = fetch_plos_assets(
        tables,
        plos_prio,
        plos_prio,
        "plosbiology",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    calls_before_bulk = len(transport.calls)
    res_pb = fetch_plos_assets(
        tables,
        plos_bulk,
        plos_bulk,
        "plosbiology",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    assert res_pp.deferred_items == 1
    assert res_pb.deferred_items == 1
    pp_file = next(f for f in tables.files_for(plos_prio) if f["name"] == "plos_bundle.zip")
    pb_file = next(f for f in tables.files_for(plos_bulk) if f["name"] == "plos_bundle.zip")
    assert pp_file["archive_members"] == ["bundle/table_s1.csv"]
    assert pb_file["archive_members"] is None
    # PLOS never relies on HEAD (which PLOS rejects with 403), neither for priority nor bulk.
    assert not any(
        c["method"] == "HEAD" and "journals.plos.org" in c["url"] for c in transport.calls
    )
    assert not any(c["method"] == "HEAD" for c in transport.calls[calls_before_bulk:])


def test_repository_routes_use_paced_client_and_priority_only_tail_range_zip(
    tmp_path: Path,
) -> None:
    from labpaper.acquire.repositories import (
        discover_datacite_supplements,
        fetch_repository_supplements,
    )

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "repo_routes")
    tables = PaperTables.load(root, today)
    prio_key, bulk_key = "450001", "450002"
    tables.add_paper({"paper": prio_key, "pmid": 450001})
    tables.add_paper({"paper": bulk_key, "pmid": 450002})
    add_source(tables, prio_key, "lab_curated", source_ref="manual:alice", today=today)
    add_source(tables, bulk_key, "geo_link", source_ref="GSE450002", today=today)

    zip_bytes = _make_zip_bytes({"repo/counts.tsv": b"k\tv\n1\t2\n" * 40})
    doi = "10.1038/s41586-026-00001-0"
    datacite_payload = {
        "data": [
            {
                "id": "10.5281/zenodo.450001",
                "attributes": {
                    "publisher": "Zenodo",
                    "url": "https://zenodo.org/records/450001",
                    "types": {"resourceTypeGeneral": "Dataset"},
                    "relatedIdentifiers": [
                        {"relatedIdentifier": doi, "relationType": "IsSupplementTo"}
                    ],
                },
            }
        ]
    }
    zenodo_meta = {
        "files": [
            {
                "key": "dataset_bundle.zip",
                "size": len(zip_bytes),
                "links": {"self": "https://zenodo.org/files/dataset_bundle.zip"},
            }
        ]
    }
    first_dc_503 = True

    def handler(
        method: str, url: str, _body: bytes | None, headers: dict[str, str]
    ) -> FakeResponse:
        nonlocal first_dc_503
        if "api.datacite.org" in url:
            if first_dc_503:
                first_dc_503 = False
                return FakeResponse(b"busy", status=503, headers={"Retry-After": "0"})
            return json_response(datacite_payload)
        if url == "https://zenodo.org/api/records/450001":
            return json_response(zenodo_meta)
        if url.endswith("/dataset_bundle.zip"):
            return _serve_range_zip(method, headers, zip_bytes)
        return FakeResponse(b"Not Found", status=404)

    transport = FakeTransport(handler)
    limiter = RateLimiter(10.0, inflight=2, sleep=lambda _: None)
    traffic = Traffic()

    hits = discover_datacite_supplements(
        doi, transport, limiter, traffic=traffic, sleep=lambda _: None
    )
    assert len(hits) == 1
    assert hits[0].repository == "zenodo"
    assert limiter.rate == pytest.approx(5.0)
    assert traffic.requests["api.datacite.org 503"] == 1

    res_prio = fetch_repository_supplements(
        tables,
        prio_key,
        "zenodo",
        "450001",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    calls_before_bulk = len(transport.calls)
    res_bulk = fetch_repository_supplements(
        tables,
        bulk_key,
        "zenodo",
        "450001",
        transport,
        limiter,
        today,
        supplement_max_bytes=64,
        traffic=traffic,
        sleep=lambda _: None,
    )
    assert res_prio.deferred_items == 1
    assert res_bulk.deferred_items == 1

    prio_zip = next(f for f in tables.files_for(prio_key) if f["name"] == "dataset_bundle.zip")
    bulk_zip = next(f for f in tables.files_for(bulk_key) if f["name"] == "dataset_bundle.zip")
    assert prio_zip["archive_members"] == ["repo/counts.tsv"]
    assert bulk_zip["archive_members"] is None
    assert not any("dataset_bundle.zip" in c["url"] for c in transport.calls[calls_before_bulk:])


def test_store_lifecycle_save_symmetry_and_no_restore_hook(tmp_path: Path) -> None:
    from labpaper.acquire.lifecycle import StoreLifecycle
    from labpaper.links import FakeLinkFeed
    from labpaper.store.release import current_release_id

    assert not hasattr(StoreLifecycle, "restore")

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "lc_symmetry")

    s3_xml = b"<article><body><p>Synced via lifecycle</p></body></article>"
    s3_etag = hashlib.md5(s3_xml, usedforsecurity=False).hexdigest()

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            return FakeResponse(_s3_list_xml("PMC4601.", [("PMC4601.1/PMC4601.xml", s3_xml)]))
        if parsed.netloc == "pmc-oa-opendata.s3.amazonaws.com":
            return FakeResponse(s3_xml, headers={"ETag": f'"{s3_etag}"'})
        if parsed.netloc == "content.openalex.org":
            return FakeResponse(_VALID_PDF)
        return FakeResponse(b"Not Found", status=404)

    transport = FakeTransport(handler)
    traffic = Traffic()
    feed = FakeLinkFeed(papers={"460001": ["PubMed"], "460002": ["SOFT"]}, version="v-test")

    with StoreLifecycle(
        root,
        transport=transport,
        traffic=traffic,
        lock_timeout=0.0,
        sleep=lambda _: None,
    ) as lc:
        # 1. sync_links commits a release.
        link_res = lc.sync_links(feed, today=today)
        assert link_res.added == 2
        assert link_res.release_id == current_release_id(root)

        # 2. run_pmc_sync with zero PMCIDs still commits symmetrically and returns (results, release_id).
        empty_pmc, empty_rel = lc.run_pmc_sync(today=today, limiter=fast_limiter())
        assert empty_pmc == []
        assert empty_rel == current_release_id(root)
        assert empty_rel != link_res.release_id

        # Seed PMCID on 460001 (plus automated PDF to exercise 2-phase replace) and OpenAlex PDF on 460002.
        def _seed(tables: PaperTables) -> None:
            tables.papers["460001"]["pmcid"] = "PMC4601"
            tables.papers["460001"]["published"] = dt.date(2024, 1, 1)
            tables.write_file(
                "460001",
                "pdf",
                "460001.pdf",
                _VALID_PDF,
                tier="openalex",
                source="openalex",
                fetched=today,
            )
            tables.papers["460002"]["openalex"] = "W460002"
            tables.papers["460002"]["openalex_pdf"] = True
            tables.papers["460002"]["published"] = dt.date(2024, 1, 1)

        _, seed_rel = lc.mutate("seed", _seed, today=today)

        # 3. run_pmc_sync commits PMC XML and drops replaced automated PDF, returning (results, release_id).
        pmc_results, pmc_rel = lc.run_pmc_sync(today=today, limiter=fast_limiter())
        assert len(pmc_results) == 1
        assert pmc_results[0].xml_fetched is True
        assert pmc_results[0].replaced_pdfs == 1
        assert pmc_rel == current_release_id(root)
        assert pmc_rel != seed_rel

        # 4. run_daily commits symmetrically and returns (summary, release_id).
        daily_summary, daily_rel = lc.run_daily(
            today=today,
            accounts=[Account(key="sk-lc", email="lc@lab.org")],
            openalex_limiter=fast_limiter(),
            host_limiter=fast_limiter(),
            quota_per_account=5,
        )
        assert daily_summary.openalex_fetched == 1
        assert daily_rel == current_release_id(root)
        assert daily_rel != pmc_rel

        # Shared traffic recorded both PMC S3 and OpenAlex requests.
        assert traffic.requests["pmc-oa-opendata.s3.amazonaws.com 200"] >= 2
        assert traffic.requests["content.openalex.org 200"] == 1
