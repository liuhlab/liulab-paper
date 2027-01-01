"""Tests for tier ladder, PMC S3 sync, OpenAlex client, daily queue, curation, and lifecycle."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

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


def test_ladder_transitions_settle_and_human_upload_protection(tmp_path: Path) -> None:
    from labpaper.ladder import (
        EMBARGO_DAYS,
        ERROR_TRIES,
        FREE,
        NOT_PAPERS,
        TIERS,
        replaced_pdfs,
        settle,
        standing,
    )

    assert TIERS == ("pmc", "openalex", "host", "paperpile")
    assert FREE == ("pmc", "host")
    assert EMBARGO_DAYS == 365
    assert ERROR_TRIES == 3
    assert NOT_PAPERS == ("placeholder", "not-article")

    today = dt.date(2026, 6, 1)
    old = dt.date(2024, 1, 1)
    recent = dt.date(2026, 3, 1)

    # Skipped placeholder / not-article stay skipped.
    assert standing({"status": "skipped", "reason": "placeholder"}, [], [], today) == (
        "skipped",
        "placeholder",
        None,
    )
    assert standing({"status": "skipped", "reason": "not-article"}, [], [], today) == (
        "skipped",
        "not-article",
        None,
    )

    # Retracted papers skip regardless of files.
    assert standing({"retracted": True, "pmcid": "PMC1"}, [], [], today) == (
        "skipped",
        "retracted",
        None,
    )

    # Held XML or PDF is fetched.
    assert standing(
        {"published": old},
        [{"kind": "pdf", "path": "papers/1nnn/1000/1000.pdf", "tier": "openalex"}],
        [],
        today,
    ) == ("fetched", None, None)

    # Embargo blocks paid OpenAlex/manual, but allows FREE tiers (pmc, host).
    assert standing({"published": recent, "openalex_pdf": True}, [], [], today) == (
        "waiting",
        "pmc-embargo",
        None,
    )
    assert standing({"published": recent, "pmcid": "PMC123"}, [], [], today) == (
        "waiting",
        "pmc-embargo",
        "pmc",
    )
    assert standing(
        {"published": recent, "host_pdf_urls": ["https://host/p.pdf"]}, [], [], today
    ) == (
        "waiting",
        "pmc-embargo",
        "host",
    )

    # Post-embargo tier progression: pmc -> openalex -> host -> manual.
    assert standing({"published": old, "pmcid": "PMC123"}, [], [], today) == (
        "waiting",
        "pmc-sync",
        "pmc",
    )
    pmc_errors = [{"tier": "pmc", "outcome": "error"}] * 3
    assert standing(
        {"published": old, "pmcid": "PMC123", "openalex_pdf": True}, [], pmc_errors, today
    ) == ("waiting", "openalex-backlog", "openalex")

    oa_failed = [{"tier": "openalex", "outcome": "failed"}]
    assert standing(
        {"published": old, "openalex_pdf": True, "host_pdf_urls": ["https://h/a.pdf"]},
        [],
        oa_failed,
        today,
    ) == ("waiting", "host-link", "host")

    host_blocked = [*oa_failed, {"tier": "host", "outcome": "blocked"}]
    assert standing(
        {"published": old, "openalex_pdf": True, "host_pdf_urls": ["https://h/a.pdf"]},
        [],
        host_blocked,
        today,
    ) == ("manual", "host-blocked", "paperpile")

    assert standing({"published": old, "openalex_pdf": True}, [], oa_failed, today) == (
        "manual",
        "openalex-failed",
        "paperpile",
    )
    assert standing({"published": old}, [], [], today) == ("manual", "no-route", "paperpile")

    # replaced_pdfs returns automated lower-tier PDFs when PMC XML is held, never human_upload.
    paper_files = [
        {
            "paper": "100001",
            "kind": "xml",
            "name": "100001.xml",
            "path": "p/1.xml.zst",
            "tier": "pmc",
            "source": "pmc",
        },
        {
            "paper": "100001",
            "kind": "pdf",
            "name": "100001.pdf",
            "path": "p/1.pdf",
            "tier": "openalex",
            "source": "openalex",
        },
        {
            "paper": "100001",
            "kind": "pdf",
            "name": "manual.pdf",
            "path": "p/m.pdf",
            "tier": "paperpile",
            "source": "human_upload",
        },
        {
            "paper": "100001",
            "kind": "pdf",
            "name": "pmc.pdf",
            "path": "p/pmc.pdf",
            "tier": "pmc",
            "source": "pmc",
        },
    ]
    to_drop = replaced_pdfs(paper_files)
    assert [r["name"] for r in to_drop] == ["100001.pdf"]

    # Without PMC XML, nothing is replaced.
    assert replaced_pdfs(paper_files[1:]) == []

    # settle updates status, reason, xml_tier, pdf_tier, and priority from paper_sources.
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "200001", "published": old, "openalex_pdf": True})
    tables.add_paper({"paper": "200002", "published": old, "pmcid": "PMC200002"})
    tables.put_source(
        {
            "paper": "200001",
            "source_type": "geo_link",
            "source_id": "SOFT",
            "active": True,
            "added": today,
        }
    )
    tables.put_source(
        {
            "paper": "200002",
            "source_type": "promoted_geo",
            "source_id": "curator",
            "active": True,
            "added": today,
        }
    )
    tables.write_file("200002", "xml", "200002.xml", b"<article/>", tier="pmc", fetched=today)
    settle(tables, today)

    assert tables.papers["200001"]["status"] == "waiting"
    assert tables.papers["200001"]["reason"] == "openalex-backlog"
    assert tables.papers["200001"]["priority"] is False
    assert tables.papers["200002"]["status"] == "fetched"
    assert tables.papers["200002"]["reason"] is None
    assert tables.papers["200002"]["xml_tier"] == "pmc"
    assert tables.papers["200002"]["priority"] is True


def _s3_list_xml(prefix: str, objects: list[tuple[str, bytes]]) -> bytes:
    import hashlib

    items = []
    for key, payload in objects:
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        items.append(
            f"<Contents><Key>{key}</Key><Size>{len(payload)}</Size>"
            f"<ETag>&quot;{etag}&quot;</ETag></Contents>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>"
        f"{''.join(items)}</ListBucketResult>"
    ).encode()


# JATS without <?xml prolog, with <fig>, extended data, <supplementary-material>,
# standalone <media>, and <ext-link> database accessions that must be excluded.
_JATS_NO_PROLOG = b"""<!DOCTYPE article PUBLIC "-//NLM//DTD JATS (Z39.96) Journal Archiving//EN" "JATS-archivearticle1.dtd">
<article xmlns:xlink="http://www.w3.org/1999/xlink">
  <body>
    <fig id="Fig1">
      <label>Figure 1</label>
      <caption><p>Main result.</p></caption>
      <graphic xlink:href="fig1.jpg"/>
    </fig>
    <fig id="EDF1">
      <label>Extended Data Fig. 1</label>
      <caption><p>Absent from S3.</p></caption>
      <graphic xlink:href="edf1_missing.jpg"/>
    </fig>
    <supplementary-material id="MOESM1">
      <label>Supplementary Table 1</label>
      <caption><p>Gene counts.</p></caption>
      <media xlink:href="table_s1.csv"/>
      <ext-link xlink:href="https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi?acc=GSE123456">GSE123456</ext-link>
    </supplementary-material>
    <supplementary-material id="MOESM_DB">
      <label>Data availability</label>
      <ext-link xlink:href="https://github.com/example/repo">Code</ext-link>
    </supplementary-material>
    <p>See <media id="M_SOLO" xlink:href="standalone_data.tsv"/> and
       <ext-link xlink:href="https://www.rcsb.org/structure/1ABC">PDB: 1ABC</ext-link>.</p>
  </body>
</article>
"""


def test_pmc_s3_versioned_sync_and_jats_parser_edge_cases(tmp_path: Path) -> None:
    import hashlib
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.pmc import parse_jats_assets, sync_pmc_paper

    assets = parse_jats_assets(_JATS_NO_PROLOG)
    by_id = {a.item_id: a for a in assets}
    assert set(by_id) == {"Fig1", "EDF1", "MOESM1", "M_SOLO"}
    assert by_id["Fig1"].item_type == "main_fig"
    assert by_id["EDF1"].item_type == "extended_data"
    assert by_id["MOESM1"].item_type == "supp_table"
    assert by_id["M_SOLO"].item_type == "supp_data"
    assert by_id["M_SOLO"].source_tag == "media"
    # Database accessions in <ext-link> are excluded.
    assert "MOESM_DB" not in by_id

    # S3 has both PMC9001.1 (old) and PMC9001.2 (latest); edf1_missing.jpg is absent.
    import io

    from PIL import Image

    hi_buf = io.BytesIO()
    Image.new("RGB", (1600, 900), color=(40, 80, 120)).save(hi_buf, format="JPEG")
    s3_objects: dict[str, bytes] = {
        "PMC9001.1/PMC9001.xml": b"<article><body/></article>",
        "PMC9001.2/PMC9001.xml": _JATS_NO_PROLOG,
        "PMC9001.2/fig1.jpg": hi_buf.getvalue(),
        "PMC9001.2/table_s1.csv": b"gene,count\nTP53,42\n",
        "PMC9001.2/standalone_data.tsv": b"col1\tcol2\na\tb\n",
    }

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        assert "oa.fcgi" not in url
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            prefix = qs["prefix"][0]
            matched = [(k, v) for k, v in s3_objects.items() if k.startswith(prefix)]
            return _FakeResponse(_s3_list_xml(prefix, matched))
        key = parsed.path.lstrip("/")
        if key not in s3_objects:
            return _FakeResponse(b"Not Found", status=404)
        payload = s3_objects[key]
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        return _FakeResponse(payload, headers={"ETag": f'"{etag}"'})

    transport = _FakeTransport(handler)
    limiter = RateLimiter(1000.0, 1, sleep=lambda _: None)
    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "pmc_store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39000001", "pmcid": "PMC9001", "published": dt.date(2024, 1, 1)})

    result = sync_pmc_paper(tables, "39000001", "PMC9001", transport, limiter, today)
    assert result.version_prefix == "PMC9001.2"
    assert result.xml_fetched is True
    assert result.held_items == 3
    assert result.unavailable_items == 1

    items_by_id = {row["item_id"]: row for row in tables.items if row["paper"] == "39000001"}
    assert items_by_id["Fig1"]["state"] == "held"
    assert items_by_id["MOESM1"]["state"] == "held"
    assert items_by_id["M_SOLO"]["state"] == "held"
    assert items_by_id["EDF1"]["state"] == "declared_unavailable"

    item_links = {(r["item_id"], r["file_name"]) for r in tables.item_files}
    assert ("Fig1", "fig1.jpg") in item_links
    assert ("MOESM1", "table_s1.csv") in item_links
    assert ("M_SOLO", "standalone_data.tsv") in item_links
    # Zero oa.fcgi requests.
    assert all("oa.fcgi" not in c["url"] for c in transport.calls)


def test_pmc_replaces_automated_pdf_only_after_xml_commit_and_keeps_human_upload(
    tmp_path: Path,
) -> None:
    import hashlib
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.pmc import sync_pmc_paper
    from labpaper.schemas import FILES, read_table
    from labpaper.tables import release_dir

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "replace_store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39000002", "pmcid": "PMC9002", "published": dt.date(2024, 1, 1)})
    auto_row = tables.write_file(
        "39000002",
        "pdf",
        "39000002.pdf",
        b"%PDF-1.4 automated openalex",
        tier="openalex",
        source="openalex",
        fetched=today,
    )
    human_row = tables.write_file(
        "39000002",
        "pdf",
        "human_suppl_copy.pdf",
        b"%PDF-1.4 human upload",
        tier="paperpile",
        source="human_upload",
        fetched=today,
    )
    tables.save(today)

    auto_disk = root / str(auto_row["path"])
    human_disk = root / str(human_row["path"])
    assert auto_disk.is_file()
    assert human_disk.is_file()

    xml_bytes = b"<article><body><p>Full text</p></body></article>"
    s3_objects = {"PMC9002.1/PMC9002.xml": xml_bytes}

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            return _FakeResponse(_s3_list_xml("PMC9002.", list(s3_objects.items())))
        key = parsed.path.lstrip("/")
        payload = s3_objects[key]
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        return _FakeResponse(payload, headers={"ETag": f'"{etag}"'})

    # Track release snapshots written during sync_pmc_paper.
    saved_releases: list[str] = []
    orig_save = tables.save

    def tracking_save(day: dt.date, *, release_id: str | None = None) -> str:
        rel = orig_save(day, release_id=release_id)
        saved_releases.append(rel)
        return rel

    tables.save = tracking_save  # type: ignore[method-assign]

    result = sync_pmc_paper(
        tables,
        "39000002",
        "PMC9002",
        _FakeTransport(handler),
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        today,
    )
    assert result.xml_fetched is True
    assert result.replaced_pdfs == 1
    # Two commits: first commits PMC XML while keeping automated PDF intact, second drops automated PDF.
    assert len(saved_releases) == 2
    first_release_files = {
        (r["kind"], r["name"]) for r in read_table(release_dir(root, saved_releases[0]), FILES)
    }
    assert ("xml", "39000002.xml") in first_release_files
    assert ("pdf", "39000002.pdf") in first_release_files
    assert ("pdf", "human_suppl_copy.pdf") in first_release_files

    second_release_files = {
        (r["kind"], r["name"]) for r in read_table(release_dir(root, saved_releases[1]), FILES)
    }
    assert ("xml", "39000002.xml") in second_release_files
    assert ("pdf", "39000002.pdf") not in second_release_files
    assert ("pdf", "human_suppl_copy.pdf") in second_release_files
    assert not auto_disk.exists()
    assert human_disk.is_file()


def test_pmc_sync_defers_videos_oversized_supplements_and_verifies_md5(tmp_path: Path) -> None:
    import hashlib
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.pmc import pmc_sync

    jats = b"""<article xmlns:xlink="http://www.w3.org/1999/xlink">
      <body>
        <supplementary-material id="S_VID">
          <label>Supplementary Movie 1</label>
          <media xlink:href="movie1.mp4"/>
        </supplementary-material>
        <supplementary-material id="S_BIG">
          <label>Supplementary Data 1</label>
          <media xlink:href="big_matrix.csv"/>
        </supplementary-material>
        <supplementary-material id="S_OK">
          <label>Supplementary Table 2</label>
          <media xlink:href="small.csv"/>
        </supplementary-material>
      </body>
    </article>"""

    s3_objects = {
        "PMC9003.1/PMC9003.xml": jats,
        "PMC9003.1/movie1.mp4": b"fake-video-bytes",
        "PMC9003.1/big_matrix.csv": b"x" * 2048,
        "PMC9003.1/small.csv": b"a,b\n1,2\n",
    }
    small_attempts = 0

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        nonlocal small_attempts
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            return _FakeResponse(_s3_list_xml("PMC9003.", list(s3_objects.items())))
        key = parsed.path.lstrip("/")
        payload = s3_objects[key]
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        # Inject one corrupted transfer on small.csv to verify MD5 retry.
        if key.endswith("small.csv"):
            small_attempts += 1
            if small_attempts == 1:
                return _FakeResponse(b"CORRUPTED", headers={"ETag": f'"{etag}"'})
        return _FakeResponse(payload, headers={"ETag": f'"{etag}"'})

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "pmc_multi")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39000003", "pmcid": "PMC9003", "published": dt.date(2024, 1, 1)})

    transport = _FakeTransport(handler)
    results = pmc_sync(
        tables,
        transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        today,
        supplement_max_bytes=512,
        sleep=lambda _: None,
    )
    assert len(results) == 1
    assert results[0].held_items == 1
    assert results[0].deferred_items == 2
    assert small_attempts == 2

    items = {r["item_id"]: r for r in tables.items if r["paper"] == "39000003"}
    assert items["S_VID"]["state"] == "cataloged_deferred"
    assert items["S_BIG"]["state"] == "cataloged_deferred"
    assert items["S_OK"]["state"] == "held"
    # Video and oversized supplements were never downloaded.
    fetched_urls = [c["url"] for c in transport.calls if "list-type=2" not in c["url"]]
    assert not any(u.endswith("movie1.mp4") for u in fetched_urls)
    assert not any(u.endswith("big_matrix.csv") for u in fetched_urls)


def test_pmc_sync_verifies_degraded_s3_jpeg_and_range_inspects_oversized_priority_zip(
    tmp_path: Path,
) -> None:
    import hashlib
    import io
    import urllib.parse
    import zipfile

    from PIL import Image

    from labpaper._http import RateLimiter
    from labpaper.pmc import sync_pmc_paper

    low_buf = io.BytesIO()
    Image.new("RGB", (900, 600), color=(90, 90, 90)).save(low_buf, format="JPEG")
    low_jpg = low_buf.getvalue()

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("tables/Table_S1.csv", b"gene,fc\nTP53,2.0\n" * 60)
        zf.writestr("tables/Table_S2.tsv", b"id\tval\n1\t9\n" * 60)
    big_zip = zip_buf.getvalue()

    jats = b"""<article xmlns:xlink="http://www.w3.org/1999/xlink">
      <body>
        <fig id="Fig1">
          <label>Figure 1</label>
          <graphic xlink:href="fig1_low.jpg"/>
        </fig>
        <supplementary-material id="SuppZip">
          <label>Supplementary Archive</label>
          <media xlink:href="huge_bundle.zip"/>
        </supplementary-material>
      </body>
    </article>"""

    s3_objects = {
        "PMC9004.1/PMC9004.xml": jats,
        "PMC9004.1/fig1_low.jpg": low_jpg,
        "PMC9004.1/huge_bundle.zip": big_zip,
    }

    def handler(
        method: str, url: str, _body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            return _FakeResponse(_s3_list_xml("PMC9004.", list(s3_objects.items())))
        key = parsed.path.lstrip("/")
        payload = s3_objects[key]
        etag = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        if method == "HEAD":
            return _FakeResponse(
                b"",
                status=200,
                headers={
                    "Content-Length": str(len(payload)),
                    "Accept-Ranges": "bytes",
                },
            )
        if range_hdr := (headers.get("Range") or headers.get("range")):
            start_s, end_s = range_hdr.removeprefix("bytes=").split("-", 1)
            start, end = int(start_s), int(end_s)
            return _FakeResponse(
                payload[start : end + 1],
                status=206,
                headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
            )
        return _FakeResponse(payload, headers={"ETag": f'"{etag}"'})

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "pmc_verify")
    tables = PaperTables.load(root, today)
    tables.add_paper(
        {
            "paper": "39000004",
            "pmcid": "PMC9004",
            "published": dt.date(2024, 1, 1),
            "priority": True,
        }
    )

    transport = _FakeTransport(handler)
    res = sync_pmc_paper(
        tables,
        "39000004",
        "PMC9004",
        transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        today,
        supplement_max_bytes=128,
        sleep=lambda _: None,
    )
    assert res.deferred_items == 1

    files_by_name = {r["name"]: r for r in tables.files if r["paper"] == "39000004"}
    assert files_by_name["fig1_low.jpg"]["state"] == "degraded"
    assert files_by_name["fig1_low.jpg"]["width"] == 900
    assert files_by_name["fig1_low.jpg"]["height"] == 600
    assert files_by_name["fig1_low.jpg"]["mime"] == "image/jpeg"

    items_by_id = {r["item_id"]: r for r in tables.items if r["paper"] == "39000004"}
    assert items_by_id["Fig1"]["state"] == "degraded"
    assert items_by_id["SuppZip"]["state"] == "cataloged_deferred"
    assert files_by_name["huge_bundle.zip"]["state"] == "cataloged_deferred"
    assert files_by_name["huge_bundle.zip"]["archive_members"] == [
        "tables/Table_S1.csv",
        "tables/Table_S2.tsv",
    ]


def test_openalex_accounts_auth_ratelimit_and_truncated_authorship_recovery(
    tmp_path: Path,
) -> None:
    import json
    import stat
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.openalex import Account, OpenAlexClient, load_accounts, save_accounts

    secret = "sk-super-secret-token-999"
    cfg = tmp_path / "openalex.toml"
    save_accounts(cfg, [Account(key=secret, email="alice@lab.org")])
    mode = stat.S_IMODE(cfg.stat().st_mode)
    assert mode == 0o600

    loaded = load_accounts(cfg, env={})
    assert len(loaded) == 1
    assert loaded[0].email == "alice@lab.org"
    assert secret not in repr(loaded[0])
    assert secret not in str(loaded[0])

    # Env OPENALEX_API_KEYS overrides config file.
    env_secret = "sk-env-override-777"
    from_env = load_accounts(cfg, env={"OPENALEX_API_KEYS": f"{env_secret}:bob@lab.org"})
    assert len(from_env) == 1
    assert from_env[0].email == "bob@lab.org"
    assert env_secret not in repr(from_env[0])

    calls = 0

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        nonlocal calls
        calls += 1
        # API key must travel in Bearer header, never in URL.
        assert env_secret not in url
        assert headers.get("Authorization") == f"Bearer {env_secret}"
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        assert qs.get("mailto") == ["bob@lab.org"]

        if calls == 1:
            return _FakeResponse(
                b"rate limited",
                status=429,
                headers={"X-RateLimit-Reset": "4"},
            )
        if parsed.path == "/works/W7225916243":
            assert qs.get("select") == ["authorships"]
            return _FakeResponse(
                json.dumps(
                    {
                        "authorships": [
                            {
                                "author": {
                                    "id": "https://openalex.org/A5035293995",
                                    "display_name": "Joseph R. Ecker",
                                    "orcid": "https://orcid.org/0000-0001-5799-5895",
                                },
                                "raw_orcid": "https://orcid.org/0000-0001-5799-5895",
                                "author_position": "last",
                                "is_corresponding": True,
                                "institutions": [
                                    {
                                        "id": "https://openalex.org/I1307098950",
                                        "display_name": "Salk Institute",
                                        "ror": "https://ror.org/03xez1567",
                                        "lineage": ["https://openalex.org/I1307098950"],
                                    }
                                ],
                                "raw_affiliation_strings": [
                                    "Salk Institute for Biological Studies"
                                ],
                            }
                        ]
                    }
                )
            )
        return _FakeResponse(
            json.dumps(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/W7225916243",
                            "doi": "https://doi.org/10.1016/j.cell.2025.01.001",
                            "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39999999"},
                            "type": "article",
                            "title": "Atlas",
                            "publication_date": "2025-02-01",
                            "is_retracted": False,
                            "has_content": {"pdf": True},
                            "locations": [
                                {"pdf_url": "https://content.openalex.org/works/W7225916243.pdf"},
                                {"pdf_url": "https://publisher.org/atlas.pdf", "license": "cc-by"},
                            ],
                            "abstract_inverted_index": {"Single": [0], "cell": [1]},
                            "is_authors_truncated": True,
                            "authorships": [],
                        }
                    ]
                }
            )
        )

    sleeps: list[float] = []
    limiter = RateLimiter(6.0, 1, sleep=lambda _: None)
    client = OpenAlexClient(
        _FakeTransport(handler),
        limiter,
        accounts=from_env,
        sleep=sleeps.append,
    )

    works = client.lookup_works(["39999999"], id_type="pmid")
    assert limiter.rate == 3.0
    assert sleeps == [4.0]
    work = works["39999999"]
    assert work is not None
    assert work.id == "W7225916243"
    assert work.abstract == "Single cell"
    assert work.has_pdf is True
    assert work.host_pdf_urls == ("https://publisher.org/atlas.pdf",)
    assert work.is_authors_truncated is True
    assert not hasattr(work, "license")

    # Recover truncated authorships via singleton endpoint.
    authorships = client.fetch_work_authorships(work.id)
    assert len(authorships) == 1
    assert authorships[0].author_id == "A5035293995"
    assert authorships[0].raw_orcid == "0000-0001-5799-5895"
    assert authorships[0].is_corresponding is True
    assert authorships[0].institutions[0].id == "I1307098950"
    assert authorships[0].institutions[0].lineage == ("I1307098950",)
    assert env_secret not in str(client.traffic)


def test_openalex_lookup_batch_single_fallback_404_and_merged_ids() -> None:
    import json
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.openalex import Account, OpenAlexClient

    seen_paths: list[str] = []

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        seen_paths.append(parsed.path)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/works":
            assert "license" not in qs.get("select", [""])[0]
            return _FakeResponse(
                json.dumps(
                    {
                        "meta": {"merged_ids": [{"old_id": "W111", "new_id": "W222"}]},
                        "results": [
                            {
                                "id": "https://openalex.org/W222",
                                "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/1001"},
                                "type": "article",
                                "title": "Merged work",
                                "publication_date": "2024-05-01",
                                "is_retracted": False,
                                "has_content": {"pdf": False},
                                "locations": [],
                                "authorships": [],
                            }
                        ],
                    }
                )
            )
        if parsed.path == "/works/pmid:1002":
            return _FakeResponse(b"Not Found", status=404)
        if parsed.path.startswith("/works/doi:"):
            return _FakeResponse(
                json.dumps(
                    {
                        "id": "https://openalex.org/W333",
                        "doi": "https://doi.org/10.1000/a,b",
                        "ids": {},
                        "type": "preprint",
                        "title": "Comma DOI",
                        "publication_date": "2025-01-10",
                        "is_retracted": False,
                        "has_content": {"pdf": True},
                        "locations": [],
                        "authorships": [],
                    }
                )
            )
        if parsed.netloc == "content.openalex.org":
            assert headers.get("Authorization") == "Bearer secret-k"
            return _FakeResponse(
                b"%PDF-1.7 body", status=200, headers={"Content-Type": "application/pdf"}
            )
        return _FakeResponse(b"Not Found", status=404)

    acc = Account(key="secret-k", email="ops@lab.org")
    client = OpenAlexClient(
        _FakeTransport(handler),
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        accounts=[acc],
        sleep=lambda _: None,
    )

    # Batch misses 1002 -> single fallback returns 404 -> None.
    res = client.lookup_works(["1001", "1002"], id_type="pmid")
    assert res["1001"] is not None
    assert res["1001"].id == "W222"
    assert res["1002"] is None
    assert "/works" in seen_paths
    assert "/works/pmid:1002" in seen_paths

    # Comma DOI bypasses batch filter straight to single lookup.
    doi_res = client.lookup_works(["10.1000/a,b"], id_type="doi")
    assert doi_res["10.1000/a,b"] is not None
    assert doi_res["10.1000/a,b"].id == "W333"

    # download_pdf uses bearer auth and returns (status, bytes, headers).
    status, data, hdrs = client.download_pdf("W333", acc)
    assert status == 200
    assert data == b"%PDF-1.7 body"
    assert hdrs["content-type"] == "application/pdf"


def test_paper_sources_multi_source_provenance_and_priority_derivation(tmp_path: Path) -> None:
    from labpaper.curation import add_source, is_priority

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "sources_store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39100001", "published": dt.date(2024, 5, 1)})

    add_source(tables, "39100001", "geo_link", source_ref="GSE10001", actor="sync", today=today)
    assert is_priority(tables, "39100001") is False
    assert tables.papers["39100001"]["priority"] is False

    add_source(
        tables,
        "39100001",
        "tier2_author",
        source_ref="t2:joseph-r-ecker",
        actor="tier2-poll",
        today=today,
    )
    assert is_priority(tables, "39100001") is True
    assert tables.papers["39100001"]["priority"] is True

    # Multiple sources coexist without overwriting each other.
    add_source(
        tables,
        "39100001",
        "lab_curated",
        source_ref="reading-club",
        actor="alice",
        today=today,
    )
    add_source(
        tables,
        "39100001",
        "promoted_geo",
        source_ref="promoted:bob",
        actor="bob",
        today=today,
    )
    types_for_paper = {s["source_type"] for s in tables.sources if s["paper"] == "39100001"}
    assert types_for_paper == {"geo_link", "tier2_author", "lab_curated", "promoted_geo"}


def test_shared_curation_manual_additions_collections_notes_and_promotion(tmp_path: Path) -> None:
    from labpaper.curation import (
        add_manual_paper,
        add_reading_note,
        add_source,
        is_priority,
        promote_paper,
        tag_paper,
    )
    from labpaper.keys import is_local_key

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "curate_store")
    tables = PaperTables.load(root, today)

    # Manual additions: PMID, DOI, and generated local:<ulid>.
    k_pmid = add_manual_paper(
        tables,
        "PMID:39200001",
        title="Manual PMID paper",
        actor="alice",
        collections=("epigenomics",),
        note="Key methylation benchmark.",
        today=today,
    )
    assert k_pmid == "39200001"
    assert is_priority(tables, k_pmid) is True
    assert tables.info[k_pmid]["title"] == "Manual PMID paper"

    k_doi = add_manual_paper(
        tables,
        "https://doi.org/10.1101/2026.02.01.123456",
        title="Manual preprint",
        actor="alice",
        today=today,
    )
    assert k_doi == "10.1101/2026.02.01.123456"
    assert tables.papers[k_doi]["doi"] == k_doi

    k_local = add_manual_paper(
        tables,
        None,
        title="Unpublished lab draft",
        actor="bob",
        collections=("in-progress",),
        today=today,
    )
    assert is_local_key(k_local)
    assert is_priority(tables, k_local) is True

    tag_paper(tables, k_pmid, "single-cell", kind="tag", actor="bob")
    add_reading_note(tables, k_pmid, "Follow up on Fig 3 protocol.", actor="bob")

    # Promote an existing bulk GEO paper.
    tables.add_paper({"paper": "39200002", "published": dt.date(2024, 1, 1)})
    add_source(tables, "39200002", "geo_link", source_ref="GSE20002", actor="sync", today=today)
    assert is_priority(tables, "39200002") is False

    promote_paper(tables, "39200002", actor="pi", note="Needed for grant.", today=today)
    assert is_priority(tables, "39200002") is True
    assert tables.papers["39200002"]["priority"] is True

    notes_pmid = [n for n in tables.curation_notes if n["paper"] == k_pmid and not n["deleted"]]
    assert {n["kind"] for n in notes_pmid} == {"collection", "tag", "note"}
    promo_notes = [n for n in tables.curation_notes if n["paper"] == "39200002"]
    assert any(
        n["kind"] == "promotion" and n["note_id"] == "priority_promoted" for n in promo_notes
    )
    assert any(
        a["action"] == "priority_promoted" and a["target_key"] == "39200002"
        for a in tables.curation_audit
    )


def test_non_destructive_demotion_closes_lost_items_and_preserves_files(tmp_path: Path) -> None:
    from labpaper.curation import add_source, demote_paper, is_priority, promote_paper

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "demote_store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39300001", "published": dt.date(2024, 1, 1)})
    add_source(tables, "39300001", "geo_link", source_ref="GSE30001", actor="sync", today=today)
    promote_paper(tables, "39300001", actor="alice", note="Temporary priority", today=today)

    pdf_row = tables.write_file(
        "39300001",
        "pdf",
        "39300001.pdf",
        b"%PDF-1.5 saved paper",
        tier="openalex",
        fetched=today,
    )
    fig_row = tables.write_file(
        "39300001",
        "figure",
        "fig1.png",
        b"\x89PNG\r\n\x1a\nfake",
        tier="pmc",
        fetched=today,
    )
    tables.put_item(
        {
            "paper": "39300001",
            "item_id": "Fig2",
            "item_type": "main_fig",
            "label": "Figure 2",
            "state": "lost",
        }
    )
    tables.put_item(
        {
            "paper": "39300001",
            "item_id": "Fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "held",
        }
    )
    tables.save(today)

    closed = demote_paper(tables, "39300001", actor="alice", note="No longer priority")
    tables.save(today)

    assert closed == 1
    assert is_priority(tables, "39300001") is False
    assert tables.papers["39300001"]["priority"] is False

    # Open lost item is closed while preserving row history; held item stays held.
    items = {i["item_id"]: i for i in tables.items if i["paper"] == "39300001"}
    assert items["Fig2"]["state"] == "superseded"
    assert "demoted" in str(items["Fig2"]["note"])
    assert items["Fig1"]["state"] == "held"

    # Already-downloaded files remain intact on disk and in files.parquet.
    reloaded = PaperTables.load(root, today)
    held_names = {f["name"] for f in reloaded.files if f["paper"] == "39300001"}
    assert held_names == {"39300001.pdf", "fig1.png"}
    assert (root / str(pdf_row["path"])).is_file()
    assert (root / str(fig_row["path"])).is_file()
    assert any(
        a["action"] == "demoted" and a["target_key"] == "39300001" for a in reloaded.curation_audit
    )


def test_daily_single_priority_ordered_queue_and_host_fallback(tmp_path: Path) -> None:
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.curation import add_source
    from labpaper.daily import build_daily_queue, daily_pass
    from labpaper.openalex import Account, OpenAlexClient

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "daily_store")
    tables = PaperTables.load(root, today, journal=True)

    # 2 bulk GEO papers (newer & older) + 2 priority papers (older & newer) + 1 host-only paper.
    tables.add_paper(
        {
            "paper": "400001",
            "openalex": "W400001",
            "published": dt.date(2025, 1, 1),
            "added": dt.date(2025, 2, 1),
            "openalex_pdf": True,
        }
    )
    add_source(tables, "400001", "geo_link", source_ref="GSE1", today=today)

    tables.add_paper(
        {
            "paper": "400002",
            "openalex": "W400002",
            "published": dt.date(2024, 1, 1),
            "added": dt.date(2025, 2, 1),
            "openalex_pdf": True,
        }
    )
    add_source(tables, "400002", "geo_link", source_ref="GSE2", today=today)

    tables.add_paper(
        {
            "paper": "400003",
            "openalex": "W400003",
            "published": dt.date(2022, 6, 1),
            "added": dt.date(2025, 2, 1),
            "openalex_pdf": True,
        }
    )
    add_source(tables, "400003", "tier2_author", source_ref="t2:ecker", today=today)

    tables.add_paper(
        {
            "paper": "400004",
            "openalex": "W400004",
            "published": dt.date(2024, 6, 1),
            "added": dt.date(2025, 2, 1),
            "openalex_pdf": True,
        }
    )
    add_source(tables, "400004", "promoted_geo", source_ref="promoted:pi", today=today)

    tables.add_paper(
        {
            "paper": "400005",
            "published": dt.date(2024, 3, 1),
            "added": dt.date(2025, 2, 1),
            "openalex_pdf": False,
            "host_pdf_urls": ["https://publisher.example.org/400005.pdf"],
        }
    )
    add_source(tables, "400005", "geo_link", source_ref="GSE5", today=today)

    # Single priority-ordered queue: priority newest-first (400004, 400003) then bulk newest-first (400001, 400002).
    assert build_daily_queue(tables) == ["400004", "400003", "400001", "400002"]

    oa_order: list[str] = []
    secret_key = "sk-daily-secret-xyz"

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        if parsed.netloc == "content.openalex.org":
            oa_order.append(parsed.path.rsplit("/", 1)[-1])
            return _FakeResponse(b"%PDF-1.7 openalex pdf")
        if parsed.netloc == "publisher.example.org":
            return _FakeResponse(b"%PDF-1.7 host pdf")
        return _FakeResponse(b"Not Found", status=404)

    transport = _FakeTransport(handler)
    acc = Account(key=secret_key, email="daily@lab.org")
    oa_client = OpenAlexClient(
        transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        accounts=[acc],
        sleep=lambda _: None,
    )

    # Quota of 3 drains both priority papers FIRST (400004, 400003) and only 1 bulk paper (400001).
    summary = daily_pass(
        tables,
        oa_client,
        transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        today,
        quota_per_account=3,
        sleep=lambda _: None,
    )
    assert oa_order == ["W400004.pdf", "W400003.pdf", "W400001.pdf"]
    assert summary.openalex_fetched == 3
    assert summary.host_fetched == 1
    assert summary.quota_spent == {"daily@lab.org": 3}
    assert summary.queue_remaining == 1
    assert build_daily_queue(tables) == ["400002"]

    # Zero secrets in attempts, files, or journal.
    journal_text = (root / ".daily-journal.jsonl").read_text(encoding="utf-8")
    assert secret_key not in journal_text
    assert all(secret_key not in str(a) for a in tables.attempts)


def test_daily_journal_crash_recovery_resumes_exact_remaining_quota(tmp_path: Path) -> None:
    import urllib.parse

    from labpaper._http import RateLimiter
    from labpaper.curation import add_source
    from labpaper.daily import daily_pass
    from labpaper.openalex import Account, OpenAlexClient
    from labpaper.paths import JOURNAL

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "crash_store")
    tables = PaperTables.load(root, today)
    for idx in range(1, 5):
        key = f"50000{idx}"
        tables.add_paper(
            {
                "paper": key,
                "openalex": f"W50000{idx}",
                "published": dt.date(2024, 1, idx),
                "added": dt.date(2025, 1, 1),
                "openalex_pdf": True,
            }
        )
        add_source(tables, key, "lab_curated", source_ref="batch", today=today)
    tables.save(today)

    # First pass crashes after 2 downloads before tables.save() runs!
    crashed_tables = PaperTables.load(root, today, journal=True)
    fetched_before_crash: list[str] = []

    def crash_handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        work_pdf = urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
        if len(fetched_before_crash) == 2:
            raise KeyboardInterrupt("simulated crash mid-pass")
        fetched_before_crash.append(work_pdf)
        return _FakeResponse(b"%PDF-1.7 pre-crash")

    acc = Account(key="sk-no-leak", email="quota@lab.org")
    oa_crash = OpenAlexClient(
        _FakeTransport(crash_handler),
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        accounts=[acc],
        sleep=lambda _: None,
    )
    from contextlib import suppress

    with suppress(KeyboardInterrupt):
        daily_pass(
            crashed_tables,
            oa_crash,
            _FakeTransport(crash_handler),
            RateLimiter(1000.0, 1, sleep=lambda _: None),
            today,
            quota_per_account=3,
            sleep=lambda _: None,
        )

    # Journal exists on disk because save() never ran before the crash.
    assert (root / JOURNAL).is_file()
    assert len(fetched_before_crash) == 2

    # Restart: PaperTables.load replays .daily-journal.jsonl; daily_pass spends only the 1 remaining quota!
    recovered = PaperTables.load(root, today, journal=True)
    fetched_after_recovery: list[str] = []

    def resume_handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        work_pdf = urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
        fetched_after_recovery.append(work_pdf)
        return _FakeResponse(b"%PDF-1.7 post-recovery")

    resume_transport = _FakeTransport(resume_handler)
    oa_resume = OpenAlexClient(
        resume_transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        accounts=[acc],
        sleep=lambda _: None,
    )
    summary = daily_pass(
        recovered,
        oa_resume,
        resume_transport,
        RateLimiter(1000.0, 1, sleep=lambda _: None),
        today,
        quota_per_account=3,
        sleep=lambda _: None,
    )
    recovered.save(today)

    # Exactly 1 more OpenAlex download (total 3 = quota_per_account), zero double-spend!
    assert len(fetched_after_recovery) == 1
    assert fetched_after_recovery[0] not in fetched_before_crash
    assert summary.openalex_fetched == 1
    assert summary.quota_spent == {"quota@lab.org": 3}
    assert summary.queue_remaining == 1


def test_lifecycle_locks_all_mutating_ops_syncs_links_and_shares_transport(tmp_path: Path) -> None:
    import hashlib
    import urllib.parse

    import pytest

    from labpaper._http import HttpTransport, RateLimiter
    from labpaper.curation import promote_paper
    from labpaper.errors import LockError
    from labpaper.lifecycle import StoreLifecycle
    from labpaper.links import FakeLinkFeed
    from labpaper.lock import store_lock
    from labpaper.openalex import Account
    from labpaper.paths import LOCK

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "lifecycle_store")

    # Default lifecycle owns one shared HttpTransport instance across operations.
    with StoreLifecycle(root, lock_timeout=0.0) as default_lc:
        t1 = default_lc.transport
        t2 = default_lc.transport
        assert isinstance(t1, HttpTransport)
        assert t1 is t2

    # Shared injected transport used across run_pmc_sync and run_daily.
    s3_xml = b"<article><body><p>Synced</p></body></article>"
    s3_etag = hashlib.md5(s3_xml, usedforsecurity=False).hexdigest()

    def handler(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> _FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            return _FakeResponse(_s3_list_xml("PMC7001.", [("PMC7001.1/PMC7001.xml", s3_xml)]))
        if parsed.netloc == "pmc-oa-opendata.s3.amazonaws.com":
            return _FakeResponse(s3_xml, headers={"ETag": f'"{s3_etag}"'})
        if parsed.netloc == "content.openalex.org":
            return _FakeResponse(b"%PDF-1.7 lifecycle")
        return _FakeResponse(b"Not Found", status=404)

    shared_transport = _FakeTransport(handler)
    feed = FakeLinkFeed(
        papers={
            "39500001": ["PubMed", "SOFT"],
            "10.1101/2025.01.01.000001": ["SOFT"],
            "42": ["BioProject XML"],  # placeholder PMID -> skipped
            "not-a-valid-key": ["SOFT"],  # invalid -> skipped
        },
        version="geo-2026-06",
    )

    with StoreLifecycle(root, transport=shared_transport, lock_timeout=0.0) as lc:
        # 1. sync_links ingests valid links, filters placeholders, records geo_link sources.
        sync_res = lc.sync_links(feed, today=today)
        assert sync_res.feed_version == "geo-2026-06"
        assert sync_res.added == 2
        assert sync_res.placeholders_skipped == 1
        assert sync_res.invalid_skipped == 1

        # 2. mutate/curate sets PMCID/OpenAlex metadata and promotes one paper under lock.
        def setup_papers(tables: PaperTables) -> None:
            tables.papers["39500001"]["pmcid"] = "PMC7001"
            tables.papers["39500001"]["published"] = dt.date(2024, 1, 1)
            tables.papers["10.1101/2025.01.01.000001"]["openalex"] = "W7002"
            tables.papers["10.1101/2025.01.01.000001"]["openalex_pdf"] = True
            tables.papers["10.1101/2025.01.01.000001"]["published"] = dt.date(2024, 1, 1)
            promote_paper(tables, "10.1101/2025.01.01.000001", actor="alice", today=today)

        _, _ = lc.mutate("setup", setup_papers, today=today)

        # 3. run_pmc_sync and run_daily both use the single shared transport under lock.
        pmc_results = lc.run_pmc_sync(
            today=today,
            limiter=RateLimiter(1000.0, 1, sleep=lambda _: None),
            sleep=lambda _: None,
        )
        assert len(pmc_results) == 1
        assert pmc_results[0].xml_fetched is True

        daily_summary, _ = lc.run_daily(
            today=today,
            accounts=[Account(key="sk-lc-secret", email="lc@lab.org")],
            openalex_limiter=RateLimiter(1000.0, 1, sleep=lambda _: None),
            host_limiter=RateLimiter(1000.0, 1, sleep=lambda _: None),
            quota_per_account=5,
            sleep=lambda _: None,
        )
        assert daily_summary.openalex_fetched == 1
        assert any("pmc-oa-opendata.s3.amazonaws.com" in c["url"] for c in shared_transport.calls)
        assert any("content.openalex.org" in c["url"] for c in shared_transport.calls)

        # 4. restore acquires store_lock before executing restore_fn.
        lock_seen_during_restore = False

        def fake_restore(store_root: Path) -> str:
            nonlocal lock_seen_during_restore
            lock_seen_during_restore = (store_root / LOCK).is_file()
            return "restored-ok"

        assert lc.restore(fake_restore, today=today) == "restored-ok"
        assert lock_seen_during_restore is True
        assert not (root / LOCK).exists()

        # 5. Contended lock blocks EVERY mutating operation (sync_links, mutate, pmc_sync, daily, restore).
        with store_lock(root, "external-writer", timeout=0.0):
            # Simulate another non-reentrant process by clearing re-entrancy env temporarily.
            import os

            saved_env = os.environ.pop("LABPAPER_LOCK_OWNER", None)
            try:
                with pytest.raises(LockError):
                    lc.sync_links(feed, today=today)
                with pytest.raises(LockError):
                    lc.mutate("blocked", lambda _: None, today=today)
                with pytest.raises(LockError):
                    lc.run_pmc_sync(today=today)
                with pytest.raises(LockError):
                    lc.run_daily(today=today, accounts=[])
                with pytest.raises(LockError):
                    lc.restore(lambda _: None, today=today)
            finally:
                if saved_env is not None:
                    os.environ["LABPAPER_LOCK_OWNER"] = saved_env
