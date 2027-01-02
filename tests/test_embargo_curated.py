"""Tests for Curated store embargo bypass (embargo_days=0), Tier-2 polling, CLI, and docs."""

from __future__ import annotations

import datetime as dt
import json
import urllib.parse
from pathlib import Path

import pytest
from typer.testing import CliRunner

from _fake_http import FakeResponse, FakeTransport
from labpaper.acquire.daily import build_daily_queue
from labpaper.acquire.ladder import EMBARGO_DAYS, settle, standing
from labpaper.acquire.lifecycle import StoreLifecycle
from labpaper.acquire.openalex import Account
from labpaper.authors.guard import AuthorDossier, CareerEntry
from labpaper.authors.onboard import approve_author
from labpaper.cli import app
from labpaper.cli.common import use_cli_factories
from labpaper.store.layout import init_store
from labpaper.store.tables import PaperTables


def _make_minimal_pdf() -> bytes:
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


_MINIMAL_PDF = _make_minimal_pdf()


def _empty_s3_list(prefix: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>"
        "</ListBucketResult>"
    ).encode()


def _json_response(payload: object, *, status: int = 200) -> FakeResponse:
    return FakeResponse(
        json.dumps(payload).encode("utf-8"),
        status=status,
        headers={"Content-Type": "application/json"},
    )


def test_recent_paper_settles_to_manual_at_embargo_zero(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    recent = today - dt.timedelta(days=30)
    future_cover = today + dt.timedelta(days=20)

    store = init_store(tmp_path / "curated-manual")
    tables = PaperTables.load(store, today)
    tables.add_paper(
        {
            "paper": "40100001",
            "pmid": 40100001,
            "pmcid": "PMC9901",
            "openalex": "W9901",
            "openalex_pdf": True,
            "host_pdf_urls": ["https://publisher.example/9901.pdf"],
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    tables.add_paper(
        {
            "paper": "40100002",
            "pmid": 40100002,
            "published": future_cover,
            "added": today,
            "priority": True,
        }
    )
    tables.save(today)

    # Negative embargo_days is rejected at every entry point.
    with pytest.raises(ValueError, match="embargo_days"):
        standing({"published": recent}, [], [], today, embargo_days=-1)
    with pytest.raises(ValueError, match="embargo_days"):
        settle(tables, today, embargo_days=-1)
    with pytest.raises(ValueError, match="embargo_days"):
        StoreLifecycle(store, embargo_days=-1)

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "pmc-oa-opendata" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            prefix = qs.get("prefix", [""])[0]
            return FakeResponse(_empty_s3_list(prefix), status=200)
        if "content.openalex.org/works/W9901.pdf" in url:
            return FakeResponse("not found", status=404)
        if url == "https://publisher.example/9901.pdf":
            return FakeResponse("forbidden", status=403)
        return FakeResponse("unexpected", status=500)

    transport = FakeTransport(handler)
    accounts = (Account(key="sk-curated", email="curated@lab.org"),)
    with StoreLifecycle(
        store,
        transport=transport,
        sleep=lambda _: None,
        embargo_days=0,
    ) as lifecycle:
        pmc_res, _ = lifecycle.run_pmc_sync(today=today)
        assert len(pmc_res) == 1
        assert pmc_res[0].outcome == "absent"

        summary, _ = lifecycle.run_daily(today=today, accounts=accounts)

    assert summary.openalex_fetched == 0
    assert summary.host_fetched == 0
    assert summary.failed == 1
    assert summary.blocked == 1

    # Verify full pmc -> openalex -> host attempt order on the recent paper.
    urls = [call["url"] for call in transport.calls]
    assert any("pmc-oa-opendata" in u for u in urls)
    assert any("content.openalex.org/works/W9901.pdf" in u for u in urls)
    assert "https://publisher.example/9901.pdf" in urls

    reloaded = PaperTables.load(store, today)
    assert reloaded.papers["40100001"]["status"] == "manual"
    assert reloaded.papers["40100001"]["reason"] == "host-blocked"
    # Future journal cover date is not embargoed when embargo_days=0.
    assert reloaded.papers["40100002"]["status"] == "manual"
    assert reloaded.papers["40100002"]["reason"] == "no-route"


def test_recent_paper_stays_waiting_pmc_embargo_at_default_365(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    recent = today - dt.timedelta(days=30)

    store = init_store(tmp_path / "bulk-default")
    tables = PaperTables.load(store, today)
    tables.add_paper(
        {
            "paper": "40200001",
            "pmid": 40200001,
            "openalex": "W9902",
            "openalex_pdf": True,
            "published": recent,
            "added": today,
            "priority": False,
        }
    )
    tables.save(today)

    transport = FakeTransport(lambda *_args: FakeResponse("should not fetch", status=500))
    accounts = (Account(key="sk-bulk", email="bulk@lab.org"),)
    with StoreLifecycle(store, transport=transport, sleep=lambda _: None) as lifecycle:
        assert lifecycle.embargo_days == EMBARGO_DAYS == 365
        summary, _ = lifecycle.run_daily(today=today, accounts=accounts)

    assert summary.openalex_fetched == 0
    assert summary.host_fetched == 0
    assert transport.calls == []

    reloaded = PaperTables.load(store, today)
    assert reloaded.papers["40200001"]["status"] == "waiting"
    assert reloaded.papers["40200001"]["reason"] == "pmc-embargo"
    # Without today, default embargo skips stored pmc-embargo rows, while embargo_days=0 includes them.
    assert build_daily_queue(reloaded, today=None, embargo_days=365) == []
    assert build_daily_queue(reloaded, today=None, embargo_days=0) == ["40200001"]


def test_recent_oa_paper_fetched_immediately_at_embargo_zero(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    recent = today - dt.timedelta(days=15)

    store = init_store(tmp_path / "curated-oa")
    tables = PaperTables.load(store, today)
    tables.add_paper(
        {
            "paper": "40300001",
            "pmid": 40300001,
            "openalex": "W9903",
            "openalex_pdf": True,
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    tables.add_paper(
        {
            "paper": "40300002",
            "pmid": 40300002,
            "openalex_pdf": False,
            "host_pdf_urls": ["https://host.example/40300002.pdf"],
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    tables.save(today)

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "content.openalex.org/works/W9903.pdf" in url:
            return FakeResponse(
                _MINIMAL_PDF, status=200, headers={"Content-Type": "application/pdf"}
            )
        if url == "https://host.example/40300002.pdf":
            return FakeResponse(
                _MINIMAL_PDF, status=200, headers={"Content-Type": "application/pdf"}
            )
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    accounts = (Account(key="sk-curated", email="curated@lab.org"),)
    with StoreLifecycle(
        store,
        transport=transport,
        sleep=lambda _: None,
        embargo_days=0,
    ) as lifecycle:
        summary, _ = lifecycle.run_daily(today=today, accounts=accounts)

    assert summary.openalex_fetched == 1
    assert summary.host_fetched == 1

    reloaded = PaperTables.load(store, today)
    assert reloaded.papers["40300001"]["status"] == "fetched"
    assert reloaded.papers["40300001"]["pdf_tier"] == "openalex"
    assert reloaded.papers["40300002"]["status"] == "fetched"
    assert reloaded.papers["40300002"]["pdf_tier"] == "host"


def test_tier2_author_polling_in_curated_mode_embargo_zero(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    recent_str = (today - dt.timedelta(days=10)).isoformat()

    store = init_store(tmp_path / "curated-tier2")
    tables = PaperTables.load(store, today)
    approve_author(
        AuthorDossier(
            author_id="t2:ada-lovelace",
            canonical_name="Ada Lovelace",
            orcids=("0000-0002-1825-0097",),
            career_timeline=(
                CareerEntry(
                    institution="Analytical Engine Lab",
                    ror="https://ror.org/012345678",
                    openalex_lineage_ids=("I100000001",),
                    start_year=2020,
                    end_year=None,
                ),
            ),
            included_openalex_ids=("A5000000001",),
            excluded_openalex_ids=(),
        ),
        tables=tables,
        actor="curator",
    )
    tables.save(today)

    def _work(
        work_id: str,
        pmid: str,
        doi: str,
        title: str,
        *,
        has_pdf: bool,
        pmcid: str | None = None,
    ) -> dict[str, object]:
        ids: dict[str, str] = {
            "openalex": f"https://openalex.org/{work_id}",
            "pmid": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}",
            "doi": f"https://doi.org/{doi}",
        }
        if pmcid:
            ids["pmcid"] = f"https://www.ncbi.nlm.nih.gov/pmc/articles/{pmcid}"
        return {
            "id": f"https://openalex.org/{work_id}",
            "doi": f"https://doi.org/{doi}",
            "ids": ids,
            "type": "article",
            "title": title,
            "publication_date": recent_str,
            "is_retracted": False,
            "has_content": {"pdf": has_pdf},
            "primary_location": None,
            "locations": [],
            "abstract_inverted_index": {"Curated": [0], "study": [1]},
            "is_authors_truncated": False,
            "authorships": [
                {
                    "author": {
                        "id": "https://openalex.org/A5000000001",
                        "display_name": "Ada Lovelace",
                        "orcid": "https://orcid.org/0000-0002-1825-0097",
                    },
                    "raw_orcid": "0000-0002-1825-0097",
                    "author_position": "first",
                    "is_corresponding": True,
                    "institutions": [
                        {
                            "id": "https://openalex.org/I100000001",
                            "display_name": "Analytical Engine Lab",
                            "ror": "https://ror.org/012345678",
                            "lineage": ["https://openalex.org/I100000001"],
                        }
                    ],
                    "raw_affiliation_strings": ["Analytical Engine Lab"],
                }
            ],
        }

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "api.openalex.org/works" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            filt = qs.get("filter", [""])[0]
            if "authorships.author.id:" in filt:
                return _json_response(
                    {
                        "meta": {"count": 2},
                        "results": [
                            _work(
                                "W9910",
                                "40400001",
                                "10.1038/s41592-026-09910-x",
                                "Recent Open Paper",
                                has_pdf=True,
                            ),
                            _work(
                                "W9911",
                                "40400002",
                                "10.1038/s41592-026-09911-x",
                                "Recent Paywalled Paper",
                                has_pdf=False,
                                pmcid="PMC9911",
                            ),
                        ],
                    }
                )
        if "pmc-oa-opendata" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            prefix = qs.get("prefix", [""])[0]
            return FakeResponse(_empty_s3_list(prefix), status=200)
        if "content.openalex.org/works/W9910.pdf" in url:
            return FakeResponse(
                _MINIMAL_PDF, status=200, headers={"Content-Type": "application/pdf"}
            )
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    accounts = (Account(key="sk-curated", email="curated@lab.org"),)
    with StoreLifecycle(
        store,
        transport=transport,
        sleep=lambda _: None,
        embargo_days=0,
    ) as lifecycle:
        res = lifecycle.run_daily_pipeline(
            today=today,
            enrich=False,
            authors=True,
            priority_assets=False,
            accounts=accounts,
        )

    assert res.authors is not None
    assert res.authors.passed == 2
    assert len(res.pmc) == 1
    assert res.pmc[0].paper_key == "40400002"
    assert res.pmc[0].outcome == "absent"
    assert res.daily.openalex_fetched == 1

    reloaded = PaperTables.load(store, today)
    assert reloaded.papers["40400001"]["status"] == "fetched"
    assert reloaded.papers["40400001"]["priority"] is True
    assert reloaded.papers["40400002"]["status"] == "manual"
    assert reloaded.papers["40400002"]["reason"] == "no-route"
    assert reloaded.papers["40400002"]["priority"] is True


def test_cli_run_daily_embargo_days_flag_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENALEX_API_KEYS", "sk-cli:cli@lab.org")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.delenv("LABPAPER_EMBARGO_DAYS", raising=False)

    today = dt.datetime.now(dt.UTC).date()
    recent = today - dt.timedelta(days=10)

    store = init_store(tmp_path / "cli-embargo")
    tables = PaperTables.load(store, today)
    tables.add_paper(
        {
            "paper": "40500001",
            "pmid": 40500001,
            "openalex": "W9920",
            "openalex_pdf": True,
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    tables.add_paper(
        {
            "paper": "40500002",
            "pmid": 40500002,
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    tables.save(today)

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "content.openalex.org/works/W9920.pdf" in url:
            return FakeResponse(
                _MINIMAL_PDF, status=200, headers={"Content-Type": "application/pdf"}
            )
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    runner = CliRunner()

    # 1. Default embargo (365): recent papers remain waiting in pmc-embargo.
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_default = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--no-enrich",
                "--no-authors",
                "--no-priority-assets",
                "--json",
            ],
        )
    assert res_default.exit_code == 0, res_default.output
    assert json.loads(res_default.output)["daily"]["openalex_fetched"] == 0
    reloaded0 = PaperTables.load(store, today)
    assert reloaded0.papers["40500001"]["status"] == "waiting"
    assert reloaded0.papers["40500001"]["reason"] == "pmc-embargo"
    assert reloaded0.papers["40500002"]["status"] == "waiting"
    assert reloaded0.papers["40500002"]["reason"] == "pmc-embargo"

    # 2. Explicit --embargo-days 0 bypasses embargo: OA paper fetches, closed paper goes manual.
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_zero = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--embargo-days",
                "0",
                "--no-enrich",
                "--no-authors",
                "--no-priority-assets",
                "--json",
            ],
        )
    assert res_zero.exit_code == 0, res_zero.output
    assert json.loads(res_zero.output)["daily"]["openalex_fetched"] == 1
    reloaded = PaperTables.load(store, today)
    assert reloaded.papers["40500001"]["status"] == "fetched"
    assert reloaded.papers["40500002"]["status"] == "manual"
    assert reloaded.papers["40500002"]["reason"] == "no-route"

    # 3. LABPAPER_EMBARGO_DAYS=0 envvar bypasses embargo without passing --embargo-days.
    reloaded.add_paper(
        {
            "paper": "40500003",
            "pmid": 40500003,
            "published": recent,
            "added": today,
            "priority": True,
        }
    )
    reloaded.save(today)
    monkeypatch.setenv("LABPAPER_EMBARGO_DAYS", "0")
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_env = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--no-enrich",
                "--no-authors",
                "--no-priority-assets",
                "--json",
            ],
        )
    assert res_env.exit_code == 0, res_env.output
    reloaded_env = PaperTables.load(store, today)
    assert reloaded_env.papers["40500003"]["status"] == "manual"
    assert reloaded_env.papers["40500003"]["reason"] == "no-route"

    # 4. Negative --embargo-days fails cleanly.
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_neg = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--embargo-days",
                "-1",
                "--no-enrich",
                "--no-authors",
                "--no-priority-assets",
            ],
        )
    assert res_neg.exit_code != 0


def test_bulk_curated_glossary_and_adr_conformance() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    glossary_text = (repo_root / "GLOSSARY.md").read_text(encoding="utf-8")

    # Parse ### headings under GLOSSARY.md and verify required entries and <= 200 word cap.
    sections: dict[str, str] = {}
    current: str | None = None
    buf: list[str] = []
    for line in glossary_text.splitlines():
        if line.startswith("### "):
            if current is not None:
                sections[current] = "\n".join(buf).strip()
            current = line[4:].strip()
            buf = []
        elif current is not None:
            buf.append(line)
    if current is not None:
        sections[current] = "\n".join(buf).strip()

    for term in ("Bulk store", "Curated store", "Priority paper", "Acquisition ladder"):
        assert term in sections, f"missing glossary term: {term}"
        assert sections[term], f"empty glossary term: {term}"
    for term, body in sections.items():
        word_count = len(body.split())
        assert word_count <= 200, f"glossary entry {term!r} has {word_count} words (> 200)"

    adr_path = repo_root / "docs" / "adr" / "0003-bulk-and-curated-stores.md"
    assert adr_path.is_file(), f"missing ADR: {adr_path}"
    adr_text = adr_path.read_text(encoding="utf-8")
    assert "exclude: true" in adr_text
    assert "status: accepted" in adr_text
    assert "Tier-2" in adr_text
    assert "Bulk" in adr_text
    assert "Curated" in adr_text
    # Exclude frontmatter when estimating prose word count against Vale's 400-word ADR cap.
    parts = adr_text.split("---", 2)
    body_text = parts[2] if len(parts) == 3 else adr_text
    assert len(body_text.split()) <= 400
