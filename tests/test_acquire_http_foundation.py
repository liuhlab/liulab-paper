"""Tests for acquire HTTP foundation (PacedClient, OpenAlex author methods, ladder)."""

from __future__ import annotations

import datetime as dt
import errno
import urllib.parse
from pathlib import Path

import pytest

from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
from labpaper.acquire.http import (
    GaveUp,
    HttpResult,
    PacedClient,
    RanOut,
    RateLimiter,
    Traffic,
)
from labpaper.acquire.ladder import settle
from labpaper.acquire.openalex import (
    Account,
    OpenAlexAuthorProfile,
    OpenAlexClient,
    extract_merged_ids,
)
from labpaper.store.layout import init_store
from labpaper.store.tables import PaperTables


def test_paced_client_retries_halves_on_429_503_honors_retry_after_and_tracks_traffic() -> None:
    base = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=dt.UTC)
    sleeps: list[float] = []
    attempt = 0

    def handler(
        method: str,
        url: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        nonlocal attempt
        attempt += 1
        if url.endswith("/not-found"):
            return FakeResponse("missing", status=404)
        if url.endswith("/always-503"):
            return FakeResponse("down", status=503, headers={"Retry-After": "1"})
        if attempt == 1:
            return FakeResponse("slow down", status=429, headers={"Retry-After": "4"})
        if attempt == 2:
            return FakeResponse(
                "overloaded",
                status=503,
                headers={"Retry-After": "Mon, 01 Jun 2026 12:00:09 GMT"},
            )
        if attempt == 3:
            return FakeResponse("server error", status=500)
        return FakeResponse(
            b"payload-ok",
            status=200,
            headers={"Content-Type": "text/plain", "ETag": '"abc123"'},
        )

    transport = FakeTransport(handler)
    limiter = RateLimiter(8.0, inflight=2, floor=0.5, sleep=lambda _: None)
    traffic = Traffic()
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        tries=5,
        retry_cap=30.0,
        sleep=sleeps.append,
        clock=base.timestamp,
    )

    result = client.request("GET", "https://api.example.org/resource")
    assert isinstance(result, HttpResult)
    assert result.status == 200
    assert result.body == b"payload-ok"
    assert result.url == "https://api.example.org/resource"
    assert result.headers["content-type"] == "text/plain"
    assert result.headers["etag"] == '"abc123"'

    # 429 halved 8 -> 4 with Retry-After 4s; 503 halved 4 -> 2 with HTTP-date +9s;
    # 500 did not halve and used jittered exponential backoff for attempt index 2 (<= 4s).
    assert limiter.rate == 2.0
    assert sleeps[0] == 4.0
    assert sleeps[1] == 9.0
    assert 2.0 <= sleeps[2] <= 4.0

    assert traffic.requests["api.example.org 429"] == 1
    assert traffic.requests["api.example.org 503"] == 1
    assert traffic.requests["api.example.org 500"] == 1
    assert traffic.requests["api.example.org 200"] == 1
    expected_bytes = (
        len(b"slow down") + len(b"overloaded") + len(b"server error") + len(b"payload-ok")
    )
    assert traffic.bytes == expected_bytes

    # Non-retryable 404 raises GaveUp immediately with a single attempt.
    calls_before = len(transport.calls)
    with pytest.raises(GaveUp, match="HTTP 404"):
        client.request("GET", "https://api.example.org/not-found")
    assert len(transport.calls) == calls_before + 1

    # Exhausted transient 503 raises RanOut.
    exhausted_sleeps: list[float] = []
    short_client = PacedClient(
        transport,
        fast_limiter(),
        tries=2,
        sleep=exhausted_sleeps.append,
    )
    with pytest.raises(RanOut, match="HTTP 503"):
        short_client.request("GET", "https://api.example.org/always-503")
    assert exhausted_sleeps == [1.0]


def test_paced_client_fetch_follows_redirects_and_counts_transport_errors() -> None:
    flaky_calls = 0

    def handler(
        method: str,
        url: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        nonlocal flaky_calls
        if url == "https://api.example.org/start":
            return FakeResponse(status=302, headers={"Location": "https://cdn.other.org/doc.pdf"})
        if url == "https://cdn.other.org/doc.pdf":
            return FakeResponse(
                b"%PDF-1.7", status=200, headers={"Content-Type": "application/pdf"}
            )
        if url == "https://api.example.org/flaky.json":
            flaky_calls += 1
            if flaky_calls == 1:
                raise OSError(errno.ECONNRESET, "connection reset")
            return json_response({"ok": True})
        if url == "https://api.example.org/missing.json":
            return FakeResponse("not found", status=404)
        return FakeResponse("rate limited", status=429)

    transport = FakeTransport(handler)
    limiter = RateLimiter(4.0, inflight=2, sleep=lambda _: None)
    traffic = Traffic()
    client = PacedClient(transport, limiter, traffic=traffic, sleep=lambda _: None)

    fetched = client.fetch(
        "GET",
        "https://api.example.org/start",
        headers={"Authorization": "Bearer secret", "Accept": "application/pdf"},
        follow_redirects=True,
    )
    assert fetched.status == 200
    assert fetched.url == "https://cdn.other.org/doc.pdf"
    assert fetched.body == b"%PDF-1.7"
    assert "authorization" not in {k.lower() for k in transport.calls[1]["headers"]}

    # Single-shot fetch halves rate limiter on 429 without retrying.
    limited = client.fetch("GET", "https://api.example.org/limited")
    assert limited.status == 429
    assert limiter.rate == 2.0

    # get_json retries transient OSError, records error type in Traffic, and supports allow_404.
    assert client.get_json("https://api.example.org/flaky.json") == {"ok": True}
    assert traffic.requests["api.example.org ConnectionResetError"] == 1
    assert traffic.requests["api.example.org 200"] == 2
    assert client.get_json("https://api.example.org/missing.json", allow_404=True) is None


def test_openalex_get_author_resolves_profile_merges_and_404_with_account_rotation() -> None:
    assert extract_merged_ids(
        {"merged_ids": {"https://openalex.org/A1": "https://openalex.org/A9", "A2": "A2"}}
    ) == {"A1": "A9"}
    assert extract_merged_ids(
        {"merged_ids": [{"old_id": "https://openalex.org/A3", "new_id": "A10"}]}
    ) == {"A3": "A10"}

    now = 1_700_000_000.0
    sleeps: list[float] = []
    a1_calls = 0

    def handler(
        method: str,
        url: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        nonlocal a1_calls
        if "/authors/A5000000001" in url:
            a1_calls += 1
            if a1_calls == 1:
                return FakeResponse(
                    "quota",
                    status=429,
                    headers={"X-RateLimit-Reset": str(now + 12.0)},
                )
            return json_response(
                {
                    "id": "https://openalex.org/A5000000001",
                    "display_name": "Joseph R. Ecker",
                    "display_name_alternatives": ["J. R. Ecker", "Joseph Ecker"],
                    "orcid": "https://orcid.org/0000-0001-5799-5895",
                    "works_count": 420,
                    "last_known_institutions": [
                        {
                            "id": "https://openalex.org/I1307098950",
                            "display_name": "Salk Institute",
                            "ror": "https://ror.org/03xez1567",
                            "lineage": ["https://openalex.org/I1307098950"],
                        }
                    ],
                    "affiliations": [
                        {
                            "institution": {
                                "id": "https://openalex.org/I1344073410",
                                "display_name": "HHMI",
                                "ror": "https://ror.org/006w34k90",
                                "lineage": ["https://openalex.org/I1344073410"],
                            }
                        }
                    ],
                }
            )
        if "/authors/A5000000002" in url:
            return json_response(
                {
                    "id": "https://openalex.org/A5000000099",
                    "display_name": "Merged Author",
                    "meta": {"merged_ids": {"A5000000002": "A5000000099"}},
                }
            )
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    accounts = [
        Account(key="secret-key-one", email="one@example.org"),
        Account(key="secret-key-two", email="two@example.org"),
    ]
    limiter = RateLimiter(10.0, inflight=2, sleep=lambda _: None)
    traffic = Traffic()
    client = OpenAlexClient(
        transport,
        limiter,
        accounts=accounts,
        traffic=traffic,
        sleep=sleeps.append,
        clock=lambda: now,
    )

    profile = client.get_author("https://openalex.org/A5000000001")
    assert isinstance(profile, OpenAlexAuthorProfile)
    assert profile.id == "A5000000001"
    assert profile.display_name == "Joseph R. Ecker"
    assert profile.display_name_alternatives == ("J. R. Ecker", "Joseph Ecker")
    assert profile.orcid == "0000-0001-5799-5895"
    assert profile.works_count == 420
    assert len(profile.last_known_institutions) == 1
    assert len(profile.affiliations) == 1
    assert len(profile.all_institutions) == 2
    assert profile.merged_into is None
    assert sleeps == [12.0]
    assert limiter.rate == 5.0

    merged = client.get_author("A5000000002")
    assert merged is not None
    assert merged.id == "A5000000099"
    assert merged.merged_into == "A5000000099"
    assert merged.merged_ids == {"A5000000002": "A5000000099"}

    assert client.get_author("A5000000404") is None

    # Sequential calls rotate across both accounts; secrets stay out of Traffic.
    auth_headers = [call["headers"].get("Authorization") for call in transport.calls]
    assert auth_headers == [
        "Bearer secret-key-one",
        "Bearer secret-key-one",
        "Bearer secret-key-two",
        "Bearer secret-key-one",
    ]
    assert "mailto=one%40example.org" in transport.calls[0]["url"]
    assert "mailto=two%40example.org" in transport.calls[2]["url"]
    assert traffic.requests["api.openalex.org 429"] == 1
    assert traffic.requests["api.openalex.org 200"] == 2
    assert traffic.requests["api.openalex.org 404"] == 1
    assert "secret-key" not in str(traffic)


def test_openalex_search_authors_by_orcid_and_name_rotates_accounts() -> None:
    def handler(
        method: str,
        url: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if qs.get("filter") == ["orcid:0000-0001-5799-5895"]:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5035293995",
                            "display_name": "Joseph R. Ecker",
                            "orcid": "https://orcid.org/0000-0001-5799-5895",
                            "works_count": 410,
                        },
                        {
                            "id": "https://openalex.org/A5099999999",
                            "display_name": "J. Ecker",
                            "orcid": "https://orcid.org/0000-0001-5799-5895",
                            "works_count": 4,
                        },
                    ]
                }
            )
        if qs.get("search") == ["Junying Yuan"]:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5067890001",
                            "display_name": "Junying Yuan",
                            "display_name_alternatives": ["J. Yuan"],
                            "works_count": 280,
                        }
                    ]
                }
            )
        return FakeResponse("unexpected", status=404)

    transport = FakeTransport(handler)
    accounts = [
        Account(key="k1", email="a1@example.org"),
        Account(key="k2", email="a2@example.org"),
    ]
    client = OpenAlexClient(transport, fast_limiter(), accounts=accounts, sleep=lambda _: None)

    by_orcid = client.search_authors_by_orcid("https://orcid.org/0000-0001-5799-5895")
    assert [p.id for p in by_orcid] == ["A5035293995", "A5099999999"]
    assert by_orcid[1].works_count == 4

    with pytest.raises(ValueError, match="invalid ORCID"):
        client.search_authors_by_orcid("not-an-orcid")

    by_name = client.search_authors("Junying Yuan")
    assert [p.id for p in by_name] == ["A5067890001"]
    assert by_name[0].display_name_alternatives == ("J. Yuan",)
    assert client.search_authors("   ") == ()

    assert [c["headers"]["Authorization"] for c in transport.calls] == [
        "Bearer k1",
        "Bearer k2",
    ]
    assert client.traffic.requests["api.openalex.org 200"] == 2


def test_openalex_fetch_author_works_paginates_cursor_recovers_truncated_and_rotates_accounts() -> (
    None
):
    def handler(
        method: str,
        url: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/works/W2":
            assert qs.get("select") == ["authorships"]
            return json_response(
                {
                    "authorships": [
                        {
                            "author": {
                                "id": "https://openalex.org/A2",
                                "display_name": "Full Author",
                                "orcid": "https://orcid.org/0000-0002-1234-567X",
                            },
                            "raw_orcid": "https://orcid.org/0000-0002-1234-567X",
                            "author_position": "last",
                            "is_corresponding": True,
                            "institutions": [],
                            "raw_affiliation_strings": ["Salk Institute"],
                        }
                    ]
                }
            )
        assert parsed.path == "/works"
        assert qs["filter"] == ["authorships.author.id:A1|A2,from_publication_date:2026-04-01"]
        assert qs["per-page"] == ["2"]
        if "cursor" not in qs:
            return json_response(
                {
                    "meta": {
                        "next_cursor": "cursor-page-2",
                        "merged_ids": {"W_OLD": "W1"},
                    },
                    "results": [
                        {
                            "id": "https://openalex.org/W1",
                            "doi": "https://doi.org/10.1038/work.1",
                            "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39000001"},
                            "type": "article",
                            "title": "Page 1 work",
                            "publication_date": "2026-04-10",
                            "is_authors_truncated": False,
                            "authorships": [],
                        },
                        {
                            "id": "https://openalex.org/W2",
                            "doi": "https://doi.org/10.1038/work.2",
                            "ids": {},
                            "type": "article",
                            "title": "Truncated consortium work",
                            "publication_date": "2026-04-12",
                            "is_authors_truncated": True,
                            "authorships": [],
                        },
                    ],
                }
            )
        assert qs["cursor"] == ["cursor-page-2"]
        return json_response(
            {
                "meta": {"next_cursor": None},
                "results": [
                    {
                        "id": "https://openalex.org/W3",
                        "doi": "https://doi.org/10.1038/work.3",
                        "ids": {},
                        "type": "preprint",
                        "title": "Page 2 work",
                        "publication_date": "2026-04-20",
                        "is_authors_truncated": False,
                        "authorships": [],
                    }
                ],
            }
        )

    transport = FakeTransport(handler)
    accounts = [
        Account(key="k1", email="one@example.org"),
        Account(key="k2", email="two@example.org"),
    ]
    client = OpenAlexClient(transport, fast_limiter(), accounts=accounts, sleep=lambda _: None)

    works = client.fetch_author_works(
        ["https://openalex.org/A2", "A1", "A2"],
        from_publication_date=dt.date(2026, 4, 1),
        per_page=2,
    )

    by_id = {w.id: w for w in works}
    assert set(by_id) == {"W1", "W2", "W3"}
    assert by_id["W1"].merged_from == ("W_OLD",)
    assert by_id["W2"].is_authors_truncated is False
    assert len(by_id["W2"].authorships) == 1
    assert by_id["W2"].authorships[0].author_id == "A2"
    assert by_id["W2"].authorships[0].raw_orcid == "0000-0002-1234-567X"

    # Page 1 (k1), Page 2 (k2), singleton truncation recovery for W2 (k1).
    assert [c["headers"]["Authorization"] for c in transport.calls] == [
        "Bearer k1",
        "Bearer k2",
        "Bearer k1",
    ]
    assert client.traffic.requests["api.openalex.org 200"] == 3


def test_ladder_settle_uses_release_priority_rule_and_clears_demoted_priority(
    tmp_path: Path,
) -> None:
    today = dt.date(2026, 6, 1)
    old = dt.date(2024, 1, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)

    tables.add_paper({"paper": "200001", "pmid": 200001, "published": old, "pmcid": "PMC200001"})
    tables.add_paper({"paper": "200002", "pmid": 200002, "published": old, "openalex_pdf": True})
    tables.put_source(
        {
            "paper": "200001",
            "source_type": "tier2_author",
            "source_id": "t2:ecker",
            "active": True,
        }
    )
    tables.put_source(
        {
            "paper": "200002",
            "source_type": "geo_link",
            "source_id": "GSE100",
            "active": True,
        }
    )
    tables.put_file(
        {
            "paper": "200001",
            "kind": "xml",
            "name": "200001.xml",
            "path": "papers/200nnn/200001/200001.xml.zst",
            "tier": "pmc",
            "source": "pmc",
        }
    )
    tables.attempt({"paper": "200002", "tier": "openalex", "outcome": "failed", "date": today})

    settle(tables, today)
    assert tables.papers["200001"]["status"] == "fetched"
    assert tables.papers["200001"]["xml_tier"] == "pmc"
    assert tables.papers["200001"]["priority"] is True
    assert tables.papers["200002"]["status"] == "manual"
    assert tables.papers["200002"]["reason"] == "openalex-failed"
    assert tables.papers["200002"]["priority"] is False

    # Deactivating the only non-GEO source clears priority back to False on settle().
    tables.put_source(
        {
            "paper": "200001",
            "source_type": "tier2_author",
            "source_id": "t2:ecker",
            "active": False,
        }
    )
    settle(tables, today)
    assert tables.papers["200001"]["priority"] is False
