"""Tests for _http transport, standalone PubMed client, and LinkFeed seam."""

from __future__ import annotations

import datetime as dt
import errno
import json
import sys
import urllib.parse
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import pytest

import labpaper.pubmed as pubmed_mod
from labpaper._http import (
    GaveUp,
    HttpTransport,
    RanOut,
    RateLimiter,
    TooManyRedirects,
    Traffic,
    Transport,
    TryAgain,
    get_following,
    parse_retry_after,
    quoted,
    retry,
)
from labpaper.links import AccessionLinkFeed, FakeLinkFeed, LinkFeed
from labpaper.pubmed import (
    IdConvRecord,
    PubMed,
    PubMedArticle,
    PubMedAuthor,
    split_medline_records,
)


class FakeResponse:
    """In-memory HTTP response matching ``labpaper._http.Response``."""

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


class FakeTransport:
    """Programmable in-memory ``labpaper._http.Transport`` recording all requests."""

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
    ) -> Iterator[FakeResponse]:
        call = {
            "method": method,
            "url": url,
            "body": body,
            "headers": dict(headers or {}),
            "timeout": timeout,
        }
        self.calls.append(call)
        response = self._handler(method, url, body, call["headers"])
        yield response


def test_retry_honors_retry_after_and_fails_fast_on_gave_up() -> None:
    base = dt.datetime(2026, 3, 1, 12, 0, 0, tzinfo=dt.UTC)
    assert parse_retry_after("7") == 7.0
    assert parse_retry_after("Sun, 01 Mar 2026 12:00:12 GMT", now=base.timestamp()) == 12.0
    assert parse_retry_after("Sun, 01 Mar 2026 11:59:50 GMT", now=base.timestamp()) == 0.0
    assert parse_retry_after("not-a-date") is None
    assert parse_retry_after(None) is None

    sleeps: list[float] = []
    seen: list[str] = []
    attempts = 0

    def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TryAgain("HTTP 429", wait=parse_retry_after("4"))
        if attempts == 2:
            raise OSError(errno.ECONNRESET, "reset")
        return "ok"

    assert retry(flaky, tries=4, cap=10.0, sleep=sleeps.append, retried=seen.append) == "ok"
    assert sleeps[0] == 4.0
    assert 0.5 <= sleeps[1] <= 2.0
    assert seen == ["HTTP 429", "ConnectionResetError"]

    def permanent() -> str:
        raise GaveUp("HTTP 400")

    with pytest.raises(GaveUp, match="HTTP 400"):
        retry(permanent, tries=4, sleep=sleeps.append)

    def too_long() -> str:
        raise OSError(errno.ENAMETOOLONG, "name too long")

    with pytest.raises(GaveUp, match="OSError"):
        retry(too_long, tries=4, sleep=sleeps.append)

    def always_fails() -> str:
        raise TryAgain("HTTP 503", wait=1.0)

    exhausted_sleeps: list[float] = []
    with pytest.raises(RanOut, match="HTTP 503") as exc_info:
        retry(always_fails, tries=3, sleep=exhausted_sleeps.append)
    assert isinstance(exc_info.value.last, TryAgain)
    assert exhausted_sleeps == [1.0, 1.0]


def test_get_following_strips_authorization_cross_host_and_caps_hops() -> None:
    assert quoted("https://example.org/a b?q=1 2#frag") == "https://example.org/a%20b?q=1%202"

    def handler(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> FakeResponse:
        if url == "https://api.example.org/start":
            return FakeResponse(status=302, headers={"Location": "/same host"})
        if url == "https://api.example.org/same%20host":
            return FakeResponse(status=307, headers={"Location": "https://cdn.other.org/file.pdf"})
        if url == "https://cdn.other.org/file.pdf":
            return FakeResponse(b"%PDF-1.7", status=200)
        return FakeResponse(status=301, headers={"Location": "https://loop.example.org/next"})

    transport = FakeTransport(handler)
    with get_following(
        transport,
        "https://api.example.org/start",
        headers={"authorization": "Bearer top-secret", "Accept": "application/pdf"},
        timeout=15.0,
        hops=5,
    ) as (final_url, resp):
        assert final_url == "https://cdn.other.org/file.pdf"
        assert resp.status == 200
        assert resp.read() == b"%PDF-1.7"

    assert len(transport.calls) == 3
    assert transport.calls[0]["headers"]["authorization"] == "Bearer top-secret"
    # Same host preserves Authorization.
    assert transport.calls[1]["headers"]["authorization"] == "Bearer top-secret"
    # Cross-host strips Authorization case-insensitively while keeping other headers.
    assert "authorization" not in {k.lower() for k in transport.calls[2]["headers"]}
    assert transport.calls[2]["headers"]["Accept"] == "application/pdf"

    with (
        pytest.raises(TooManyRedirects),
        get_following(
            transport,
            "https://loop.example.org/next",
            hops=2,
        ),
    ):
        pass

    # HttpTransport supports context-manager cleanup without opening any socket.
    with HttpTransport() as http_transport:
        assert isinstance(http_transport, Transport)


def test_rate_limiter_halves_recovers_and_traffic_counts() -> None:
    now = 100.0
    sleeps: list[float] = []

    def clock() -> float:
        return now

    def fake_sleep(dt_s: float) -> None:
        nonlocal now
        sleeps.append(dt_s)
        now += dt_s

    limiter = RateLimiter(
        4.0,
        inflight=2,
        floor=0.5,
        quiet=10.0,
        step=2.0,
        clock=clock,
        sleep=fake_sleep,
    )

    with limiter.turn():
        pass
    with limiter.turn():
        pass
    assert sleeps == [0.25]

    assert limiter.halve() == 2.0
    assert limiter.halve() == 1.0
    assert limiter.halve() == 0.5
    assert limiter.halve() == 0.5  # clamped at floor

    # Before quiet window elapses, rate stays at 0.5.
    now += 5.0
    with limiter.turn():
        pass
    assert limiter.rate == 0.5

    # After quiet window elapses, rate steps up by factor 2.0.
    now += 10.0
    with limiter.turn():
        pass
    assert limiter.rate == 1.0

    # lower_to lowers both cap and rate, and never raises them.
    limiter.lower_to(0.75)
    assert limiter.cap == 0.75
    assert limiter.rate == 0.75
    limiter.lower_to(5.0)
    assert limiter.cap == 0.75

    traffic = Traffic()
    traffic.count("api.example.org", 200)
    traffic.count("api.example.org", 200)
    traffic.count("api.example.org", 429)
    traffic.add_bytes(1024)
    traffic.add_bytes(512)
    assert traffic.requests["api.example.org 200"] == 2
    assert traffic.requests["api.example.org 429"] == 1
    assert traffic.bytes == 1536
    assert "3 requests, 1536 bytes read" in str(traffic)


_EFETCH_XML = """\
<PubmedArticleSet>
  <PubmedArticle>
    <MedlineCitation>
      <PMID>39637862</PMID>
      <Article>
        <Journal>
          <JournalIssue>
            <PubDate><Year>2025</Year><Month>Feb</Month></PubDate>
          </JournalIssue>
          <Title>Nature</Title>
        </Journal>
        <ArticleTitle>Single-cell <i>chromatin</i> atlas.</ArticleTitle>
        <Abstract>
          <AbstractText Label="BACKGROUND">Context here.</AbstractText>
          <AbstractText Label="RESULTS">Findings here.</AbstractText>
        </Abstract>
        <AuthorList>
          <Author EqualContrib="Y">
            <LastName>Ecker</LastName>
            <ForeName>Joseph R</ForeName>
            <Identifier Source="ORCID">https://orcid.org/0000-0001-5799-5895</Identifier>
            <AffiliationInfo><Affiliation>Salk Institute</Affiliation></AffiliationInfo>
            <AffiliationInfo><Affiliation>HHMI</Affiliation></AffiliationInfo>
          </Author>
          <Author EqualContrib="N">
            <LastName>Yuan</LastName>
            <ForeName>Junying</ForeName>
            <Identifier Source="ORCID">0000-0002-1234-567x</Identifier>
          </Author>
          <Author>
            <CollectiveName>BRAIN Initiative Consortium</CollectiveName>
          </Author>
        </AuthorList>
        <PublicationTypeList>
          <PublicationType>Journal Article</PublicationType>
          <PublicationType>Research Support</PublicationType>
        </PublicationTypeList>
        <ArticleDate DateType="Electronic">
          <Year>2024</Year><Month>12</Month><Day>04</Day>
        </ArticleDate>
      </Article>
    </MedlineCitation>
    <PubmedData>
      <ArticleIdList>
        <ArticleId IdType="doi">10.1038/S41586-024-00001-X</ArticleId>
        <ArticleId IdType="pmc">PMC11600001</ArticleId>
      </ArticleIdList>
    </PubmedData>
  </PubmedArticle>
  <PubmedArticle>
    <MedlineCitation>
      <PMID>12345678</PMID>
      <Article>
        <Journal>
          <JournalIssue>
            <PubDate><MedlineDate>2019 Jan-Feb</MedlineDate></PubDate>
          </JournalIssue>
          <Title>Cell</Title>
        </Journal>
        <ArticleTitle>Medline date fallback.</ArticleTitle>
      </Article>
    </MedlineCitation>
  </PubmedArticle>
</PubmedArticleSet>
"""


def test_pubmed_efetch_extracts_orcid_equal_contrib_and_metadata() -> None:
    def handler(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> FakeResponse:
        assert method == "POST"
        assert "efetch.fcgi" in url
        form = urllib.parse.parse_qs((body or b"").decode())
        assert form["db"] == ["pubmed"]
        assert form["retmode"] == ["xml"]
        assert form["id"] == ["39637862,12345678"]
        assert form["email"] == ["lab@example.org"]
        assert form["api_key"] == ["secret-key"]
        return FakeResponse(_EFETCH_XML)

    transport = FakeTransport(handler)
    limiter = RateLimiter(1000.0, 1, sleep=lambda _: None)
    traffic = Traffic()
    client = PubMed(
        transport,
        limiter,
        email="lab@example.org",
        api_key="secret-key",
        traffic=traffic,
    )

    articles = client.efetch(["39637862", "12345678", "39637862"])
    assert set(articles) == {"39637862", "12345678"}

    first = articles["39637862"]
    assert isinstance(first, PubMedArticle)
    assert first.pmid == "39637862"
    assert first.pmcid == "PMC11600001"
    assert first.doi == "10.1038/s41586-024-00001-x"
    assert first.title == "Single-cell chromatin atlas."
    assert first.journal == "Nature"
    assert first.published == dt.date(2024, 12, 4)
    assert first.abstract == "BACKGROUND: Context here.\nRESULTS: Findings here."
    assert first.publication_types == ("Journal Article", "Research Support")
    assert first.authors == (
        PubMedAuthor(
            name="Ecker Joseph R",
            affiliations=("Salk Institute", "HHMI"),
            orcid="0000-0001-5799-5895",
            equal_contrib=True,
        ),
        PubMedAuthor(
            name="Yuan Junying",
            affiliations=(),
            orcid="0000-0002-1234-567X",
            equal_contrib=False,
        ),
        PubMedAuthor(
            name="BRAIN Initiative Consortium",
            affiliations=(),
            orcid=None,
            equal_contrib=False,
        ),
    )

    second = articles["12345678"]
    assert second.published == dt.date(2019, 1, 1)
    assert second.doi is None
    assert second.pmcid is None
    assert traffic.requests["eutils.ncbi.nlm.nih.gov 200"] == 1
    assert traffic.bytes == len(_EFETCH_XML.encode())


def test_pubmed_idconv_batches_at_200_and_parses_records() -> None:
    batches_seen: list[list[str]] = []

    def handler(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> FakeResponse:
        assert method == "GET"
        parsed = urllib.parse.urlsplit(url)
        assert parsed.netloc == "pmc.ncbi.nlm.nih.gov"
        qs = urllib.parse.parse_qs(parsed.query)
        assert qs["format"] == ["json"]
        ids = qs["ids"][0].split(",")
        batches_seen.append(ids)
        records = []
        for item in ids:
            if item == "999":
                records.append({"requested-id": item, "status": "error", "errmsg": "not found"})
            else:
                records.append(
                    {
                        "requested-id": item,
                        "pmid": item,
                        "pmcid": f"PMC{item}",
                        "doi": f"10.1000/TEST.{item}",
                    }
                )
        return FakeResponse(json.dumps({"records": records}))

    transport = FakeTransport(handler)
    client = PubMed(
        transport, RateLimiter(1000.0, 1, sleep=lambda _: None), email="lab@example.org"
    )

    requested = [str(i) for i in range(1, 205)] + ["999", "1"]
    results = client.idconv(requested, idtype="pmid")

    assert [len(b) for b in batches_seen] == [200, 5]
    assert len(results) == 205
    assert results["1"] == IdConvRecord(pmid="1", pmcid="PMC1", doi="10.1000/test.1", errmsg=None)
    assert results["999"] == IdConvRecord(pmid=None, pmcid=None, doi=None, errmsg="not found")


def test_pubmed_fetch_medline_splits_multi_record_text() -> None:
    medline_body = (
        "PMID- 39637862\r\n"
        "OWN - NLM\r\n"
        "TI  - First paper.\r\n"
        "\r\n"
        "PMID- 12345678\r\n"
        "OWN - NLM\r\n"
        "TI  - Second paper.\r\n"
        "\r\n"
    )

    def handler(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> FakeResponse:
        assert method == "POST"
        form = urllib.parse.parse_qs((body or b"").decode())
        assert form["rettype"] == ["medline"]
        assert form["retmode"] == ["text"]
        assert form["id"] == ["39637862,12345678"]
        return FakeResponse(medline_body)

    transport = FakeTransport(handler)
    client = PubMed(transport, RateLimiter(1000.0, 1, sleep=lambda _: None))

    records = client.fetch_medline(["39637862", "12345678"])
    assert set(records) == {"39637862", "12345678"}
    assert records["39637862"] == "PMID- 39637862\nOWN - NLM\nTI  - First paper."
    assert records["12345678"] == "PMID- 12345678\nOWN - NLM\nTI  - Second paper."
    assert split_medline_records("\n\nignored header\n\nPMID- 42\nTI  - Solo.\n") == {
        "42": "PMID- 42\nTI  - Solo."
    }


def test_pubmed_instances_isolate_injected_limiters_on_429() -> None:
    assert not any(isinstance(obj, RateLimiter) for obj in vars(pubmed_mod).values()), (
        "labpaper.pubmed must hold no module-global RateLimiter"
    )

    calls_a = 0

    def handler_a(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> FakeResponse:
        nonlocal calls_a
        calls_a += 1
        if calls_a == 1:
            return FakeResponse("slow down", status=429, headers={"Retry-After": "3"})
        return FakeResponse(json.dumps({"records": [{"requested-id": "10", "pmid": "10"}]}))

    def handler_b(
        method: str, url: str, body: bytes | None, headers: dict[str, str]
    ) -> FakeResponse:
        return FakeResponse(json.dumps({"records": [{"requested-id": "20", "pmid": "20"}]}))

    limiter_a = RateLimiter(6.0, 1, sleep=lambda _: None)
    limiter_b = RateLimiter(6.0, 1, sleep=lambda _: None)
    retry_sleeps: list[float] = []

    client_a = PubMed(FakeTransport(handler_a), limiter_a, sleep=retry_sleeps.append)
    client_b = PubMed(FakeTransport(handler_b), limiter_b, sleep=lambda _: None)

    assert "10" in client_a.idconv(["10"])
    assert "20" in client_b.idconv(["20"])

    assert retry_sleeps == [3.0]
    assert limiter_a.rate == 3.0
    assert limiter_b.rate == 6.0
    assert client_a.traffic.requests["pmc.ncbi.nlm.nih.gov 429"] == 1
    assert client_a.traffic.requests["pmc.ncbi.nlm.nih.gov 200"] == 1
    assert client_b.traffic.requests["pmc.ncbi.nlm.nih.gov 200"] == 1


def test_fake_link_feed_satisfies_protocols_and_isolates_mutations() -> None:
    feed = FakeLinkFeed(
        papers={"39637862": ["PubMed"], "10.1101/2024.01.01.000001": ["SOFT"]},
        accessions={
            "GSE100001": {
                "39637862": ["BioProject XML"],
                "10.1038/s41586-024-00001-x": ["SOFT Series_citation"],
            },
            "PRJNA100002": {"12345678": ["BioProject XML"]},
        },
        version="build-2026-03-01",
    )

    assert isinstance(feed, LinkFeed)
    assert isinstance(feed, AccessionLinkFeed)
    assert feed.version() == "build-2026-03-01"

    linked = feed.linked_papers()
    assert linked == {
        "39637862": {"PubMed", "BioProject XML"},
        "10.1101/2024.01.01.000001": {"SOFT"},
        "10.1038/s41586-024-00001-x": {"SOFT Series_citation"},
        "12345678": {"BioProject XML"},
    }
    # Caller mutations do not leak back into the fake feed.
    linked["39637862"].add("mutated")
    assert "mutated" not in feed.linked_papers()["39637862"]

    by_acc = feed.papers_for_accessions(["GSE100001", "GSE999999"])
    assert by_acc == {
        "GSE100001": {
            "39637862": {"BioProject XML"},
            "10.1038/s41586-024-00001-x": {"SOFT Series_citation"},
        }
    }
    by_acc["GSE100001"]["39637862"].add("mutated")
    assert "mutated" not in feed.papers_for_accessions(["GSE100001"])["GSE100001"]["39637862"]

    assert "labdata" not in sys.modules
