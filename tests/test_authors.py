"""Tests for two-tier author registry, onboarding dossier workflow, polling, and homonym guards."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from labpaper._http import RateLimiter
from labpaper.openalex import (
    OpenAlexAuthorship,
    OpenAlexClient,
    OpenAlexInstitution,
    OpenAlexWork,
)
from labpaper.paths import init_store
from labpaper.pubmed import PubMedArticle, PubMedAuthor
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
        self._body = body.encode("utf-8") if isinstance(body, str) else body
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


def _fast_limiter() -> RateLimiter:
    return RateLimiter(1_000_000.0, inflight=8, sleep=lambda _: None)


def _json_resp(payload: Any, *, status: int = 200) -> _FakeResponse:
    return _FakeResponse(json.dumps(payload), status=status)


def test_tier1_ingestion_from_openalex_and_pubmed_zero_extra_calls_and_no_name_merge(
    tmp_path: Path,
) -> None:
    from labpaper.authors import ingest_tier1_from_openalex, ingest_tier1_from_pubmed

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39000001", "pmid": 39000001, "added": today})
    # Pre-seed a Tier-2 curated row to verify Tier-1 never clobbers curated tables.
    tables.put_curated_author(
        {
            "author_id": "t2:joseph-r-ecker",
            "canonical_name": "Joseph R. Ecker",
            "active": True,
        }
    )

    transport = _FakeTransport(lambda *_args: (_ for _ in ()).throw(AssertionError("no HTTP")))
    oa = OpenAlexClient(transport, _fast_limiter(), sleep=lambda _: None)

    work = OpenAlexWork(
        id="W1000001",
        doi="10.1038/example.1",
        pmid="39000001",
        pmcid=None,
        work_type="article",
        title="Epigenomic map",
        published=dt.date(2026, 5, 1),
        is_retracted=False,
        has_pdf=False,
        host_pdf_urls=(),
        abstract=None,
        is_authors_truncated=False,
        authorships=(
            OpenAlexAuthorship(
                author_id="A5035293995",
                display_name="Joseph R. Ecker",
                orcid="0000-0001-5799-5895",
                raw_orcid="0000-0001-5799-5895",
                author_position="last",
                is_corresponding=True,
                institutions=(
                    OpenAlexInstitution(
                        id="I1307098950",
                        display_name="Salk Institute for Biological Studies",
                        ror="https://ror.org/03xez1567",
                        lineage=("I1307098950",),
                    ),
                ),
                raw_affiliation_strings=("Salk Institute, La Jolla, CA",),
            ),
            # author_id is None WITH ORCID -> keyed by orcid:<...>
            OpenAlexAuthorship(
                author_id=None,
                display_name="Jane Doe",
                orcid=None,
                raw_orcid="0000-0002-1234-567X",
                author_position="first",
                is_corresponding=False,
                institutions=(),
                raw_affiliation_strings=("UC San Diego",),
            ),
            # author_id is None WITHOUT ORCID -> NEVER merged by raw name into authors_t1
            OpenAlexAuthorship(
                author_id=None,
                display_name="Wei Zhang",
                orcid=None,
                raw_orcid=None,
                author_position="middle",
                is_corresponding=False,
                institutions=(),
                raw_affiliation_strings=("Unknown Lab",),
            ),
            OpenAlexAuthorship(
                author_id=None,
                display_name="Wei Zhang",
                orcid=None,
                raw_orcid=None,
                author_position="middle",
                is_corresponding=False,
                institutions=(),
                raw_affiliation_strings=("Other Lab",),
            ),
        ),
    )

    n_oa = ingest_tier1_from_openalex(tables, "39000001", work, openalex=oa)
    assert n_oa == 4
    assert transport.calls == []  # zero extra per-author API calls
    assert set(tables.authors_t1) == {"A5035293995", "orcid:0000-0002-1234-567X"}

    by_pos = {r["position"]: r for r in tables.paper_authors if r["paper"] == "39000001"}
    assert by_pos[1]["author_key"] == "A5035293995"
    assert by_pos[1]["is_corresponding"] is True
    assert by_pos[1]["raw_orcid"] == "0000-0001-5799-5895"
    assert by_pos[1]["institution_rors"] == ["https://ror.org/03xez1567"]
    assert by_pos[2]["author_key"] == "orcid:0000-0002-1234-567X"
    assert by_pos[3]["author_key"] is None
    assert by_pos[4]["author_key"] is None

    # Enrich via PubMed efetch XML (adds equal_contrib and ORCID on previously unlinked author)
    pm_article = PubMedArticle(
        pmid="39000001",
        pmcid=None,
        doi="10.1038/example.1",
        title="Epigenomic map",
        journal="Nature",
        published=dt.date(2026, 5, 1),
        authors=(
            PubMedAuthor(
                name="Ecker Joseph R",
                affiliations=("Salk Institute, La Jolla, CA",),
                orcid="0000-0001-5799-5895",
                equal_contrib=False,
            ),
            PubMedAuthor(
                name="Doe Jane",
                affiliations=("UC San Diego",),
                orcid="0000-0002-1234-567X",
                equal_contrib=True,
            ),
            PubMedAuthor(
                name="Zhang Wei",
                affiliations=("Unknown Lab",),
                orcid="0000-0003-9999-0001",
                equal_contrib=True,
            ),
            PubMedAuthor(
                name="Zhang Wei",
                affiliations=("Other Lab",),
                orcid=None,
                equal_contrib=False,
            ),
        ),
        abstract=None,
        publication_types=("Journal Article",),
    )

    n_pm = ingest_tier1_from_pubmed(tables, "39000001", pm_article)
    assert n_pm == 4
    by_pos = {r["position"]: r for r in tables.paper_authors if r["paper"] == "39000001"}
    assert by_pos[2]["equal_contrib"] is True
    assert by_pos[3]["equal_contrib"] is True
    assert by_pos[3]["author_key"] == "orcid:0000-0003-9999-0001"
    assert by_pos[3]["orcid"] == "0000-0003-9999-0001"
    assert by_pos[4]["author_key"] is None  # second Wei Zhang stays unmerged!
    assert "orcid:0000-0003-9999-0001" in tables.authors_t1
    assert tables.curated_authors["t2:joseph-r-ecker"]["canonical_name"] == "Joseph R. Ecker"

    # Must persist cleanly to Parquet (validates schema & primary keys).
    tables.save(today, release_id="rel-t1")


def test_tier1_truncation_recovery_issues_single_authorships_call(tmp_path: Path) -> None:
    from labpaper.authors import ingest_tier1_from_openalex

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39000002", "pmid": 39000002, "added": today})

    def handler(_method: str, url: str, _body: bytes | None, _headers: dict[str, str]) -> Any:
        assert "/works/W7225916243" in url
        assert "select=authorships" in url
        return _json_resp(
            {
                "authorships": [
                    {
                        "author": {"id": f"https://openalex.org/A{i}", "display_name": f"Auth {i}"},
                        "author_position": "first" if i == 1 else "middle",
                        "is_corresponding": False,
                        "institutions": [],
                        "raw_affiliation_strings": [],
                    }
                    for i in range(1, 105)
                ]
                + [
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
                        "raw_affiliation_strings": ["Salk Institute"],
                    }
                ]
            }
        )

    transport = _FakeTransport(handler)
    oa = OpenAlexClient(transport, _fast_limiter(), sleep=lambda _: None)

    truncated_work = OpenAlexWork(
        id="W7225916243",
        doi="10.1016/j.cell.2026.01.001",
        pmid="39000002",
        pmcid=None,
        work_type="article",
        title="262-author consortium",
        published=dt.date(2026, 2, 1),
        is_retracted=False,
        has_pdf=False,
        host_pdf_urls=(),
        abstract=None,
        is_authors_truncated=True,
        authorships=(
            OpenAlexAuthorship(
                author_id="A1",
                display_name="Auth 1",
                author_position="first",
            ),
        ),
    )

    count = ingest_tier1_from_openalex(tables, "39000002", truncated_work, openalex=oa)
    assert count == 105
    assert len(transport.calls) == 1
    assert "A5035293995" in tables.authors_t1


def _yuan_dossier() -> Any:
    from labpaper.authors import AuthorDossier, CareerEntry

    return AuthorDossier(
        author_id="t2:junying-yuan",
        canonical_name="Junying Yuan",
        name_variants=("J. Yuan", "Junying Yuan"),
        orcids=("0000-0001-8622-6991",),
        research_focus="Cell death, necroptosis, RIPK1",
        career_timeline=(
            CareerEntry(
                institution="Harvard Medical School",
                ror="https://ror.org/03vek6s52",
                openalex_lineage_ids=("I136199984",),
                raw_affiliation_keywords=("harvard medical school",),
                start_year=1996,
                end_year=2020,
                role="Professor",
                source="orcid_v3",
            ),
            CareerEntry(
                institution="IRCBC / SIOC",
                ror="https://ror.org/0587ef340",
                openalex_lineage_ids=("I4210112946", "I4210162780"),
                raw_affiliation_keywords=(
                    "ircbc",
                    "interdisciplinary research center on biology and chemistry",
                    "shanghai institute of organic chemistry",
                ),
                start_year=2012,
                end_year=None,
                role="Director",
                source="orcid_v3_plus_openalex",
            ),
        ),
        included_openalex_ids=("A5067890001",),
        excluded_openalex_ids=("A5099999999",),
        included_papers=("W7777777",),
        excluded_papers=("W8888888",),
        active=True,
        since_year=2020,
        position_filter="any",
        include_types=("article", "review", "preprint"),
        curation_status="approved",
        reviewed_at="2026-06-01",
        notes="Do not use root CAS lineage alone.",
    )


def test_raw_orcid_homonym_guard_rejects_merged_author_orcid_without_raw_orcid() -> None:
    from labpaper.authors import evaluate_work_for_author

    dossier = _yuan_dossier()

    # Homonym paper merged onto Yuan's OpenAlex ID: OpenAlex stamps author.orcid with Yuan's
    # ORCID, while raw_orcid is None and institution is an unrelated CAS institute.
    homonym_work = OpenAlexWork(
        id="W7164642826",
        doi="10.21203/rs.3.rs-12345/v1",
        pmid=None,
        pmcid=None,
        work_type="preprint",
        title="Unrelated polymer chemistry paper",
        published=dt.date(2025, 4, 10),
        is_retracted=False,
        has_pdf=False,
        host_pdf_urls=(),
        abstract=None,
        is_authors_truncated=False,
        authorships=(
            OpenAlexAuthorship(
                author_id="A5067890001",
                display_name="Junying Yuan",
                orcid="0000-0001-8622-6991",  # merged profile ORCID — MUST NOT trust!
                raw_orcid=None,
                author_position="last",
                institutions=(
                    OpenAlexInstitution(
                        id="I9999999999",
                        display_name="Other CAS Institute",
                        ror="https://ror.org/000000000",
                        lineage=("I19820366", "I9999999999"),
                    ),
                ),
                raw_affiliation_strings=("Institute of Polymer Science, Beijing",),
            ),
        ),
    )

    decision_homonym = evaluate_work_for_author(homonym_work, dossier)
    assert decision_homonym.outcome == "needs_review"
    assert decision_homonym.reason == "affil_mismatch"

    # Genuine work carrying matching paper-level raw_orcid passes even at a new/unlisted institute.
    genuine_raw_orcid = OpenAlexWork(
        id="W7164642999",
        doi="10.1016/j.cell.2025.05.001",
        pmid="39500001",
        pmcid=None,
        work_type="article",
        title="RIPK1 signaling in neurodegeneration",
        published=dt.date(2025, 5, 1),
        is_retracted=False,
        has_pdf=False,
        host_pdf_urls=(),
        abstract=None,
        is_authors_truncated=False,
        authorships=(
            OpenAlexAuthorship(
                author_id="A5067890001",
                display_name="Junying Yuan",
                orcid="0000-0001-8622-6991",
                raw_orcid="0000-0001-8622-6991",
                author_position="last",
                institutions=(
                    OpenAlexInstitution(
                        id="I7777777",
                        display_name="Visiting Institute",
                        lineage=("I7777777",),
                    ),
                ),
                raw_affiliation_strings=("Visiting Institute",),
            ),
        ),
    )

    decision_raw = evaluate_work_for_author(genuine_raw_orcid, dossier)
    assert decision_raw.outcome == "pass"
    assert decision_raw.reason == "raw_orcid_match"


def test_affil_empty_corroboration_via_pubmed_efetch_and_crossref() -> None:
    from labpaper.authors import evaluate_work_for_author
    from labpaper.pubmed import PubMed

    dossier = _yuan_dossier()

    def pm_handler(_method: str, _url: str, body: bytes | None, _headers: dict[str, str]) -> Any:
        text = (body or b"").decode()
        if "id=39600001" in text:
            xml = """<?xml version="1.0"?>
            <PubmedArticleSet>
              <PubmedArticle>
                <MedlineCitation>
                  <PMID>39600001</PMID>
                  <Article>
                    <ArticleTitle>Necroptosis paper</ArticleTitle>
                    <AuthorList>
                      <Author>
                        <LastName>Yuan</LastName>
                        <ForeName>Junying</ForeName>
                        <AffiliationInfo>
                          <Affiliation>Interdisciplinary Research Center on Biology and Chemistry, SIOC, Shanghai</Affiliation>
                        </AffiliationInfo>
                      </Author>
                    </AuthorList>
                  </Article>
                </MedlineCitation>
              </PubmedArticle>
            </PubmedArticleSet>"""
            return _FakeResponse(xml)
        xml_empty = """<?xml version="1.0"?>
        <PubmedArticleSet>
          <PubmedArticle>
            <MedlineCitation>
              <PMID>39600002</PMID>
              <Article>
                <ArticleTitle>Empty affil paper</ArticleTitle>
                <AuthorList>
                  <Author><LastName>Yuan</LastName><ForeName>Junying</ForeName></Author>
                </AuthorList>
              </Article>
            </MedlineCitation>
          </PubmedArticle>
        </PubmedArticleSet>"""
        return _FakeResponse(xml_empty)

    pm = PubMed(_FakeTransport(pm_handler), _fast_limiter(), sleep=lambda _: None)

    def _empty_work(wid: str, pmid: str | None, doi: str) -> OpenAlexWork:
        return OpenAlexWork(
            id=wid,
            doi=doi,
            pmid=pmid,
            pmcid=None,
            work_type="article",
            title="Test",
            published=dt.date(2025, 6, 1),
            is_retracted=False,
            has_pdf=False,
            host_pdf_urls=(),
            abstract=None,
            is_authors_truncated=False,
            authorships=(
                OpenAlexAuthorship(
                    author_id="A5067890001",
                    display_name="Junying Yuan",
                    orcid="0000-0001-8622-6991",
                    raw_orcid=None,
                    author_position="last",
                    institutions=(),
                    raw_affiliation_strings=(),
                ),
            ),
        )

    # Corroborated via PubMed efetch XML -> pass
    d_pm_ok = evaluate_work_for_author(
        _empty_work("W301", "39600001", "10.1038/x1"), dossier, pubmed=pm
    )
    assert d_pm_ok.outcome == "pass"
    assert d_pm_ok.reason.startswith("pubmed_corroborated:")

    # Still empty after PubMed efetch -> needs_review(reason="affil_empty")
    d_pm_empty = evaluate_work_for_author(
        _empty_work("W302", "39600002", "10.1038/x2"), dossier, pubmed=pm
    )
    assert d_pm_empty.outcome == "needs_review"
    assert d_pm_empty.reason == "affil_empty"

    # Crossref corroborator fallback when no PMID -> pass
    d_cr_ok = evaluate_work_for_author(
        _empty_work("W303", None, "10.1101/2025.06.01.123456"),
        dossier,
        crossref_corroborator=lambda doi: ("IRCBC, Shanghai",) if "123456" in doi else (),
    )
    assert d_cr_ok.outcome == "pass"
    assert d_cr_ok.reason.startswith("crossref_corroborated:")


def test_overrides_type_filter_since_year_position_filter_and_grace_window() -> None:
    from dataclasses import replace

    from labpaper.authors import evaluate_work_for_author

    dossier = _yuan_dossier()
    base_au = OpenAlexAuthorship(
        author_id="A5067890001",
        display_name="Junying Yuan",
        author_position="middle",
        institutions=(
            OpenAlexInstitution(
                id="I136199984",
                display_name="Harvard Medical School",
                ror="https://ror.org/03vek6s52",
                lineage=("I136199984",),
            ),
        ),
        raw_affiliation_strings=("Harvard Medical School",),
    )

    def _work(
        wid: str,
        *,
        wtype: str = "article",
        pub: dt.date = dt.date(2024, 6, 1),
        au: OpenAlexAuthorship = base_au,
    ) -> OpenAlexWork:
        return OpenAlexWork(
            id=wid,
            doi=f"10.1000/{wid.lower()}",
            pmid=None,
            pmcid=None,
            work_type=wtype,
            title="Work",
            published=pub,
            is_retracted=False,
            has_pdf=False,
            host_pdf_urls=(),
            abstract=None,
            is_authors_truncated=False,
            authorships=(au,),
        )

    # Paper-level overrides win
    assert evaluate_work_for_author(_work("W8888888"), dossier).outcome == "exclude"
    assert evaluate_work_for_author(_work("W7777777", wtype="preprint"), dossier).outcome == "pass"

    # Work-type filtering drops errata, datasets, peer-reviews
    for dropped_type in ("erratum", "dataset", "peer-review", "conference-abstract"):
        res = evaluate_work_for_author(_work(f"W_{dropped_type}", wtype=dropped_type), dossier)
        assert res.outcome == "exclude"

    # 5-year post-end_year grace window: HMS ended 2020 -> 2025 passes, 2026 fails
    assert (
        evaluate_work_for_author(_work("W_GRACE_OK", pub=dt.date(2025, 1, 1)), dossier).outcome
        == "pass"
    )
    res_past_grace = evaluate_work_for_author(
        _work("W_GRACE_PAST", pub=dt.date(2026, 1, 1)), dossier
    )
    assert res_past_grace.outcome == "needs_review"
    assert res_past_grace.reason == "affil_mismatch"

    # since_year and position_filter
    assert (
        evaluate_work_for_author(_work("W_OLD", pub=dt.date(2019, 12, 31)), dossier).outcome
        == "exclude"
    )
    strict_pos = replace(dossier, position_filter="first_or_last")
    assert evaluate_work_for_author(_work("W_MID"), strict_pos).outcome == "exclude"
    last_au = replace(base_au, author_position="last")
    assert evaluate_work_for_author(_work("W_LAST", au=last_au), strict_pos).outcome == "pass"


def test_daily_batched_polling_adds_priority_works_records_reviews_without_clobbering(
    tmp_path: Path,
) -> None:
    from labpaper.authors import AuthorDossier, CareerEntry, poll_tier2_daily

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)

    # Pre-seed Tier-2 curated tables to prove daily polling NEVER clobbers them.
    tables.put_curated_author(
        {
            "author_id": "t2:junying-yuan",
            "canonical_name": "Junying Yuan",
            "notes": "curator-note-keep",
            "active": True,
        }
    )
    tables.put_curated_author_link(
        {
            "author_id": "t2:junying-yuan",
            "link_kind": "included_openalex_id",
            "target_id": "A5067890001",
            "reason": "primary",
        }
    )

    yuan = _yuan_dossier()
    ecker = AuthorDossier(
        author_id="t2:joseph-r-ecker",
        canonical_name="Joseph R. Ecker",
        orcids=("0000-0001-5799-5895",),
        career_timeline=(
            CareerEntry(
                institution="Salk Institute",
                ror="https://ror.org/03xez1567",
                openalex_lineage_ids=("I1307098950",),
            ),
        ),
        included_openalex_ids=("A5035293995",),
        active=True,
    )

    def handler(_method: str, url: str, _body: bytes | None, _headers: dict[str, str]) -> Any:
        if "/works/W9000002" in url and "select=authorships" in url:
            return _json_resp(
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
                            "raw_affiliation_strings": ["Salk Institute"],
                        }
                    ]
                }
            )
        assert "/works" in url
        assert (
            "from_publication_date%3A2026-04-01" in url or "from_publication_date:2026-04-01" in url
        )
        assert "A5035293995" in url
        assert "A5067890001" in url
        return _json_resp(
            {
                "meta": {"count": 3},
                "results": [
                    # 1. Passing work for Yuan (IRCBC raw keyword match)
                    {
                        "id": "https://openalex.org/W9000001",
                        "doi": "https://doi.org/10.1038/yuan.2026.1",
                        "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39900001"},
                        "type": "article",
                        "title": "RIPK1 kinase regulation",
                        "publication_date": "2026-05-10",
                        "is_retracted": False,
                        "has_content": {"pdf": True},
                        "locations": [],
                        "is_authors_truncated": False,
                        "authorships": [
                            {
                                "author": {
                                    "id": "https://openalex.org/A5067890001",
                                    "display_name": "Junying Yuan",
                                    "orcid": "https://orcid.org/0000-0001-8622-6991",
                                },
                                "raw_orcid": None,
                                "author_position": "last",
                                "is_corresponding": True,
                                "institutions": [],
                                "raw_affiliation_strings": ["IRCBC, SIOC, Shanghai"],
                            }
                        ],
                    },
                    # 2. Truncated consortium work for Ecker -> triggers singleton fetch
                    {
                        "id": "https://openalex.org/W9000002",
                        "doi": "https://doi.org/10.1016/j.cell.2026.05.002",
                        "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39900002"},
                        "type": "article",
                        "title": "Brain cell epigenome",
                        "publication_date": "2026-05-12",
                        "is_retracted": False,
                        "has_content": {"pdf": False},
                        "locations": [],
                        "is_authors_truncated": True,
                        "authorships": [],
                    },
                    # 3. Homonym work on Yuan's ID -> needs_review(affil_mismatch)
                    {
                        "id": "https://openalex.org/W9000003",
                        "doi": "https://doi.org/10.1000/homonym.3",
                        "ids": {},
                        "type": "article",
                        "title": "Polymer synthesis",
                        "publication_date": "2026-05-15",
                        "is_retracted": False,
                        "has_content": {"pdf": False},
                        "locations": [],
                        "is_authors_truncated": False,
                        "authorships": [
                            {
                                "author": {
                                    "id": "https://openalex.org/A5067890001",
                                    "display_name": "Junying Yuan",
                                    "orcid": "https://orcid.org/0000-0001-8622-6991",
                                },
                                "raw_orcid": None,
                                "author_position": "first",
                                "institutions": [
                                    {
                                        "id": "https://openalex.org/I9999",
                                        "display_name": "Unrelated Institute",
                                        "lineage": ["https://openalex.org/I9999"],
                                    }
                                ],
                                "raw_affiliation_strings": ["Unrelated Institute"],
                            }
                        ],
                    },
                ],
            }
        )

    transport = _FakeTransport(handler)
    res = poll_tier2_daily(
        tables,
        [yuan, ecker],
        transport,
        _fast_limiter(),
        from_publication_date=dt.date(2026, 4, 1),
        today=today,
    )

    assert res.works_fetched == 3
    assert res.truncated_recovered == 1
    assert res.passed == 2
    assert res.needs_review == 1
    assert set(res.added_papers) == {"39900001", "39900002"}

    # Passing papers are priority with tier2_author source and Tier-1 authors
    assert tables.papers["39900001"]["priority"] is True
    assert tables.papers["39900002"]["priority"] is True
    assert "10.1000/homonym.3" not in tables.papers
    t2_sources = {
        (s["paper"], s["source_type"], s["source_id"])
        for s in tables.sources
        if s["source_type"] == "tier2_author"
    }
    assert ("39900001", "tier2_author", "t2:junying-yuan") in t2_sources
    assert ("39900002", "tier2_author", "t2:joseph-r-ecker") in t2_sources
    assert "A5067890001" in tables.authors_t1
    assert "A5035293995" in tables.authors_t1

    # Needs-review item stored in curation_notes with kind="needs_review"
    review_notes = [n for n in tables.curation_notes if n["kind"] == "needs_review"]
    assert len(review_notes) == 1
    detail = json.loads(review_notes[0]["value"])
    assert detail["reason"] == "affil_mismatch"
    assert detail["work_id"] == "W9000003"

    # Curated Tier-2 tables untouched
    assert tables.curated_authors["t2:junying-yuan"]["notes"] == "curator-note-keep"
    assert len(tables.curated_author_links) == 1

    tables.save(today, release_id="rel-poll")


def test_weekly_sweep_detects_merges_404s_splinters_and_reclamation() -> None:
    from labpaper.authors import AuthorDossier, CareerEntry, weekly_author_sweep

    greenberg = AuthorDossier(
        author_id="t2:michael-e-greenberg",
        canonical_name="Michael E. Greenberg",
        orcids=("0000-0003-1380-2160",),
        career_timeline=(
            CareerEntry(
                institution="Harvard Medical School",
                ror="https://ror.org/03vek6s52",
                openalex_lineage_ids=("I136199984",),
                raw_affiliation_keywords=("harvard medical school",),
                start_year=1986,
                end_year=None,
            ),
        ),
        included_openalex_ids=("A5000000001", "A5000000002", "A5000000003"),
        excluded_openalex_ids=("A5051311780",),
        active=True,
    )

    def handler(_method: str, url: str, _body: bytes | None, _headers: dict[str, str]) -> Any:
        # Author merge/404 checks
        if "/authors/A5000000001" in url:
            return _json_resp({"id": "https://openalex.org/A5000000001"})
        if "/authors/A5000000002" in url:
            return _json_resp({"id": "https://openalex.org/A5000000001"})
        if "/authors/A5000000003" in url:
            return _json_resp({"error": "not found"}, status=404)
        # ORCID splinter check
        if "/authors" in url and "orcid" in url:
            return _json_resp(
                {
                    "results": [
                        {"id": "https://openalex.org/A5000000001", "display_name": "M. Greenberg"},
                        {
                            "id": "https://openalex.org/A5199999999",
                            "display_name": "Michael E. Greenberg",
                            "works_count": 3,
                        },
                    ]
                }
            )
        # Reverse homonym reclamation on excluded ID A5051311780
        if "/works" in url and "A5051311780" in url:
            return _json_resp(
                {
                    "results": [
                        # Stolen genuine Greenberg bioRxiv preprint on Sanofi homonym ID
                        {
                            "id": "https://openalex.org/W7255219833",
                            "doi": "https://doi.org/10.64898/2026.01.10.999999",
                            "ids": {},
                            "type": "preprint",
                            "title": "Activity-dependent enhancers in neurons",
                            "publication_date": "2026-01-10",
                            "is_retracted": False,
                            "has_content": {"pdf": False},
                            "locations": [],
                            "is_authors_truncated": False,
                            "authorships": [
                                {
                                    "author": {
                                        "id": "https://openalex.org/A5051311780",
                                        "display_name": "Michael E. Greenberg",
                                    },
                                    "raw_orcid": None,
                                    "author_position": "last",
                                    "institutions": [
                                        {
                                            "id": "https://openalex.org/I136199984",
                                            "display_name": "Harvard Medical School",
                                            "ror": "https://ror.org/03vek6s52",
                                            "lineage": ["https://openalex.org/I136199984"],
                                        }
                                    ],
                                    "raw_affiliation_strings": ["Harvard Medical School"],
                                }
                            ],
                        },
                        # Genuine Sanofi homonym paper (wrong institution -> NOT reclaimed)
                        {
                            "id": "https://openalex.org/W7255210000",
                            "doi": "https://doi.org/10.1000/sanofi.1",
                            "ids": {},
                            "type": "article",
                            "title": "Sanofi vaccine trial",
                            "publication_date": "2026-01-12",
                            "is_retracted": False,
                            "has_content": {"pdf": False},
                            "locations": [],
                            "is_authors_truncated": False,
                            "authorships": [
                                {
                                    "author": {
                                        "id": "https://openalex.org/A5051311780",
                                        "display_name": "Michael E. Greenberg",
                                    },
                                    "raw_orcid": None,
                                    "author_position": "first",
                                    "institutions": [
                                        {
                                            "id": "https://openalex.org/I8888",
                                            "display_name": "Sanofi Pasteur",
                                            "lineage": ["https://openalex.org/I8888"],
                                        }
                                    ],
                                    "raw_affiliation_strings": ["Sanofi Pasteur"],
                                }
                            ],
                        },
                        # Different researcher's raw_orcid at Harvard -> NOT reclaimed
                        {
                            "id": "https://openalex.org/W7255210001",
                            "doi": "https://doi.org/10.1000/other.orcid",
                            "ids": {},
                            "type": "article",
                            "title": "Different ORCID at HMS",
                            "publication_date": "2026-01-15",
                            "is_retracted": False,
                            "has_content": {"pdf": False},
                            "locations": [],
                            "is_authors_truncated": False,
                            "authorships": [
                                {
                                    "author": {
                                        "id": "https://openalex.org/A5051311780",
                                        "display_name": "Michael E. Greenberg",
                                    },
                                    "raw_orcid": "https://orcid.org/0000-0009-9999-9999",
                                    "author_position": "first",
                                    "institutions": [
                                        {
                                            "id": "https://openalex.org/I136199984",
                                            "display_name": "Harvard Medical School",
                                            "lineage": ["https://openalex.org/I136199984"],
                                        }
                                    ],
                                    "raw_affiliation_strings": ["Harvard Medical School"],
                                }
                            ],
                        },
                    ]
                }
            )
        raise AssertionError(f"unexpected URL: {url}")

    report = weekly_author_sweep(
        [greenberg],
        _FakeTransport(handler),
        _fast_limiter(),
        from_publication_date=dt.date(2026, 1, 1),
    )

    assert len(report.merged_ids) == 1
    assert report.merged_ids[0].old_openalex_id == "A5000000002"
    assert report.merged_ids[0].new_openalex_id == "A5000000001"

    assert len(report.deleted_ids) == 1
    assert report.deleted_ids[0].openalex_id == "A5000000003"

    assert len(report.untracked_splinters) == 1
    assert report.untracked_splinters[0].openalex_id == "A5199999999"

    assert len(report.reclamation_candidates) == 1
    assert report.reclamation_candidates[0].work_id == "W7255219833"
    assert report.reclamation_candidates[0].stolen_by == "A5051311780"


def test_propose_author_queries_orcid_v3_and_openalex_and_roundtrips_yaml(tmp_path: Path) -> None:
    from labpaper.authors import dump_dossier, load_dossier, propose_author

    def handler(_method: str, url: str, _body: bytes | None, headers: dict[str, str]) -> Any:
        if "pub.orcid.org/v3.0/0000-0001-5799-5895/employments" in url:
            assert headers.get("Accept") == "application/json"
            return _json_resp(
                {
                    "affiliation-group": [
                        {
                            "summaries": [
                                {
                                    "employment-summary": {
                                        "organization": {
                                            "name": "Salk Institute for Biological Studies",
                                            "disambiguated-organization": {
                                                "disambiguation-source": "ROR",
                                                "disambiguated-organization-identifier": (
                                                    "https://ror.org/03xez1567"
                                                ),
                                            },
                                        },
                                        "role-title": "Professor",
                                        "start-date": {"year": {"value": "2000"}},
                                        "end-date": None,
                                    }
                                }
                            ]
                        }
                    ]
                }
            )
        if "/authors" in url and "orcid" in url:
            return _json_resp(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5035293995",
                            "display_name": "Joseph R. Ecker",
                            "display_name_alternatives": ["J. R. Ecker", "Joseph Ecker"],
                            "orcid": "https://orcid.org/0000-0001-5799-5895",
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I1307098950",
                                    "display_name": "Salk Institute for Biological Studies",
                                    "ror": "https://ror.org/03xez1567",
                                    "lineage": ["https://openalex.org/I1307098950"],
                                }
                            ],
                        }
                    ]
                }
            )
        if "/authors" in url and "search=" in url:
            return _json_resp(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5035293995",
                            "display_name": "Joseph R. Ecker",
                            "orcid": "https://orcid.org/0000-0001-5799-5895",
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I1307098950",
                                    "display_name": "Salk Institute for Biological Studies",
                                    "lineage": ["https://openalex.org/I1307098950"],
                                }
                            ],
                        },
                        # Splinter at Salk (matches career lineage -> included)
                        {
                            "id": "https://openalex.org/A5035299999",
                            "display_name": "J. Ecker",
                            "orcid": None,
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I1307098950",
                                    "display_name": "Salk Institute for Biological Studies",
                                    "lineage": ["https://openalex.org/I1307098950"],
                                }
                            ],
                        },
                        # Homonym at unrelated institution -> excluded
                        {
                            "id": "https://openalex.org/A5108743085",
                            "display_name": "Joseph Ecker",
                            "orcid": None,
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I999999",
                                    "display_name": "Unrelated University",
                                    "lineage": ["https://openalex.org/I999999"],
                                }
                            ],
                        },
                    ]
                }
            )
        raise AssertionError(f"unexpected URL: {url}")

    dossier = propose_author(
        "Joseph R. Ecker",
        orcid="https://orcid.org/0000-0001-5799-5895",
        transport=_FakeTransport(handler),
        limiter=_fast_limiter(),
        research_focus="Epigenomics, plant & brain biology",
        since_year=2024,
    )

    assert dossier.author_id == "t2:joseph-r-ecker"
    assert dossier.curation_status == "draft"
    assert dossier.orcids == ("0000-0001-5799-5895",)
    assert set(dossier.included_openalex_ids) == {"A5035293995", "A5035299999"}
    assert dossier.excluded_openalex_ids == ("A5108743085",)
    assert any(
        "Salk Institute" in e.institution and "I1307098950" in e.openalex_lineage_ids
        for e in dossier.career_timeline
    )

    yaml_path = tmp_path / "ecker.yaml"
    dump_dossier(dossier, yaml_path)
    loaded_yaml = load_dossier(yaml_path)
    assert loaded_yaml == dossier

    json_path = tmp_path / "ecker.json"
    dump_dossier(dossier, json_path)
    assert load_dossier(json_path) == dossier


def test_approve_author_validates_updates_tables_and_writes_inbox_batch(tmp_path: Path) -> None:
    import hashlib
    from dataclasses import replace

    import pytest

    from labpaper.authors import approve_author, load_curated_dossiers

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    dossier = _yuan_dossier()

    # Invalid dossiers rejected
    with pytest.raises(ValueError, match="ORCID or included OpenAlex"):
        approve_author(replace(dossier, orcids=(), included_openalex_ids=()))
    with pytest.raises(ValueError, match="position_filter"):
        approve_author(replace(dossier, position_filter="middle_only"))

    batch_dir = approve_author(
        dossier,
        tables=tables,
        inbox_root=tmp_path / "gcs",
        site="lims",
        batch_id="batch-20260601-01",
        actor="pi-hanqing",
        now="2026-06-01T12:00:00Z",
    )

    assert batch_dir is not None
    assert batch_dir == tmp_path / "gcs" / "inbox" / "lims" / "batch-20260601-01"
    delta_path = batch_dir / "delta.jsonl"
    ready_path = batch_dir / "_READY.json"
    assert delta_path.is_file()
    assert ready_path.is_file()

    delta_bytes = delta_path.read_bytes()
    lines = [json.loads(line) for line in delta_bytes.decode("utf-8").splitlines() if line.strip()]
    assert any(op["table"] == "curated_authors" and op["op"] == "upsert" for op in lines)
    assert any(op["table"] == "curated_author_links" and op["op"] == "upsert" for op in lines)
    assert any(op["table"] == "curation_audit" and op["op"] == "append" for op in lines)
    assert all(op["role"] == "human" and op["actor"] == "pi-hanqing" for op in lines)

    ready = json.loads(ready_path.read_text(encoding="utf-8"))
    assert ready["batch_id"] == "batch-20260601-01"
    assert ready["site"] == "lims"
    assert ready["role"] == "human"
    assert ready["op_count"] == len(lines)
    assert ready["delta_sha256"] == hashlib.sha256(delta_bytes).hexdigest()
    assert ready["payloads"] == []

    # Tables updated cleanly and round-trip via Parquet + load_curated_dossiers
    assert "t2:junying-yuan" in tables.curated_authors
    assert tables.curated_authors["t2:junying-yuan"]["status"] == "approved"
    tables.save(today, release_id="rel-approve")

    reloaded = PaperTables.load(root, today)
    dossiers = load_curated_dossiers(reloaded)
    assert len(dossiers) == 1
    assert dossiers[0].author_id == "t2:junying-yuan"
    assert dossiers[0].included_openalex_ids == ("A5067890001",)
    assert dossiers[0].excluded_papers == ("W8888888",)


def test_retire_curated_author_is_non_destructive_and_preserves_downloaded_files(
    tmp_path: Path,
) -> None:
    from labpaper.authors import approve_author, retire_curated_author
    from labpaper.curation import add_source

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    dossier = _yuan_dossier()
    approve_author(dossier, tables=tables, actor="curator", now="2026-06-01T10:00:00Z")

    # Paper 1: only non-GEO source is Yuan + a geo_link + downloaded PDF + open lost item
    tables.add_paper({"paper": "39111111", "pmid": 39111111, "added": today, "priority": True})
    add_source(tables, "39111111", "geo_link", source_ref="GSE1", today=today)
    add_source(tables, "39111111", "tier2_author", source_ref="t2:junying-yuan", today=today)
    pdf_row = tables.write_file(
        "39111111", "pdf", "39111111.pdf", b"%PDF-1.4 sample", tier="pmc", fetched=today
    )
    tables.put_item(
        {
            "paper": "39111111",
            "item_id": "supp_table_1",
            "item_type": "supp_table",
            "state": "lost",
        }
    )

    # Paper 2: tracked by BOTH Yuan and another active Tier-2 author -> stays priority
    tables.add_paper({"paper": "39222222", "pmid": 39222222, "added": today, "priority": True})
    add_source(tables, "39222222", "tier2_author", source_ref="t2:junying-yuan", today=today)
    add_source(tables, "39222222", "tier2_author", source_ref="t2:joseph-r-ecker", today=today)
    tables.put_item(
        {
            "paper": "39222222",
            "item_id": "supp_table_2",
            "item_type": "supp_table",
            "state": "lost",
        }
    )

    tables.save(today, release_id="rel-before-retire")
    pdf_disk = root / str(pdf_row["path"])
    assert pdf_disk.is_file()

    closed_lost = retire_curated_author(
        tables,
        "t2:junying-yuan",
        actor="pi-hanqing",
        note="Finished review",
        now="2026-06-02T09:00:00Z",
    )

    assert closed_lost == 1
    assert tables.curated_authors["t2:junying-yuan"]["active"] is False
    assert tables.papers["39111111"]["priority"] is False
    assert tables.papers["39222222"]["priority"] is True

    items_by_id = {(i["paper"], i["item_id"]): i for i in tables.items}
    assert items_by_id[("39111111", "supp_table_1")]["state"] == "superseded"
    assert items_by_id[("39222222", "supp_table_2")]["state"] == "lost"

    # Already-downloaded file MUST remain in files table AND on disk after save!
    tables.save(today, release_id="rel-after-retire")
    assert pdf_disk.is_file()
    assert any(f["paper"] == "39111111" and f["kind"] == "pdf" for f in tables.files)


def test_authors_cli_approve_author_roundtrip(tmp_path: Path) -> None:
    from typer.testing import CliRunner

    from labpaper.authors import authors_app, dump_dossier

    root = init_store(tmp_path / "store")
    dossier_file = tmp_path / "yuan.yaml"
    dump_dossier(_yuan_dossier(), dossier_file)

    runner = CliRunner()
    result = runner.invoke(
        authors_app,
        [
            "approve-author",
            str(dossier_file),
            "--root",
            str(root),
            "--inbox-root",
            str(tmp_path / "inbox"),
            "--site",
            "lims",
            "--batch-id",
            "cli-batch-1",
            "--actor",
            "curator-cli",
        ],
    )
    assert result.exit_code == 0, result.output
    assert (tmp_path / "inbox" / "lims" / "cli-batch-1" / "_READY.json").is_file()

    tables = PaperTables.load(root, dt.date(2026, 6, 1))
    assert "t2:junying-yuan" in tables.curated_authors


def test_prototype_nested_yaml_loading_and_meta_merged_ids_sweep(tmp_path: Path) -> None:
    from labpaper.authors import load_dossier, weekly_author_sweep

    proto_yaml = tmp_path / "prototype_ecker.yaml"
    proto_yaml.write_text(
        """schema_version: 0.1-prototype
author_id: t2:joseph-r-ecker
canonical_name: Joseph R. Ecker
name_variants:
  - J. R. Ecker
orcids:
  - "0000-0001-5799-5895"
research_focus: Epigenomics
career_timeline:
  - institution: Salk Institute
    ror: https://ror.org/03xez1567
    openalex_lineage_ids: [I1307098950]
    start_year: 2000
    end_year: null
    role: Professor
    source: orcid_v3
included_openalex_ids:
  - { id: A5035293995, note: primary }
excluded_openalex_ids:
  - { id: A5108743085, reason: homonym }
included_papers:
  - { id: W7255219833, doi: "10.64898/example", reason: reclaimed }
excluded_papers:
  - { id: W7164642826, doi: "10.21203/example", reason: homonym }
tracking:
  active: true
  since_year: 2024
  position_filter: any
  include_types: [article, review, preprint]
curation:
  status: approved_prototype
  reviewed_at: "2026-04-14"
  notes: Prototype dossier
""",
        encoding="utf-8",
    )

    dossier = load_dossier(proto_yaml)
    assert dossier.author_id == "t2:joseph-r-ecker"
    assert dossier.included_openalex_ids == ("A5035293995",)
    assert dossier.excluded_openalex_ids == ("A5108743085",)
    assert dossier.included_papers == ("W7255219833",)
    assert dossier.excluded_papers == ("W7164642826",)
    assert dossier.since_year == 2024
    assert dossier.curation_status == "approved_prototype"

    def handler(_method: str, url: str, _body: bytes | None, _headers: dict[str, str]) -> Any:
        if "/authors/A5035293995" in url:
            return _json_resp(
                {
                    "id": "https://openalex.org/A5035293995",
                    "meta": {"merged_ids": {"A5035293995": "A5099990001"}},
                }
            )
        return _json_resp({"results": []})

    report = weekly_author_sweep([dossier], _FakeTransport(handler), _fast_limiter())
    assert len(report.merged_ids) == 1
    assert report.merged_ids[0].old_openalex_id == "A5035293995"
    assert report.merged_ids[0].new_openalex_id == "A5099990001"


def test_approve_author_reapproval_clears_stale_links_gcs_upload_and_merged_id_rewrites(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    from _fake_gcs import FakeGcsBackend
    from labpaper.authors import (
        MergedAuthorAlert,
        SweepReport,
        apply_merged_id_rewrites,
        approve_author,
        load_curated_dossiers,
    )

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    dossier_v1 = _yuan_dossier()
    backend = FakeGcsBackend()

    # Initial approval against local tables + direct GCS inbox upload.
    approve_author(
        dossier_v1,
        tables=tables,
        gcs_backend=backend,
        site="lims",
        batch_id="auth-v1",
        actor="curator",
        now="2026-06-01T10:00:00Z",
    )
    assert backend.head("inbox/lims/auth-v1/_READY.json") is not None

    # Re-approval removes W8888888 from excluded_papers and A5099999999 from excluded_openalex_ids.
    dossier_v2 = replace(
        dossier_v1,
        excluded_openalex_ids=(),
        excluded_papers=(),
        included_openalex_ids=("A5067890001", "A5067890002"),
    )
    approve_author(
        dossier_v2,
        tables=tables,
        gcs_backend=backend,
        site="lims",
        batch_id="auth-v2",
        actor="curator",
        now="2026-06-02T10:00:00Z",
    )
    loaded = load_curated_dossiers(tables)
    assert len(loaded) == 1
    assert loaded[0].excluded_openalex_ids == ()
    assert loaded[0].excluded_papers == ()
    assert loaded[0].included_openalex_ids == ("A5067890001", "A5067890002")

    # apply_merged_id_rewrites updates curated_author_links and logs curation_audit.
    sweep = SweepReport(
        merged_ids=(
            MergedAuthorAlert(
                author_id="t2:junying-yuan",
                old_openalex_id="A5067890002",
                new_openalex_id="A5067899999",
            ),
        )
    )
    rewritten = apply_merged_id_rewrites(tables, sweep, actor="bot", now="2026-06-03T08:00:00Z")
    assert rewritten == 1
    loaded_after = load_curated_dossiers(tables)
    assert loaded_after[0].included_openalex_ids == ("A5067890001", "A5067899999")
    assert any(
        a["target_table"] == "curated_author_links" and "A5067899999" in str(a["detail_json"])
        for a in tables.curation_audit
    )
