"""Tests for the ``labpaper.authors`` subpackage (tier1, guard, monitor, onboard)."""

from __future__ import annotations

import ast
import datetime as dt
from dataclasses import replace
from pathlib import Path

import pytest

from labpaper.acquire.openalex import (
    OpenAlexAuthorship,
    OpenAlexInstitution,
    OpenAlexWork,
)


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def test_authors_subpackage_has_zero_typer_imports_and_pure_guard_homonym_evaluation() -> None:
    from labpaper.authors import guard

    pkg_dir = Path(guard.__file__).parent
    expected_modules = {"__init__.py", "tier1.py", "guard.py", "monitor.py", "onboard.py"}
    assert expected_modules.issubset({p.name for p in pkg_dir.glob("*.py")})

    # Zero typer imports anywhere in src/labpaper/authors/.
    for py_file in sorted(pkg_dir.glob("*.py")):
        imported = _imported_modules(py_file)
        assert not any(mod == "typer" or mod.startswith("typer.") for mod in imported), (
            f"{py_file.name} unexpectedly imports typer"
        )

    # guard.py must stay free of store tables/lock and HTTP/GCS transport modules.
    guard_imports = _imported_modules(Path(guard.__file__))
    forbidden_guard = (
        "labpaper.store.tables",
        "labpaper.store.lock",
        "labpaper.acquire.http",
        "labpaper.sync",
    )
    for bad in forbidden_guard:
        assert not any(mod == bad or mod.startswith(f"{bad}.") for mod in guard_imports), (
            f"guard.py must not import {bad}"
        )

    # Pure in-memory AuthorDossier round-trip and validation (zero disk or network I/O).
    dossier = guard.AuthorDossier(
        author_id="t2:ada-lovelace",
        canonical_name="Ada Lovelace",
        name_variants=("A. Lovelace",),
        orcids=("https://orcid.org/0000-0001-2345-6789",),
        research_focus="Analytical engines",
        career_timeline=(
            guard.CareerEntry(
                institution="Royal Institution",
                ror="https://ror.org/012345678",
                openalex_lineage_ids=("I10001",),
                raw_affiliation_keywords=("royal institution",),
                start_year=2015,
                end_year=2020,
            ),
        ),
        included_openalex_ids=("A5000001",),
        excluded_openalex_ids=("A5099999",),
        since_year=2015,
    )
    raw_dict = guard.dossier_to_dict(dossier)
    roundtripped = guard.dossier_from_dict(raw_dict)
    assert roundtripped.orcids == ("0000-0001-2345-6789",)
    assert roundtripped.career_timeline == dossier.career_timeline

    orcids, inc_ids, exc_ids, _, _ = guard.validate_dossier(roundtripped)
    assert orcids == ("0000-0001-2345-6789",)
    assert inc_ids == ("A5000001",)
    assert exc_ids == ("A5099999",)

    with pytest.raises(ValueError, match="both included and excluded"):
        guard.validate_dossier(replace(roundtripped, excluded_openalex_ids=("A5000001",)))
    with pytest.raises(ValueError, match="ORCID or included OpenAlex"):
        guard.validate_dossier(replace(roundtripped, orcids=(), included_openalex_ids=()))

    def _make_work(
        wid: str,
        *,
        pub_year: int = 2024,
        raw_orcid: str | None = None,
        profile_orcid: str | None = "0000-0001-2345-6789",
        inst: OpenAlexInstitution | None = None,
        raw_affs: tuple[str, ...] = (),
    ) -> OpenAlexWork:
        return OpenAlexWork(
            id=wid,
            doi=f"10.1000/{wid.lower()}",
            pmid=None,
            pmcid=None,
            work_type="article",
            title=f"Paper {wid}",
            published=dt.date(pub_year, 6, 1),
            is_retracted=False,
            has_pdf=False,
            host_pdf_urls=(),
            abstract=None,
            is_authors_truncated=False,
            authorships=(
                OpenAlexAuthorship(
                    author_id="A5000001",
                    display_name="Ada Lovelace",
                    orcid=profile_orcid,
                    raw_orcid=raw_orcid,
                    author_position="last",
                    institutions=(inst,) if inst is not None else (),
                    raw_affiliation_strings=raw_affs,
                ),
            ),
        )

    # Merged profile author.orcid alone must NEVER pass a mismatched affiliation.
    wrong_inst = OpenAlexInstitution(
        id="I99999", display_name="Other University", lineage=("I99999",)
    )
    homonym = guard.evaluate_work_for_author(
        _make_work("W1", inst=wrong_inst, raw_affs=("Other University",)),
        roundtripped,
    )
    assert homonym.outcome == "needs_review"
    assert homonym.reason == "affil_mismatch"

    # Paper-level raw_orcid passes regardless of affiliation.
    raw_match = guard.evaluate_work_for_author(
        _make_work(
            "W2",
            raw_orcid="https://orcid.org/0000-0001-2345-6789",
            inst=wrong_inst,
            raw_affs=("Visiting Lab",),
        ),
        roundtripped,
    )
    assert raw_match.outcome == "pass"
    assert raw_match.reason == "raw_orcid_match"

    # Career lineage passes within 5-year grace window (2020 + 5 = 2025) and fails in 2026.
    right_inst = OpenAlexInstitution(
        id="I10001", display_name="Royal Institution", lineage=("I10001",)
    )
    in_grace = guard.evaluate_work_for_author(
        _make_work("W3", pub_year=2025, inst=right_inst), roundtripped
    )
    assert in_grace.outcome == "pass"
    past_grace = guard.evaluate_work_for_author(
        _make_work("W4", pub_year=2026, inst=right_inst), roundtripped
    )
    assert past_grace.outcome == "needs_review"
    assert past_grace.reason == "affil_mismatch"

    # Empty affiliations -> needs_review(affil_empty) without corroborator, pass with callback.
    empty_work = _make_work("W5", pub_year=2024)
    assert guard.evaluate_work_for_author(empty_work, roundtripped).reason == "affil_empty"
    corroborated = guard.evaluate_work_for_author(
        empty_work,
        roundtripped,
        crossref_corroborator=lambda _doi: ("Royal Institution, London",),
    )
    assert corroborated.outcome == "pass"
    assert corroborated.reason.startswith("crossref_corroborated:")


def test_tier1_byline_ingestion_via_subpackage_uses_keys_normalize_orcid(tmp_path: Path) -> None:
    from _fake_http import FakeTransport, fast_limiter
    from labpaper.acquire.openalex import OpenAlexClient
    from labpaper.acquire.pubmed import PubMedArticle, PubMedAuthor
    from labpaper.authors import tier1
    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "t1_store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39010001", "pmid": 39010001, "added": today})
    tables.put_curated_author(
        {"author_id": "t2:keep-me", "canonical_name": "Keep Me", "active": True}
    )

    transport = FakeTransport(lambda *_args: (_ for _ in ()).throw(AssertionError("no HTTP")))
    oa = OpenAlexClient(transport, fast_limiter(), sleep=lambda _: None)

    work = OpenAlexWork(
        id="W2000001",
        doi="10.1038/t1.example",
        pmid="39010001",
        pmcid=None,
        work_type="article",
        title="Tier-1 test",
        published=dt.date(2026, 5, 1),
        is_retracted=False,
        has_pdf=False,
        host_pdf_urls=(),
        abstract=None,
        is_authors_truncated=False,
        authorships=(
            OpenAlexAuthorship(
                author_id="https://openalex.org/A5012345",
                display_name="Alice Chen",
                orcid="https://orcid.org/0000-0002-1111-2222",
                raw_orcid="https://orcid.org/0000-0002-1111-2222",
                author_position="first",
                is_corresponding=True,
                institutions=(
                    OpenAlexInstitution(
                        id="https://openalex.org/I100",
                        display_name="Salk Institute",
                        ror="https://ROR.org/03xez1567/",
                        lineage=("https://openalex.org/I100",),
                    ),
                ),
                raw_affiliation_strings=("Salk Institute",),
            ),
            OpenAlexAuthorship(
                author_id=None,
                display_name="Unlinked Name",
                orcid=None,
                raw_orcid=None,
                author_position="last",
            ),
        ),
    )

    assert tier1.ingest_tier1_from_openalex(tables, "39010001", work, openalex=oa) == 2
    assert transport.calls == []
    assert set(tables.authors_t1) == {"A5012345"}
    assert tables.authors_t1["A5012345"]["orcid"] == "0000-0002-1111-2222"

    pm_article = PubMedArticle(
        pmid="39010001",
        pmcid=None,
        doi="10.1038/t1.example",
        title="Tier-1 test",
        journal="Nature",
        published=dt.date(2026, 5, 1),
        authors=(
            PubMedAuthor(
                name="Chen Alice",
                affiliations=("Salk Institute",),
                orcid="https://orcid.org/0000-0002-1111-2222",
                equal_contrib=True,
            ),
            PubMedAuthor(
                name="Name Unlinked",
                affiliations=("Other Lab",),
                orcid="0000-0003-4444-5555",
                equal_contrib=False,
            ),
        ),
        abstract=None,
        publication_types=("Journal Article",),
    )
    assert tier1.ingest_tier1_from_pubmed(tables, "39010001", pm_article) == 2

    by_pos = {int(r["position"]): r for r in tables.paper_authors if r["paper"] == "39010001"}
    assert by_pos[1]["source"] == "openalex+pubmed"
    assert by_pos[1]["equal_contrib"] is True
    assert by_pos[1]["institution_rors"] == ["https://ror.org/03xez1567"]
    assert by_pos[2]["author_key"] == "orcid:0000-0003-4444-5555"
    assert "orcid:0000-0003-4444-5555" in tables.authors_t1
    assert tables.curated_authors["t2:keep-me"]["canonical_name"] == "Keep Me"


def test_poll_tier2_daily_rotates_multiple_accounts_handles_ratelimit_reset_and_tracks_traffic(
    tmp_path: Path,
) -> None:
    import urllib.parse

    from _fake_http import FakeResponse, FakeTransport, json_response
    from labpaper.acquire.http import RateLimiter, Traffic
    from labpaper.acquire.openalex import Account, OpenAlexClient
    from labpaper.authors import guard, monitor
    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "poll_store")
    tables = PaperTables.load(root, today)

    dossier = guard.AuthorDossier(
        author_id="t2:joseph-ecker",
        canonical_name="Joseph R. Ecker",
        orcids=("0000-0001-5799-5895",),
        career_timeline=(
            guard.CareerEntry(
                institution="Salk Institute",
                ror="https://ror.org/03xez1567",
                openalex_lineage_ids=("I1307098950",),
            ),
        ),
        included_openalex_ids=("A5035293995",),
        active=True,
    )

    accounts = (
        Account(key="oa-secret-1", email="acct1@lab.org"),
        Account(key="oa-secret-2", email="acct2@lab.org"),
    )
    sleeps: list[float] = []
    works_attempts = 0

    def handler(
        _method: str,
        url: str,
        _body: bytes | None,
        _headers: dict[str, str],
    ) -> FakeResponse:
        nonlocal works_attempts
        if "/works/W3000002" in url and "select=authorships" in url:
            return json_response(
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
        works_attempts += 1
        if works_attempts == 1:
            return FakeResponse(
                "rate limit",
                status=429,
                headers={"X-RateLimit-Reset": "1700000007"},
            )
        return json_response(
            {
                "meta": {"count": 2},
                "results": [
                    {
                        "id": "https://openalex.org/W3000001",
                        "doi": "https://doi.org/10.1038/poll.1",
                        "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39020001"},
                        "type": "article",
                        "title": "Epigenome atlas",
                        "publication_date": "2026-05-10",
                        "is_retracted": False,
                        "has_content": {"pdf": True},
                        "locations": [],
                        "is_authors_truncated": False,
                        "authorships": [
                            {
                                "author": {
                                    "id": "https://openalex.org/A5035293995",
                                    "display_name": "Joseph R. Ecker",
                                    "orcid": "https://orcid.org/0000-0001-5799-5895",
                                },
                                "raw_orcid": "https://orcid.org/0000-0001-5799-5895",
                                "author_position": "last",
                                "institutions": [],
                                "raw_affiliation_strings": ["Salk Institute"],
                            }
                        ],
                    },
                    {
                        "id": "https://openalex.org/W3000002",
                        "doi": "https://doi.org/10.1016/poll.2",
                        "ids": {"pmid": "https://pubmed.ncbi.nlm.nih.gov/39020002"},
                        "type": "article",
                        "title": "Consortium brain map",
                        "publication_date": "2026-05-15",
                        "is_retracted": False,
                        "has_content": {"pdf": False},
                        "locations": [],
                        "is_authors_truncated": True,
                        "authorships": [],
                    },
                ],
            }
        )

    transport = FakeTransport(handler)
    limiter = RateLimiter(8.0, inflight=2, floor=0.5, sleep=lambda _: None)
    traffic = Traffic()
    client = OpenAlexClient(
        transport,
        limiter,
        accounts=accounts,
        traffic=traffic,
        sleep=sleeps.append,
        clock=lambda: 1700000000.0,
    )

    res = monitor.poll_tier2_daily(
        tables,
        [dossier],
        client,
        from_publication_date=dt.date(2026, 4, 1),
        today=today,
        now="2026-06-01T12:00:00Z",
    )

    assert res.works_fetched == 2
    assert res.truncated_recovered == 1
    assert res.passed == 2
    assert set(res.added_papers) == {"39020001", "39020002"}
    assert tables.papers["39020001"]["priority"] is True
    assert tables.papers["39020002"]["priority"] is True

    # 429 honored X-RateLimit-Reset (1700000007 - 1700000000 = 7s) and halved limiter rate.
    assert sleeps == [7.0]
    assert limiter.rate == 4.0

    # Multi-account rotation across /works and singleton /works/{id}?select=authorships.
    auth_headers = [c["headers"].get("Authorization") for c in transport.calls]
    mailtos = [
        urllib.parse.parse_qs(urllib.parse.urlsplit(c["url"]).query).get("mailto", [None])[0]
        for c in transport.calls
    ]
    assert "Bearer oa-secret-1" in auth_headers
    assert "Bearer oa-secret-2" in auth_headers
    assert "acct1@lab.org" in mailtos
    assert "acct2@lab.org" in mailtos

    # Traffic accounting recorded 429 + two 200 responses and non-zero bytes.
    assert traffic.requests["api.openalex.org 429"] == 1
    assert traffic.requests["api.openalex.org 200"] == 2
    assert traffic.bytes > 0


def test_weekly_author_sweep_rotates_accounts_and_accounts_traffic_across_all_three_phases() -> (
    None
):
    from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
    from labpaper.acquire.http import Traffic
    from labpaper.acquire.openalex import Account, OpenAlexClient
    from labpaper.authors import guard, monitor

    dossier = guard.AuthorDossier(
        author_id="t2:michael-greenberg",
        canonical_name="Michael E. Greenberg",
        orcids=("0000-0003-1380-2160",),
        career_timeline=(
            guard.CareerEntry(
                institution="Harvard Medical School",
                ror="https://ror.org/03vek6s52",
                openalex_lineage_ids=("I136199984",),
                start_year=1986,
            ),
        ),
        included_openalex_ids=("A5000000001", "A5000000002", "A5000000003"),
        excluded_openalex_ids=("A5051311780",),
        active=True,
    )

    def handler(
        _method: str,
        url: str,
        _body: bytes | None,
        _headers: dict[str, str],
    ) -> FakeResponse:
        if "/authors/A5000000001" in url:
            return json_response({"id": "https://openalex.org/A5000000001"})
        if "/authors/A5000000002" in url:
            return json_response(
                {
                    "id": "https://openalex.org/A5000000002",
                    "meta": {"merged_ids": {"A5000000002": "A5000000001"}},
                }
            )
        if "/authors/A5000000003" in url:
            return json_response({"error": "not found"}, status=404)
        if "/authors" in url and "orcid" in url:
            return json_response(
                {
                    "results": [
                        {"id": "https://openalex.org/A5000000001", "display_name": "M. Greenberg"},
                        {
                            "id": "https://openalex.org/A5199999999",
                            "display_name": "Michael E. Greenberg",
                            "works_count": 4,
                        },
                    ]
                }
            )
        if "/works" in url and "A5051311780" in url:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/W4000001",
                            "doi": "https://doi.org/10.1101/stolen.1",
                            "ids": {},
                            "type": "preprint",
                            "title": "Stolen neuronal enhancer paper",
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
                        }
                    ]
                }
            )
        raise AssertionError(f"unexpected URL: {url}")

    accounts = (
        Account(key="sweep-key-1", email="s1@lab.org"),
        Account(key="sweep-key-2", email="s2@lab.org"),
    )
    transport = FakeTransport(handler)
    traffic = Traffic()
    client = OpenAlexClient(
        transport,
        fast_limiter(),
        accounts=accounts,
        traffic=traffic,
        sleep=lambda _: None,
    )

    report = monitor.weekly_author_sweep(
        [dossier],
        client,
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
    assert report.reclamation_candidates[0].work_id == "W4000001"

    # Five OpenAlex requests (3x get_author + 1x search_authors_by_orcid + 1x fetch_author_works)
    # alternate across both configured accounts.
    auth_sequence = [c["headers"].get("Authorization") for c in transport.calls]
    assert auth_sequence == [
        "Bearer sweep-key-1",
        "Bearer sweep-key-2",
        "Bearer sweep-key-1",
        "Bearer sweep-key-2",
        "Bearer sweep-key-1",
    ]
    assert traffic.requests["api.openalex.org 200"] == 4
    assert traffic.requests["api.openalex.org 404"] == 1
    assert traffic.bytes > 0


def test_retire_curated_author_matches_curation_finalize_demotion_parity(tmp_path: Path) -> None:
    from labpaper.authors import guard, onboard
    from labpaper.curation.curation import add_source, demote_paper, is_priority
    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "retire_store")
    tables = PaperTables.load(root, today)

    dossier = guard.AuthorDossier(
        author_id="t2:retiring-pi",
        canonical_name="Retiring PI",
        orcids=("0000-0001-8622-6991",),
        included_openalex_ids=("A5067890001",),
        active=True,
    )
    onboard.approve_author(dossier, tables=tables, actor="curator", now="2026-06-01T09:00:00Z")

    # Paper A: backed only by retiring Tier-2 author (+ geo_link), retired via onboard.
    # Paper B: backed by promoted_geo (+ geo_link), demoted via curation.demote_paper.
    # Paper C: backed by retiring author AND another active Tier-2 author -> stays priority.
    for pkey in ("39030001", "39030002", "39030003"):
        tables.add_paper({"paper": pkey, "pmid": int(pkey), "added": today, "priority": True})
        add_source(tables, pkey, "geo_link", source_ref=f"GSE{pkey}", today=today)
        tables.write_file(pkey, "pdf", f"{pkey}.pdf", b"%PDF-1.4 keep", tier="pmc", fetched=today)
        tables.put_item(
            {"paper": pkey, "item_id": "fig_lost", "item_type": "main_fig", "state": "lost"}
        )
        tables.put_item(
            {"paper": pkey, "item_id": "fig_held", "item_type": "main_fig", "state": "held"}
        )

    add_source(tables, "39030001", "tier2_author", source_ref="t2:retiring-pi", today=today)
    add_source(tables, "39030002", "promoted_geo", source_ref="promoted:alice", today=today)
    add_source(tables, "39030003", "tier2_author", source_ref="t2:retiring-pi", today=today)
    add_source(tables, "39030003", "tier2_author", source_ref="t2:other-active-pi", today=today)

    closed_retire = onboard.retire_curated_author(
        tables,
        "t2:retiring-pi",
        actor="pi-lead",
        note="lab graduated",
        now="2026-06-02T10:00:00Z",
    )
    closed_demote = demote_paper(
        tables,
        "39030002",
        actor="pi-lead",
        note="lab graduated",
        now="2026-06-02T10:00:00Z",
    )

    assert closed_retire == closed_demote == 1
    assert tables.curated_authors["t2:retiring-pi"]["active"] is False

    # Identical demotion parity between retirement and curation.demote_paper:
    for pkey in ("39030001", "39030002"):
        assert is_priority(tables, pkey) is False
        assert tables.papers[pkey]["priority"] is False
        items = {i["item_id"]: i for i in tables.items_for(pkey)}
        assert items["fig_lost"]["state"] == "superseded"
        assert "lab graduated" in str(items["fig_lost"]["note"])
        assert items["fig_held"]["state"] == "held"
        assert any(f["kind"] == "pdf" for f in tables.files_for(pkey))

    # Shared paper stays priority with open lost item preserved.
    assert is_priority(tables, "39030003") is True
    assert tables.papers["39030003"]["priority"] is True
    assert {i["item_id"]: i["state"] for i in tables.items_for("39030003")} == {
        "fig_lost": "lost",
        "fig_held": "held",
    }

    # Priority=False and files survive save + reload cleanly.
    tables.save(today, release_id="rel-retire-parity")
    reloaded = PaperTables.load(root, today)
    assert reloaded.papers["39030001"]["priority"] is False
    assert reloaded.papers["39030002"]["priority"] is False
    assert reloaded.papers["39030003"]["priority"] is True
    assert onboard.load_curated_dossiers(reloaded, active_only=True) == []
    assert len(onboard.load_curated_dossiers(reloaded, active_only=False)) == 1


def test_onboard_propose_via_openalex_client_and_approve_inbox_batch_via_sync_seam(
    tmp_path: Path,
) -> None:
    from _fake_gcs import FakeGcsBackend
    from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
    from labpaper.acquire.http import PacedClient, Traffic
    from labpaper.acquire.openalex import Account, OpenAlexClient
    from labpaper.authors import onboard
    from labpaper.errors import PreconditionFailedError
    from labpaper.sync.inbox import list_ready_batches, verify_local_batch

    def handler(
        _method: str,
        url: str,
        _body: bytes | None,
        headers: dict[str, str],
    ) -> FakeResponse:
        if "pub.orcid.org/v3.0/0000-0001-5799-5895/employments" in url:
            assert headers.get("Accept") == "application/json"
            return json_response(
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
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5035293995",
                            "display_name": "Joseph R. Ecker",
                            "display_name_alternatives": ["J. R. Ecker"],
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
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5035299999",
                            "display_name": "J. Ecker",
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I1307098950",
                                    "display_name": "Salk Institute for Biological Studies",
                                    "lineage": ["https://openalex.org/I1307098950"],
                                }
                            ],
                        },
                        {
                            "id": "https://openalex.org/A5108743085",
                            "display_name": "Joseph Ecker",
                            "last_known_institutions": [
                                {
                                    "id": "https://openalex.org/I999999",
                                    "display_name": "Unrelated College",
                                    "lineage": ["https://openalex.org/I999999"],
                                }
                            ],
                        },
                    ]
                }
            )
        raise AssertionError(f"unexpected URL: {url}")

    transport = FakeTransport(handler)
    limiter = fast_limiter()
    traffic = Traffic()
    oa = OpenAlexClient(
        transport,
        limiter,
        accounts=(
            Account(key="prop-key-1", email="p1@lab.org"),
            Account(key="prop-key-2", email="p2@lab.org"),
        ),
        traffic=traffic,
        sleep=lambda _: None,
    )
    orcid_http = PacedClient(transport, limiter, traffic=traffic, sleep=lambda _: None)

    dossier = onboard.propose_author(
        "Joseph R. Ecker",
        orcid="0000-0001-5799-5895",
        openalex=oa,
        orcid_client=orcid_http,
        research_focus="Epigenomics",
        since_year=2024,
    )

    assert dossier.author_id == "t2:joseph-r-ecker"
    assert set(dossier.included_openalex_ids) == {"A5035293995", "A5035299999"}
    assert dossier.excluded_openalex_ids == ("A5108743085",)

    # Both OpenAlex calls rotated accounts and counted traffic alongside ORCID v3.
    oa_auths = [
        c["headers"].get("Authorization") for c in transport.calls if "api.openalex.org" in c["url"]
    ]
    assert oa_auths == ["Bearer prop-key-1", "Bearer prop-key-2"]
    assert traffic.requests["api.openalex.org 200"] == 2
    assert traffic.requests["pub.orcid.org 200"] == 1

    # approve_author emits verified local and GCS inbox batches via sync.inbox seam.
    backend = FakeGcsBackend(bucket="liulab-test")
    batch_dir = onboard.approve_author(
        dossier,
        inbox_root=tmp_path / "staging",
        gcs_backend=backend,
        site="lims",
        batch_id="author-batch-01",
        actor="curator-a",
        now="2026-06-01T14:00:00Z",
    )
    assert batch_dir is not None

    verified = verify_local_batch(batch_dir, site="lims", batch_id="author-batch-01")
    assert verified.marker.role == "human"
    assert any(op.table == "curated_authors" and op.op == "upsert" for op in verified.ops)
    assert any(op.table == "curated_author_links" and op.op == "upsert" for op in verified.ops)
    assert any(op.table == "curation_audit" and op.op == "append" for op in verified.ops)

    ready = list_ready_batches(backend)
    assert len(ready) == 1
    assert ready[0][:2] == ("lims", "author-batch-01")
    assert ready[0][2].op_count == verified.marker.op_count

    # Duplicate batch_id fails cleanly via ifGenerationMatch=0 CAS.
    with pytest.raises(PreconditionFailedError):
        onboard.approve_author(
            dossier,
            gcs_backend=backend,
            site="lims",
            batch_id="author-batch-01",
            actor="curator-a",
            now="2026-06-01T14:01:00Z",
        )
