"""Tests for metadata enrichment, priority-asset orchestration, FileLinkFeed, and scheduled CLI."""

from __future__ import annotations

import datetime as dt
import io
import json
import sys
import urllib.parse
import zipfile
from pathlib import Path

from typer.testing import CliRunner

from _fake_http import FakeResponse, FakeTransport, fast_limiter, json_response
from labpaper.acquire.openalex import OpenAlexClient
from labpaper.acquire.orchestrate import enrich_metadata, run_priority_assets
from labpaper.acquire.pubmed import PubMed
from labpaper.keys import new_local_key
from labpaper.store.layout import init_store
from labpaper.store.tables import PaperTables


def _pubmed_xml_for(*records: tuple[str, str | None, str | None, str]) -> str:
    """Build a minimal PubMed efetch XML payload for ``(pmid, pmcid, doi, title)`` tuples."""
    articles: list[str] = []
    for pmid, pmcid, doi, title in records:
        id_elems = [f'<ArticleId IdType="pubmed">{pmid}</ArticleId>']
        if pmcid:
            id_elems.append(f'<ArticleId IdType="pmc">{pmcid}</ArticleId>')
        if doi:
            id_elems.append(f'<ArticleId IdType="doi">{doi}</ArticleId>')
        articles.append(
            f"""
            <PubmedArticle>
              <MedlineCitation>
                <PMID>{pmid}</PMID>
                <Article>
                  <Journal>
                    <Title>Nature Methods</Title>
                    <JournalIssue><PubDate><Year>2025</Year><Month>May</Month><Day>10</Day></PubDate></JournalIssue>
                  </Journal>
                  <ArticleTitle>{title}</ArticleTitle>
                  <Abstract><AbstractText>Summary for {pmid}.</AbstractText></Abstract>
                  <AuthorList>
                    <Author EqualContrib="Y">
                      <LastName>Lovelace</LastName>
                      <ForeName>Ada</ForeName>
                      <Identifier Source="ORCID">0000-0002-1825-0097</Identifier>
                      <AffiliationInfo><Affiliation>Analytical Engine Lab</Affiliation></AffiliationInfo>
                    </Author>
                  </AuthorList>
                  <PublicationTypeList><PublicationType>Journal Article</PublicationType></PublicationTypeList>
                </Article>
              </MedlineCitation>
              <PubmedData><ArticleIdList>{"".join(id_elems)}</ArticleIdList></PubmedData>
            </PubmedArticle>
            """
        )
    return f"<PubmedArticleSet>{''.join(articles)}</PubmedArticleSet>"


def _oa_work_dict(
    work_id: str,
    *,
    pmid: str | None,
    doi: str | None,
    pmcid: str | None = None,
    title: str = "OpenAlex Title",
    has_pdf: bool = True,
    host_pdf_url: str | None = None,
) -> dict[str, object]:
    ids: dict[str, str] = {}
    if pmid:
        ids["pmid"] = f"https://pubmed.ncbi.nlm.nih.gov/{pmid}"
    if doi:
        ids["doi"] = f"https://doi.org/{doi}"
    if pmcid:
        ids["pmcid"] = f"https://www.ncbi.nlm.nih.gov/pmc/articles/{pmcid}"
    return {
        "id": f"https://openalex.org/{work_id}",
        "doi": f"https://doi.org/{doi}" if doi else None,
        "ids": ids,
        "type": "article",
        "title": title,
        "publication_date": "2025-05-10",
        "is_retracted": False,
        "has_content": {"pdf": has_pdf},
        "primary_location": {"pdf_url": host_pdf_url} if host_pdf_url else None,
        "locations": [{"pdf_url": host_pdf_url}] if host_pdf_url else [],
        "abstract_inverted_index": {"Single": [0], "cell": [1], "atlas": [2]},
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


def test_enrich_metadata_rekeys_ingests_tier1_and_skips_unlinked_local(tmp_path: Path) -> None:
    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)

    # 1. Plain PMID paper awaiting enrichment.
    tables.add_paper({"paper": "39100001", "pmid": 39100001, "added": today, "priority": False})
    # 2. DOI-keyed paper that resolves to PMID 39100002 via PMC idconv.
    doi_key = "10.1038/s41592-025-00002-x"
    tables.add_paper({"paper": doi_key, "doi": doi_key, "added": today, "priority": True})
    # 3. Linked local: manuscript carrying a DOI that resolves to PMID 39100003 via OpenAlex.
    linked_local = new_local_key()
    linked_doi = "10.1101/2025.05.01.900003"
    tables.add_paper({"paper": linked_local, "doi": linked_doi, "added": today, "priority": True})
    # 4. Unlinked local: manuscript (no DOI, no PMID) must remain completely untouched.
    unlinked_local = new_local_key()
    tables.add_paper({"paper": unlinked_local, "added": today, "priority": True})

    def handler(
        method: str, url: str, body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "idconv" in url:
            return json_response(
                {
                    "records": [
                        {
                            "requested-id": doi_key,
                            "pmid": "39100002",
                            "pmcid": "PMC9100002",
                            "doi": doi_key,
                        },
                        {
                            "requested-id": linked_doi,
                            "errmsg": "not found",
                        },
                    ]
                }
            )
        if "efetch.fcgi" in url and method == "POST":
            params = urllib.parse.parse_qs((body or b"").decode("utf-8"))
            req_ids = set(params.get("id", [""])[0].split(","))
            records = []
            if "39100001" in req_ids:
                records.append(
                    ("39100001", "PMC9100001", "10.1038/s41592-025-00001-x", "Atlas Paper One")
                )
            if "39100002" in req_ids:
                records.append(("39100002", "PMC9100002", doi_key, "Atlas Paper Two"))
            if "39100003" in req_ids:
                records.append(("39100003", None, linked_doi, "Linked Local Paper Three"))
            return FakeResponse(_pubmed_xml_for(*records), status=200)
        if "api.openalex.org/works" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            filt = qs.get("filter", [""])[0]
            results: list[dict[str, object]] = []
            if "39100001" in filt:
                results.append(
                    _oa_work_dict(
                        "W100001",
                        pmid="39100001",
                        pmcid="PMC9100001",
                        doi="10.1038/s41592-025-00001-x",
                        title="Atlas Paper One",
                    )
                )
            if "39100002" in filt:
                results.append(
                    _oa_work_dict(
                        "W100002",
                        pmid="39100002",
                        pmcid="PMC9100002",
                        doi=doi_key,
                        title="Atlas Paper Two",
                    )
                )
            if linked_doi in filt:
                results.append(
                    _oa_work_dict(
                        "W100003",
                        pmid="39100003",
                        doi=linked_doi,
                        title="Linked Local Paper Three",
                    )
                )
            return json_response({"meta": {"count": len(results)}, "results": results})
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    pubmed = PubMed(transport, fast_limiter(), sleep=lambda _: None)
    openalex = OpenAlexClient(transport, fast_limiter(), sleep=lambda _: None)

    result = enrich_metadata(tables, today, pubmed=pubmed, openalex=openalex)

    assert result.processed == 3
    assert result.pubmed_enriched == 3
    assert result.openalex_enriched == 3
    assert result.rekeyed == 2
    assert result.skipped_local == 1
    assert result.rekeyed_map == {doi_key: "39100002", linked_local: "39100003"}

    # Rekeyed papers live at their canonical PMIDs with metadata and Tier-1 authors populated.
    assert doi_key not in tables.papers
    assert linked_local not in tables.papers
    for pmid, expected_oa in (
        ("39100001", "W100001"),
        ("39100002", "W100002"),
        ("39100003", "W100003"),
    ):
        assert pmid in tables.papers
        assert tables.papers[pmid]["openalex"] == expected_oa
        assert tables.papers[pmid]["looked_up"] == today
        assert tables.papers[pmid]["openalex_pdf"] is True
        assert pmid in tables.info
        assert tables.info[pmid]["journal"] == "Nature Methods"
        bylines = [row for row in tables.paper_authors if row["paper"] == pmid]
        assert len(bylines) == 1
        assert bylines[0]["author_key"] == "A5000000001"
        assert bylines[0]["source"] == "openalex+pubmed"
        assert bylines[0]["equal_contrib"] is True

    assert "A5000000001" in tables.authors_t1

    # Unlinked local: manuscript remained untouched and never appeared in outbound URLs/bodies.
    assert unlinked_local in tables.papers
    assert tables.papers[unlinked_local]["looked_up"] is None
    assert unlinked_local not in tables.info
    for call in transport.calls:
        assert unlinked_local not in call["url"]
        assert unlinked_local not in (call["body"] or b"").decode("utf-8", errors="ignore")


def test_enrich_metadata_rekeys_real_pmids_below_100000(tmp_path: Path) -> None:
    """Real PMIDs < 100,000 resolved via idconv or OpenAlex must not be flagged as placeholders."""
    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)

    doi_idconv = "10.1038/classic-idconv-54321"
    doi_oa = "10.1038/classic-oa-54322"
    tables.add_paper({"paper": doi_idconv, "doi": doi_idconv, "added": today, "priority": True})
    tables.add_paper({"paper": doi_oa, "doi": doi_oa, "added": today, "priority": True})

    def handler(
        method: str, url: str, body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "idconv" in url:
            return json_response(
                {
                    "records": [
                        {"requested-id": doi_idconv, "pmid": "54321", "doi": doi_idconv},
                        {"requested-id": doi_oa, "errmsg": "not found"},
                    ]
                }
            )
        if "efetch.fcgi" in url and method == "POST":
            params = urllib.parse.parse_qs((body or b"").decode("utf-8"))
            req_ids = set(params.get("id", [""])[0].split(","))
            recs = []
            if "54321" in req_ids:
                recs.append(("54321", None, doi_idconv, "Classic Paper 54321"))
            if "54322" in req_ids:
                recs.append(("54322", None, doi_oa, "Classic Paper 54322"))
            return FakeResponse(_pubmed_xml_for(*recs), status=200)
        if "api.openalex.org/works" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            filt = qs.get("filter", [""])[0]
            results: list[dict[str, object]] = []
            if "54321" in filt:
                results.append(
                    _oa_work_dict("W54321", pmid="54321", doi=doi_idconv, title="Classic 54321")
                )
            if doi_oa in filt:
                results.append(
                    _oa_work_dict("W54322", pmid="54322", doi=doi_oa, title="Classic 54322")
                )
            return json_response({"meta": {"count": len(results)}, "results": results})
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    pubmed = PubMed(transport, fast_limiter(), sleep=lambda _: None)
    openalex = OpenAlexClient(transport, fast_limiter(), sleep=lambda _: None)

    result = enrich_metadata(tables, today, pubmed=pubmed, openalex=openalex)
    assert result.rekeyed == 2
    assert result.rekeyed_map == {doi_idconv: "54321", doi_oa: "54322"}
    assert "54321" in tables.papers
    assert "54322" in tables.papers
    assert doi_idconv not in tables.papers
    assert doi_oa not in tables.papers


def _make_jpeg_bytes(width: int, height: int) -> bytes:
    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGB", (width, height), color=(40, 110, 190)).save(buf, format="JPEG")
    return buf.getvalue()


def _make_vector_figure_pdf(caption: str) -> bytes:
    import pymupdf

    doc = pymupdf.open()
    page = doc.new_page(width=400, height=400)
    page.draw_rect(pymupdf.Rect(40, 40, 360, 260), color=(0, 0, 1), width=2)
    page.insert_text((40, 300), caption, fontsize=12)
    data = doc.tobytes()
    doc.close()
    return data


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def test_run_priority_assets_orchestrates_routes_bundles_upgrades_and_skips_bulk(
    tmp_path: Path,
) -> None:
    init_store(tmp_path)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(tmp_path, today)

    # 1. Priority eLife paper with a degraded main figure -> upgraded via eLife IIIF.
    elife_key = "39200001"
    tables.add_paper(
        {
            "paper": elife_key,
            "pmid": 39200001,
            "doi": "10.7554/elife.90001",
            "added": today,
            "priority": True,
        }
    )
    tables.write_file(
        elife_key,
        "figure",
        "old_fig1.jpg",
        _make_jpeg_bytes(400, 300),
        tier="pmc",
        state="degraded",
        source="pmc",
        fetched=today,
        mime="image/jpeg",
    )
    tables.put_item(
        {
            "paper": elife_key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "pmc_jats",
        }
    )
    tables.put_item_file(
        {
            "paper": elife_key,
            "item_id": "fig1",
            "file_kind": "figure",
            "file_name": "old_fig1.jpg",
            "role": "primary",
        }
    )

    # 2. Priority Nature paper with a held ZIP bundle, a degraded main_fig + held PDF,
    #    and a missing supplement resolved via DataCite -> Zenodo.
    nature_key = "39200002"
    nature_doi = "10.1038/s41586-025-00010-x"
    tables.add_paper(
        {
            "paper": nature_key,
            "pmid": 39200002,
            "doi": nature_doi,
            "added": today,
            "priority": True,
        }
    )
    bundle_bytes = _make_zip_bytes({"Table_S1.csv": b"gene,val\nSOX2,1.5\n"})
    tables.write_file(
        nature_key,
        "supplement",
        "supp_bundle.zip",
        bundle_bytes,
        tier="pmc",
        state="held",
        source="pmc",
        fetched=today,
        mime="application/zip",
    )
    tables.write_file(
        nature_key,
        "pdf",
        "39200002.pdf",
        _make_vector_figure_pdf("Figure 1. High-resolution vector plot."),
        tier="openalex",
        state="held",
        source="openalex",
        fetched=today,
        mime="application/pdf",
    )
    tables.write_file(
        nature_key,
        "figure",
        "lowres_fig1.jpg",
        _make_jpeg_bytes(400, 300),
        tier="pmc",
        state="degraded",
        source="pmc",
        fetched=today,
        mime="image/jpeg",
    )
    tables.put_item(
        {
            "paper": nature_key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "pmc_jats",
        }
    )
    tables.put_item_file(
        {
            "paper": nature_key,
            "item_id": "fig1",
            "file_kind": "figure",
            "file_name": "lowres_fig1.jpg",
            "role": "primary",
        }
    )
    tables.put_item(
        {
            "paper": nature_key,
            "item_id": "supp_t1",
            "item_type": "supp_table",
            "label": "Table_S1.csv",
            "state": "declared_unavailable",
            "discovered_from": "pmc_jats",
        }
    )
    tables.put_item(
        {
            "paper": nature_key,
            "item_id": "supp_missing",
            "item_type": "supp_data",
            "label": "Supplementary Data 2",
            "state": "lost",
            "discovered_from": "pmc_jats",
        }
    )

    # 3. Priority paper with all items already held -> skipped.
    done_key = "39200003"
    tables.add_paper(
        {
            "paper": done_key,
            "pmid": 39200003,
            "doi": "10.7554/elife.90003",
            "added": today,
            "priority": True,
        }
    )
    tables.put_item(
        {
            "paper": done_key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "held",
            "discovered_from": "pmc_jats",
        }
    )

    # 4. Bulk GEO paper (non-priority) with open degraded/lost items -> MUST be skipped.
    bulk_key = "39200004"
    tables.add_paper(
        {
            "paper": bulk_key,
            "pmid": 39200004,
            "doi": "10.7554/elife.99999",
            "added": today,
            "priority": False,
        }
    )
    tables.put_source(
        {
            "paper": bulk_key,
            "source_type": "geo_link",
            "source_id": "GSE99999",
            "active": True,
            "added": today,
            "added_by": "sync-links",
        }
    )
    tables.put_item(
        {
            "paper": bulk_key,
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "pmc_jats",
        }
    )

    hires_jpg = _make_jpeg_bytes(1600, 1000)
    zenodo_csv = b"sample,score\nS1,9.2\n"

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if url == "https://api.elifesciences.org/articles/90001":
            return json_response(
                {
                    "body": [
                        {
                            "type": "figure",
                            "assets": [
                                {
                                    "id": "fig1",
                                    "label": "Figure 1.",
                                    "image": {"uri": "https://iiif.elifesciences.org/lax/90001/f1"},
                                }
                            ],
                        }
                    ]
                }
            )
        if url == "https://iiif.elifesciences.org/lax/90001/f1/full/full/0/default.jpg":
            return FakeResponse(hires_jpg, status=200, headers={"Content-Type": "image/jpeg"})
        if "api.datacite.org/dois" in url and nature_doi in urllib.parse.unquote(url):
            return json_response(
                {
                    "data": [
                        {
                            "id": "10.5281/zenodo.999999",
                            "attributes": {
                                "publisher": "Zenodo",
                                "url": "https://zenodo.org/records/999999",
                                "types": {"resourceTypeGeneral": "Dataset"},
                                "relatedIdentifiers": [
                                    {
                                        "relatedIdentifier": nature_doi,
                                        "relationType": "IsSupplementTo",
                                    }
                                ],
                            },
                        }
                    ]
                }
            )
        if url == "https://zenodo.org/api/records/999999":
            return json_response(
                {
                    "files": [
                        {
                            "key": "Table_S2.csv",
                            "size": len(zenodo_csv),
                            "links": {
                                "self": "https://zenodo.org/records/999999/files/Table_S2.csv"
                            },
                        }
                    ]
                }
            )
        if url == "https://zenodo.org/records/999999/files/Table_S2.csv":
            return FakeResponse(zenodo_csv, status=200, headers={"Content-Type": "text/csv"})
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    result = run_priority_assets(
        tables,
        transport,
        fast_limiter(),
        today,
        sleep=lambda _: None,
    )

    assert set(result.processed_papers) == {elife_key, nature_key}
    assert result.skipped_non_priority == 1
    assert result.skipped_complete == 1
    assert result.bundles_expanded >= 1
    assert result.figures_upgraded == 1
    assert any(
        r.paper_key == elife_key and r.route == "elife" and r.upgraded_items == 1
        for r in result.publisher_routes
    )
    assert any(
        r.paper_key == nature_key and r.route == "zenodo" and r.held_items == 1
        for r in result.repository_routes
    )

    # eLife degraded figure was upgraded and old copy superseded.
    elife_items = {r["item_id"]: r for r in tables.items_for(elife_key)}
    assert elife_items["fig1"]["state"] == "held"
    elife_files = {r["name"]: r for r in tables.files_for(elife_key)}
    assert elife_files["old_fig1.jpg"]["state"] == "superseded"

    # Nature bundle item satisfied, figure upgraded at 300 DPI, Zenodo CSV held.
    nature_items = {r["item_id"]: r for r in tables.items_for(nature_key)}
    assert nature_items["supp_t1"]["state"] == "held"
    assert nature_items["fig1"]["state"] == "held"
    nature_files = {r["name"]: r for r in tables.files_for(nature_key)}
    assert nature_files["lowres_fig1.jpg"]["state"] == "superseded"
    assert nature_files["Table_S2.csv"]["state"] == "held"

    # Bulk GEO paper and completed priority paper triggered zero outbound calls.
    for call in transport.calls:
        assert (
            "99999" not in call["url"]
            or "zenodo.org" in call["url"]
            or "datacite.org" in call["url"]
        )
        assert "90003" not in call["url"]
        assert "elife.99999" not in call["url"]
        assert "/articles/99999" not in call["url"]


def test_cli_sync_links_reads_jsonl_and_tsv_without_labdata(tmp_path: Path) -> None:
    import labpaper
    from labpaper.cli import app
    from labpaper.links import AccessionLinkFeed, FileLinkFeed, LinkFeed

    store = init_store(tmp_path / "store")

    jsonl_path = tmp_path / "links.jsonl"
    jsonl_path.write_text(
        "\n".join(
            [
                json.dumps({"paper_key": "39300001", "source": "geo", "accession": "GSE1001"}),
                json.dumps(
                    {
                        "paper_key": "10.1038/s41592-025-00302-x",
                        "sources": ["bioproject", "geo"],
                        "accession": "GSE1002",
                    }
                ),
                # Placeholder PMID (< 100,000, BioProject XML-only) must be skipped.
                json.dumps({"paper_key": "12345", "source": "BioProject XML"}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    tsv_path = tmp_path / "links.tsv"
    tsv_path.write_text(
        "paper_key\tsource\taccession\n39300003\tgeo\tGSE1003\n39300001\tsra\tSRP1001\n",
        encoding="utf-8",
    )

    jsonl_feed = FileLinkFeed(jsonl_path, version="snap-jsonl")
    assert isinstance(jsonl_feed, LinkFeed)
    assert isinstance(jsonl_feed, AccessionLinkFeed)
    assert labpaper.FileLinkFeed is FileLinkFeed
    assert jsonl_feed.version() == "snap-jsonl"
    assert jsonl_feed.papers_for_accessions(["GSE1001"]) == {"GSE1001": {"39300001": {"geo"}}}

    runner = CliRunner()
    res_jsonl = runner.invoke(
        app,
        [
            "sync-links",
            "--root",
            str(store),
            "--input",
            str(jsonl_path),
            "--version",
            "snap-1",
            "--json",
        ],
    )
    assert res_jsonl.exit_code == 0, res_jsonl.output
    payload_1 = json.loads(res_jsonl.output)
    assert payload_1["added"] == 2
    assert payload_1["placeholders_skipped"] == 1
    assert payload_1["feed_version"] == "snap-1"

    res_tsv = runner.invoke(
        app,
        ["sync-links", "--root", str(store), "--input", str(tsv_path)],
    )
    assert res_tsv.exit_code == 0, res_tsv.output
    assert "added=1" in res_tsv.output
    assert "updated=1" in res_tsv.output

    tables = PaperTables.load(store, dt.date(2026, 6, 1))
    assert set(tables.papers) == {"39300001", "10.1038/s41592-025-00302-x", "39300003"}
    assert "12345" not in tables.papers
    sources_1 = {row["source_id"] for row in tables.sources_for("39300001")}
    assert sources_1 == {"geo", "sra"}
    assert "labdata" not in sys.modules


def _s3_list_xml(prefix: str, items: list[tuple[str, bytes]]) -> bytes:
    import hashlib

    contents = []
    for key, body in items:
        etag = hashlib.md5(body, usedforsecurity=False).hexdigest()
        contents.append(
            f"<Contents><Key>{key}</Key><Size>{len(body)}</Size><ETag>&quot;{etag}&quot;</ETag></Contents>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f"<ListBucketResult><Prefix>{prefix}</Prefix>{''.join(contents)}</ListBucketResult>"
    ).encode()


def test_cli_sync_pmc_filters_by_key(tmp_path: Path) -> None:
    import hashlib

    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories

    store = init_store(tmp_path / "pmc-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)
    tables.add_paper(
        {
            "paper": "39400001",
            "pmid": 39400001,
            "pmcid": "PMC40001",
            "added": today,
            "priority": False,
        }
    )
    tables.add_paper(
        {
            "paper": "39400002",
            "pmid": 39400002,
            "pmcid": "PMC40002",
            "added": today,
            "priority": False,
        }
    )
    tables.save(today)

    xml_bytes = b"<article><body><p>Selected PMC XML</p></body></article>"
    xml_etag = hashlib.md5(xml_bytes, usedforsecurity=False).hexdigest()

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qs(parsed.query)
        if qs.get("list-type") == ["2"]:
            prefix = qs.get("prefix", [""])[0]
            if prefix.startswith("PMC40001"):
                return FakeResponse(_s3_list_xml(prefix, [("PMC40001.1/PMC40001.xml", xml_bytes)]))
            return FakeResponse(_s3_list_xml(prefix, []))
        if parsed.netloc == "pmc-oa-opendata.s3.amazonaws.com" and "PMC40001" in parsed.path:
            return FakeResponse(xml_bytes, headers={"ETag": f'"{xml_etag}"'})
        return FakeResponse(b"not found", status=404)

    transport = FakeTransport(handler)
    runner = CliRunner()
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res = runner.invoke(
            app,
            ["sync-pmc", "--root", str(store), "--key", "39400001", "--json"],
        )
    assert res.exit_code == 0, res.output
    payload = json.loads(res.output)
    assert payload["papers_synced"] == 1
    assert payload["xml_fetched"] == 1

    reloaded = PaperTables.load(store, today)
    assert reloaded.files_for("39400001", kind="xml")
    assert not reloaded.files_for("39400002", kind="xml")
    assert not any("PMC40002" in call["url"] for call in transport.calls)


def test_cli_run_weekly_json_and_apply_merges(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    from labpaper.authors.guard import AuthorDossier, CareerEntry
    from labpaper.authors.onboard import approve_author
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories
    from labpaper.store.release import current_release_id

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.delenv("OPENALEX_API_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    store = init_store(tmp_path / "weekly-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)
    dossier = AuthorDossier(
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
        included_openalex_ids=("A5000000001", "A5000000002"),
        excluded_openalex_ids=(),
    )
    approve_author(dossier, tables=tables, actor="curator")
    initial_rel = tables.save(today)

    def handler(
        _method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "/authors/A5000000001" in url:
            return json_response(
                {
                    "id": "https://openalex.org/A5000000099",
                    "display_name": "Ada Lovelace",
                    "meta": {"merged_ids": {"A5000000001": "A5000000099"}},
                }
            )
        if "/authors/A5000000002" in url:
            return FakeResponse("not found", status=404)
        if "/authors" in url and "orcid" in url:
            return json_response(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/A5000000001",
                            "display_name": "Ada Lovelace",
                            "orcid": "https://orcid.org/0000-0002-1825-0097",
                        },
                        {
                            "id": "https://openalex.org/A5000000777",
                            "display_name": "A. Lovelace",
                            "orcid": "https://orcid.org/0000-0002-1825-0097",
                            "works_count": 3,
                        },
                    ]
                }
            )
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    runner = CliRunner()

    # 1. Dry JSON sweep reports findings without mutating curated_author_links.
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_json = runner.invoke(app, ["run-weekly", "--root", str(store), "--json"])
    assert res_json.exit_code == 0, res_json.output
    data = json.loads(res_json.output)
    assert data["merged_ids"] == [
        {
            "author_id": "t2:ada-lovelace",
            "new_openalex_id": "A5000000099",
            "old_openalex_id": "A5000000001",
        }
    ]
    assert data["deleted_ids"] == [{"author_id": "t2:ada-lovelace", "openalex_id": "A5000000002"}]
    assert len(data["untracked_splinters"]) == 1
    assert data["untracked_splinters"][0]["openalex_id"] == "A5000000777"
    assert data["merges_applied"] == 0
    assert current_release_id(store) == initial_rel

    # 2. --apply-merges rewrites A5000000001 -> A5000000099 under store_lock and commits.
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res_apply = runner.invoke(app, ["run-weekly", "--root", str(store), "--apply-merges"])
    assert res_apply.exit_code == 0, res_apply.output
    assert "applied=1" in res_apply.output
    assert current_release_id(store) != initial_rel

    updated = PaperTables.load(store, today)
    inc_ids = {
        str(row["target_id"])
        for row in updated.curated_author_links
        if row["author_id"] == "t2:ada-lovelace" and row["link_kind"] == "included_openalex_id"
    }
    assert "A5000000099" in inc_ids
    assert "A5000000001" not in inc_ids


def test_cli_run_daily_full_pass_order_and_status(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    from labpaper.authors.guard import AuthorDossier, CareerEntry
    from labpaper.authors.onboard import approve_author
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories
    from labpaper.store.release import current_release_id
    from labpaper.sync.status import read_status

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.setenv("OPENALEX_API_KEYS", "sk-daily:daily@lab.org")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    store = init_store(tmp_path / "daily-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)

    # 1. Unenriched paper to be enriched -> downloaded in daily_pass.
    tables.add_paper({"paper": "39500001", "pmid": 39500001, "added": today, "priority": False})
    # 2. Priority eLife paper with degraded figure -> upgraded in run_priority_assets.
    tables.add_paper(
        {
            "paper": "39500003",
            "pmid": 39500003,
            "doi": "10.7554/elife.95003",
            "published": dt.date(2024, 1, 1),
            "added": today,
            "looked_up": today,
            "priority": True,
        }
    )
    tables.put_source(
        {
            "paper": "39500003",
            "source_type": "lab_curated",
            "source_id": "manual",
            "active": True,
            "added": today,
            "added_by": "curator",
        }
    )
    tables.write_file(
        "39500003",
        "figure",
        "old_fig1.jpg",
        _make_jpeg_bytes(400, 300),
        tier="pmc",
        state="degraded",
        source="pmc",
        fetched=today,
        mime="image/jpeg",
    )
    tables.put_item(
        {
            "paper": "39500003",
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "pmc_jats",
        }
    )
    tables.put_item_file(
        {
            "paper": "39500003",
            "item_id": "fig1",
            "file_kind": "figure",
            "file_name": "old_fig1.jpg",
            "role": "primary",
        }
    )
    # 3. Active Tier-2 author polled by poll_tier2_daily.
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

    valid_pdf = _make_vector_figure_pdf("Figure 1. Clean article PDF.")
    hires_jpg = _make_jpeg_bytes(1600, 1000)
    stages: list[str] = []

    def handler(
        method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if "efetch.fcgi" in url and method == "POST":
            stages.append("enrich_pubmed")
            return FakeResponse(
                _pubmed_xml_for(("39500001", None, "10.1038/s41592-024-00501-x", "Daily Paper 1")),
                status=200,
            )
        if "api.openalex.org/works" in url:
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            filt = qs.get("filter", [""])[0]
            if "ids.pmid:" in filt:
                stages.append("enrich_openalex")
                work = _oa_work_dict(
                    "W500001",
                    pmid="39500001",
                    doi="10.1038/s41592-024-00501-x",
                    title="Daily Paper 1",
                    has_pdf=True,
                )
                work["publication_date"] = "2024-01-15"
                return json_response({"meta": {"count": 1}, "results": [work]})
            if "authorships.author.id:" in filt:
                stages.append("poll_tier2")
                work2 = _oa_work_dict(
                    "W500002",
                    pmid="39500002",
                    doi="10.1038/s41592-026-00502-x",
                    title="Tier-2 New Paper",
                    has_pdf=False,
                )
                work2["publication_date"] = "2026-05-15"
                return json_response({"meta": {"count": 1}, "results": [work2]})
        if "content.openalex.org/works/W500001.pdf" in url:
            stages.append("daily_pass_pdf")
            return FakeResponse(valid_pdf, status=200, headers={"Content-Type": "application/pdf"})
        if url == "https://api.elifesciences.org/articles/95003":
            stages.append("priority_assets")
            return json_response(
                {
                    "body": [
                        {
                            "type": "figure",
                            "assets": [
                                {
                                    "id": "fig1",
                                    "label": "Figure 1.",
                                    "image": {"uri": "https://iiif.elifesciences.org/lax/95003/f1"},
                                }
                            ],
                        }
                    ]
                }
            )
        if url == "https://iiif.elifesciences.org/lax/95003/f1/full/full/0/default.jpg":
            return FakeResponse(hires_jpg, status=200, headers={"Content-Type": "image/jpeg"})
        return FakeResponse("not found", status=404)

    transport = FakeTransport(handler)
    runner = CliRunner()
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res = runner.invoke(app, ["run-daily", "--root", str(store), "--json"])
    assert res.exit_code == 0, res.output
    payload = json.loads(res.output)
    assert payload["outcome"] == "ok"
    assert payload["release_id"] == current_release_id(store)
    assert payload["enrich"]["processed"] == 1
    assert payload["authors"]["passed"] == 1
    assert payload["daily"]["openalex_fetched"] == 1
    assert payload["priority_assets"]["processed_papers"] == ["39500003"]

    # Exact five-step ordering across the outbound HTTP trace.
    assert stages == [
        "enrich_pubmed",
        "enrich_openalex",
        "poll_tier2",
        "daily_pass_pdf",
        "priority_assets",
    ]

    # Step 5 wrote current/status.json with healthy outcome and tallies.
    status = read_status(store)
    assert status.outcome == "ok"
    assert status.release_id == payload["release_id"]
    assert status.counts

    reloaded = PaperTables.load(store, today)
    assert "39500002" in reloaded.papers
    assert reloaded.papers["39500002"]["priority"] is True
    assert reloaded.files_for("39500001", kind="pdf")
    elife_items = {r["item_id"]: r for r in reloaded.items_for("39500003")}
    assert elife_items["fig1"]["state"] == "held"


def test_cli_run_daily_skip_flags_and_compact_bucket(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    from _fake_gcs import FakeGcsBackend
    from labpaper.authors.guard import AuthorDossier, CareerEntry
    from labpaper.authors.onboard import approve_author
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories
    from labpaper.sync.inbox import DeltaOp, upload_inbox_batch
    from labpaper.sync.status import read_status

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.delenv("OPENALEX_API_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    store = init_store(tmp_path / "skip-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)
    tables.add_paper({"paper": "39600001", "pmid": 39600001, "added": today, "priority": True})
    tables.put_source(
        {
            "paper": "39600001",
            "source_type": "lab_curated",
            "source_id": "manual",
            "active": True,
            "added": today,
            "added_by": "curator",
        }
    )
    tables.put_item(
        {
            "paper": "39600001",
            "item_id": "fig1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "degraded",
            "discovered_from": "pmc_jats",
        }
    )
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

    # Seed one ready inbox batch in FakeGcsBackend for --compact-bucket to fold.
    backend = FakeGcsBackend()
    upload_inbox_batch(
        backend,
        "lims",
        "daily-compact-b1",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="human",
                ts="2026-06-01T00:00:00Z",
                actor="curator",
                row={
                    "paper": "39600099",
                    "pmid": 39600099,
                    "added": "2026-06-01",
                    "priority": True,
                },
            )
        ],
        role="human",
    )

    gcs_calls: list[dict[str, object]] = []

    def fake_gcs_factory(
        bucket: str,
        prefix: str = "",
        credentials: Path | None = None,
        project: str | None = None,
    ) -> FakeGcsBackend:
        gcs_calls.append(
            {"bucket": bucket, "prefix": prefix, "credentials": credentials, "project": project}
        )
        return backend

    transport = FakeTransport(lambda *_args: FakeResponse("unexpected", status=500))
    runner = CliRunner()
    with use_cli_factories(
        gcs_backend=fake_gcs_factory,
        http_transport=lambda: transport,
        sleep=lambda _: None,
    ):
        res = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--no-enrich",
                "--no-authors",
                "--no-priority-assets",
                "--compact-bucket",
                "lab-papers",
                "--prefix",
                "prod",
                "--project",
                "liu-proj",
                "--json",
            ],
        )
    assert res.exit_code == 0, res.output
    payload = json.loads(res.output)
    assert payload["outcome"] == "ok"
    assert payload["enrich"] is None
    assert payload["authors"] is None
    assert payload["priority_assets"] is None
    assert payload["batches_merged"] == 1
    assert payload["compaction"]["batches_merged"] == 1
    assert transport.calls == []
    assert gcs_calls == [
        {"bucket": "lab-papers", "prefix": "prod", "credentials": None, "project": "liu-proj"}
    ]
    assert backend.head("current/head.json") is not None
    assert read_status(store).batches_merged == 1


def test_cli_run_daily_failure_writes_status_and_alerts_feishu(
    tmp_path: Path, monkeypatch: object
) -> None:
    import pytest

    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories
    from labpaper.sync.status import read_status

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.delenv("OPENALEX_API_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    store = init_store(tmp_path / "fail-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)
    tables.add_paper({"paper": "39700001", "pmid": 39700001, "added": today, "priority": False})
    tables.save(today)

    webhook = "https://open.feishu.cn/open-apis/bot/v2/hook/daily-fail"

    def handler(
        method: str, url: str, _body: bytes | None, _headers: dict[str, str]
    ) -> FakeResponse:
        if method == "POST" and url == webhook:
            return json_response({"code": 0})
        return FakeResponse("upstream outage", status=503)

    transport = FakeTransport(handler)
    runner = CliRunner()
    with use_cli_factories(http_transport=lambda: transport, sleep=lambda _: None):
        res = runner.invoke(
            app,
            [
                "run-daily",
                "--root",
                str(store),
                "--no-authors",
                "--no-priority-assets",
                "--feishu-webhook",
                webhook,
            ],
        )
    assert res.exit_code == 1
    status = read_status(store)
    assert status.outcome == "error"
    assert status.error

    feishu_posts = [c for c in transport.calls if c["method"] == "POST" and c["url"] == webhook]
    assert len(feishu_posts) == 1
    body_json = json.loads((feishu_posts[0]["body"] or b"{}").decode("utf-8"))
    assert "alert" in body_json["content"]["text"]


def test_cli_http_commands_catch_gaveup_cleanly(tmp_path: Path, monkeypatch: object) -> None:
    import pytest

    from labpaper.authors.guard import AuthorDossier
    from labpaper.authors.onboard import approve_author
    from labpaper.cli import app
    from labpaper.cli.common import use_cli_factories

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    monkeypatch.delenv("OPENALEX_API_KEYS", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))

    store = init_store(tmp_path / "gaveup-store")
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(store, today)
    tables.add_paper({"paper": "39800001", "pmid": 39800001, "pmcid": "PMC80001", "added": today})
    approve_author(
        AuthorDossier(
            author_id="t2:ada-lovelace",
            canonical_name="Ada Lovelace",
            orcids=("0000-0002-1825-0097",),
            included_openalex_ids=("A5000000001",),
        ),
        tables=tables,
        actor="curator",
    )
    tables.save(today)

    # HTTP 400 triggers immediate GaveUp inside PacedClient.request without retry sleeps.
    bad_transport = FakeTransport(lambda *_args: FakeResponse("bad request", status=400))
    runner = CliRunner()
    with use_cli_factories(http_transport=lambda: bad_transport, sleep=lambda _: None):
        for argv in (
            ["run-weekly", "--root", str(store)],
            ["sync-pmc", "--root", str(store)],
            ["authors", "propose", "Ada Lovelace", "--out", str(tmp_path / "ada.yaml")],
        ):
            res = runner.invoke(app, argv)
            assert res.exit_code == 1, f"{argv}: {res.output}"
            assert "error:" in res.output, f"{argv}: {res.output}"
