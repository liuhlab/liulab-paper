"""Tests for citation export (BibTeX, RIS, CSL-JSON) and ``labpaper export`` CLI."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from labpaper.cli import app
from labpaper.keys import new_local_key
from labpaper.read import (
    Paper,
    PaperReader,
    export_bibtex,
    export_citations,
    export_csl_json,
    export_ris,
    to_csl_json,
)
from labpaper.store.tiny import TinyPaper, build_tiny_store


def test_export_bibtex_formatting_escaping_and_key_dedup(tmp_path: Path) -> None:
    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Epigenomic Atlas: 100% DNA & RNA_seq {v2} $5 #1 ~^\\",
                journal="Nature & Genetics",
                published=dt.date(2025, 3, 15),
                doi="10.1038/s41586-025-00001_x",
                pmcid="PMC1234567",
                abstract="Line one.\nLine two with 50% & #tags.",
                authors=(
                    {"name": "Müller, François"},
                    {"name": "Ada Lovelace"},
                    {"name": "ENCODE Consortium"},
                ),
            ),
            TinyPaper(
                key="39637863",
                title="Epigenomic Follow-Up Study",
                journal="Nature",
                published=dt.date(2025, 6, 1),
                doi="10.1038/s41586-025-00002-y",
                authors=({"name": "François Müller"},),
            ),
            TinyPaper(
                key="39637864",
                title="Epigenomic Third Paper",
                journal="Science",
                published=dt.date(2025, 9, 10),
                authors=({"name": "Müller F A"},),
            ),
        ],
    )

    with PaperReader.open(store) as reader:
        papers = reader.list_papers()
        bib = export_bibtex(papers)
        bib_again = export_citations(papers, fmt="bibtex")
        single_bib = export_bibtex(papers[0])

    assert bib == bib_again
    assert bib.endswith("\n")
    # Deterministic, deduplicated citation keys for three colliding author/year/title-word papers.
    assert "@article{muller2025epigenomic," in bib
    assert "@article{muller2025epigenomica," in bib
    assert "@article{muller2025epigenomicb," in bib
    # Escaped LaTeX special characters in text fields.
    assert (
        r"title = {Epigenomic Atlas: 100\% DNA \& RNA\_seq \{v2\} \$5 \#1 \textasciitilde{}\textasciicircum{}\textbackslash{}}"
        in bib
    )
    assert r"journal = {Nature \& Genetics}" in bib
    assert r"author = {Müller, François and Lovelace, Ada and {ENCODE Consortium}}" in bib
    assert "year = {2025}" in bib
    assert "month = mar" in bib
    # Verbatim identifier/URL fields do not break DOIs with underscores.
    assert "doi = {10.1038/s41586-025-00001_x}" in bib
    assert "url = {https://doi.org/10.1038/s41586-025-00001_x}" in bib
    assert "pmid = {39637862}" in bib
    assert "pmcid = {PMC1234567}" in bib
    assert r"abstract = {Line one. Line two with 50\% \& \#tags.}" in bib
    # Single Paper export works identically for that entry.
    assert single_bib.startswith("@article{muller2025epigenomic,\n")
    assert export_bibtex([]) == ""

    import labpaper

    assert labpaper.export_bibtex is export_bibtex
    assert labpaper.export_ris is export_ris
    assert labpaper.export_csl_json is export_csl_json
    assert labpaper.export_citations is export_citations
    assert labpaper.to_csl_json is to_csl_json


def test_export_ris_formatting_and_multiple_records(tmp_path: Path) -> None:
    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Epigenomic\nAtlas of Cortical Neurons",
                journal="Nature Neuroscience",
                published=dt.date(2025, 4, 2),
                doi="10.1038/s41593-025-00001-x",
                pmcid="PMC7654321",
                abstract="First line.\r\nSecond line.",
                authors=(
                    {"name": "Ada Lovelace"},
                    {"name": "Maria van der Berg"},
                    {"name": "ENCODE Consortium"},
                ),
            ),
            TinyPaper(
                key="10.1101/2025.01.05.123456",
                title="A Conference Proceedings Paper",
                journal="RECOMB 2025",
                published=dt.date(2025, 5, 1),
                doi="10.1101/2025.01.05.123456",
                publication_type=("conference-paper",),
                authors=({"name": "Charles Babbage"},),
            ),
        ],
        curation_notes=(
            {
                "paper": "39637862",
                "note_id": "tag:epigenomics",
                "kind": "tag",
                "value": "epigenomics",
                "author": "alice",
                "updated_at": "2025-04-03T00:00:00Z",
                "deleted": False,
            },
        ),
    )

    with PaperReader.open(store) as reader:
        papers = reader.list_papers()
        ris = export_ris(papers)
        ris_via_dispatch = export_citations(papers, fmt="ris")
        single_ris = export_ris(papers[0])

    assert ris == ris_via_dispatch
    assert ris.endswith("ER  - \n")
    records = [block for block in ris.rstrip("\n").split("\n\n") if block.strip()]
    assert len(records) == 2

    # First record sorted by key is DOI preprint/conference paper, second is PMID 39637862.
    conf_lines = records[0].splitlines()
    assert conf_lines[0] == "TY  - CONF"
    assert "ID  - 10.1101/2025.01.05.123456" in conf_lines
    assert "TI  - A Conference Proceedings Paper" in conf_lines
    assert "AU  - Babbage, Charles" in conf_lines
    assert "T2  - RECOMB 2025" in conf_lines
    assert "PY  - 2025" in conf_lines
    assert "DA  - 2025/05/01/" in conf_lines
    assert "DO  - 10.1101/2025.01.05.123456" in conf_lines
    assert conf_lines[-1] == "ER  - "

    jour_lines = records[1].splitlines()
    assert jour_lines[0] == "TY  - JOUR"
    assert "ID  - 39637862" in jour_lines
    assert "TI  - Epigenomic Atlas of Cortical Neurons" in jour_lines
    assert "AU  - Lovelace, Ada" in jour_lines
    assert "AU  - van der Berg, Maria" in jour_lines
    assert "AU  - ENCODE Consortium" in jour_lines
    assert "JO  - Nature Neuroscience" in jour_lines
    assert "PY  - 2025" in jour_lines
    assert "DA  - 2025/04/02/" in jour_lines
    assert "DO  - 10.1038/s41593-025-00001-x" in jour_lines
    assert "AN  - 39637862" in jour_lines
    assert "C2  - PMC7654321" in jour_lines
    assert "UR  - https://doi.org/10.1038/s41593-025-00001-x" in jour_lines
    assert "AB  - First line. Second line." in jour_lines
    assert "KW  - epigenomics" in jour_lines
    assert jour_lines[-1] == "ER  - "

    assert single_ris.startswith("TY  - CONF\n")
    assert export_ris([]) == ""


def test_export_csl_json_structure_and_serialization(tmp_path: Path) -> None:
    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Methylation Atlas of Human Brain",
                journal="Nature",
                published=dt.date(2025, 2, 14),
                doi="10.1038/s41586-025-00100-1",
                pmcid="PMC9988776",
                abstract="Single-cell methylation profiles.",
                authors=(
                    {"name": "Ada Lovelace"},
                    {"name": "ENCODE Consortium"},
                ),
            ),
            TinyPaper(
                key="10.1101/2025.03.01.555555",
                title="Draft Single-Cell Method",
                published=dt.date(2025, 3, 1),
                doi="10.1101/2025.03.01.555555",
                publication_type=("preprint",),
                authors=({"name": "Charles Babbage"},),
            ),
        ],
        curation_notes=(
            {
                "paper": "39637862",
                "note_id": "tag:brain",
                "kind": "tag",
                "value": "brain",
                "author": "alice",
                "updated_at": "2025-02-15T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637862",
                "note_id": "tag:methylation",
                "kind": "tag",
                "value": "methylation",
                "author": "alice",
                "updated_at": "2025-02-15T00:00:00Z",
                "deleted": False,
            },
        ),
    )

    with PaperReader.open(store) as reader:
        papers = reader.list_papers()
        items = to_csl_json(papers)
        raw_json = export_csl_json(papers)
        via_dispatch = export_citations(papers, fmt="csl-json")
        single_items = to_csl_json(papers[1])

    assert raw_json == via_dispatch
    assert raw_json.endswith("\n")
    assert json.loads(raw_json) == items
    assert len(items) == 2

    preprint_item, article_item = items[0], items[1]
    assert preprint_item == {
        "id": "10.1101/2025.03.01.555555",
        "type": "manuscript",
        "title": "Draft Single-Cell Method",
        "author": [{"family": "Babbage", "given": "Charles"}],
        "issued": {"date-parts": [[2025, 3, 1]]},
        "DOI": "10.1101/2025.03.01.555555",
        "URL": "https://doi.org/10.1101/2025.03.01.555555",
    }
    assert article_item == {
        "id": "39637862",
        "type": "article-journal",
        "title": "Methylation Atlas of Human Brain",
        "author": [
            {"family": "Lovelace", "given": "Ada"},
            {"literal": "ENCODE Consortium"},
        ],
        "container-title": "Nature",
        "issued": {"date-parts": [[2025, 2, 14]]},
        "DOI": "10.1038/s41586-025-00100-1",
        "PMID": "39637862",
        "PMCID": "PMC9988776",
        "URL": "https://doi.org/10.1038/s41586-025-00100-1",
        "abstract": "Single-cell methylation profiles.",
        "keyword": "brain, methylation",
    }
    assert single_items == [article_item]
    assert export_csl_json([]) == "[]\n"


def test_export_pre_doi_local_manuscript_with_partial_metadata(tmp_path: Path) -> None:
    local_partial = new_local_key()
    local_bare = new_local_key()
    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key=local_partial,
                title="Draft: Single-Cell Atlas & QC (100%)",
                publication_type=(),
                status="manual",
            ),
        ],
    )

    bare_paper = Paper(
        key=local_bare,
        pmid=None,
        pmcid=None,
        doi=None,
        other_dois=(),
        openalex=None,
        published=None,
        status="manual",
        reason=None,
        priority=True,
        info=None,
        files=(),
        items=(),
    )

    with PaperReader.open(store) as reader:
        partial_paper = reader.paper(local_partial)
        assert partial_paper is not None
        papers = [partial_paper, bare_paper]
        bib = export_bibtex(papers)
        ris = export_ris(papers)
        csl_raw = export_csl_json(papers)

    # No None literals leaked into any format.
    for rendered in (bib, ris, csl_raw):
        assert "None" not in rendered

    # BibTeX exports both as @unpublished with balanced braces and valid keys.
    assert "@unpublished{draft," in bib
    assert r"title = {Draft: Single-Cell Atlas \& QC (100\%)}" in bib
    assert f"note = {{Unpublished manuscript ({local_partial})}}" in bib
    assert f"note = {{Unpublished manuscript ({local_bare})}}" in bib
    assert bib.count("@unpublished{") == 2
    assert bib.count("{") == bib.count("}")

    # RIS exports two clean UNPB records with ER terminators and no empty values.
    ris_records = [block for block in ris.rstrip("\n").split("\n\n") if block.strip()]
    assert len(ris_records) == 2
    for rec in ris_records:
        lines = rec.splitlines()
        assert lines[0] == "TY  - UNPB"
        assert lines[-1] == "ER  - "
        assert not any(
            line.startswith(("DO  -", "PY  -", "DA  -", "JO  -", "UR  -")) for line in lines
        )

    # CSL-JSON omits missing fields cleanly and marks both as manuscripts.
    csl_items = json.loads(csl_raw)
    assert csl_items == [
        {
            "id": local_partial,
            "type": "manuscript",
            "title": "Draft: Single-Cell Atlas & QC (100%)",
        },
        {
            "id": local_bare,
            "type": "manuscript",
        },
    ]


def test_export_filtered_by_keys_collection_tag_and_starred(tmp_path: Path) -> None:
    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Starred Epigenomics Paper",
                journal="Nature",
                published=dt.date(2025, 1, 10),
                doi="10.1038/s41586-025-00010-1",
                other_dois=("10.1101/2024.08.01.111111",),
                authors=({"name": "Ada Lovelace"},),
            ),
            TinyPaper(
                key="39637863",
                title="Unstarred Epigenomics Paper",
                journal="Science",
                published=dt.date(2025, 2, 10),
                doi="10.1126/science.2025.0002",
                authors=({"name": "Charles Babbage"},),
            ),
            TinyPaper(
                key="39637864",
                title="Starred Other Collection Paper",
                journal="Cell",
                published=dt.date(2025, 3, 10),
                doi="10.1016/j.cell.2025.0003",
                authors=({"name": "Grace Hopper"},),
            ),
        ],
        curation_notes=(
            {
                "paper": "39637862",
                "note_id": "star",
                "kind": "star",
                "value": "star",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637864",
                "note_id": "star",
                "kind": "star",
                "value": "star",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637862",
                "note_id": "col:reading-list",
                "kind": "collection",
                "value": "Reading-List",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637863",
                "note_id": "col:reading-list",
                "kind": "collection",
                "value": "Reading-List",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637862",
                "note_id": "tag:methylation",
                "kind": "tag",
                "value": "methylation",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637864",
                "note_id": "tag:methods",
                "kind": "tag",
                "value": "methods",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
        ),
    )

    with PaperReader.open(store) as reader:
        # Filter by collection (case-insensitive via PaperReader.list_papers).
        col_items = json.loads(export_citations(reader, fmt="csl-json", collection="reading-list"))
        assert [item["id"] for item in col_items] == ["39637862", "39637863"]

        # Filter by tag.
        tag_items = json.loads(export_citations(reader, fmt="csl-json", tag="methods"))
        assert [item["id"] for item in tag_items] == ["39637864"]

        # Filter by starred status alone and combined with collection.
        starred_items = json.loads(export_citations(reader, fmt="csl-json", starred=True))
        assert [item["id"] for item in starred_items] == ["39637862", "39637864"]

        combined_items = json.loads(
            export_citations(reader, fmt="csl-json", collection="reading-list", starred=True)
        )
        assert [item["id"] for item in combined_items] == ["39637862"]

        # Explicit keys resolve alias DOIs and deduplicate preserving caller order.
        by_keys = json.loads(
            export_citations(
                reader,
                fmt="csl-json",
                keys=[
                    "39637864",
                    "https://doi.org/10.1101/2024.08.01.111111",
                    "39637862",
                    "99999999",
                ],
            )
        )
        assert [item["id"] for item in by_keys] == ["39637864", "39637862"]

        # Explicit keys combined with starred filter narrows the explicit set.
        by_keys_starred = json.loads(
            export_citations(
                reader,
                fmt="csl-json",
                keys=["39637863", "39637862"],
                starred=True,
            )
        )
        assert [item["id"] for item in by_keys_starred] == ["39637862"]

        # Unknown citation format raises ValueError cleanly.
        with pytest.raises(ValueError, match="unsupported citation format"):
            export_citations(reader, fmt="endnote")


def test_cli_export_formats_filters_catalog_and_output_options(tmp_path: Path) -> None:
    from labpaper.store.catalog import CATALOG_FILENAME

    store = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Epigenomic Atlas",
                journal="Nature",
                published=dt.date(2025, 1, 5),
                doi="10.1038/s41586-025-00001-x",
                authors=({"name": "Ada Lovelace"},),
            ),
            TinyPaper(
                key="39637863",
                title="Analytical Engine Notes",
                journal="Science",
                published=dt.date(2025, 2, 10),
                doi="10.1126/science.2025.0002",
                authors=({"name": "Charles Babbage"},),
            ),
        ],
        release_id="rel-cli-01",
        curation_notes=(
            {
                "paper": "39637862",
                "note_id": "star",
                "kind": "star",
                "value": "star",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637862",
                "note_id": "col:core",
                "kind": "collection",
                "value": "core",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
            {
                "paper": "39637863",
                "note_id": "tag:classic",
                "kind": "tag",
                "value": "classic",
                "author": "alice",
                "updated_at": "2025-04-01T00:00:00Z",
                "deleted": False,
            },
        ),
    )
    catalog_path = store / "releases" / "rel-cli-01" / CATALOG_FILENAME
    runner = CliRunner()

    # 1. Default BibTeX to stdout from --root filtered by --starred.
    res_bib = runner.invoke(app, ["export", "--root", str(store), "--starred"])
    assert res_bib.exit_code == 0, res_bib.output
    assert "@article{lovelace2025epigenomic," in res_bib.output
    assert "babbage2025" not in res_bib.output

    # 2. RIS written to file via -o with --tag filter.
    ris_out = tmp_path / "out" / "refs.ris"
    res_ris = runner.invoke(
        app,
        [
            "export",
            "--root",
            str(store),
            "--format",
            "ris",
            "--tag",
            "classic",
            "-o",
            str(ris_out),
        ],
    )
    assert res_ris.exit_code == 0, res_ris.output
    assert ris_out.is_file()
    ris_text = ris_out.read_text(encoding="utf-8")
    assert "TI  - Analytical Engine Notes" in ris_text
    assert "Epigenomic Atlas" not in ris_text

    # 3. CSL-JSON from standalone --catalog with --keys file and --key repeatable flag.
    keys_file = tmp_path / "keys.txt"
    keys_file.write_text("# comment\n39637863\n", encoding="utf-8")
    res_csl = runner.invoke(
        app,
        [
            "export",
            "--catalog",
            str(catalog_path),
            "--format",
            "csl-json",
            "--keys",
            str(keys_file),
            "--key",
            "39637862",
        ],
    )
    assert res_csl.exit_code == 0, res_csl.output
    csl_items = json.loads(res_csl.output)
    assert [item["id"] for item in csl_items] == ["39637863", "39637862"]

    # 4. Collection filter works on --catalog.
    res_col = runner.invoke(
        app,
        [
            "export",
            "--catalog",
            str(catalog_path),
            "--format",
            "csl-json",
            "--collection",
            "core",
        ],
    )
    assert res_col.exit_code == 0, res_col.output
    assert [item["id"] for item in json.loads(res_col.output)] == ["39637862"]

    # 5. Invalid format and conflicting --root + --catalog exit with code 2.
    bad_fmt = runner.invoke(app, ["export", "--root", str(store), "--format", "xml"])
    assert bad_fmt.exit_code == 2

    both_sources = runner.invoke(
        app, ["export", "--root", str(store), "--catalog", str(catalog_path)]
    )
    assert both_sources.exit_code == 2


@pytest.mark.slow
def test_live_doi_lookup_and_citation_export(tmp_path: Path) -> None:
    from labpaper.acquire.http import HttpTransport, RateLimiter
    from labpaper.acquire.orchestrate import enrich_metadata
    from labpaper.acquire.pubmed import PubMed
    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    dois = (
        "10.1038/s41586-020-2649-2",
        "10.1038/s41586-021-03819-2",
    )
    today = dt.datetime.now(dt.UTC).date()
    store_root = init_store(tmp_path / "live-store", write_pointer=False)
    tables = PaperTables.load(store_root, today)
    for doi in dois:
        tables.put_paper(
            {
                "paper": doi,
                "doi": doi,
                "added": today,
                "priority": True,
            }
        )

    with HttpTransport() as transport:
        pubmed = PubMed(transport, RateLimiter(3.0))
        result = enrich_metadata(tables, today, pubmed=pubmed, openalex=None)

    assert result.pubmed_enriched == 2
    assert result.rekeyed == 2
    assert pubmed.traffic.bytes < 100_000

    tables.save(today, release_id="live-smoke-01", build_catalog=True)

    with PaperReader.open(store_root) as reader:
        papers = reader.list_papers()
        assert len(papers) == 2
        bib = export_citations(reader, fmt="bibtex")
        ris = export_citations(reader, fmt="ris")
        csl_raw = export_citations(reader, fmt="csl-json")

    assert bib.count("@article{") == 2
    assert bib.count("{") == bib.count("}")
    assert "@article{harris2020array," in bib
    for doi in dois:
        assert f"doi = {{{doi}}}" in bib
        assert f"DO  - {doi}" in ris

    ris_records = [block for block in ris.rstrip("\n").split("\n\n") if block.strip()]
    assert len(ris_records) == 2
    for rec in ris_records:
        lines = rec.splitlines()
        assert lines[0] == "TY  - JOUR"
        assert lines[-1] == "ER  - "

    csl_items = json.loads(csl_raw)
    assert len(csl_items) == 2
    exported_dois = {item["DOI"] for item in csl_items}
    assert exported_dois == set(dois)
    for item in csl_items:
        assert item["type"] == "article-journal"
        assert item["title"]
        assert item["container-title"]
        assert item["author"]
        assert item["PMID"].isdigit()
        assert item["issued"]["date-parts"][0][0] in {2020, 2021}
