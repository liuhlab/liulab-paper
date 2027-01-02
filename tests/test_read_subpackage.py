"""Tests for the lean ``labpaper.read`` subpackage (reader, text, subset)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from labpaper.read.text import extract_sections, jats_sections


def test_jats_sections_parses_doctype_declarations_with_fallback() -> None:
    # PUBLIC DOCTYPE without a system identifier raises ET.ParseError in stdlib expat
    # unless the DOCTYPE fallback strips it before retrying.
    xml_public_only = (
        b'<!DOCTYPE article PUBLIC "-//NLM//DTD JATS (Z39.96) Journal Archiving//EN">\n'
        b"<article>"
        b"<front><article-meta><abstract><p>Abstract text here.</p></abstract></article-meta></front>"
        b"<body><sec><title>Methods</title><p>Assay steps.</p></sec></body>"
        b"<back><ref-list><ref><mixed-citation>Ref 1</mixed-citation></ref></ref-list></back>"
        b"</article>"
    )
    sections = jats_sections(xml_public_only)
    assert sections == [("Abstract", "Abstract text here."), ("Methods", "Assay steps.")]
    assert extract_sections(xml_bytes=xml_public_only, pdf_bytes=b"not-a-pdf") == sections

    # Internal DTD subset containing nested '>' characters and str input also parses cleanly.
    xml_internal_dtd = (
        '<!DOCTYPE article PUBLIC "-//NLM//DTD JATS//EN" [<!ENTITY bad>]>\n'
        "<article><body><sec><title>Results</title><p>Observed signal.</p></sec></body></article>"
    )
    assert jats_sections(xml_internal_dtd) == [("Results", "Observed signal.")]

    # Unrecoverable broken XML still returns an empty list rather than raising.
    assert jats_sections(b"<article><body><p>unclosed") == []


def test_export_subset_writes_canonical_release_head_with_catalog_flag(tmp_path: Path) -> None:
    from labpaper.read.reader import PaperReader
    from labpaper.read.subset import export_subset
    from labpaper.store.catalog import CATALOG_FILENAME
    from labpaper.store.release import read_head
    from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store

    source = build_tiny_store(
        tmp_path / "source",
        [
            TinyPaper(
                key="39637862",
                title="Epigenomic Atlas of Cortical Neurons",
                abstract="Single-nucleus methylation maps across cortex.",
                files=(
                    TinyFile(
                        "xml",
                        "39637862.xml",
                        b"<article><body><p>Methylation data.</p></body></article>",
                    ),
                ),
            )
        ],
        release_id="rel-src-01",
        build_sqlite=False,
    )

    dst = tmp_path / "subset"
    rel_cat = export_subset(source, dst, ["39637862"], build_sqlite=True)
    head_cat = read_head(dst)
    assert head_cat is not None
    assert head_cat.release_id == rel_cat
    assert head_cat.previous_release_id is None
    assert head_cat.manifest == f"releases/{rel_cat}/manifest.parquet"
    expected_catalog = f"releases/{rel_cat}/{CATALOG_FILENAME}"
    assert head_cat.catalog == expected_catalog
    assert head_cat.counts == {"fetched": {"": 1}}
    assert (dst / expected_catalog).is_file()

    with PaperReader.open(dst) as reader:
        assert reader.release_id == rel_cat
        assert [p.key for p in reader.search("methylation")] == ["39637862"]

    rel_no_cat = export_subset(source, dst, ["39637862"], build_sqlite=False)
    head_no_cat = read_head(dst)
    assert head_no_cat is not None
    assert head_no_cat.release_id == rel_no_cat
    assert head_no_cat.previous_release_id == rel_cat
    assert head_no_cat.catalog is None
    assert "catalog" not in head_no_cat.to_dict()
    assert not (dst / "releases" / rel_no_cat / CATALOG_FILENAME).exists()

    with PaperReader.open(dst) as reader:
        assert reader.release_id == rel_no_cat
        found = reader.paper("39637862")
        assert found is not None
        assert found.info is not None
        assert found.info.title == "Epigenomic Atlas of Cortical Neurons"
        assert [p.key for p in reader.search("methylation")] == ["39637862"]


def test_export_subset_selects_papers_via_doi_and_alias_dois_and_preserves_reader_lookup(
    tmp_path: Path,
) -> None:
    from labpaper.read import PaperReader, export_subset
    from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store

    source = build_tiny_store(
        tmp_path / "source",
        [
            TinyPaper(
                key="39637862",
                title="Primary Published Study",
                doi="10.1038/s41586-025-00001-x",
                other_dois=("10.1101/2024.06.01.111111", "10.1101/2024.05.01.000000"),
                files=(
                    TinyFile(
                        "xml",
                        "39637862.xml",
                        b"<article><body><p>Primary body.</p></body></article>",
                    ),
                ),
            ),
            TinyPaper(
                key="10.1101/2025.02.02.222222",
                title="Standalone Preprint",
                doi="10.1101/2025.02.02.222222",
            ),
            TinyPaper(
                key="39637863",
                title="Excluded Paper",
                doi="10.1038/s41586-025-99999-z",
            ),
        ],
        release_id="rel-alias-src",
        build_sqlite=False,
    )

    target = tmp_path / "alias-subset"
    rel_id = export_subset(
        source,
        target,
        [
            "https://doi.org/10.1101/2024.06.01.111111",
            "DOI:10.1101/2025.02.02.222222",
            "10.1101/missing.999999",
        ],
    )

    with PaperReader.open(target) as reader:
        assert reader.release_id == rel_id
        by_pmid = reader.paper("39637862")
        by_primary_doi = reader.paper("10.1038/S41586-025-00001-X")
        by_second_alias = reader.paper("doi:10.1101/2024.05.01.000000")
        assert by_pmid is not None
        assert by_pmid == by_primary_doi == by_second_alias
        assert reader.sections("10.1101/2024.06.01.111111") == [("Body", "Primary body.")]

        preprint = reader.paper("10.1101/2025.02.02.222222")
        assert preprint is not None
        assert preprint.key == "10.1101/2025.02.02.222222"

        assert reader.paper("39637863") is None


def test_import_read_subpackage_does_not_load_typer_gcs_or_pymupdf() -> None:
    # Seed a bare ``labpaper`` package entry via find_spec so the probe isolates
    # ``labpaper.read``'s own transitive import closure independently of root ``__init__.py``.
    code = (
        "import importlib.util, sys, types; "
        "spec = importlib.util.find_spec('labpaper'); "
        "assert spec is not None and spec.submodule_search_locations; "
        "pkg = types.ModuleType('labpaper'); "
        "pkg.__path__ = list(spec.submodule_search_locations); "
        "sys.modules['labpaper'] = pkg; "
        "import labpaper.read, labpaper.read.reader, labpaper.read.text, labpaper.read.subset; "
        "forbidden = ('typer', 'google.cloud.storage', 'google.cloud', 'pymupdf', 'fitz', 'PIL'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'labpaper.read eagerly imported: {loaded}'; "
        "expected = {'AuthorEntry', 'Paper', 'PaperFile', 'PaperInfo', 'PaperItem', "
        "'PaperReader', 'PdfDependencyError', 'export_subset', 'extract_sections', "
        "'jats_sections', 'open_paper_store', 'pdf_sections'}; "
        "missing = expected - set(labpaper.read.__all__); "
        "assert not missing, f'missing labpaper.read exports: {sorted(missing)}'"
    )
    probe = subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0
