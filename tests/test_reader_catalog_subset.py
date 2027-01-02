"""Behavior tests for PaperReader, text extraction, catalog.sqlite FTS5, and selective subsets."""

from __future__ import annotations

import builtins
import datetime as dt
import shutil
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from labpaper import (
    AuthorEntry,
    NotAStoreError,
    Paper,
    PaperFile,
    PaperInfo,
    PaperItem,
    PaperReader,
    StoreCorruptError,
    StoreNotConfiguredError,
    build_catalog,
    export_subset,
    extract_sections,
    jats_sections,
    new_local_key,
    open_paper_store,
    pdf_sections,
)
from labpaper.cli import app
from labpaper.errors import LabPaperError
from labpaper.store.catalog import open_catalog_connection
from labpaper.store.layout import CURRENT_HEAD, MARKER, RELEASES, ROOT_ENV, init_store
from labpaper.store.schemas import ATTEMPTS, FILES, read_table, write_table
from labpaper.store.tables import PaperTables
from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store


def _make_pdf_bytes(pages: list[str]) -> bytes:
    import pymupdf

    doc = pymupdf.open()
    try:
        for text in pages:
            page = doc.new_page()
            page.insert_text((72, 72), text, fontsize=11)
        return bytes(doc.tobytes())
    finally:
        doc.close()


def test_jats_sections_extracts_ordered_sections_and_strips_back_matter() -> None:
    xml = b"""<!DOCTYPE article PUBLIC "-//NLM//DTD JATS (Z39.96) Journal Archiving//EN" "JATS.dtd">
    <article>
      <front>
        <article-meta>
          <abstract>
            <p>Methylation   maps   across   <italic>cortical</italic> neurons.</p>
          </abstract>
        </article-meta>
      </front>
      <body>
        <sec id="s1">
          <title>Introduction</title>
          <p>Single-cell epigenomics reveals cell-type specificity.</p>
        </sec>
        <sec id="s2">
          <title>Results</title>
          <p>We profiled 50,000 nuclei.</p>
          <sec id="s2a">
            <title>Enhancer dynamics</title>
            <p>Distal elements shift during development.</p>
          </sec>
          <ref-list><title>Inline Refs</title><ref><mixed-citation>Should vanish</mixed-citation></ref></ref-list>
        </sec>
        <ack><p>Funding agency thanks should vanish.</p></ack>
        <fn-group><fn><p>Footnote should vanish.</p></fn></fn-group>
      </body>
      <back>
        <ref-list>
          <title>References</title>
          <ref id="r1"><mixed-citation>Smith et al. 2020 Nature</mixed-citation></ref>
        </ref-list>
      </back>
    </article>
    """
    sections = jats_sections(xml)
    assert [name for name, _ in sections] == ["Abstract", "Introduction", "Results"]
    assert sections[0][1] == "Methylation maps across cortical neurons."
    assert "Single-cell epigenomics" in sections[1][1]
    assert "50,000 nuclei" in sections[2][1]
    assert "Distal elements shift" in sections[2][1]
    combined = " ".join(text for _, text in sections)
    assert "Smith et al." not in combined
    assert "Should vanish" not in combined
    assert "Funding agency" not in combined
    assert "Footnote" not in combined

    # extract_sections prefers JATS XML over PDF without touching PDF bytes.
    assert extract_sections(xml_bytes=xml, pdf_bytes=b"not-a-pdf") == sections


def test_import_labpaper_does_not_load_pymupdf() -> None:
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, labpaper, labpaper.curation.verify; "
                "bad = [m for m in ('pymupdf', 'fitz', 'PIL', 'google.cloud.storage') "
                "if m in sys.modules]; "
                "assert not bad, f'eagerly imported: {bad}'; "
                "expected = {'LinkFeed', 'AccessionLinkFeed', 'FakeLinkFeed', 'StoreLifecycle', "
                "'LimsClient', 'ingest_upload', 'UploadResult', 'compact', 'CompactionResult', "
                "'migrate_local', 'migrate_gcs', 'MigrationReport', 'propose_author', "
                "'approve_author', 'AuthorDossier', 'StoreStatus', 'read_status', 'write_status', "
                "'maybe_alert_feishu', 'verify_asset', 'VerificationResult', "
                "'apply_merged_id_rewrites'}; "
                "missing = expected - set(labpaper.__all__); "
                "assert not missing, f'missing exports: {sorted(missing)}'"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0


def test_pdf_sections_strips_trailing_references_and_imports_pymupdf_lazily(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pdf_bytes = _make_pdf_bytes(
        [
            "Introduction\nTP53 governs cell cycle arrest after DNA damage.",
            "Discussion\nOur findings confirm pathway conservation.\n\n"
            "References\n1. Doe J (2020) Cell 180:1-10.\n2. Roe A (2021) Nature 590:2-9.",
        ]
    )
    sections = extract_sections(xml_bytes=None, pdf_bytes=pdf_bytes)
    assert len(sections) == 2
    combined = "\n".join(text for _, text in sections)
    assert "TP53 governs cell cycle arrest" in combined
    assert "pathway conservation" in combined
    assert "Doe J (2020)" not in combined
    assert "Roe A (2021)" not in combined

    # Missing pymupdf raises a clear error mentioning liulab-paper[pdf].
    real_import = builtins.__import__

    def block_pymupdf(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "pymupdf" or name.startswith("pymupdf."):
            raise ImportError("No module named 'pymupdf'")
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(sys.modules, "pymupdf", raising=False)
    monkeypatch.setattr(builtins, "__import__", block_pymupdf)
    with pytest.raises((LabPaperError, ImportError), match=r"liulab-paper\[pdf\]"):
        pdf_sections(pdf_bytes)


def test_build_catalog_creates_readonly_fts5_sqlite_without_attempts(tmp_path: Path) -> None:
    root = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Epigenomic Atlas of Cortical Neurons",
                journal="Nature",
                published=dt.date(2025, 2, 1),
                doi="10.1038/s41586-025-00001-x",
                pmcid="PMC12345678",
                abstract="Single-nucleus methylation profiling across brain regions.",
                authors=({"name": "Jane Doe", "affiliations": ["Salk Institute"]},),
                files=(TinyFile("xml", "39637862.xml", b"<article><p>Body</p></article>"),),
            )
        ],
        release_id="rel-cat-01",
    )
    # Also add a job-internal attempt row with an account secret and save a second release.
    tables = PaperTables.load(root, dt.date(2026, 4, 1))
    tables.attempt(
        {
            "paper": "39637862",
            "tier": "openalex",
            "date": dt.date(2026, 4, 1),
            "account": "secret-bot@example.org",
            "outcome": "fetched",
        }
    )
    tables.save(dt.date(2026, 4, 1), release_id="rel-cat-02")

    rdir = root / RELEASES / "rel-cat-02"
    db_path = build_catalog(rdir)
    assert db_path == rdir / "catalog.sqlite"
    assert db_path.is_file()

    conn = open_catalog_connection(db_path)
    try:
        meta = conn.execute("SELECT release_id, created_at FROM meta").fetchone()
        assert meta is not None
        assert meta["release_id"] == "rel-cat-02"
        assert meta["created_at"]

        table_names = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
            ).fetchall()
        }
        assert "papers" in table_names
        assert "papers_fts" in table_names
        assert "attempts" not in table_names

        hits = conn.execute(
            "SELECT paper FROM papers_fts WHERE papers_fts MATCH ?",
            ("methylation AND Doe",),
        ).fetchall()
        assert [row["paper"] for row in hits] == ["39637862"]

        # Read-only immutable connection must reject any write.
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("DELETE FROM papers")
    finally:
        conn.close()


def test_paper_reader_open_distinguishes_unconfigured_non_store_and_corrupt_stores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(ROOT_ENV, raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "empty-xdg"))

    with pytest.raises(StoreNotConfiguredError):
        open_paper_store()

    empty_dir = tmp_path / "not-a-store"
    empty_dir.mkdir()
    with pytest.raises(NotAStoreError):
        PaperReader.open(empty_dir)

    # Initialized store with no release yet -> StoreCorruptError.
    unpopulated = init_store(tmp_path / "unpopulated")
    with pytest.raises(StoreCorruptError):
        PaperReader.open(unpopulated)

    # Corrupt head.json -> StoreCorruptError.
    corrupt_head = build_tiny_store(tmp_path / "corrupt-head", [TinyPaper(key="39637862")])
    (corrupt_head / CURRENT_HEAD).write_text("{bad json", encoding="utf-8")
    with pytest.raises(StoreCorruptError):
        PaperReader.open(corrupt_head)

    # Corrupt labpaper.toml -> StoreCorruptError.
    corrupt_marker = build_tiny_store(tmp_path / "corrupt-marker", [TinyPaper(key="39637862")])
    (corrupt_marker / MARKER).write_text("format_version = [unclosed", encoding="utf-8")
    with pytest.raises(StoreCorruptError):
        PaperReader.open(corrupt_marker)

    # Missing release directory referenced by head.json -> StoreCorruptError.
    missing_rel = build_tiny_store(
        tmp_path / "missing-rel", [TinyPaper(key="39637862")], release_id="rel-gone"
    )
    shutil.rmtree(missing_rel / RELEASES / "rel-gone")
    with pytest.raises(StoreCorruptError):
        PaperReader.open(missing_rel)


def test_paper_reader_uniform_lookup_and_sections_xml_and_pdf_fallback(tmp_path: Path) -> None:
    local = new_local_key()
    xml_body = (
        b"<article><front><article-meta><abstract><p>XML abstract.</p></abstract>"
        b"</article-meta></front><body><sec><title>Methods</title><p>ChIP-seq protocol.</p></sec>"
        b"</body><back><ref-list><ref><mixed-citation>Ref 1</mixed-citation></ref></ref-list>"
        b"</back></article>"
    )
    pdf_body = _make_pdf_bytes(
        [
            "Summary\nPDF-only study of enhancer chromatin.",
            "Results\nValidated across 12 donors.\n\nLiterature Cited\n1. Old Ref 2019.",
        ]
    )
    root = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Primary PMID Study",
                journal="Cell",
                published=dt.date(2025, 3, 1),
                doi="10.1016/j.cell.2025.01.001",
                other_dois=("10.1101/2024.06.01.111111",),
                pmcid="PMC9999999",
                abstract="XML abstract.",
                authors=({"name": "Alice Chen", "affiliations": ["Salk"]},),
                files=(
                    TinyFile("xml", "39637862.xml", xml_body),
                    TinyFile("pdf", "39637862.pdf", b"%PDF-not-used"),
                ),
            ),
            TinyPaper(
                key="10.1101/2025.02.02.222222",
                title="Preprint PDF Only",
                files=(TinyFile("pdf", "10.1101%2F2025.02.02.222222.pdf", pdf_body),),
            ),
            TinyPaper(key=local, title="Local Draft Manuscript"),
        ],
    )

    with open_paper_store(root) as reader:
        assert reader.release_id == "tiny-0001"
        assert reader.root == root

        by_pmid = reader.paper("PMID:39637862")
        by_doi = reader.paper("https://doi.org/10.1016/J.CELL.2025.01.001")
        by_alias = reader.paper("doi:10.1101/2024.06.01.111111")
        by_local = reader.paper(local.lower())

        assert isinstance(by_pmid, Paper)
        assert by_pmid == by_doi == by_alias
        assert by_pmid.key == "39637862"
        assert by_pmid.pmid == 39637862
        assert by_pmid.other_dois == ("10.1101/2024.06.01.111111",)
        assert isinstance(by_pmid.info, PaperInfo)
        assert by_pmid.info.authors == (AuthorEntry(name="Alice Chen", affiliations=("Salk",)),)
        assert by_local is not None
        assert by_local.key == local
        assert reader.paper("10.1101/missing.paper") is None

        batch = reader.papers(["PMID:39637862", "10.1101/2024.06.01.111111", local, "99999999"])
        assert set(batch) == {"39637862", "10.1101/2024.06.01.111111", local}
        assert batch["10.1101/2024.06.01.111111"].key == "39637862"

        # Transparent zstd decompression on PaperFile.open() / read_bytes().
        xml_file = next(f for f in by_pmid.files if f.kind == "xml")
        assert isinstance(xml_file, PaperFile)
        assert xml_file.read_bytes() == xml_body
        with xml_file.open() as fh:
            assert fh.read() == xml_body

        # JATS XML priority when both XML and PDF exist.
        xml_secs = reader.sections("PMID:39637862")
        assert [s for s, _ in xml_secs] == ["Abstract", "Methods"]
        assert "ChIP-seq protocol." in xml_secs[1][1]

        # PDF fallback when XML is absent, stripping Literature Cited.
        pdf_secs = reader.sections("10.1101/2025.02.02.222222")
        combined_pdf = "\n".join(t for _, t in pdf_secs)
        assert "enhancer chromatin" in combined_pdf
        assert "Validated across 12 donors" in combined_pdf
        assert "Old Ref 2019" not in combined_pdf


def test_paper_reader_asset_queries_figures_supplements_and_lost_items(tmp_path: Path) -> None:
    root = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Curated Priority Paper",
                priority=True,
                files=(
                    TinyFile("figure", "Fig1.png", b"\x89PNG\r\n\x1a\nfig1", state="held"),
                    TinyFile("figure", "Fig1_old.jpg", b"\xff\xd8\xffold", state="superseded"),
                    TinyFile("supplement", "TableS1.csv", b"a,b\n1,2\n", state="held"),
                ),
            ),
            TinyPaper(key="39637863", title="Second Paper"),
        ],
        release_id="rel-assets-1",
    )
    tables = PaperTables.load(root, dt.date(2026, 4, 1))
    tables.put_item(
        {
            "paper": "39637862",
            "item_id": "fig_1",
            "item_type": "main_fig",
            "label": "Figure 1",
            "state": "held",
        }
    )
    tables.put_item(
        {
            "paper": "39637862",
            "item_id": "supp_table_1",
            "item_type": "supp_table",
            "label": "Table S1",
            "state": "lost",
            "href": "TableS1.xlsx",
            "note": "http_404",
        }
    )
    tables.put_item(
        {
            "paper": "39637863",
            "item_id": "ext_1",
            "item_type": "extended_data",
            "label": "Extended Data Fig 1",
            "state": "lost",
            "href": "ExtFig1.png",
            "note": "bot_block_html",
        }
    )
    tables.save(dt.date(2026, 4, 1), release_id="rel-assets-2")

    with PaperReader.open(root) as reader:
        figs = reader.figures("39637862")
        assert [f.name for f in figs] == ["Fig1.png"]
        supps = reader.supplements("39637862")
        assert [f.name for f in supps] == ["TableS1.csv"]
        assert supps[0].read_bytes() == b"a,b\n1,2\n"

        lost_one = reader.lost_items("39637862")
        assert len(lost_one) == 1
        assert isinstance(lost_one[0], PaperItem)
        assert lost_one[0].item_id == "supp_table_1"
        assert lost_one[0].reason == "http_404"
        assert lost_one[0].expected_name == "TableS1.xlsx"

        lost_all = reader.lost_items()
        assert [(item.paper, item.item_id) for item in lost_all] == [
            ("39637862", "supp_table_1"),
            ("39637863", "ext_1"),
        ]


def test_paper_reader_32_threads_lock_free_pinned_release_during_new_release_swap(
    tmp_path: Path,
) -> None:
    root = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Release One Title",
                abstract="Original methylation findings.",
                files=(
                    TinyFile("xml", "39637862.xml", b"<article><body><p>V1</p></body></article>"),
                ),
            )
        ],
        release_id="rel-001",
    )

    with PaperReader.open(root) as pinned:
        assert pinned.release_id == "rel-001"

        # Publish a newer release concurrently while 32 threads hammer the pinned reader.
        def _worker(_idx: int) -> tuple[str, str, list[tuple[str, str]]]:
            p = pinned.paper("39637862")
            assert p is not None
            assert p.info is not None
            assert pinned.paper("99990001") is None
            hits = pinned.search("methylation")
            assert [h.key for h in hits] == ["39637862"]
            return pinned.release_id, p.info.title or "", pinned.sections("39637862")

        with ThreadPoolExecutor(max_workers=32) as pool:
            futures = [pool.submit(_worker, i) for i in range(32)]

            tables = PaperTables.load(root, dt.date(2026, 4, 2))
            tables.put_info({"paper": "39637862", "pmid": 39637862, "title": "Release Two Title"})
            tables.add_paper({"paper": "99990001", "pmid": 99990001, "status": "fetched"})
            tables.save(dt.date(2026, 4, 2), release_id="rel-002")

            results = [fut.result() for fut in futures]

        assert len(results) == 32
        assert all(rel == "rel-001" and title == "Release One Title" for rel, title, _ in results)
        assert all(secs == [("Body", "V1")] for _, _, secs in results)

    # A fresh reader picks up the newly published release.
    with PaperReader.open(root) as latest:
        assert latest.release_id == "rel-002"
        p = latest.paper("39637862")
        assert p is not None
        assert p.info is not None
        assert p.info.title == "Release Two Title"
        assert latest.paper("99990001") is not None


def test_paper_reader_open_catalog_serves_fts5_search_and_metadata_without_parquet_or_files(
    tmp_path: Path,
) -> None:
    root = build_tiny_store(
        tmp_path / "store",
        [
            TinyPaper(
                key="39637862",
                title="Chromatin Looping in Striatal Neurons",
                journal="Science",
                published=dt.date(2025, 4, 10),
                doi="10.1126/science.abc1234",
                other_dois=("10.1101/2024.10.01.555555",),
                abstract="Hi-C and snmC-seq reveal cell-type-specific loops.",
                authors=({"name": "Joseph R. Ecker", "affiliations": ["Salk Institute"]},),
                files=(
                    TinyFile("figure", "Fig1.png", b"\x89PNG\r\n\x1a\nfig", state="held"),
                    TinyFile("supplement", "TableS1.xlsx", b"PK\x03\x04", state="held"),
                ),
            )
        ],
        release_id="rel-lims-01",
    )
    tables = PaperTables.load(root, dt.date(2026, 4, 10))
    tables.put_item(
        {
            "paper": "39637862",
            "item_id": "supp_table_2",
            "item_type": "supp_table",
            "label": "Table S2",
            "state": "lost",
            "note": "missing_on_publisher",
        }
    )
    tables.save(dt.date(2026, 4, 10), release_id="rel-lims-02")
    built_db = build_catalog(root / RELEASES / "rel-lims-02")

    # Copy ONLY catalog.sqlite into an isolated folder with zero Parquet or papers/ files.
    isolated_dir = tmp_path / "lims-vm"
    isolated_dir.mkdir()
    isolated_db = isolated_dir / "catalog.sqlite"
    shutil.copy2(built_db, isolated_db)

    with PaperReader.open_catalog(isolated_db) as reader:
        assert reader.release_id == "rel-lims-02"
        assert reader.root is None

        hits = reader.search("snmC-seq Ecker")
        assert [p.key for p in hits] == ["39637862"]
        assert reader.search("10.1126/science.abc1234")[0].key == "39637862"

        p = reader.paper("10.1101/2024.10.01.555555")
        assert p is not None
        assert p.key == "39637862"
        assert [f.name for f in reader.figures("39637862")] == ["Fig1.png"]
        assert [f.name for f in reader.supplements("39637862")] == ["TableS1.xlsx"]
        assert [i.item_id for i in reader.lost_items()] == ["supp_table_2"]

        # Opening a physical file in catalog-only mode raises FileNotFoundError cleanly.
        with pytest.raises(FileNotFoundError):
            reader.figures("39637862")[0].open()


def test_export_subset_and_cli_cuts_store_strips_secrets_and_builds_portable_release(
    tmp_path: Path,
) -> None:
    local = new_local_key()
    source = tmp_path / "source"
    init_store(
        source,
        settings={"account": "secret@example.org", "remote": "gs://private-bucket/papers"},
    )
    build_tiny_store(
        source,
        [
            TinyPaper(
                key="39637862",
                title="Included PMID Paper",
                doi="10.1038/s41586-025-00001-x",
                other_dois=("10.1101/2024.08.01.777777",),
                files=(
                    TinyFile("xml", "39637862.xml", b"<article><body><p>Kept</p></body></article>"),
                ),
            ),
            TinyPaper(
                key="10.1101/2025.01.01.888888",
                title="Excluded Preprint",
                files=(TinyFile("xml", "excluded.xml", b"<article><p>Dropped</p></article>"),),
            ),
            TinyPaper(
                key=local,
                title="Included Local Draft",
                files=(TinyFile("supplement", "notes.txt", b"local supplement"),),
            ),
        ],
        release_id="rel-src-1",
        build_sqlite=False,
    )
    tables = PaperTables.load(source, dt.date(2026, 4, 15))
    tables.attempt(
        {
            "paper": "39637862",
            "tier": "openalex",
            "date": dt.date(2026, 4, 15),
            "account": "secret@example.org",
            "outcome": "fetched",
        }
    )
    tables.append_audit(
        {
            "timestamp": "2026-04-15T10:00:00Z",
            "actor": "alice",
            "role": "lims",
            "site": "lims",
            "target_table": "files",
            "target_key": "39637862:figure:fig1.png",
            "action": "ingest_upload",
        }
    )
    tables.append_audit(
        {
            "timestamp": "2026-04-15T10:01:00Z",
            "actor": "alice",
            "role": "curator",
            "site": "local",
            "target_table": "curation_notes",
            "target_key": "39637862/tag:epigenomics",
            "action": "add_tag",
        }
    )
    tables.append_audit(
        {
            "timestamp": "2026-04-15T10:02:00Z",
            "actor": "alice",
            "role": "lims",
            "site": "lims",
            "target_table": "files",
            "target_key": "10.1101/2025.01.01.888888:figure:other.png",
            "action": "ingest_upload",
        }
    )
    tables.save(dt.date(2026, 4, 15), release_id="rel-src-2")

    target = tmp_path / "portable"
    new_rel = export_subset(source, target, ["doi:10.1101/2024.08.01.777777", local])
    assert new_rel
    assert (target / RELEASES / new_rel / "catalog.sqlite").is_file()

    # Secrets stripped from both labpaper.toml and attempts.parquet.
    marker_text = (target / MARKER).read_text(encoding="utf-8")
    assert "secret@example.org" not in marker_text
    assert "private-bucket" not in marker_text
    attempts_rows = read_table(target / RELEASES / new_rel, ATTEMPTS)
    assert len(attempts_rows) == 1
    assert attempts_rows[0]["account"] is None

    from labpaper.store.schemas import CURATION_AUDIT

    audit_keys = {r["target_key"] for r in read_table(target / RELEASES / new_rel, CURATION_AUDIT)}
    assert audit_keys == {"39637862:figure:fig1.png", "39637862/tag:epigenomics"}

    with PaperReader.open(target) as reader:
        assert reader.release_id == new_rel
        assert reader.paper("39637862") is not None
        assert reader.paper(local) is not None
        assert reader.paper("10.1101/2025.01.01.888888") is None
        assert reader.sections("39637862") == [("Body", "Kept")]
        assert reader.supplements(local)[0].read_bytes() == b"local supplement"

    # Excluded paper's files were not copied.
    copied_files = list((target / "papers").rglob("*"))
    assert all("excluded" not in p.name for p in copied_files)

    # CLI `labpaper subset` works with --keys file and repeatable --key.
    keys_file = tmp_path / "keys.txt"
    keys_file.write_text("# comment\nPMID:39637862\n\n", encoding="utf-8")
    cli_target = tmp_path / "cli-portable"
    result = CliRunner().invoke(
        app,
        [
            "subset",
            "--from",
            str(source),
            "--to",
            str(cli_target),
            "--keys",
            str(keys_file),
            "--key",
            local,
        ],
    )
    assert result.exit_code == 0, result.output
    cli_rel = result.output.strip()
    with PaperReader.open(cli_target) as cli_reader:
        assert cli_reader.release_id == cli_rel
        assert cli_reader.paper("39637862") is not None
        assert cli_reader.paper(local) is not None
        assert cli_reader.paper("10.1101/2025.01.01.888888") is None


def test_export_subset_rejects_path_traversal_outside_papers(tmp_path: Path) -> None:
    secret_file = tmp_path / "outside-secret.txt"
    secret_file.write_text("top secret", encoding="utf-8")

    for bad_path in ("../outside-secret.txt", "papers/../../outside-secret.txt", str(secret_file)):
        source = build_tiny_store(
            tmp_path / f"src-{abs(hash(bad_path))}",
            [TinyPaper(key="39637862", title="Bad Path Paper")],
            release_id="rel-bad",
            build_sqlite=False,
        )
        rdir = source / RELEASES / "rel-bad"
        write_table(
            rdir,
            FILES,
            [
                {
                    "paper": "39637862",
                    "kind": "supplement",
                    "name": "evil.txt",
                    "path": bad_path,
                    "state": "held",
                }
            ],
        )
        target = tmp_path / f"dst-{abs(hash(bad_path))}"
        with pytest.raises(StoreCorruptError, match="papers/"):
            export_subset(source, target, ["39637862"])
        assert not (target / "outside-secret.txt").exists()


def test_build_catalog_streams_multi_row_group_tables_and_deduplicates_fts_authors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    import labpaper.store.catalog as catalog_mod
    from labpaper.store.schemas import PAPER_AUTHORS, PAPER_INFO, PAPERS, whole_row

    rdir = tmp_path / "rel-stream-01"
    rdir.mkdir()

    paper_rows = [
        whole_row(
            PAPERS,
            {
                "paper": f"4000000{i}",
                "pmid": 40000000 + i if i != 3 else None,
                "doi": f"10.1000/p{i}" if i != 4 else None,
                "pmcid": f"PMC40000{i}" if i == 1 else None,
                "status": "fetched",
            },
        )
        for i in range(6)
    ]
    info_rows = [
        whole_row(
            PAPER_INFO,
            {
                "paper": f"4000000{i}",
                "pmid": 40000000 + i,
                "doi": f"10.1000/info-{i}",
                "pmcid": f"PMC90000{i}",
                "title": f"Chromatin Paper {i}",
                "journal": "Nature",
                "abstract": f"UniqueToken{i} epigenomic study",
                "authors": [{"name": "Alice Shared", "affiliations": ["Salk"]}],
            },
        )
        for i in range(5)  # omit paper 5 to verify LEFT JOIN without paper_info
    ]
    author_rows = [
        whole_row(
            PAPER_AUTHORS,
            {
                "paper": "39999999",  # orphan before first paper
                "position": 1,
                "display_name": "Orphan Author",
            },
        ),
        whole_row(
            PAPER_AUTHORS,
            {
                "paper": "40000000",
                "position": 1,
                "display_name": "Alice Shared",  # duplicates paper_info.authors
            },
        ),
        whole_row(
            PAPER_AUTHORS,
            {
                "paper": "40000000",
                "position": 2,
                "display_name": "Bob Byline",
            },
        ),
        whole_row(
            PAPER_AUTHORS,
            {
                "paper": "40000005",
                "position": 1,
                "display_name": "Solo Byline",
            },
        ),
    ]
    file_rows = [
        whole_row(
            FILES,
            {
                "paper": f"4000000{i}",
                "kind": "xml",
                "name": f"4000000{i}.xml",
                "path": f"papers/40000nnn/4000000{i}/4000000{i}.xml.zst",
                "state": "held",
            },
        )
        for i in range(6)
    ]

    for spec, rows in (
        (PAPERS, paper_rows),
        (PAPER_INFO, info_rows),
        (PAPER_AUTHORS, author_rows),
        (FILES, file_rows),
    ):
        pq.write_table(
            pa.Table.from_pylist(rows, schema=spec.schema),
            spec.path(rdir),
            row_group_size=2,
            compression="zstd",
        )

    monkeypatch.setattr(catalog_mod, "_CATALOG_BATCH_SIZE", 2)
    db_path = build_catalog(rdir)
    conn = open_catalog_connection(db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM papers").fetchone()[0] == 6
        assert conn.execute("SELECT COUNT(*) FROM files").fetchone()[0] == 6
        assert conn.execute("SELECT COUNT(*) FROM papers_fts").fetchone()[0] == 6

        row0 = conn.execute(
            "SELECT authors_text FROM papers_fts WHERE paper = '40000000'"
        ).fetchone()
        assert row0 is not None
        assert row0["authors_text"] == "Alice Shared; Bob Byline"

        # Paper 3 fell back to paper_info.pmid, paper 4 fell back to paper_info.doi.
        row3 = conn.execute("SELECT pmid FROM papers_fts WHERE paper = '40000003'").fetchone()
        assert row3 is not None
        assert row3["pmid"] == "40000003"
        row4 = conn.execute("SELECT doi FROM papers_fts WHERE paper = '40000004'").fetchone()
        assert row4 is not None
        assert row4["doi"] == "10.1000/info-4"

        # Paper 5 has no paper_info row, yet its paper_authors byline is indexed.
        hits_solo = conn.execute(
            "SELECT paper FROM papers_fts WHERE papers_fts MATCH ?", ("Solo",)
        ).fetchall()
        assert [r["paper"] for r in hits_solo] == ["40000005"]

        # Orphan author was ignored; search for it returns nothing.
        assert (
            conn.execute(
                "SELECT paper FROM papers_fts WHERE papers_fts MATCH ?", ("Orphan",)
            ).fetchall()
            == []
        )
    finally:
        conn.close()
