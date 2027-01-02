"""Tests for zero-redownload in-place migration from legacy ``liulab-data`` paper stores."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import zstandard
from typer.testing import CliRunner

from _fake_gcs import FakeGcsBackend
from labpaper.cli import app
from labpaper.errors import PreconditionFailedError
from labpaper.read.reader import PaperReader
from labpaper.store.layout import CURRENT_HEAD, MARKER, RELEASES
from labpaper.store.schemas import (
    ATTEMPTS,
    AUTHORS_T1,
    FILES,
    MANIFEST,
    PAPER_AUTHORS,
    PAPER_INFO,
    PAPER_SOURCES,
    PAPERS,
    read_table,
)
from labpaper.sync.migrate import MigrationError, MigrationReport, migrate_gcs, migrate_local

# Exact legacy liulab-data Parquet schemas (17-col papers, 10-col paper_info,
# 13-col files, 6-col attempts, 4-col .copied-files.parquet).
_LEGACY_PAPERS_SCHEMA = pa.schema(
    [
        pa.field("paper", pa.string(), nullable=False),
        ("pmid", pa.int64()),
        ("pmcid", pa.string()),
        ("doi", pa.string()),
        ("other_dois", pa.list_(pa.string())),
        ("openalex", pa.string()),
        ("published", pa.date32()),
        ("status", pa.string()),
        ("reason", pa.string()),
        ("xml_tier", pa.string()),
        ("pdf_tier", pa.string()),
        ("added", pa.date32()),
        ("looked_up", pa.date32()),
        ("work_type", pa.string()),
        ("openalex_pdf", pa.bool_()),
        ("host_pdf_urls", pa.list_(pa.string())),
        ("retracted", pa.bool_()),
    ]
)

_LEGACY_AUTHOR = pa.struct([("name", pa.string()), ("affiliations", pa.list_(pa.string()))])

_LEGACY_PAPER_INFO_SCHEMA = pa.schema(
    [
        pa.field("paper", pa.string(), nullable=False),
        ("pmid", pa.int64()),
        ("pmcid", pa.string()),
        ("doi", pa.string()),
        ("title", pa.string()),
        ("journal", pa.string()),
        ("published", pa.date32()),
        ("authors", pa.list_(_LEGACY_AUTHOR)),
        ("abstract", pa.string()),
        ("publication_type", pa.list_(pa.string())),
    ]
)

_LEGACY_FILES_SCHEMA = pa.schema(
    [
        pa.field("paper", pa.string(), nullable=False),
        ("kind", pa.string()),
        ("name", pa.string()),
        ("path", pa.string()),
        ("size", pa.int64()),
        ("md5", pa.string()),
        ("url", pa.string()),
        ("tier", pa.string()),
        ("label", pa.string()),
        ("caption", pa.string()),
        ("fetched", pa.date32()),
        ("gone", pa.date32()),
        ("etag", pa.string()),
    ]
)

_LEGACY_ATTEMPTS_SCHEMA = pa.schema(
    [
        pa.field("paper", pa.string(), nullable=False),
        ("tier", pa.string()),
        ("date", pa.date32()),
        ("account", pa.string()),
        ("outcome", pa.string()),
        ("detail", pa.string()),
    ]
)

_LEGACY_COPIED_SCHEMA = pa.schema(
    [
        ("path", pa.string()),
        ("md5", pa.string()),
        ("size", pa.int64()),
        ("fetched", pa.date32()),
    ]
)

_SAMPLE_XML = (
    b"<article><front><article-meta><title-group>"
    b"<article-title>Chromatin Atlas</article-title>"
    b"</title-group></article-meta></front>"
    b"<body><sec><title>Results</title><p>Epigenomic map of mouse cortex.</p></sec></body>"
    b"</article>"
)
_SAMPLE_PDF = b"%PDF-1.4\n1 0 obj <<>> endobj\ntrailer <<>>\n%%EOF\n"


def _md5_hex(data: bytes) -> str:
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def _write_pq(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path, compression="zstd", compression_level=3)


def _build_legacy_store(
    root: Path,
    *,
    include_copied: bool = True,
    include_attempts: bool = True,
    copied_override: list[dict[str, Any]] | None = None,
) -> dict[str, Path]:
    """Create a synthetic legacy ``liulab-data`` paper store with PMID + DOI rows and files."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "labdata-papers.toml").write_text(
        'format_version = 1\ncopy_to = "gcs:legacy-bucket/papers"\ndrive_remote = ""\n',
        encoding="utf-8",
    )

    xml_rel = "papers/39637nnn/39637862/39637862.xml.zst"
    pdf_rel = "papers/doi/10.1101%2F2024.01.15.575678/10.1101%2F2024.01.15.575678.pdf"

    xml_path = root / xml_rel
    xml_path.parent.mkdir(parents=True, exist_ok=True)
    xml_path.write_bytes(zstandard.ZstdCompressor(level=10).compress(_SAMPLE_XML))

    pdf_path = root / pdf_rel
    pdf_path.parent.mkdir(parents=True, exist_ok=True)
    pdf_path.write_bytes(_SAMPLE_PDF)

    added_day = dt.date(2025, 11, 5)
    pub_pmid = dt.date(2024, 12, 1)
    pub_doi = dt.date(2024, 1, 15)

    papers_rows = [
        {
            "paper": "39637862",
            "pmid": 39637862,
            "pmcid": "PMC11654321",
            "doi": "10.1038/s41586-024-00001-x",
            "other_dois": None,
            "openalex": "W4400000001",
            "published": pub_pmid,
            "status": "fetched",
            "reason": None,
            "xml_tier": "pmc",
            "pdf_tier": None,
            "added": added_day,
            "looked_up": added_day,
            "work_type": "article",
            "openalex_pdf": True,
            "host_pdf_urls": None,
            "retracted": False,
        },
        {
            "paper": "10.1101/2024.01.15.575678",
            "pmid": None,
            "pmcid": None,
            "doi": "10.1101/2024.01.15.575678",
            "other_dois": ["10.1101/2024.01.15.575678v1"],
            "openalex": "W4400000002",
            "published": pub_doi,
            "status": "fetched",
            "reason": None,
            "xml_tier": None,
            "pdf_tier": "host",
            "added": added_day,
            "looked_up": added_day,
            "work_type": "preprint",
            "openalex_pdf": False,
            "host_pdf_urls": ["https://example.org/preprint.pdf"],
            "retracted": False,
        },
    ]

    info_rows = [
        {
            "paper": "39637862",
            "pmid": 39637862,
            "pmcid": "PMC11654321",
            "doi": "10.1038/s41586-024-00001-x",
            "title": "Chromatin Atlas of Mammalian Cortex",
            "journal": "Nature",
            "published": pub_pmid,
            "authors": [
                {"name": "Jane Doe", "affiliations": ["Salk Institute"]},
                {"name": "John Smith", "affiliations": ["Harvard Medical School"]},
            ],
            "abstract": "Single-cell methylome atlas across cortical cell types.",
            "publication_type": ["Journal Article"],
        },
        {
            "paper": "10.1101/2024.01.15.575678",
            "pmid": None,
            "pmcid": None,
            "doi": "10.1101/2024.01.15.575678",
            "title": "Transcriptional Dynamics in Early Neurogenesis",
            "journal": "bioRxiv",
            "published": pub_doi,
            "authors": [
                {"name": "Jane Doe", "affiliations": ["Broad Institute"]},
            ],
            "abstract": "Preprint profiling chromatin accessibility in progenitors.",
            "publication_type": ["Preprint"],
        },
    ]

    files_rows = [
        {
            "paper": "39637862",
            "kind": "xml",
            "name": "39637862.xml",
            "path": xml_rel,
            "size": len(_SAMPLE_XML),
            "md5": _md5_hex(_SAMPLE_XML),
            "url": "https://pmc-oa-opendata.s3.amazonaws.com/PMC11654321.1/PMC11654321.xml",
            "tier": "pmc",
            "label": None,
            "caption": None,
            "fetched": added_day,
            "gone": None,
            "etag": "etag-1",
        },
        {
            "paper": "39637862",
            "kind": "supplement",
            "name": "movie_s1.mp4",
            "path": None,
            "size": 25_000_000,
            "md5": None,
            "url": "https://pmc-oa-opendata.s3.amazonaws.com/PMC11654321.1/movie_s1.mp4",
            "tier": "pmc",
            "label": "Movie S1",
            "caption": "Time-lapse imaging",
            "fetched": None,
            "gone": None,
            "etag": None,
        },
        {
            "paper": "39637862",
            "kind": "figure",
            "name": "missing_fig2.jpg",
            "path": None,
            "size": None,
            "md5": None,
            "url": None,
            "tier": "pmc",
            "label": "Figure 2",
            "caption": "Unavailable figure",
            "fetched": None,
            "gone": dt.date(2025, 11, 6),
            "etag": None,
        },
        {
            "paper": "10.1101/2024.01.15.575678",
            "kind": "pdf",
            "name": "10.1101%2F2024.01.15.575678.pdf",
            "path": pdf_rel,
            "size": len(_SAMPLE_PDF),
            "md5": _md5_hex(_SAMPLE_PDF),
            "url": "https://example.org/preprint.pdf",
            "tier": "host",
            "label": None,
            "caption": None,
            "fetched": added_day,
            "gone": None,
            "etag": None,
        },
    ]

    _write_pq(root / "papers.parquet", papers_rows, _LEGACY_PAPERS_SCHEMA)
    _write_pq(root / "paper_info.parquet", info_rows, _LEGACY_PAPER_INFO_SCHEMA)
    _write_pq(root / "files.parquet", files_rows, _LEGACY_FILES_SCHEMA)

    if include_attempts:
        attempts_rows = [
            {
                "paper": "39637862",
                "tier": "pmc",
                "date": added_day,
                "account": None,
                "outcome": "fetched",
                "detail": "PMC11654321.1 etag-1 v2",
            }
        ]
        _write_pq(root / "attempts.parquet", attempts_rows, _LEGACY_ATTEMPTS_SCHEMA)

    if include_copied:
        copied_rows = (
            copied_override
            if copied_override is not None
            else [
                {"path": "files.parquet", "md5": None, "size": None, "fetched": None},
                {"path": "labdata-papers.toml", "md5": None, "size": None, "fetched": None},
                {"path": "paper_info.parquet", "md5": None, "size": None, "fetched": None},
                {"path": "papers.parquet", "md5": None, "size": None, "fetched": None},
                {
                    "path": xml_rel,
                    "md5": _md5_hex(_SAMPLE_XML),
                    "size": len(_SAMPLE_XML),
                    "fetched": added_day,
                },
                {
                    "path": pdf_rel,
                    "md5": _md5_hex(_SAMPLE_PDF),
                    "size": len(_SAMPLE_PDF),
                    "fetched": added_day,
                },
            ]
        )
        _write_pq(root / ".copied-files.parquet", copied_rows, _LEGACY_COPIED_SCHEMA)

    return {"xml": xml_path, "pdf": pdf_path}


def _snapshot_tree(base: Path) -> dict[str, tuple[int, int, int, bytes]]:
    snap: dict[str, tuple[int, int, int, bytes]] = {}
    for item in sorted(base.rglob("*")):
        if item.is_file():
            st = item.stat()
            snap[item.relative_to(base).as_posix()] = (
                st.st_ino,
                st.st_mtime_ns,
                st.st_size,
                item.read_bytes(),
            )
    return snap


def test_local_migration_preserves_papers_and_legacy_metadata(tmp_path: Path) -> None:
    root = tmp_path / "legacy-store"
    _build_legacy_store(root)

    papers_before = _snapshot_tree(root / "papers")
    legacy_names = (
        "labdata-papers.toml",
        "papers.parquet",
        "paper_info.parquet",
        "files.parquet",
        "attempts.parquet",
        ".copied-files.parquet",
    )
    legacy_before = {name: (root / name).read_bytes() for name in legacy_names}

    report = migrate_local(root, release_id="rel-mig-001", today=dt.date(2026, 4, 10))

    assert report == MigrationReport(
        release_id="rel-mig-001",
        papers_migrated=2,
        files_verified=2,
        paper_sources_backfilled=2,
        authors_t1_backfilled=0,
        paper_authors_backfilled=3,
        copied_files_checked=2,
        mode="local",
    )

    assert (root / MARKER).is_file()
    head = json.loads((root / CURRENT_HEAD).read_text(encoding="utf-8"))
    assert head["release_id"] == "rel-mig-001"
    assert head["previous_release_id"] is None

    rdir = root / RELEASES / "rel-mig-001"
    assert (rdir / "catalog.sqlite").is_file()
    assert len(read_table(rdir, MANIFEST)) == 13

    papers = {row["paper"]: row for row in read_table(rdir, PAPERS)}
    assert set(papers) == {"39637862", "10.1101/2024.01.15.575678"}
    assert all(row["priority"] is False for row in papers.values())

    info = {row["paper"]: row for row in read_table(rdir, PAPER_INFO)}
    assert info["39637862"]["title"] == "Chromatin Atlas of Mammalian Cortex"

    files = {(row["paper"], row["kind"], row["name"]): row for row in read_table(rdir, FILES)}
    assert files[("39637862", "xml", "39637862.xml")]["state"] == "held"
    assert (
        files[("39637862", "xml", "39637862.xml")]["path"]
        == "papers/39637nnn/39637862/39637862.xml.zst"
    )
    assert files[("39637862", "xml", "39637862.xml")]["md5"] == _md5_hex(_SAMPLE_XML)
    assert files[("39637862", "xml", "39637862.xml")]["size"] == len(_SAMPLE_XML)
    assert files[("39637862", "supplement", "movie_s1.mp4")]["state"] == "cataloged_deferred"
    assert files[("39637862", "figure", "missing_fig2.jpg")]["state"] == "declared_unavailable"
    assert (
        files[("10.1101/2024.01.15.575678", "pdf", "10.1101%2F2024.01.15.575678.pdf")]["state"]
        == "held"
    )

    sources = read_table(rdir, PAPER_SOURCES)
    assert len(sources) == 2
    assert {row["paper"] for row in sources} == {"39637862", "10.1101/2024.01.15.575678"}
    assert all(row["source_type"] == "geo_link" and row["active"] is True for row in sources)

    # Unlinked raw names (even identical "Jane Doe" on two papers) must NOT merge into authors_t1.
    assert read_table(rdir, AUTHORS_T1) == []
    bylines = read_table(rdir, PAPER_AUTHORS)
    assert len(bylines) == 3
    assert all(row["author_key"] is None for row in bylines)
    assert len(read_table(rdir, ATTEMPTS)) == 1

    # Zero files touched under papers/ (inode, mtime_ns, size, and bytes identical).
    assert _snapshot_tree(root / "papers") == papers_before
    # All legacy metadata files untouched as rollback fallback.
    for name, before_bytes in legacy_before.items():
        assert (root / name).read_bytes() == before_bytes


def _seed_legacy_gcs(
    tmp_path: Path,
    *,
    include_copied: bool = True,
    copied_override: list[dict[str, Any]] | None = None,
) -> tuple[FakeGcsBackend, dict[str, tuple[int, bytes]]]:
    seed_dir = tmp_path / "seed"
    _build_legacy_store(seed_dir, include_copied=include_copied, copied_override=copied_override)
    backend = FakeGcsBackend(bucket="legacy-paper-bucket")
    seeded: dict[str, tuple[int, bytes]] = {}
    for item in sorted(seed_dir.rglob("*")):
        if item.is_file():
            rel = item.relative_to(seed_dir).as_posix()
            raw = item.read_bytes()
            gen = backend.put_bytes(rel, raw)
            seeded[rel] = (gen, raw)
    backend.ops.clear()
    return backend, seeded


def test_gcs_migration_publishes_release_with_cas_and_zero_paper_writes(tmp_path: Path) -> None:
    backend, seeded = _seed_legacy_gcs(tmp_path)
    work_dir = tmp_path / "work"

    report = migrate_gcs(backend, work_dir, release_id="rel-gcs-001", today=dt.date(2026, 4, 10))

    assert report == MigrationReport(
        release_id="rel-gcs-001",
        papers_migrated=2,
        files_verified=2,
        paper_sources_backfilled=2,
        authors_t1_backfilled=0,
        paper_authors_backfilled=3,
        copied_files_checked=2,
        mode="gcs",
    )

    # current/head.json published with ifGenerationMatch=0.
    head_puts = [op for op in backend.ops if op[0] == "put" and op[1] == CURRENT_HEAD]
    assert len(head_puts) == 1
    assert head_puts[0][2]["if_generation_match"] == 0
    head_raw, _ = backend.get_bytes(CURRENT_HEAD)
    assert json.loads(head_raw.decode("utf-8"))["release_id"] == "rel-gcs-001"

    # Canonical release artifacts uploaded; job-internal attempts.parquet stays omitted in GCS.
    keys = set(backend.keys())
    for artifact in (
        "papers.parquet",
        "paper_info.parquet",
        "files.parquet",
        "paper_sources.parquet",
        "authors_t1.parquet",
        "paper_authors.parquet",
        "manifest.parquet",
        "catalog.sqlite",
    ):
        assert f"{RELEASES}/rel-gcs-001/{artifact}" in keys
    assert f"{RELEASES}/rel-gcs-001/attempts.parquet" not in keys

    # ZERO puts or deletes under papers/ and all legacy objects untouched.
    paper_mutations = [
        op for op in backend.ops if op[0] in ("put", "delete") and op[1].startswith("papers/")
    ]
    assert paper_mutations == []
    for rel, (orig_gen, orig_bytes) in seeded.items():
        data, gen = backend.get_bytes(rel)
        assert gen == orig_gen
        assert data == orig_bytes


def test_migration_refuses_copied_files_count_or_checksum_mismatch(tmp_path: Path) -> None:
    # Missing one paper file in .copied-files.parquet -> count mismatch refusal (local).
    local_root = tmp_path / "local-mismatch"
    _build_legacy_store(
        local_root,
        copied_override=[
            {"path": "papers.parquet", "md5": None, "size": None, "fetched": None},
            {
                "path": "papers/39637nnn/39637862/39637862.xml.zst",
                "md5": _md5_hex(_SAMPLE_XML),
                "size": len(_SAMPLE_XML),
                "fetched": dt.date(2025, 11, 5),
            },
        ],
    )

    with pytest.raises(MigrationError, match="count mismatch"):
        migrate_local(local_root, release_id="rel-bad-count")
    assert not (local_root / CURRENT_HEAD).exists()
    assert not (local_root / RELEASES).exists()
    assert not (local_root / MARKER).exists()

    # Checksum mismatch in .copied-files.parquet -> refusal (GCS).
    backend, _ = _seed_legacy_gcs(
        tmp_path / "gcs-seed",
        copied_override=[
            {
                "path": "papers/39637nnn/39637862/39637862.xml.zst",
                "md5": "0" * 32,
                "size": len(_SAMPLE_XML),
                "fetched": dt.date(2025, 11, 5),
            },
            {
                "path": "papers/doi/10.1101%2F2024.01.15.575678/10.1101%2F2024.01.15.575678.pdf",
                "md5": _md5_hex(_SAMPLE_PDF),
                "size": len(_SAMPLE_PDF),
                "fetched": dt.date(2025, 11, 5),
            },
        ],
    )

    with pytest.raises(MigrationError, match="checksum/size mismatch"):
        migrate_gcs(backend, tmp_path / "gcs-work", release_id="rel-bad-md5")
    assert backend.head(CURRENT_HEAD) is None
    assert not [op for op in backend.ops if op[0] in ("put", "delete")]


def test_local_migration_is_idempotent_and_refuses_to_clobber_head(tmp_path: Path) -> None:
    root = tmp_path / "local-idem"
    _build_legacy_store(root)
    migrate_local(root, release_id="rel-first")
    first_head = (root / CURRENT_HEAD).read_bytes()

    with pytest.raises(MigrationError, match="already migrated"):
        migrate_local(root, release_id="rel-second")
    assert (root / CURRENT_HEAD).read_bytes() == first_head


def test_gcs_migration_is_idempotent_and_handles_concurrent_cas_race(tmp_path: Path) -> None:
    backend, seeded = _seed_legacy_gcs(tmp_path / "gcs-idem")
    migrate_gcs(backend, tmp_path / "work-1", release_id="rel-gcs-first")
    first_gcs_head, first_gen = backend.get_bytes(CURRENT_HEAD)

    with pytest.raises(PreconditionFailedError):
        migrate_gcs(backend, tmp_path / "work-2", release_id="rel-gcs-second")
    after_gcs_head, after_gen = backend.get_bytes(CURRENT_HEAD)
    assert after_gen == first_gen
    assert after_gcs_head == first_gcs_head

    # Concurrent GCS race right before head publish still fails via ifGenerationMatch=0.
    race_backend = FakeGcsBackend(bucket="legacy-paper-bucket")
    for rel, (_, raw) in seeded.items():
        race_backend.put_bytes(rel, raw)
    race_backend.ops.clear()
    raced = {"done": False}

    def _inject_concurrent_head(key: str, b: FakeGcsBackend) -> None:
        if key == CURRENT_HEAD and not raced["done"]:
            raced["done"] = True
            b.before_put = None
            b.put_bytes(
                CURRENT_HEAD,
                b'{"release_id": "rel-winner"}\n',
                content_type="application/json",
                if_generation_match=0,
            )

    race_backend.before_put = _inject_concurrent_head
    with pytest.raises(PreconditionFailedError):
        migrate_gcs(race_backend, tmp_path / "work-race", release_id="rel-loser")
    winner_raw, _ = race_backend.get_bytes(CURRENT_HEAD)
    assert json.loads(winner_raw.decode("utf-8"))["release_id"] == "rel-winner"


def test_dry_run_shadow_verification_writes_nothing_local_or_gcs(tmp_path: Path) -> None:
    root = tmp_path / "local-dry"
    _build_legacy_store(root)
    before_files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())

    local_report = migrate_local(
        root, release_id="rel-dry-local", today=dt.date(2026, 4, 10), dry_run=True
    )
    assert local_report.mode == "local-dry-run"
    assert local_report.papers_migrated == 2
    assert local_report.files_verified == 2
    assert local_report.copied_files_checked == 2
    after_files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())
    assert after_files == before_files
    assert not (root / CURRENT_HEAD).exists()
    assert not (root / MARKER).exists()
    assert not (root / RELEASES).exists()

    backend, _ = _seed_legacy_gcs(tmp_path / "gcs-dry")
    gcs_report = migrate_gcs(
        backend,
        tmp_path / "work-dry",
        release_id="rel-dry-gcs",
        today=dt.date(2026, 4, 10),
        dry_run=True,
    )
    assert gcs_report.mode == "gcs-dry-run"
    assert gcs_report.papers_migrated == 2
    assert gcs_report.copied_files_checked == 2
    assert not [op for op in backend.ops if op[0] in ("put", "delete")]
    assert backend.head(CURRENT_HEAD) is None


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def test_cli_migrate_from_labdata_readable_by_paper_reader_and_authors_mounted(
    tmp_path: Path,
) -> None:
    root = tmp_path / "cli-legacy"
    _build_legacy_store(root)

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["migrate-from-labdata", "--root", str(root), "--release-id", "rel-cli-001"],
    )
    assert result.exit_code == 0, result.output
    assert "rel-cli-001" in result.output

    with PaperReader.open(root) as reader:
        assert reader.release_id == "rel-cli-001"

        pmid_paper = reader.paper("PMID:39637862")
        assert pmid_paper is not None
        assert pmid_paper.key == "39637862"
        assert pmid_paper.info is not None
        assert pmid_paper.info.title == "Chromatin Atlas of Mammalian Cortex"
        sections = reader.sections("39637862")
        assert any("Epigenomic map of mouse cortex" in body for _, body in sections)

        doi_paper = reader.paper("https://doi.org/10.1101/2024.01.15.575678")
        assert doi_paper is not None
        assert doi_paper.key == "10.1101/2024.01.15.575678"
        pdf_files = [f for f in doi_paper.files if f.kind == "pdf"]
        assert len(pdf_files) == 1
        assert pdf_files[0].read_bytes() == _SAMPLE_PDF

        hits = reader.search("methylome")
        assert [p.key for p in hits] == ["39637862"]

    # Mounted Tier-2 authors sub-app is reachable from the root CLI.
    help_res = runner.invoke(app, ["authors", "--help"])
    assert help_res.exit_code == 0, help_res.output
    plain_help = _ANSI_RE.sub("", help_res.output)
    assert "propose-author" in plain_help
    assert "approve-author" in plain_help


def test_streaming_migration_handles_multi_batch_inputs_orcids_and_manifest_digests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import labpaper.sync.migrate as migrate_mod
    from labpaper.store.schemas import file_sha256

    root = tmp_path / "stream-legacy"
    root.mkdir(parents=True)
    (root / "labdata-papers.toml").write_text("format_version = 1\n", encoding="utf-8")

    added_day = dt.date(2025, 11, 5)
    pub_day = dt.date(2024, 12, 1)
    author_with_orcid = pa.struct(
        [
            ("name", pa.string()),
            ("affiliations", pa.list_(pa.string())),
            ("orcid", pa.string()),
        ]
    )
    info_schema_orcid = pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            ("pmid", pa.int64()),
            ("pmcid", pa.string()),
            ("doi", pa.string()),
            ("title", pa.string()),
            ("journal", pa.string()),
            ("published", pa.date32()),
            ("authors", pa.list_(author_with_orcid)),
            ("abstract", pa.string()),
            ("publication_type", pa.list_(pa.string())),
        ]
    )

    papers_rows: list[dict[str, Any]] = []
    info_rows: list[dict[str, Any]] = []
    files_rows: list[dict[str, Any]] = []
    copied_rows: list[dict[str, Any]] = [
        {"path": "papers.parquet", "md5": None, "size": None, "fetched": None},
    ]
    attempts_rows: list[dict[str, Any]] = []

    for i in range(6):
        pmid = 41000000 + i
        pkey = str(pmid)
        rel = f"papers/41000nnn/{pkey}/{pkey}.xml.zst"
        body = f"<article><body><p>Streaming body {i}</p></body></article>".encode()
        full = root / rel
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_bytes(zstandard.ZstdCompressor(level=10).compress(body))

        papers_rows.append(
            {
                "paper": pkey,
                "pmid": pmid,
                "pmcid": f"PMC410000{i}",
                "doi": f"10.1038/s41586-025-0000{i}-x",
                "other_dois": None,
                "openalex": f"W410000000{i}",
                "published": pub_day,
                "status": "fetched",
                "reason": None,
                "xml_tier": "pmc",
                "pdf_tier": None,
                "added": added_day,
                "looked_up": added_day,
                "work_type": "article",
                "openalex_pdf": True,
                "host_pdf_urls": None,
                "retracted": False,
            }
        )
        info_rows.append(
            {
                "paper": pkey,
                "pmid": pmid,
                "pmcid": f"PMC410000{i}",
                "doi": f"10.1038/s41586-025-0000{i}-x",
                "title": f"Streaming Atlas {i}",
                "journal": "Nature",
                "published": pub_day,
                "authors": [
                    {
                        "name": "Ada Lovelace",
                        "affiliations": ["Institute A"],
                        "orcid": "https://orcid.org/0000-0002-1825-0097",
                    },
                    {
                        "name": f"Coauthor {i}",
                        "affiliations": ["Institute B"],
                        "orcid": None,
                    },
                ],
                "abstract": f"MultiBatchToken{i} chromatin profiling.",
                "publication_type": ["Journal Article"],
            }
        )
        files_rows.append(
            {
                "paper": pkey,
                "kind": "xml",
                "name": f"{pkey}.xml",
                "path": rel,
                "size": len(body),
                "md5": _md5_hex(body),
                "url": f"https://example.org/{pkey}.xml",
                "tier": "pmc",
                "label": None,
                "caption": None,
                "fetched": added_day,
                "gone": None,
                "etag": f"etag-{i}",
            }
        )
        copied_rows.append(
            {"path": rel, "md5": _md5_hex(body), "size": len(body), "fetched": added_day}
        )
        attempts_rows.append(
            {
                "paper": pkey,
                "tier": "pmc",
                "date": added_day,
                "account": None,
                "outcome": "fetched",
                "detail": f"ok-{i}",
            }
        )

    # Identical duplicate entry in .copied-files.parquet is tolerated (deduplicated).
    copied_rows.append(dict(copied_rows[-1]))

    for fname, rows, schema in (
        ("papers.parquet", papers_rows, _LEGACY_PAPERS_SCHEMA),
        ("paper_info.parquet", info_rows, info_schema_orcid),
        ("files.parquet", files_rows, _LEGACY_FILES_SCHEMA),
        ("attempts.parquet", attempts_rows, _LEGACY_ATTEMPTS_SCHEMA),
        (".copied-files.parquet", copied_rows, _LEGACY_COPIED_SCHEMA),
    ):
        pq.write_table(
            pa.Table.from_pylist(rows, schema=schema),
            root / fname,
            row_group_size=2,
            compression="zstd",
        )

    monkeypatch.setattr(migrate_mod, "_MIGRATE_BATCH_SIZE", 2)
    report = migrate_local(root, release_id="rel-stream-001", today=dt.date(2026, 4, 15))

    assert report == MigrationReport(
        release_id="rel-stream-001",
        papers_migrated=6,
        files_verified=6,
        paper_sources_backfilled=6,
        authors_t1_backfilled=1,
        paper_authors_backfilled=12,
        copied_files_checked=6,
        mode="local",
    )

    rdir = root / RELEASES / "rel-stream-001"
    manifest_rows = read_table(rdir, MANIFEST)
    assert len(manifest_rows) == 13
    for entry in manifest_rows:
        fpath = rdir / entry["filename"]
        assert fpath.is_file()
        assert entry["bytes"] == fpath.stat().st_size
        assert entry["sha256"] == file_sha256(fpath)

    assert len(read_table(rdir, AUTHORS_T1)) == 1
    assert len(read_table(rdir, ATTEMPTS)) == 6

    with PaperReader.open(root) as reader:
        hits = reader.search("MultiBatchToken4 Lovelace")
        assert [p.key for p in hits] == ["41000004"]


def test_streaming_verify_detects_conflicts_and_extra_copied_files(tmp_path: Path) -> None:
    # Conflicting duplicate path inside files.parquet.
    dup_files_root = tmp_path / "dup-files"
    _build_legacy_store(dup_files_root, include_copied=False)
    dup_rows = pq.read_table(dup_files_root / "files.parquet").to_pylist()
    bad_copy = dict(dup_rows[0])
    bad_copy["name"] = "39637862_copy.xml"
    bad_copy["md5"] = "f" * 32
    dup_rows.append(bad_copy)
    _write_pq(dup_files_root / "files.parquet", dup_rows, _LEGACY_FILES_SCHEMA)
    with pytest.raises(MigrationError, match=r"conflicting duplicate path in files\.parquet"):
        migrate_local(dup_files_root, release_id="rel-dup-files")

    # Conflicting duplicate path inside .copied-files.parquet.
    dup_copied_root = tmp_path / "dup-copied"
    _build_legacy_store(
        dup_copied_root,
        copied_override=[
            {
                "path": "papers/39637nnn/39637862/39637862.xml.zst",
                "md5": _md5_hex(_SAMPLE_XML),
                "size": len(_SAMPLE_XML),
                "fetched": dt.date(2025, 11, 5),
            },
            {
                "path": "papers/39637nnn/39637862/39637862.xml.zst",
                "md5": "0" * 32,
                "size": len(_SAMPLE_XML),
                "fetched": dt.date(2025, 11, 5),
            },
        ],
    )
    with pytest.raises(MigrationError, match="conflicting duplicate paper path"):
        migrate_local(dup_copied_root, release_id="rel-dup-copied")

    # Extra paper path in .copied-files.parquet not present in files.parquet.
    extra_root = tmp_path / "extra-copied"
    _build_legacy_store(
        extra_root,
        copied_override=[
            {
                "path": "papers/39637nnn/39637862/39637862.xml.zst",
                "md5": _md5_hex(_SAMPLE_XML),
                "size": len(_SAMPLE_XML),
                "fetched": dt.date(2025, 11, 5),
            },
            {
                "path": "papers/doi/10.1101%2F2024.01.15.575678/10.1101%2F2024.01.15.575678.pdf",
                "md5": _md5_hex(_SAMPLE_PDF),
                "size": len(_SAMPLE_PDF),
                "fetched": dt.date(2025, 11, 5),
            },
            {
                "path": "papers/99999nnn/99999999/extra.pdf",
                "md5": "a" * 32,
                "size": 123,
                "fetched": dt.date(2025, 11, 5),
            },
        ],
    )
    with pytest.raises(MigrationError, match="1 extra"):
        migrate_local(extra_root, release_id="rel-extra-copied")
