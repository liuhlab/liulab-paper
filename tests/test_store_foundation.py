"""Foundation tests for errors, keys, and the store subpackage external interfaces."""

from __future__ import annotations

from pathlib import Path

import pytest


def test_centralized_error_hierarchy_and_legacy_reexports() -> None:
    from labpaper.errors import (
        DeleteGuardError,
        GcsError,
        LabPaperError,
        MigrationError,
        NotModifiedError,
        PdfDependencyError,
        PreconditionFailedError,
        RcloneError,
    )
    from labpaper.read import text
    from labpaper.sync import gcs, migrate

    assert issubclass(GcsError, LabPaperError)
    for gcs_sub in (PreconditionFailedError, NotModifiedError, DeleteGuardError, RcloneError):
        assert issubclass(gcs_sub, GcsError)
        assert issubclass(gcs_sub, LabPaperError)

    assert issubclass(PdfDependencyError, LabPaperError)
    assert issubclass(PdfDependencyError, ImportError)
    assert issubclass(MigrationError, LabPaperError)

    assert gcs.GcsError is GcsError
    assert gcs.PreconditionFailedError is PreconditionFailedError
    assert gcs.NotModifiedError is NotModifiedError
    assert gcs.DeleteGuardError is DeleteGuardError
    assert gcs.RcloneError is RcloneError
    assert text.PdfDependencyError is PdfDependencyError
    assert migrate.MigrationError is MigrationError

    with pytest.raises(LabPaperError):
        raise DeleteGuardError("too many deletes")


def test_normalize_orcid_in_keys_handles_uris_compact_lowercase_and_invalid() -> None:
    from labpaper.acquire import pubmed
    from labpaper.keys import normalize_orcid

    assert pubmed.normalize_orcid is normalize_orcid
    assert normalize_orcid("https://orcid.org/0000-0001-5799-5895") == "0000-0001-5799-5895"
    assert normalize_orcid("http://orcid.org/0000-0002-1825-009x") == "0000-0002-1825-009X"
    assert normalize_orcid("0000000157995895") == "0000-0001-5799-5895"
    assert normalize_orcid("000000021825009x") == "0000-0002-1825-009X"
    assert normalize_orcid("0000-0001-5799-5895") == "0000-0001-5799-5895"
    assert normalize_orcid(None) is None
    assert normalize_orcid("") is None
    assert normalize_orcid("not-an-orcid") is None
    assert normalize_orcid("12345678901234567") is None


def test_layout_rejects_papers_traversal_and_matches_canonical_stored_paths(tmp_path: Path) -> None:
    import datetime as dt

    from labpaper.store.layout import (
        atomic_copy,
        init_store,
        resolve_papers_path,
        stored_rel_path,
        validate_papers_relpath,
    )
    from labpaper.store.tables import PaperTables

    assert validate_papers_relpath("papers/39637nnn/39637862/39637862.xml.zst") == (
        "papers/39637nnn/39637862/39637862.xml.zst"
    )
    for bad in (
        "",
        "/etc/passwd",
        "papers",
        "papers/",
        "papers/../current/head.json",
        "current/head.json",
        r"papers\39637nnn\a.pdf",
        "papers/39637nnn/a\x00.pdf",
    ):
        with pytest.raises(ValueError, match="paper file path"):
            validate_papers_relpath(bad)

    root = init_store(tmp_path / "store")
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")
    escape_link = root / "papers" / "escape.txt"
    escape_link.symlink_to(outside)
    with pytest.raises(ValueError, match="escapes papers/"):
        resolve_papers_path(root, "papers/escape.txt")

    valid_src = tmp_path / "input.bin"
    valid_src.write_bytes(b"payload-bytes")
    copied_dst = root / "papers" / "39637nnn" / "39637862" / "39637862.pdf"
    atomic_copy(valid_src, copied_dst)
    assert copied_dst.read_bytes() == b"payload-bytes"
    assert (
        resolve_papers_path(root, "papers/39637nnn/39637862/39637862.pdf") == copied_dst.resolve()
    )

    tables = PaperTables.load(root, dt.date(2026, 4, 1))
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched"})
    xml_row = tables.write_file("39637862", "xml", "39637862.xml", b"<article/>")
    fig_row = tables.write_file("39637862", "figure", "Fig1.png", b"\x89PNG\r\n\x1a\n")
    supp_row = tables.write_file("39637862", "supplement", "TableS1.tsv", b"a\tb\n1\t2\n")

    assert stored_rel_path("PMID:39637862", "xml", "39637862.xml") == xml_row["path"]
    assert stored_rel_path("39637862", "figure", "Fig1.png") == fig_row["path"]
    assert stored_rel_path("39637862", "supplement", "TableS1.tsv") == supp_row["path"]


def test_layout_zstd_codec_round_trips_bytes_and_streams(tmp_path: Path) -> None:
    from labpaper.store.layout import (
        compress_bytes,
        decompress_bytes,
        open_plain,
        open_stored_writer,
    )

    payload = b"<article><body><p>Repeated chromatin text " * 20 + b"</p></body></article>"
    zst_bytes = compress_bytes(payload)
    assert zst_bytes != payload
    assert decompress_bytes(zst_bytes) == payload

    zst_path = tmp_path / "article.xml.zst"
    with open_stored_writer(zst_path, compress=True) as fh:
        fh.write(payload)
    assert zst_path.read_bytes() != payload
    with open_plain(zst_path) as fh:
        assert fh.read() == payload

    plain_path = tmp_path / "article.pdf"
    pdf_bytes = b"%PDF-1.7\nbody\n"
    with open_stored_writer(plain_path, compress=False) as fh:
        fh.write(pdf_bytes)
    assert plain_path.read_bytes() == pdf_bytes
    with open_plain(plain_path) as fh:
        assert fh.read() == pdf_bytes


def test_release_head_round_trips_local_and_gcs_with_canonical_schema(tmp_path: Path) -> None:
    from _fake_gcs import FakeGcsBackend
    from labpaper.errors import NotModifiedError, PreconditionFailedError, StoreCorruptError
    from labpaper.store.layout import CURRENT_HEAD, init_store
    from labpaper.store.release import (
        ReleaseHead,
        read_gcs_head,
        read_head,
        write_gcs_head,
        write_head,
    )

    root = init_store(tmp_path / "store")
    assert read_head(root) is None

    head_no_cat = ReleaseHead(
        release_id="rel-001",
        previous_release_id=None,
        created_at="2026-04-01T00:00:00Z",
        counts={"fetched": {"": 2}},
    )
    assert head_no_cat.manifest == "releases/rel-001/manifest.parquet"
    assert "catalog" not in head_no_cat.to_dict()
    write_head(root, head_no_cat)
    assert read_head(root) == head_no_cat

    head_with_cat = ReleaseHead(
        release_id="rel-002",
        previous_release_id="rel-001",
        created_at="2026-04-02T00:00:00Z",
        counts={"fetched": {"": 3}},
        catalog="releases/rel-002/catalog.sqlite",
        delta_file="releases/rel-002/delta-from-rel-001.txt",
    )
    backend = FakeGcsBackend()
    assert read_gcs_head(backend) == (None, 0)
    gen1 = write_gcs_head(backend, head_with_cat, if_generation_match=0)
    loaded, loaded_gen = read_gcs_head(backend)
    assert loaded == head_with_cat
    assert loaded_gen == gen1
    assert loaded is not None
    assert loaded.to_dict()["catalog"] == "releases/rel-002/catalog.sqlite"

    with pytest.raises(NotModifiedError):
        read_gcs_head(backend, if_generation_not_match=gen1)
    with pytest.raises(PreconditionFailedError):
        write_gcs_head(backend, head_with_cat, if_generation_match=0)

    (root / CURRENT_HEAD).write_text("{not-json", encoding="utf-8")
    with pytest.raises(StoreCorruptError):
        read_head(root)


def test_release_staging_and_opt_in_build_catalog_default_false(tmp_path: Path) -> None:
    import contextlib
    import datetime as dt

    from labpaper.store.catalog import CATALOG_FILENAME, CATALOG_TABLES, open_catalog_connection
    from labpaper.store.layout import init_store
    from labpaper.store.release import (
        new_release_id,
        read_head,
        release_dir,
        stage_release,
        verify_release_manifest,
    )
    from labpaper.store.tables import PaperTables
    from labpaper.store.tiny import TinyPaper, build_tiny_store

    rid = new_release_id(prefix="test", today=dt.date(2026, 4, 1))
    assert rid.startswith("test-20260401T")

    # PaperTables.save() defaults to build_catalog=False (ADR-0002).
    root = init_store(tmp_path / "local-store")
    today = dt.date(2026, 4, 1)
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched", "added": today})
    tables.append_audit(
        {
            "timestamp": "2026-04-01T00:00:00Z",
            "actor": "tester",
            "role": "human",
            "target_table": "papers",
            "target_key": "39637862",
            "action": "create",
        }
    )

    rel1 = tables.save(today, release_id="rel-no-cat")
    head1 = read_head(root)
    assert head1 is not None
    assert head1.catalog is None
    assert not (release_dir(root, rel1) / CATALOG_FILENAME).exists()
    manifest_rows = verify_release_manifest(release_dir(root, rel1))
    assert len(manifest_rows) == 12

    # Opt-in build_catalog=True builds catalog.sqlite without attempts or curation_audit.
    rel2 = tables.save(today, release_id="rel-with-cat", build_catalog=True)
    head2 = read_head(root)
    assert head2 is not None
    assert head2.catalog == f"releases/{rel2}/{CATALOG_FILENAME}"
    cat_path = release_dir(root, rel2) / CATALOG_FILENAME
    assert cat_path.is_file()

    with contextlib.closing(open_catalog_connection(cat_path)) as conn:
        table_names = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        meta_rel = conn.execute("SELECT release_id FROM meta").fetchone()[0]
    assert meta_rel == rel2
    assert "attempts" not in table_names
    assert "curation_audit" not in table_names
    assert {spec.name for spec in CATALOG_TABLES}.issubset(table_names)

    # Direct stage_release honors explicit release_id even when stage dir has a different name.
    staged = stage_release(
        tmp_path / "custom-stage-name",
        "rel-staged-1",
        {"papers": [{"paper": "39637862", "pmid": 39637862, "status": "fetched"}]},
        build_catalog=True,
    )
    assert staged.catalog_path is not None
    assert staged.catalog_path.is_file()
    assert staged.head.catalog == f"releases/rel-staged-1/{CATALOG_FILENAME}"
    with contextlib.closing(open_catalog_connection(staged.catalog_path)) as conn:
        assert conn.execute("SELECT release_id FROM meta").fetchone()[0] == "rel-staged-1"

    # build_tiny_store builds catalog.sqlite by default and records catalog in head.json.
    tiny_root = build_tiny_store(
        tmp_path / "tiny",
        [TinyPaper(key="39637862", title="Tiny Title")],
        release_id="tiny-01",
    )
    tiny_head = read_head(tiny_root)
    assert tiny_head is not None
    assert tiny_head.catalog == f"releases/tiny-01/{CATALOG_FILENAME}"
    assert (release_dir(tiny_root, "tiny-01") / CATALOG_FILENAME).is_file()


def test_release_doi_alias_resolution_across_pmids_dois_and_other_dois() -> None:
    from labpaper.keys import new_local_key
    from labpaper.store.release import build_doi_index, resolve_paper_key, resolve_paper_keys

    local = new_local_key()
    papers = [
        {
            "paper": "39637862",
            "pmid": 39637862,
            "doi": "10.1038/s41586-025-00001-x",
            "other_dois": ["10.1101/2025.01.01.111111", "10.1101/2024.12.31.000000"],
        },
        {
            "paper": "10.1101/2025.03.01.222222",
            "doi": "10.1101/2025.03.01.222222",
            "other_dois": None,
        },
        {"paper": local, "doi": None, "other_dois": None},
    ]
    known = {str(r["paper"]) for r in papers}
    doi_index = build_doi_index(papers)

    assert resolve_paper_key("PMID:39637862", known, doi_index) == "39637862"
    assert resolve_paper_key("https://doi.org/10.1038/S41586-025-00001-X", known, doi_index) == (
        "39637862"
    )
    assert resolve_paper_key("DOI:10.1101/2025.01.01.111111", known, doi_index) == "39637862"
    assert resolve_paper_key(local.lower(), known, doi_index) == local
    assert resolve_paper_key("10.1101/does.not.exist", known, doi_index) is None
    assert resolve_paper_key("99999999", known, doi_index) is None

    selected = resolve_paper_keys(
        [
            "10.1101/2024.12.31.000000",
            "https://dx.doi.org/10.1101/2025.03.01.222222",
            local,
            "10.1101/missing.doi",
        ],
        papers,
    )
    assert selected == {"39637862", "10.1101/2025.03.01.222222", local}


def test_filtered_read_reads_pinned_and_filtered_release_tables(tmp_path: Path) -> None:
    import datetime as dt

    from labpaper.errors import StoreCorruptError
    from labpaper.store.layout import init_store
    from labpaper.store.release import filtered_read, release_dir
    from labpaper.store.schemas import MANIFEST, PAPERS
    from labpaper.store.tables import PaperTables

    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 1)
    with pytest.raises(StoreCorruptError):
        filtered_read(root, PAPERS)

    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched"})
    tables.save(today, release_id="rel-1")

    tables.add_paper({"paper": "39637863", "pmid": 39637863, "status": "waiting"})
    tables.save(today, release_id="rel-2")

    rel_id, pinned_rows = filtered_read(root, PAPERS, release_id="rel-1", columns=["paper"])
    assert rel_id == "rel-1"
    assert pinned_rows == [{"paper": "39637862"}]

    active_id, waiting_rows = filtered_read(
        root,
        PAPERS,
        filters=[("status", "==", "waiting")],
        columns=["paper", "status"],
    )
    assert active_id == "rel-2"
    assert waiting_rows == [{"paper": "39637863", "status": "waiting"}]

    MANIFEST.path(release_dir(root, "rel-1")).unlink()
    with pytest.raises(StoreCorruptError):
        filtered_read(root, PAPERS, release_id="rel-1")


def test_paper_tables_demotion_clears_priority_to_false_on_save(tmp_path: Path) -> None:
    import datetime as dt

    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 1)
    tables = PaperTables.load(root, today)

    # Paper A has one GEO source + one active non-GEO source.
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched", "added": today})
    tables.put_source(
        {
            "paper": "39637862",
            "source_type": "geo_link",
            "source_id": "GSE1",
            "active": True,
            "added": today,
        }
    )
    tables.put_source(
        {
            "paper": "39637862",
            "source_type": "promoted_geo",
            "source_id": "promoted:alice",
            "active": True,
            "added": today,
        }
    )

    # Paper B has two active non-GEO sources.
    tables.add_paper({"paper": "39637863", "pmid": 39637863, "status": "fetched", "added": today})
    tables.put_source(
        {
            "paper": "39637863",
            "source_type": "tier2_author",
            "source_id": "t2:author-1",
            "active": True,
            "added": today,
        }
    )
    tables.put_source(
        {
            "paper": "39637863",
            "source_type": "lab_curated",
            "source_id": "manual",
            "active": True,
            "added": today,
        }
    )
    tables.save(today, release_id="rel-priority")
    assert tables.papers["39637862"]["priority"] is True
    assert tables.papers["39637863"]["priority"] is True

    # Deactivate Paper A's sole non-GEO source and one of Paper B's two non-GEO sources.
    tables.put_source(
        {
            "paper": "39637862",
            "source_type": "promoted_geo",
            "source_id": "promoted:alice",
            "active": False,
            "added": today,
        }
    )
    tables.put_source(
        {
            "paper": "39637863",
            "source_type": "tier2_author",
            "source_id": "t2:author-1",
            "active": False,
            "added": today,
        }
    )
    tables.save(today, release_id="rel-demoted")

    assert tables.papers["39637862"]["priority"] is False
    assert tables.papers["39637863"]["priority"] is True

    reloaded = PaperTables.load(root, today)
    assert reloaded.papers["39637862"]["priority"] is False
    assert reloaded.papers["39637863"]["priority"] is True


def test_paper_tables_indexed_per_paper_helpers_stay_consistent_across_mutations(
    tmp_path: Path,
) -> None:
    import datetime as dt

    from labpaper.store.layout import init_store
    from labpaper.store.tables import PaperTables

    root = init_store(tmp_path / "store")
    today = dt.date(2026, 4, 1)
    tables = PaperTables.load(root, today)

    doi = "10.1101/2025.04.01.123456"
    pmid = "40123456"
    other_pmid = "40999999"

    tables.add_paper({"paper": doi, "doi": doi, "status": "fetched", "added": today})
    tables.add_paper({"paper": other_pmid, "pmid": int(other_pmid), "status": "waiting"})
    tables.write_file(doi, "pdf", "draft.pdf", b"%PDF-1.7\n", tier="host")
    tables.write_file(doi, "supplement", "TableS1.csv", b"a,b\n1,2\n", tier="host")
    tables.put_item({"paper": doi, "item_id": "fig_1", "item_type": "main_fig", "state": "held"})
    tables.put_source(
        {
            "paper": doi,
            "source_type": "lab_curated",
            "source_id": "manual",
            "active": True,
            "added": today,
        }
    )
    tables.attempt({"paper": doi, "tier": "host", "date": today, "outcome": "fetched"})
    tables.attempt({"paper": other_pmid, "tier": "pmc", "date": today, "outcome": "miss"})

    assert {f["name"] for f in tables.files_for(doi)} == {"draft.pdf", "TableS1.csv"}
    assert [f["name"] for f in tables.files_for(doi, kind="pdf")] == ["draft.pdf"]
    assert [i["item_id"] for i in tables.items_for(doi)] == ["fig_1"]
    assert [s["source_id"] for s in tables.sources_for(doi)] == ["manual"]
    assert [a["outcome"] for a in tables.attempts_for(doi)] == ["fetched"]
    assert [a["outcome"] for a in tables.attempts_for(other_pmid)] == ["miss"]

    # Drop one file and verify files_for reflects the removal immediately.
    supp = next(f for f in tables.files_for(doi) if f["kind"] == "supplement")
    tables.drop_file(supp)
    assert [f["name"] for f in tables.files_for(doi)] == ["draft.pdf"]

    # Rekey DOI -> PMID and verify old key is empty while new key + alias DOI resolve all rows.
    tables.rekey(doi, pmid, own_doi="10.1038/s41586-025-00009-9")
    assert len(tables.files_for(pmid)) == 1
    assert [i["item_id"] for i in tables.items_for(f"DOI:{doi}")] == ["fig_1"]
    assert [s["source_id"] for s in tables.sources_for(f"PMID:{pmid}")] == ["manual"]
    assert [a["outcome"] for a in tables.attempts_for(pmid)] == ["fetched"]

    # Drop a file-less paper and verify its attempts index is cleared.
    tables.drop_papers({other_pmid})
    assert tables.attempts_for(other_pmid) == []

    # Save and reload to verify __init__ populates all per-paper indexes cleanly.
    tables.save(today, release_id="rel-indexed")
    reloaded = PaperTables.load(root, today)
    assert len(reloaded.files_for(pmid)) == 1
    assert [i["item_id"] for i in reloaded.items_for(pmid)] == ["fig_1"]
    assert [s["source_id"] for s in reloaded.sources_for(pmid)] == ["manual"]
    assert [a["outcome"] for a in reloaded.attempts_for(pmid)] == ["fetched"]
