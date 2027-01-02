"""Tests for shared starring (kind=star), curated soft-archive, and paper_rekeys."""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import sqlite3
from pathlib import Path

from typer.testing import CliRunner

from _fake_gcs import FakeGcsBackend
from labpaper.cli import app
from labpaper.curation import STAR_NOTE_ID, curate_demote, curate_star, star_paper, tag_paper
from labpaper.keys import new_local_key
from labpaper.read.reader import PaperReader
from labpaper.read.subset import export_subset
from labpaper.store.catalog import CATALOG_FILENAME, build_catalog, open_catalog_connection
from labpaper.store.layout import RELEASES, init_store
from labpaper.store.release import (
    release_dir,
    stage_release,
    verify_release_manifest,
    write_gcs_head,
)
from labpaper.store.schemas import (
    CURATION_NOTE_KINDS,
    FILES,
    PAPER_ITEMS,
    PAPER_REKEYS,
    PAPER_SOURCES,
    PAPERS,
    RELEASE_DATA_TABLES,
    read_table,
)
from labpaper.store.tables import PaperTables
from labpaper.sync.compactor import compact
from labpaper.sync.inbox import DeltaOp, upload_inbox_batch, verify_local_batch


def _seed_gcs_release(
    backend: FakeGcsBackend,
    work: Path,
    release_id: str,
    tables_by_name: dict[str, list[dict[str, object]]],
) -> None:
    rdir = work / release_id
    staged = stage_release(rdir, release_id, tables_by_name, build_catalog=False)
    for artifact in sorted(rdir.iterdir()):
        if artifact.is_file():
            backend.upload_file(f"{RELEASES}/{release_id}/{artifact.name}", artifact)
    write_gcs_head(backend, staged.head, if_generation_match=0)


def test_star_and_unstar_local_updates_curation_notes_and_audit(tmp_path: Path) -> None:
    assert "star" in CURATION_NOTE_KINDS
    assert STAR_NOTE_ID == "star"

    root = init_store(tmp_path / "store", write_pointer=False)
    today = dt.date(2026, 6, 1)
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637862", "pmid": 39637862, "status": "fetched", "added": today})

    starred_row = star_paper(
        tables,
        "39637862",
        starred=True,
        actor="alice",
        now="2026-06-01T10:00:00Z",
    )
    assert starred_row["paper"] == "39637862"
    assert starred_row["note_id"] == "star"
    assert starred_row["kind"] == "star"
    assert starred_row["value"] == "star"
    assert starred_row["author"] == "alice"
    assert starred_row["deleted"] is False
    assert tables.curation_audit[-1]["action"] == "star"
    assert tables.curation_audit[-1]["target_key"] == "39637862/star"

    tables.save(today, release_id="rel-star-1")
    reloaded = PaperTables.load(root, today)
    star_notes = [n for n in reloaded.curation_notes if n["paper"] == "39637862"]
    assert len(star_notes) == 1
    assert star_notes[0]["kind"] == "star"
    assert star_notes[0]["deleted"] is False

    unstar_res = curate_star(
        reloaded,
        "39637862",
        starred=False,
        actor="bob",
        now="2026-06-01T11:00:00Z",
    )
    assert unstar_res["paper_key"] == "39637862"
    assert unstar_res["starred"] is False
    assert unstar_res["deleted"] is True
    assert unstar_res["note_id"] == "star"
    assert unstar_res["kind"] == "star"

    reloaded.save(today, release_id="rel-star-2")
    after_unstar = PaperTables.load(root, today)
    unstarred_notes = [n for n in after_unstar.curation_notes if n["paper"] == "39637862"]
    assert len(unstarred_notes) == 1
    assert unstarred_notes[0]["deleted"] is True
    assert after_unstar.curation_audit[-1]["action"] == "unstar"


def test_curate_star_inbox_compaction_round_trip(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    today = dt.date(2026, 6, 2)
    _seed_gcs_release(
        backend,
        tmp_path / "seed",
        "rel-001",
        {
            PAPERS.name: [
                {"paper": "39637862", "pmid": 39637862, "status": "fetched", "added": today}
            ]
        },
    )

    res_star = curate_star(
        None,
        "39637862",
        starred=True,
        actor="alice",
        now="2026-06-02T10:00:00Z",
        gcs_backend=backend,
        batch_id="star-on",
    )
    assert res_star["starred"] is True
    assert res_star["batch_id"] == "star-on"

    # Bot batch with a later timestamp still cannot overwrite human star.
    upload_inbox_batch(
        backend,
        "bot",
        "bot-clobber",
        [
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="bot",
                ts="2026-06-02T10:30:00Z",
                actor="bot",
                row={
                    "paper": "39637862",
                    "note_id": STAR_NOTE_ID,
                    "kind": "star",
                    "value": "star",
                    "author": "bot",
                    "updated_at": "2026-06-02T10:30:00Z",
                    "deleted": True,
                },
            )
        ],
        role="bot",
        created_at="2026-06-02T10:30:00Z",
    )
    res1 = compact(backend, tmp_path / "work-star", release_id="rel-002", today=today)
    assert res1.batches_merged == 2

    cat1 = tmp_path / "cat1.sqlite"
    backend.download_file(f"{RELEASES}/rel-002/{CATALOG_FILENAME}", cat1)
    with PaperReader.open_catalog(cat1) as reader:
        paper = reader.paper("39637862")
        assert paper is not None
        assert paper.starred is True

    # Later human unstar wins via UTC LWW.
    res_unstar = curate_star(
        None,
        "39637862",
        starred=False,
        actor="bob",
        now="2026-06-02T11:00:00Z",
        gcs_backend=backend,
        batch_id="star-off",
    )
    assert res_unstar["starred"] is False
    compact(backend, tmp_path / "work-unstar", release_id="rel-003", today=today)

    cat2 = tmp_path / "cat2.sqlite"
    backend.download_file(f"{RELEASES}/rel-003/{CATALOG_FILENAME}", cat2)
    with PaperReader.open_catalog(cat2) as reader:
        paper = reader.paper("39637862")
        assert paper is not None
        assert paper.starred is False


def test_reader_list_papers_and_starred_filter_parquet_and_sqlite(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store", write_pointer=False)
    today = dt.date(2026, 6, 3)
    tables = PaperTables.load(root, today)
    for pmid in ("39637863", "39637861", "39637862"):
        tables.add_paper({"paper": pmid, "pmid": int(pmid), "status": "fetched", "added": today})

    star_paper(tables, "39637861", starred=True, actor="alice", now="2026-06-03T09:00:00Z")
    tag_paper(
        tables,
        "39637861",
        "Brain-Atlas",
        kind="collection",
        actor="alice",
        now="2026-06-03T09:01:00Z",
    )
    tag_paper(tables, "39637861", "methods", kind="tag", actor="alice", now="2026-06-03T09:02:00Z")

    star_paper(tables, "39637862", starred=True, actor="alice", now="2026-06-03T09:03:00Z")
    star_paper(tables, "39637862", starred=False, actor="bob", now="2026-06-03T09:04:00Z")
    tag_paper(
        tables,
        "39637862",
        "Brain-Atlas",
        kind="collection",
        actor="alice",
        now="2026-06-03T09:05:00Z",
    )
    tag_paper(tables, "39637862", "old-tag", kind="tag", actor="alice", now="2026-06-03T09:05:00Z")
    tag_paper(
        tables,
        "39637862",
        "old-tag",
        kind="tag",
        remove=True,
        actor="bob",
        now="2026-06-03T09:06:00Z",
    )

    star_paper(tables, "39637863", starred=True, actor="alice", now="2026-06-03T09:07:00Z")
    tag_paper(tables, "39637863", "methods", kind="tag", actor="alice", now="2026-06-03T09:08:00Z")

    rel_id = tables.save(today, release_id="rel-facets", build_catalog=False)
    rdir = release_dir(root, rel_id)

    def _assert_facets(reader: PaperReader) -> None:
        assert [p.key for p in reader.list_papers()] == ["39637861", "39637862", "39637863"]
        assert [p.key for p in reader.starred_papers()] == ["39637861", "39637863"]
        assert [p.key for p in reader.list_papers(starred=False)] == ["39637862"]
        assert [p.key for p in reader.list_papers(collection="brain-atlas")] == [
            "39637861",
            "39637862",
        ]
        assert [p.key for p in reader.list_papers(collection="Brain-Atlas", starred=True)] == [
            "39637861"
        ]
        assert [p.key for p in reader.list_papers(tag="methods")] == ["39637861", "39637863"]
        assert [p.key for p in reader.list_papers(tag="old-tag")] == []
        p1 = reader.paper("39637861")
        assert p1 is not None
        assert p1.starred is True
        assert p1.collections == ("Brain-Atlas",)
        assert p1.tags == ("methods",)
        p2 = reader.paper("39637862")
        assert p2 is not None
        assert p2.starred is False
        assert p2.collections == ("Brain-Atlas",)
        assert p2.tags == ()

    with PaperReader.open(root, release_id=rel_id) as pq_reader:
        _assert_facets(pq_reader)

    cat_path = build_catalog(rdir, release_id=rel_id)
    with PaperReader.open(root, release_id=rel_id) as sql_reader:
        _assert_facets(sql_reader)
    with PaperReader.open_catalog(cat_path) as cat_reader:
        _assert_facets(cat_reader)


def test_soft_archive_lab_curated_survives_compaction_without_deleting_files(
    tmp_path: Path,
) -> None:
    backend = FakeGcsBackend()
    today = dt.date(2026, 6, 4)
    pdf_path = "papers/39637nnn/39637862/39637862.pdf"
    fig_path = "papers/39637nnn/39637862/fig/fig1.png"
    backend.put_bytes(pdf_path, b"%PDF-1.4\nbody")
    backend.put_bytes(fig_path, b"\x89PNG\r\n\x1a\nfig")

    _seed_gcs_release(
        backend,
        tmp_path / "seed",
        "rel-001",
        {
            PAPERS.name: [
                {
                    "paper": "39637862",
                    "pmid": 39637862,
                    "status": "fetched",
                    "added": today,
                    "priority": True,
                }
            ],
            PAPER_SOURCES.name: [
                {
                    "paper": "39637862",
                    "source_type": "lab_curated",
                    "source_id": "manual:alice",
                    "active": True,
                    "added": today,
                    "added_by": "alice",
                }
            ],
            FILES.name: [
                {
                    "paper": "39637862",
                    "kind": "pdf",
                    "name": "39637862.pdf",
                    "path": pdf_path,
                    "size": 13,
                    "md5": "0" * 32,
                    "state": "held",
                },
                {
                    "paper": "39637862",
                    "kind": "figure",
                    "name": "fig1.png",
                    "path": fig_path,
                    "size": 11,
                    "md5": "1" * 32,
                    "state": "held",
                },
            ],
            PAPER_ITEMS.name: [
                {
                    "paper": "39637862",
                    "item_id": "supp_table:S1",
                    "item_type": "supp_table",
                    "label": "Table S1",
                    "state": "lost",
                }
            ],
        },
    )

    demote_res = curate_demote(
        None,
        "39637862",
        actor="alice",
        note="soft-archived",
        source_types=("lab_curated",),
        now="2026-06-04T10:00:00Z",
        gcs_backend=backend,
        batch_id="soft-archive-1",
    )
    assert demote_res["priority"] is False
    assert demote_res["closed_lost_items"] == 1

    compact(backend, tmp_path / "work-archive", release_id="rel-002", today=today)

    # Physical files still exist in GCS and in catalog.sqlite (no delete guard trip).
    assert backend.get_bytes(pdf_path)[0] == b"%PDF-1.4\nbody"
    assert backend.get_bytes(fig_path)[0] == b"\x89PNG\r\n\x1a\nfig"

    cat_path = tmp_path / "archived.sqlite"
    backend.download_file(f"{RELEASES}/rel-002/{CATALOG_FILENAME}", cat_path)
    with contextlib.closing(open_catalog_connection(cat_path)) as conn:
        src_row = conn.execute(
            "SELECT active, note FROM paper_sources "
            "WHERE paper = ? AND source_type = 'lab_curated'",
            ("39637862",),
        ).fetchone()
        assert src_row is not None
        assert src_row["active"] == 0
        assert src_row["note"] == "soft-archived"

    with PaperReader.open_catalog(cat_path) as reader:
        paper = reader.paper("39637862")
        assert paper is not None
        assert paper.priority is False
        assert {f.path for f in paper.files} == {pdf_path, fig_path}
        assert reader.lost_items("39637862") == []
        assert len(paper.items) == 1
        assert paper.items[0].state == "superseded"


def test_single_hop_rekey_recorded_in_paper_rekeys_and_catalog(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store", write_pointer=False)
    today = dt.date(2026, 6, 5)
    tables = PaperTables.load(root, today)
    local_key = new_local_key(timestamp_ms=1_780_000_000_000)
    tables.add_paper({"paper": local_key, "status": "fetched", "added": today, "priority": True})
    tables.put_info({"paper": local_key, "title": "Single Hop Draft"})

    dst = tables.rekey(local_key, "39637862")
    assert dst == "39637862"
    assert local_key in tables.rekeys
    assert tables.rekeys[local_key]["new_key"] == "39637862"
    assert tables.rekeys[local_key]["rekeyed_at"]
    assert tables.resolve_key(local_key) == "39637862"

    rel_id = tables.save(today, release_id="rel-rekey", build_catalog=False)
    rdir = release_dir(root, rel_id)

    manifest_rows = verify_release_manifest(rdir)
    assert len(manifest_rows) == len(RELEASE_DATA_TABLES) == 13
    assert any(r["table"] == PAPER_REKEYS.name and r["rows"] == 1 for r in manifest_rows)

    pq_rows = read_table(rdir, PAPER_REKEYS)
    assert len(pq_rows) == 1
    assert pq_rows[0]["old_key"] == local_key
    assert pq_rows[0]["new_key"] == "39637862"

    def _assert_single_hop(reader: PaperReader) -> None:
        assert reader.resolve_rekey(local_key) == "39637862"
        assert reader.resolve_rekey("39637862") is None
        assert reader.rekeys() == {local_key: "39637862"}
        assert reader.resolve_key(local_key) == "39637862"
        found = reader.paper(local_key)
        assert found is not None
        assert found.key == "39637862"
        assert found.info is not None
        assert found.info.title == "Single Hop Draft"

    with PaperReader.open(root, release_id=rel_id) as pq_reader:
        _assert_single_hop(pq_reader)

    cat_path = build_catalog(rdir, release_id=rel_id)
    with contextlib.closing(open_catalog_connection(cat_path)) as conn:
        sql_rows = conn.execute("SELECT old_key, new_key, rekeyed_at FROM paper_rekeys").fetchall()
        assert len(sql_rows) == 1
        assert sql_rows[0]["old_key"] == local_key
        assert sql_rows[0]["new_key"] == "39637862"
        assert sql_rows[0]["rekeyed_at"]

    with PaperReader.open(root, release_id=rel_id) as sql_reader:
        _assert_single_hop(sql_reader)
    with PaperReader.open_catalog(cat_path) as cat_reader:
        _assert_single_hop(cat_reader)


def test_transitive_rekey_chain_local_to_doi_to_pmid_in_parquet_and_catalog(
    tmp_path: Path,
) -> None:
    root = init_store(tmp_path / "store", write_pointer=False)
    today = dt.date(2026, 6, 6)
    tables = PaperTables.load(root, today)
    local_key = new_local_key(timestamp_ms=1_780_100_000_000)
    doi_key = "10.1038/s41586-026-00001-x"
    pmid_key = "39637900"

    tables.add_paper({"paper": local_key, "status": "fetched", "added": today, "priority": True})
    tables.put_info({"paper": local_key, "title": "Multi-Hop Paper"})

    # Hop 1: local -> DOI
    assert tables.rekey(local_key, doi_key) == doi_key
    # Hop 2: DOI -> PMID
    assert tables.rekey(doi_key, pmid_key) == pmid_key
    assert tables.resolve_key(local_key) == pmid_key
    assert tables.resolve_key(doi_key) == pmid_key

    rel_id = tables.save(today, release_id="rel-chain", build_catalog=False)
    rdir = release_dir(root, rel_id)

    # Both hops stored as distinct rows in paper_rekeys.
    raw_rows = read_table(rdir, PAPER_REKEYS)
    assert {(r["old_key"], r["new_key"]) for r in raw_rows} == {
        (local_key, doi_key),
        (doi_key, pmid_key),
    }

    # Verify Parquet backend before building catalog.sqlite.
    with PaperReader.open(root, release_id=rel_id) as pq_reader:
        assert pq_reader.resolve_rekey(local_key) == pmid_key
        assert pq_reader.resolve_rekey(doi_key) == pmid_key
        assert pq_reader.resolve_rekey(pmid_key) is None
        assert pq_reader.rekeys() == {local_key: pmid_key, doi_key: pmid_key}
        assert pq_reader.paper(local_key) is not None
        assert pq_reader.paper(local_key).key == pmid_key  # type: ignore[union-attr]

    # Build catalog.sqlite on the same release and verify SQLite backend.
    cat_path = build_catalog(rdir, release_id=rel_id)
    with PaperReader.open_catalog(cat_path) as sql_reader:
        assert sql_reader.resolve_rekey(local_key) == pmid_key
        assert sql_reader.resolve_rekey(doi_key) == pmid_key
        assert sql_reader.resolve_rekey(pmid_key) is None
        assert sql_reader.rekeys() == {local_key: pmid_key, doi_key: pmid_key}
        batch = sql_reader.papers([local_key, doi_key])
        assert set(batch) == {local_key, doi_key}
        assert batch[local_key].key == pmid_key
        assert batch[doi_key].key == pmid_key

    # Portable subset preserves the full rekey chain into selected papers.
    subset_root = tmp_path / "subset"
    export_subset(root, subset_root, [pmid_key], release_id=rel_id, build_sqlite=False)
    with PaperReader.open(subset_root) as sub_reader:
        assert sub_reader.resolve_rekey(local_key) == pmid_key
        assert sub_reader.rekeys() == {local_key: pmid_key, doi_key: pmid_key}

    # Cycle guard: malformed cycle never hangs resolve_rekey or rekeys().
    cycle_cat = tmp_path / "cycle.sqlite"
    cycle_cat.write_bytes(cat_path.read_bytes())
    with contextlib.closing(sqlite3.connect(cycle_cat)) as conn:
        conn.execute("DELETE FROM paper_rekeys")
        conn.execute(
            "INSERT INTO paper_rekeys (old_key, new_key, rekeyed_at) VALUES (?, ?, ?)",
            (local_key, doi_key, "2026-06-06T00:00:00Z"),
        )
        conn.execute(
            "INSERT INTO paper_rekeys (old_key, new_key, rekeyed_at) VALUES (?, ?, ?)",
            (doi_key, local_key, "2026-06-06T00:01:00Z"),
        )
        conn.commit()
    with PaperReader.open_catalog(cycle_cat) as cycle_reader:
        assert cycle_reader.resolve_rekey(local_key) is None
        assert cycle_reader.rekeys() == {}

    # Legacy catalog lacking paper_rekeys table degrades gracefully.
    legacy_cat = tmp_path / "legacy.sqlite"
    legacy_cat.write_bytes(cat_path.read_bytes())
    with contextlib.closing(sqlite3.connect(legacy_cat)) as conn:
        conn.execute("DROP TABLE paper_rekeys")
        conn.commit()
    with PaperReader.open_catalog(legacy_cat) as legacy_reader:
        assert legacy_reader.resolve_rekey(local_key) is None
        assert legacy_reader.rekeys() == {}
        assert legacy_reader.paper(pmid_key) is not None


def test_compactor_preserves_paper_rekeys_history_across_releases(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    today = dt.date(2026, 6, 7)
    local_key = new_local_key(timestamp_ms=1_780_200_000_000)
    doi_key = "10.1038/s41586-026-00002-y"
    pmid_key = "39637901"

    # Release 1 already carries the first hop: local -> DOI.
    _seed_gcs_release(
        backend,
        tmp_path / "seed",
        "rel-001",
        {
            PAPERS.name: [{"paper": doi_key, "doi": doi_key, "status": "fetched", "added": today}],
            PAPER_REKEYS.name: [
                {
                    "old_key": local_key,
                    "new_key": doi_key,
                    "rekeyed_at": "2026-06-07T08:00:00Z",
                }
            ],
        },
    )

    # Release 2 adds hop 2 (DOI -> PMID) via inbox delta.
    upload_inbox_batch(
        backend,
        "acquire",
        "rekey-hop-2",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="bot",
                ts="2026-06-07T09:00:00Z",
                actor="bot",
                row={
                    "paper": pmid_key,
                    "pmid": int(pmid_key),
                    "doi": doi_key,
                    "status": "fetched",
                    "added": today,
                },
            ),
            DeltaOp(
                op="delete",
                table="papers",
                role="bot",
                ts="2026-06-07T09:00:00Z",
                actor="bot",
                row={"paper": doi_key},
            ),
            DeltaOp(
                op="upsert",
                table="paper_rekeys",
                role="bot",
                ts="2026-06-07T09:00:00Z",
                actor="bot",
                row={
                    "old_key": doi_key,
                    "new_key": pmid_key,
                    "rekeyed_at": "2026-06-07T09:00:00Z",
                },
            ),
        ],
        role="bot",
        created_at="2026-06-07T09:00:00Z",
    )
    compact(backend, tmp_path / "work-hop2", release_id="rel-002", today=today)

    # Release 3 applies a GCS-mode curation batch using the old local_key (tests rekey resolution
    # in _resolve_existing_gcs_paper as well as preservation of paper_rekeys history).
    res_star = curate_star(
        None,
        local_key,
        starred=True,
        actor="alice",
        now="2026-06-07T10:00:00Z",
        gcs_backend=backend,
        batch_id="star-after-rekey",
    )
    assert res_star["paper_key"] == pmid_key
    compact(backend, tmp_path / "work-star", release_id="rel-003", today=today)

    cat_path = tmp_path / "rel3.sqlite"
    backend.download_file(f"{RELEASES}/rel-003/{CATALOG_FILENAME}", cat_path)
    with PaperReader.open_catalog(cat_path) as reader:
        assert reader.resolve_rekey(local_key) == pmid_key
        assert reader.resolve_rekey(doi_key) == pmid_key
        assert reader.rekeys() == {local_key: pmid_key, doi_key: pmid_key}
        found = reader.paper(local_key)
        assert found is not None
        assert found.key == pmid_key
        assert found.starred is True


def test_cli_curate_star_and_unstar_local_and_inbox(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store", write_pointer=False)
    inbox_root = tmp_path / "inbox_out"
    today = dt.date(2026, 6, 8)
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39637902", "pmid": 39637902, "status": "fetched", "added": today})
    tables.save(today, release_id="rel-cli-seed")

    runner = CliRunner()
    res_star = runner.invoke(
        app,
        [
            "curate",
            "star",
            "39637902",
            "--root",
            str(root),
            "--inbox-root",
            str(inbox_root),
            "--batch-id",
            "cli-star-1",
            "--actor",
            "alice",
        ],
    )
    assert res_star.exit_code == 0, res_star.output
    out_star = json.loads(res_star.output)
    assert out_star["paper_key"] == "39637902"
    assert out_star["starred"] is True
    assert out_star["deleted"] is False
    assert out_star["batch_id"] == "cli-star-1"

    verified_star = verify_local_batch(
        Path(out_star["batch_dir"]), site="lims", batch_id="cli-star-1"
    )
    assert any(
        op.table == "curation_notes" and op.row["kind"] == "star" and op.row["deleted"] is False
        for op in verified_star.ops
    )
    with PaperReader.open(root) as reader:
        assert [p.key for p in reader.starred_papers()] == ["39637902"]

    res_unstar = runner.invoke(
        app,
        [
            "curate",
            "unstar",
            "39637902",
            "--root",
            str(root),
            "--inbox-root",
            str(inbox_root),
            "--batch-id",
            "cli-unstar-1",
            "--actor",
            "bob",
        ],
    )
    assert res_unstar.exit_code == 0, res_unstar.output
    out_unstar = json.loads(res_unstar.output)
    assert out_unstar["paper_key"] == "39637902"
    assert out_unstar["starred"] is False
    assert out_unstar["deleted"] is True

    with PaperReader.open(root) as reader:
        assert reader.starred_papers() == []
