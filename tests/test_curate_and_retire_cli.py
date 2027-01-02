"""CLI tests for manual curation (``labpaper curate``) and author retirement (``labpaper authors retire``)."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from typer.testing import CliRunner

from labpaper.cli import app
from labpaper.keys import is_local_key
from labpaper.store.layout import init_store
from labpaper.store.tables import PaperTables
from labpaper.sync.inbox import verify_local_batch


def test_curate_add_local_pmid_doi_and_generated_local_key(tmp_path: Path) -> None:
    root = init_store(tmp_path / "store")
    inbox_root = tmp_path / "inbox_out"
    runner = CliRunner()

    # 1. PMID with title, collections, tags, note, and local + inbox dual emission.
    res_pmid = runner.invoke(
        app,
        [
            "curate",
            "add",
            "39500001",
            "--root",
            str(root),
            "--inbox-root",
            str(inbox_root),
            "--batch-id",
            "batch-add-pmid",
            "--title",
            "Manual PMID Paper",
            "--collection",
            "brain-atlas",
            "--tag",
            "priority-read",
            "--note",
            "Key enhancer figure",
            "--actor",
            "alice",
        ],
    )
    assert res_pmid.exit_code == 0, res_pmid.output
    out_pmid = json.loads(res_pmid.output)
    assert out_pmid["paper_key"] == "39500001"
    assert out_pmid["priority"] is True
    assert out_pmid["batch_id"] == "batch-add-pmid"
    assert out_pmid["batch_dir"] is not None

    verified = verify_local_batch(
        Path(out_pmid["batch_dir"]), site="lims", batch_id="batch-add-pmid"
    )
    assert any(op.table == "papers" and op.row["paper"] == "39500001" for op in verified.ops)
    assert any(
        op.table == "paper_sources" and op.row["source_type"] == "lab_curated"
        for op in verified.ops
    )

    # 2. DOI normalization.
    res_doi = runner.invoke(
        app,
        [
            "curate",
            "add",
            "https://doi.org/10.1038/S41586-025-00001-X",
            "--root",
            str(root),
            "--actor",
            "alice",
        ],
    )
    assert res_doi.exit_code == 0, res_doi.output
    out_doi = json.loads(res_doi.output)
    assert out_doi["paper_key"] == "10.1038/s41586-025-00001-x"

    # 3. Omitted identifier generates a local:<ulid> key.
    res_local = runner.invoke(
        app,
        [
            "curate",
            "add",
            "--root",
            str(root),
            "--title",
            "Unpublished Draft",
            "--actor",
            "bob",
        ],
    )
    assert res_local.exit_code == 0, res_local.output
    out_local = json.loads(res_local.output)
    local_key = out_local["paper_key"]
    assert is_local_key(local_key)

    tables = PaperTables.load(root, dt.date(2026, 6, 1))
    assert tables.papers["39500001"]["priority"] is True
    assert tables.info["39500001"]["title"] == "Manual PMID Paper"
    assert tables.papers["10.1038/s41586-025-00001-x"]["priority"] is True
    assert tables.papers[local_key]["priority"] is True
    assert tables.info[local_key]["title"] == "Unpublished Draft"
    assert any(
        s["source_type"] == "lab_curated" and s["active"] is True
        for s in tables.sources_for(local_key)
    )
    note_ids = {n["note_id"] for n in tables.curation_notes if n["paper"] == "39500001"}
    assert "collection:brain-atlas" in note_ids
    assert "tag:priority-read" in note_ids
    assert any(n.startswith("note:") for n in note_ids)
    assert any(
        a["action"] == "manual_add" and a["target_key"] == local_key for a in tables.curation_audit
    )


def test_curate_promote_local_sets_priority_note_and_audit(tmp_path: Path) -> None:
    from labpaper.curation.curation import PROMOTION_NOTE_ID, add_source

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    tables.add_paper({"paper": "39500002", "pmid": 39500002, "added": today, "priority": False})
    add_source(tables, "39500002", "geo_link", source_ref="GSE50002", actor="sync", today=today)
    tables.save(today)

    runner = CliRunner()
    res = runner.invoke(
        app,
        [
            "curate",
            "promote",
            "39500002",
            "--root",
            str(root),
            "--note",
            "Grant hero figure",
            "--actor",
            "alice",
        ],
    )
    assert res.exit_code == 0, res.output
    out = json.loads(res.output)
    assert out["paper_key"] == "39500002"
    assert out["priority"] is True

    reloaded = PaperTables.load(root, today)
    assert reloaded.papers["39500002"]["priority"] is True
    assert any(
        s["source_type"] == "promoted_geo" and s["active"] is True
        for s in reloaded.sources_for("39500002")
    )
    assert any(
        n["paper"] == "39500002"
        and n["note_id"] == PROMOTION_NOTE_ID
        and n["value"] == "Grant hero figure"
        and not n["deleted"]
        for n in reloaded.curation_notes
    )
    assert any(
        a["action"] == "priority_promoted" and a["target_key"] == "39500002"
        for a in reloaded.curation_audit
    )

    missing = runner.invoke(app, ["curate", "promote", "39999999", "--root", str(root)])
    assert missing.exit_code == 1


def test_curate_demote_local_is_non_destructive_and_closes_lost_items(tmp_path: Path) -> None:
    from labpaper.curation.curation import add_source, promote_paper

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    key = "39500003"
    tables.add_paper({"paper": key, "pmid": 39500003, "added": today, "priority": True})
    add_source(tables, key, "geo_link", source_ref="GSE50003", actor="sync", today=today)
    add_source(tables, key, "lab_curated", source_ref="manual:alice", actor="alice", today=today)
    promote_paper(tables, key, actor="alice", note="grant", today=today)
    saved_pdf = tables.write_file(
        key, "pdf", f"{key}.pdf", b"%PDF-1.4 preserve me", tier="pmc", fetched=today
    )
    tables.put_item({"paper": key, "item_id": "fig_lost", "item_type": "main_fig", "state": "lost"})
    tables.put_item({"paper": key, "item_id": "fig_held", "item_type": "main_fig", "state": "held"})
    tables.save(today)

    runner = CliRunner()
    # Partial demote of lab_curated leaves promoted_geo and its PROMOTION_NOTE_ID active.
    res_part = runner.invoke(
        app,
        [
            "curate",
            "demote",
            key,
            "--root",
            str(root),
            "--source-type",
            "lab_curated",
            "--note",
            "remove manual add",
            "--actor",
            "bob",
        ],
    )
    assert res_part.exit_code == 0, res_part.output
    out_part = json.loads(res_part.output)
    assert out_part["priority"] is True
    assert out_part["closed_lost_items"] == 0
    mid = PaperTables.load(root, today)
    assert any(
        n["paper"] == key and n["note_id"] == "priority_promoted" and not n["deleted"]
        for n in mid.curation_notes
    )

    # Full demote clears remaining non-GEO source -> priority=False, closes lost, keeps PDF.
    res_full = runner.invoke(
        app,
        [
            "curate",
            "demote",
            key,
            "--root",
            str(root),
            "--note",
            "no longer priority",
            "--actor",
            "bob",
        ],
    )
    assert res_full.exit_code == 0, res_full.output
    out_full = json.loads(res_full.output)
    assert out_full["paper_key"] == key
    assert out_full["priority"] is False
    assert out_full["closed_lost_items"] == 1

    reloaded = PaperTables.load(root, today)
    assert reloaded.papers[key]["priority"] is False
    assert (root / str(saved_pdf["path"])).is_file()
    assert any(f["kind"] == "pdf" for f in reloaded.files_for(key))
    items = {i["item_id"]: i for i in reloaded.items_for(key)}
    assert items["fig_lost"]["state"] == "superseded"
    assert "no longer priority" in str(items["fig_lost"]["note"])
    assert items["fig_held"]["state"] == "held"
    assert any(
        a["action"] == "demoted" and a["target_key"] == key and a["role"] == "human"
        for a in reloaded.curation_audit
    )
    assert any(
        n["paper"] == key and n["note_id"] == "priority_promoted" and n["deleted"]
        for n in reloaded.curation_notes
    )


def test_curate_tag_local_attaches_and_removes_collections_and_tags(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    key = "39500004"
    tables.add_paper({"paper": key, "pmid": 39500004, "added": today})
    tables.save(today)

    runner = CliRunner()
    res_col = runner.invoke(
        app,
        ["curate", "tag", key, "epigenomics", "--root", str(root), "--actor", "alice"],
    )
    assert res_col.exit_code == 0, res_col.output
    out_col = json.loads(res_col.output)
    assert out_col["note_id"] == "collection:epigenomics"
    assert out_col["deleted"] is False

    res_tag = runner.invoke(
        app,
        [
            "curate",
            "tag",
            key,
            "high-impact",
            "--kind",
            "tag",
            "--root",
            str(root),
            "--actor",
            "alice",
        ],
    )
    assert res_tag.exit_code == 0, res_tag.output
    assert json.loads(res_tag.output)["note_id"] == "tag:high-impact"

    res_rm = runner.invoke(
        app,
        [
            "curate",
            "tag",
            key,
            "high-impact",
            "--kind",
            "tag",
            "--remove",
            "--root",
            str(root),
            "--actor",
            "bob",
        ],
    )
    assert res_rm.exit_code == 0, res_rm.output
    assert json.loads(res_rm.output)["deleted"] is True

    reloaded = PaperTables.load(root, today)
    notes = {n["note_id"]: n for n in reloaded.curation_notes if n["paper"] == key}
    assert notes["collection:epigenomics"]["deleted"] is False
    assert notes["tag:high-impact"]["deleted"] is True
    actions = {a["action"] for a in reloaded.curation_audit}
    assert {"add_collection", "add_tag", "remove_tag"} <= actions


def test_curate_note_local_attaches_and_updates_reading_notes(tmp_path: Path) -> None:
    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)
    key = "39500005"
    tables.add_paper({"paper": key, "pmid": 39500005, "added": today})
    tables.save(today)

    runner = CliRunner()
    res_new = runner.invoke(
        app,
        [
            "curate",
            "note",
            key,
            "Initial reading summary",
            "--note-id",
            "summary-1",
            "--root",
            str(root),
            "--actor",
            "alice",
        ],
    )
    assert res_new.exit_code == 0, res_new.output
    assert json.loads(res_new.output)["note_id"] == "summary-1"

    # Update the same note_id in place.
    res_upd = runner.invoke(
        app,
        [
            "curate",
            "note",
            key,
            "Revised summary with methods",
            "--note-id",
            "summary-1",
            "--root",
            str(root),
            "--actor",
            "bob",
        ],
    )
    assert res_upd.exit_code == 0, res_upd.output

    # Omitting --note-id generates a unique note_id.
    res_auto = runner.invoke(
        app,
        ["curate", "note", key, "Second standalone note", "--root", str(root), "--actor", "bob"],
    )
    assert res_auto.exit_code == 0, res_auto.output
    auto_id = json.loads(res_auto.output)["note_id"]
    assert auto_id.startswith("note:")

    reloaded = PaperTables.load(root, today)
    notes = {n["note_id"]: n for n in reloaded.curation_notes if n["paper"] == key}
    assert notes["summary-1"]["value"] == "Revised summary with methods"
    assert notes["summary-1"]["author"] == "bob"
    assert notes[auto_id]["value"] == "Second standalone note"
    assert sum(1 for a in reloaded.curation_audit if a["action"] == "add_note") == 3


def test_authors_retire_local_non_destructive_and_preserves_multi_source_papers(
    tmp_path: Path,
) -> None:
    from _fake_gcs import FakeGcsBackend
    from labpaper.authors.guard import AuthorDossier
    from labpaper.authors.onboard import approve_author
    from labpaper.cli.common import use_cli_factories
    from labpaper.curation.curation import add_source

    today = dt.date(2026, 6, 1)
    root = init_store(tmp_path / "store")
    tables = PaperTables.load(root, today)

    dossier = AuthorDossier(
        author_id="t2:retiring-pi",
        canonical_name="Retiring PI",
        orcids=("0000-0001-8622-6991",),
        included_openalex_ids=("A5067890001",),
        active=True,
    )
    approve_author(dossier, tables=tables, actor="curator", now="2026-06-01T09:00:00Z")

    for pkey in ("39500006", "39500007"):
        tables.add_paper({"paper": pkey, "pmid": int(pkey), "added": today, "priority": True})
        add_source(tables, pkey, "geo_link", source_ref=f"GSE{pkey}", today=today)
        tables.write_file(pkey, "pdf", f"{pkey}.pdf", b"%PDF-1.4 keep", tier="pmc", fetched=today)
        tables.put_item(
            {"paper": pkey, "item_id": "fig_lost", "item_type": "main_fig", "state": "lost"}
        )
        tables.put_item(
            {"paper": pkey, "item_id": "fig_held", "item_type": "main_fig", "state": "held"}
        )

    add_source(tables, "39500006", "tier2_author", source_ref="t2:retiring-pi", today=today)
    add_source(tables, "39500007", "tier2_author", source_ref="t2:retiring-pi", today=today)
    add_source(tables, "39500007", "tier2_author", source_ref="t2:active-pi", today=today)
    pdf_path = root / str(tables.files_for("39500006")[0]["path"])
    tables.save(today)

    backend = FakeGcsBackend()
    runner = CliRunner()
    with use_cli_factories(gcs_backend=lambda *_args: backend):
        res = runner.invoke(
            app,
            [
                "authors",
                "retire",
                "t2:retiring-pi",
                "--root",
                str(root),
                "--bucket",
                "lab-papers",
                "--batch-id",
                "retire-dual-1",
                "--note",
                "lab graduated",
                "--actor",
                "pi-lead",
            ],
        )
    assert res.exit_code == 0, res.output
    out = json.loads(res.output)
    assert out["author_id"] == "t2:retiring-pi"
    assert out["closed_lost_items"] == 1
    assert out["batch_id"] == "retire-dual-1"
    assert backend.head("inbox/lims/retire-dual-1/_READY.json") is not None

    reloaded = PaperTables.load(root, today)
    assert reloaded.curated_authors["t2:retiring-pi"]["active"] is False
    assert reloaded.papers["39500006"]["priority"] is False
    assert reloaded.papers["39500007"]["priority"] is True
    assert pdf_path.is_file()
    assert any(f["kind"] == "pdf" for f in reloaded.files_for("39500006"))
    items_solo = {i["item_id"]: i for i in reloaded.items_for("39500006")}
    assert items_solo["fig_lost"]["state"] == "superseded"
    assert items_solo["fig_held"]["state"] == "held"
    items_shared = {i["item_id"]: i for i in reloaded.items_for("39500007")}
    assert items_shared["fig_lost"]["state"] == "lost"
    assert any(
        a["action"] == "retire_author" and a["target_key"] == "t2:retiring-pi"
        for a in reloaded.curation_audit
    )


def test_metadata_only_bucket_mode_roundtrips_curation_and_retirement_through_compact(
    tmp_path: Path,
) -> None:
    from _fake_gcs import FakeGcsBackend
    from labpaper.cli.common import use_cli_factories
    from labpaper.curation.curation import PROMOTION_NOTE_ID, read_gcs_release_tables
    from labpaper.store.release import stage_release, write_gcs_head
    from labpaper.store.schemas import (
        CURATED_AUTHORS,
        CURATION_AUDIT,
        CURATION_NOTES,
        FILES,
        PAPER_INFO,
        PAPER_ITEMS,
        PAPER_SOURCES,
        PAPERS,
    )
    from labpaper.sync.compactor import compact

    backend = FakeGcsBackend(bucket="liulab-test")
    seed_ts = "2026-06-01T00:00:00Z"
    seed_date = dt.date(2026, 6, 1)

    staged = stage_release(
        tmp_path / "seed-rel",
        "rel-seed",
        {
            "papers": [
                {"paper": "39100001", "pmid": 39100001, "added": seed_date, "priority": False},
                {"paper": "39100002", "pmid": 39100002, "added": seed_date, "priority": True},
                {"paper": "39100003", "pmid": 39100003, "added": seed_date, "priority": True},
                {"paper": "39100004", "pmid": 39100004, "added": seed_date, "priority": True},
            ],
            "paper_sources": [
                {
                    "paper": "39100001",
                    "source_type": "geo_link",
                    "source_id": "GSE1",
                    "active": True,
                    "added": seed_date,
                    "added_by": "bot",
                },
                {
                    "paper": "39100002",
                    "source_type": "tier2_author",
                    "source_id": "t2:retiring-pi",
                    "active": True,
                    "added": seed_date,
                    "added_by": "curator",
                },
                {
                    "paper": "39100003",
                    "source_type": "tier2_author",
                    "source_id": "t2:retiring-pi",
                    "active": True,
                    "added": seed_date,
                    "added_by": "curator",
                },
                {
                    "paper": "39100003",
                    "source_type": "tier2_author",
                    "source_id": "t2:keep-pi",
                    "active": True,
                    "added": seed_date,
                    "added_by": "curator",
                },
                {
                    "paper": "39100004",
                    "source_type": "geo_link",
                    "source_id": "GSE4",
                    "active": True,
                    "added": seed_date,
                    "added_by": "bot",
                },
                {
                    "paper": "39100004",
                    "source_type": "promoted_geo",
                    "source_id": "promoted:alice",
                    "active": True,
                    "added": seed_date,
                    "added_by": "alice",
                },
            ],
            "files": [
                {
                    "paper": "39100002",
                    "kind": "pdf",
                    "name": "39100002.pdf",
                    "path": "papers/39100/39100002/39100002.pdf",
                    "size": 12,
                    "md5": "def",
                    "state": "held",
                },
                {
                    "paper": "39100004",
                    "kind": "pdf",
                    "name": "39100004.pdf",
                    "path": "papers/39100/39100004/39100004.pdf",
                    "size": 12,
                    "md5": "abc",
                    "state": "held",
                },
            ],
            "paper_items": [
                {
                    "paper": "39100002",
                    "item_id": "fig_lost",
                    "item_type": "main_fig",
                    "state": "lost",
                },
                {
                    "paper": "39100002",
                    "item_id": "fig_held",
                    "item_type": "main_fig",
                    "state": "held",
                },
                {
                    "paper": "39100003",
                    "item_id": "fig_lost",
                    "item_type": "main_fig",
                    "state": "lost",
                },
                {
                    "paper": "39100004",
                    "item_id": "fig_lost",
                    "item_type": "main_fig",
                    "state": "lost",
                },
                {
                    "paper": "39100004",
                    "item_id": "fig_held",
                    "item_type": "main_fig",
                    "state": "held",
                },
            ],
            "curation_notes": [
                {
                    "paper": "39100004",
                    "note_id": PROMOTION_NOTE_ID,
                    "kind": "promotion",
                    "value": "old promo",
                    "author": "alice",
                    "updated_at": seed_ts,
                    "deleted": False,
                },
            ],
            "curated_authors": [
                {
                    "author_id": "t2:retiring-pi",
                    "canonical_name": "Retiring PI",
                    "active": True,
                    "status": "approved",
                    "updated_at": seed_ts,
                },
            ],
        },
        build_catalog=False,
        created_at=seed_ts,
    )
    for artifact in staged.directory.iterdir():
        if artifact.is_file():
            backend.upload_file(f"releases/rel-seed/{artifact.name}", artifact)
    write_gcs_head(backend, staged.head, if_generation_match=0)

    runner = CliRunner()
    with use_cli_factories(gcs_backend=lambda *_args: backend):
        for argv in (
            [
                "curate",
                "add",
                "39100010",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b01-add",
                "--title",
                "Manual GCS",
                "--collection",
                "grant",
                "--tag",
                "focus",
                "--note",
                "initial",
                "--actor",
                "alice",
            ],
            [
                "curate",
                "promote",
                "39100001",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b02-promote",
                "--note",
                "promote on gcs",
                "--actor",
                "alice",
            ],
            [
                "curate",
                "tag",
                "39100001",
                "cohort-a",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b03-tag-add",
                "--actor",
                "alice",
            ],
            [
                "curate",
                "tag",
                "39100001",
                "cohort-a",
                "--remove",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b04-tag-rm",
                "--actor",
                "alice",
            ],
            [
                "curate",
                "note",
                "39100001",
                "GCS reading note",
                "--note-id",
                "gcs-note",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b05-note",
                "--actor",
                "alice",
            ],
            [
                "curate",
                "demote",
                "39100004",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b06-demote",
                "--note",
                "done on gcs",
                "--actor",
                "bob",
            ],
            [
                "authors",
                "retire",
                "t2:retiring-pi",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b07-retire",
                "--note",
                "retired on gcs",
                "--actor",
                "bob",
            ],
        ):
            res = runner.invoke(app, argv)
            assert res.exit_code == 0, f"{argv}: {res.output}"

        # Duplicate batch_id rejected cleanly via ifGenerationMatch=0 CAS.
        res_dup = runner.invoke(
            app,
            [
                "curate",
                "demote",
                "39100004",
                "--bucket",
                "liulab-test",
                "--batch-id",
                "b06-demote",
                "--actor",
                "bob",
            ],
        )
        assert res_dup.exit_code == 1

        # Bucket-only promote, tag, and note reject unknown paper keys without emitting batches.
        for bad_batch, bad_argv in (
            (
                "b99-missing-promote",
                [
                    "curate",
                    "promote",
                    "39999999",
                    "--bucket",
                    "liulab-test",
                    "--batch-id",
                    "b99-missing-promote",
                ],
            ),
            (
                "b99-missing-tag",
                [
                    "curate",
                    "tag",
                    "39999999",
                    "cohort-x",
                    "--bucket",
                    "liulab-test",
                    "--batch-id",
                    "b99-missing-tag",
                ],
            ),
            (
                "b99-missing-note",
                [
                    "curate",
                    "note",
                    "39999999",
                    "Orphan note",
                    "--bucket",
                    "liulab-test",
                    "--batch-id",
                    "b99-missing-note",
                ],
            ),
        ):
            res_missing = runner.invoke(app, bad_argv)
            assert res_missing.exit_code == 1, f"{bad_argv}: {res_missing.output}"
            assert "error:" in res_missing.output
            assert backend.head(f"inbox/lims/{bad_batch}/_READY.json") is None
            assert backend.head(f"inbox/lims/{bad_batch}/delta.jsonl") is None

    assert backend.head("inbox/lims/b01-add/_READY.json") is not None
    assert backend.head("inbox/lims/b07-retire/_READY.json") is not None

    compact(backend, tmp_path / "compact-1", release_id="rel-1")
    _, final_tables = read_gcs_release_tables(
        backend,
        (
            PAPERS,
            PAPER_INFO,
            PAPER_SOURCES,
            PAPER_ITEMS,
            FILES,
            CURATION_NOTES,
            CURATED_AUTHORS,
            CURATION_AUDIT,
        ),
    )
    final_papers = {r["paper"]: r for r in final_tables[PAPERS.name]}
    assert final_papers["39100010"]["priority"] is True
    assert final_papers["39100001"]["priority"] is True
    assert final_papers["39100004"]["priority"] is False
    assert final_papers["39100002"]["priority"] is False
    assert final_papers["39100003"]["priority"] is True

    final_info = {r["paper"]: r for r in final_tables[PAPER_INFO.name]}
    assert final_info["39100010"]["title"] == "Manual GCS"

    final_items = {(r["paper"], r["item_id"]): r for r in final_tables[PAPER_ITEMS.name]}
    assert final_items[("39100004", "fig_lost")]["state"] == "superseded"
    assert final_items[("39100004", "fig_held")]["state"] == "held"
    assert final_items[("39100002", "fig_lost")]["state"] == "superseded"
    assert final_items[("39100002", "fig_held")]["state"] == "held"
    assert final_items[("39100003", "fig_lost")]["state"] == "lost"

    # Non-destructive: stored PDFs remain in files table.
    file_keys = {(r["paper"], r["name"]) for r in final_tables[FILES.name]}
    assert ("39100004", "39100004.pdf") in file_keys
    assert ("39100002", "39100002.pdf") in file_keys

    final_notes = {(r["paper"], r["note_id"]): r for r in final_tables[CURATION_NOTES.name]}
    assert final_notes[("39100001", "collection:cohort-a")]["deleted"] is True
    assert final_notes[("39100001", "gcs-note")]["value"] == "GCS reading note"
    assert final_notes[("39100004", PROMOTION_NOTE_ID)]["deleted"] is True

    final_authors = {r["author_id"]: r for r in final_tables[CURATED_AUTHORS.name]}
    assert final_authors["t2:retiring-pi"]["active"] is False
    assert final_authors["t2:retiring-pi"]["canonical_name"] == "Retiring PI"

    audit_actions = {r["action"] for r in final_tables[CURATION_AUDIT.name]}
    assert {
        "manual_add",
        "priority_promoted",
        "add_collection",
        "remove_collection",
        "add_note",
        "demoted",
        "retire_author",
    } <= audit_actions


def test_shared_gcs_project_option_and_typer_isolation_across_curate_and_retire(
    tmp_path: Path,
    monkeypatch: object,
) -> None:
    import ast
    import re
    from typing import Any

    import pytest

    from _fake_gcs import FakeGcsBackend
    from labpaper import authors as authors_pkg
    from labpaper import curation as curation_pkg
    from labpaper.cli.common import use_cli_factories
    from labpaper.store.release import stage_release, write_gcs_head

    assert isinstance(monkeypatch, pytest.MonkeyPatch)
    ansi_re = re.compile(r"\x1b\[[0-9;]*m")

    sa_path = tmp_path / "sa.json"
    sa_path.write_text("{}", encoding="utf-8")
    backend = FakeGcsBackend(bucket="lab-papers")
    staged = stage_release(
        tmp_path / "seed-rel",
        "rel-proj",
        {
            "curated_authors": [
                {
                    "author_id": "t2:proj-pi",
                    "canonical_name": "Project PI",
                    "active": True,
                    "status": "approved",
                    "updated_at": "2026-06-01T00:00:00Z",
                }
            ]
        },
        build_catalog=False,
        created_at="2026-06-01T00:00:00Z",
    )
    for artifact in staged.directory.iterdir():
        if artifact.is_file():
            backend.upload_file(f"releases/rel-proj/{artifact.name}", artifact)
    write_gcs_head(backend, staged.head, if_generation_match=0)

    captured: list[dict[str, Any]] = []

    def fake_factory(
        bucket: str,
        prefix: str = "",
        credentials: Path | None = None,
        project: str | None = None,
    ) -> FakeGcsBackend:
        captured.append(
            {
                "bucket": bucket,
                "prefix": prefix,
                "credentials": credentials,
                "project": project,
            }
        )
        return backend

    runner = CliRunner()
    with use_cli_factories(gcs_backend=fake_factory):
        res_curate = runner.invoke(
            app,
            [
                "curate",
                "add",
                "39500099",
                "--bucket",
                "lab-papers",
                "--prefix",
                "prod",
                "--credentials",
                str(sa_path),
                "--project",
                "liu-gcp-proj",
                "--batch-id",
                "proj-curate-1",
            ],
        )
    assert res_curate.exit_code == 0, res_curate.output
    assert captured == [
        {
            "bucket": "lab-papers",
            "prefix": "prod",
            "credentials": sa_path,
            "project": "liu-gcp-proj",
        }
    ]

    # GOOGLE_CLOUD_PROJECT envvar fallback works via shared GcsProjectOpt on authors retire.
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-gcp-proj")
    with use_cli_factories(gcs_backend=fake_factory):
        res_retire = runner.invoke(
            app,
            [
                "authors",
                "retire",
                "t2:proj-pi",
                "--bucket",
                "lab-papers",
                "--batch-id",
                "proj-retire-1",
            ],
        )
    assert res_retire.exit_code == 0, res_retire.output
    assert captured[-1]["project"] == "env-gcp-proj"

    # All six commands expose the four shared GCS options.
    for argv in (
        ["curate", "add", "--help"],
        ["curate", "promote", "--help"],
        ["curate", "demote", "--help"],
        ["curate", "tag", "--help"],
        ["curate", "note", "--help"],
        ["authors", "retire", "--help"],
    ):
        help_res = runner.invoke(app, argv)
        assert help_res.exit_code == 0, help_res.output
        plain = ansi_re.sub("", help_res.output)
        for flag in ("--bucket", "--prefix", "--credentials", "--project"):
            assert flag in plain, f"{argv} missing {flag}"

    # Zero typer imports in curation or authors domain subpackages.
    for pkg in (curation_pkg, authors_pkg):
        assert pkg.__file__ is not None
        pkg_dir = Path(pkg.__file__).resolve().parent
        for py_file in sorted(pkg_dir.glob("*.py")):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert not any(
                        a.name == "typer" or a.name.startswith("typer.") for a in node.names
                    )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert node.module != "typer"
                    assert not node.module.startswith("typer.")
