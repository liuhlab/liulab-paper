"""Behavior tests at the GCS, rclone, compactor, LIMS, HPC, and status seams."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import subprocess
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
import zstandard
from typer.testing import CliRunner

from _fake_gcs import FakeGcsBackend, FakeRcloneRunner
from labpaper._gcs import (
    DeleteGuardError,
    GoogleCloudStorageBackend,
    PreconditionFailedError,
    RcloneError,
    SubprocessRclone,
)
from labpaper.cli import app
from labpaper.compactor import check_delete_guard, compact, delete_limit
from labpaper.errors import LabPaperError
from labpaper.hpc import apply_offline, pull_delta, push_batch
from labpaper.inbox import DeltaOp, list_ready_batches, upload_inbox_batch, write_local_batch
from labpaper.lims import LimsClient
from labpaper.reader import PaperReader, open_paper_store
from labpaper.schemas import CURATION_AUDIT, CURATION_NOTES, FILES, MANIFEST, PAPERS, read_table
from labpaper.status import (
    STALE_HOURS,
    StoreStatus,
    evaluate_health,
    maybe_alert_feishu,
    read_status,
    write_status,
)

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def test_inbox_batch_upload_writes_ready_last_rejects_duplicate_412() -> None:
    backend = FakeGcsBackend()
    ops = [
        DeltaOp(
            op="upsert",
            table="papers",
            role="lims",
            ts="2026-04-01T10:00:00Z",
            actor="alice",
            row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
        ),
    ]
    payload_rel = "papers/39637nnn/39637862/fig/fig1.png"
    marker = upload_inbox_batch(
        backend,
        "lims",
        "batch-001",
        ops,
        payloads={payload_rel: b"\x89PNG\r\n\x1a\npayload"},
        role="lims",
        created_at="2026-04-01T10:00:00Z",
    )

    assert marker.batch_id == "batch-001"
    assert marker.site == "lims"
    assert marker.op_count == 1
    assert marker.payloads == (payload_rel,)

    # Payloads and delta.jsonl must be uploaded strictly BEFORE _READY.json with ifGenerationMatch=0.
    puts = [(name, meta) for op, name, meta in backend.ops if op == "put"]
    assert [name for name, _ in puts] == [
        f"inbox/lims/batch-001/payload/{payload_rel}",
        "inbox/lims/batch-001/delta.jsonl",
        "inbox/lims/batch-001/_READY.json",
    ]
    assert puts[-1][1]["if_generation_match"] == 0

    # Duplicate batch ID must be rejected with HTTP 412 (PreconditionFailedError).
    with pytest.raises(PreconditionFailedError):
        upload_inbox_batch(backend, "lims", "batch-001", ops, role="lims")

    # Incomplete batch without _READY.json must be ignored by list_ready_batches.
    backend.put_bytes("inbox/hpc/batch-incomplete/delta.jsonl", b"{}\n")
    ready = list_ready_batches(backend)
    assert [(site, bid) for site, bid, _ in ready] == [("lims", "batch-001")]
    assert isinstance(dt.datetime.fromisoformat(ready[0][2].created_at), dt.datetime)


def test_rclone_forbids_sync_and_requires_files_from_raw_no_traverse() -> None:
    recorded_cmds: list[list[str]] = []
    recorded_file_lists: list[str] = []

    def fake_run(
        cmd: list[str],
        *,
        check: bool = False,
        capture_output: bool = True,
        text: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        _ = (check, capture_output, text)
        recorded_cmds.append(list(cmd))
        if "--files-from-raw" in cmd:
            idx = cmd.index("--files-from-raw")
            recorded_file_lists.append(Path(cmd[idx + 1]).read_text(encoding="utf-8"))
        return subprocess.CompletedProcess(cmd, 0, stdout="ok\n", stderr="")

    runner = SubprocessRclone(runner=fake_run)

    with pytest.raises(RcloneError, match="sync"):
        runner.run("sync", ["gcs:bucket", "/tmp/local"])

    with pytest.raises(RcloneError, match="not allowed"):
        runner.run("purge", ["gcs:bucket"])

    with pytest.raises(RcloneError, match="--files-from-raw"):
        runner.run("copy", ["gcs:bucket", "/tmp/local", "--no-traverse"])

    with pytest.raises(RcloneError, match="--no-traverse"):
        runner.run("copy", ["gcs:bucket", "/tmp/local", "--files-from-raw", "list.txt"])

    out = runner.run(
        "copy",
        ["gcs:bucket", "/tmp/local"],
        files_from_raw=["papers/39637nnn/39637862/39637862.pdf"],
    )
    assert out == "ok\n"
    assert recorded_cmds[0][:2] == ["rclone", "copy"]
    assert "--no-traverse" in recorded_cmds[0]
    assert "--files-from-raw" in recorded_cmds[0]
    assert recorded_file_lists == ["papers/39637nnn/39637862/39637862.pdf\n"]


def test_compactor_merges_ready_batches_into_immutable_release_and_flips_head(
    tmp_path: Path,
) -> None:
    backend = FakeGcsBackend()
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")

    # Pre-existing canonical paper file must remain untouched in GCS.
    existing_path = "papers/12345nnn/12345678/12345678.pdf"
    backend.put_bytes(existing_path, b"%PDF-1.7 existing")

    upload_inbox_batch(
        backend,
        "hpc",
        "b-001",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="pmc-sync",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="paper_info",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "pmid": 39637862,
                    "title": "Single-cell epigenome atlas",
                    "journal": "Nature",
                },
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "kind": "pdf",
                    "name": "39637862.pdf",
                    "path": "papers/39637nnn/39637862/39637862.pdf",
                    "size": 16,
                    "md5": "0" * 32,
                    "tier": "pmc",
                    "state": "held",
                    "source": "pmc",
                },
            ),
        ],
        payloads={"papers/39637nnn/39637862/39637862.pdf": b"%PDF-1.7 article"},
        role="bot",
        created_at="2026-04-01T08:00:00Z",
    )

    upload_inbox_batch(
        backend,
        "lims",
        "b-002",
        [
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="lims",
                ts="2026-04-01T09:00:00Z",
                actor="curator-a",
                row={
                    "paper": "39637862",
                    "note_id": "n1",
                    "kind": "note",
                    "value": "Key chromatin figure",
                    "author": "curator-a",
                    "updated_at": "2026-04-01T09:00:00Z",
                    "deleted": False,
                },
            ),
        ],
        role="lims",
        created_at="2026-04-01T09:00:00Z",
    )

    # Incomplete batch without _READY.json must be ignored.
    backend.put_bytes(
        "inbox/lims/b-incomplete/delta.jsonl",
        json.dumps(
            {
                "op": "upsert",
                "table": "papers",
                "role": "lims",
                "ts": "2026-04-01T09:30:00Z",
                "actor": "nobody",
                "row": {"paper": "99999999", "pmid": 99999999, "status": "fetched"},
            }
        ).encode("utf-8")
        + b"\n",
    )

    result = compact(
        backend,
        tmp_path / "work",
        today=dt.date(2026, 4, 1),
        release_id="rel-0001",
        rclone=rclone,
        remote_prefix="gcs:test-bucket",
    )

    assert result.release_id == "rel-0001"
    assert result.previous_release_id is None
    assert result.batches_merged == 2
    assert result.ops_applied == 4
    assert result.head_generation > 0

    # Pre-existing paper file is untouched; new payload copied into canonical papers/ path.
    assert backend.get_bytes(existing_path)[0] == b"%PDF-1.7 existing"
    assert backend.get_bytes("papers/39637nnn/39637862/39637862.pdf")[0] == b"%PDF-1.7 article"

    # Immutable release contains tables, manifest, catalog.sqlite, and delta file.
    head_bytes, _ = backend.get_bytes("current/head.json")
    head = json.loads(head_bytes.decode("utf-8"))
    assert head["release_id"] == "rel-0001"
    assert backend.head(f"releases/rel-0001/{PAPERS.name}.parquet") is not None
    assert backend.head(f"releases/rel-0001/{FILES.name}.parquet") is not None
    assert backend.head(f"releases/rel-0001/{MANIFEST.name}.parquet") is not None
    assert backend.head("releases/rel-0001/catalog.sqlite") is not None
    delta_bytes, _ = backend.get_bytes(head["delta_file"])
    assert "papers/39637nnn/39637862/39637862.pdf" in delta_bytes.decode("utf-8")

    # catalog.sqlite is readable via PaperReader.open_catalog and excludes incomplete batch.
    sqlite_path = tmp_path / "catalog.sqlite"
    sqlite_path.write_bytes(backend.get_bytes("releases/rel-0001/catalog.sqlite")[0])
    with PaperReader.open_catalog(sqlite_path) as reader:
        paper = reader.paper("39637862")
        assert paper is not None
        assert paper.info is not None
        assert paper.info.title == "Single-cell epigenome atlas"
        assert reader.paper("99999999") is None

    # Second compact is a clean no-op (batches already marked compacted).
    noop = compact(backend, tmp_path / "work2", today=dt.date(2026, 4, 1))
    assert noop.batches_merged == 0
    assert noop.release_id == "rel-0001"

    # Compactor wrote current/status.json reflecting the published release.
    written_status = read_status(backend)
    assert written_status.outcome == "ok"
    assert written_status.release_id == "rel-0001"


def test_compactor_aborts_cleanly_on_head_cas_412_conflict(tmp_path: Path) -> None:
    race_injected = False

    def inject_head_race(key: str, gcs: FakeGcsBackend) -> None:
        nonlocal race_injected
        if key == "current/head.json" and not race_injected:
            race_injected = True
            # Concurrent writer advances head.json right before our CAS commit.
            gcs.before_put = None
            gcs.put_bytes(
                "current/head.json",
                json.dumps(
                    {"release_id": "rel-winner", "created_at": "2026-04-01T10:00:00Z"}
                ).encode("utf-8"),
                content_type="application/json",
            )

    backend = FakeGcsBackend(before_put=inject_head_race)
    upload_inbox_batch(
        backend,
        "lims",
        "b-race",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-01T10:01:00Z",
                actor="alice",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
        ],
        role="lims",
        created_at="2026-04-01T10:01:00Z",
    )

    with pytest.raises(PreconditionFailedError):
        compact(backend, tmp_path / "work", release_id="rel-loser")

    # Winning head.json is NOT clobbered and _READY.json remains intact for retry.
    head = json.loads(backend.get_bytes("current/head.json")[0].decode("utf-8"))
    assert head["release_id"] == "rel-winner"
    assert backend.head("inbox/lims/b-race/_READY.json") is not None
    assert backend.head("inbox/lims/b-race/_COMPACTED.json") is None


def test_compactor_role_precedence_human_and_lims_beat_bot_and_preserve_human_uploads(
    tmp_path: Path,
) -> None:
    backend = FakeGcsBackend()
    fig_path = "papers/39637nnn/39637862/fig/fig1.png"

    # Initial release with a human_upload figure and a curated note.
    upload_inbox_batch(
        backend,
        "lims",
        "b-human-1",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "kind": "figure",
                    "name": "fig1.png",
                    "path": fig_path,
                    "size": 12,
                    "md5": "a" * 32,
                    "tier": "human_upload",
                    "state": "held",
                    "source": "human_upload",
                    "uploader": "curator",
                },
            ),
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="human",
                ts="2026-04-01T08:00:00Z",
                actor="pi",
                row={
                    "paper": "39637862",
                    "note_id": "n1",
                    "kind": "note",
                    "value": "Human verified",
                    "author": "pi",
                    "updated_at": "2026-04-01T08:00:00Z",
                    "deleted": False,
                },
            ),
        ],
        payloads={fig_path: b"HUMAN_HI_RES"},
        role="lims",
        created_at="2026-04-01T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-1")

    # Later bot batch tries to overwrite/delete the human_upload figure and overwrite curation_notes.
    upload_inbox_batch(
        backend,
        "hpc",
        "b-bot-2",
        [
            DeltaOp(
                op="delete",
                table="files",
                role="bot",
                ts="2026-04-02T12:00:00Z",
                actor="pmc-sync",
                row={"paper": "39637862", "kind": "figure", "name": "fig1.png"},
            ),
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="bot",
                ts="2026-04-02T12:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "note_id": "n1",
                    "kind": "note",
                    "value": "Bot clobber attempt",
                    "author": "bot",
                    "updated_at": "2026-04-02T12:00:00Z",
                    "deleted": False,
                },
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-02T12:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "kind": "xml",
                    "name": "39637862.xml",
                    "path": "papers/39637nnn/39637862/39637862.xml.zst",
                    "size": 20,
                    "md5": "b" * 32,
                    "tier": "pmc",
                    "state": "held",
                    "source": "pmc",
                },
            ),
        ],
        payloads={
            fig_path: b"BOT_LOW_RES",
            "papers/39637nnn/39637862/39637862.xml.zst": b"XML_ZST",
        },
        role="bot",
        created_at="2026-04-02T12:00:00Z",
    )
    compact(backend, tmp_path / "w2", release_id="rel-2")

    # Human upload bytes and table row survive; bot XML attaches alongside without deleting it.
    assert backend.get_bytes(fig_path)[0] == b"HUMAN_HI_RES"
    rel2_dir = tmp_path / "w2" / "releases" / "rel-2"
    files_rows = read_table(rel2_dir, FILES)
    by_name = {(r["kind"], r["name"]): r for r in files_rows}
    assert ("figure", "fig1.png") in by_name
    assert by_name[("figure", "fig1.png")]["source"] == "human_upload"
    assert ("xml", "39637862.xml") in by_name

    notes = read_table(rel2_dir, CURATION_NOTES)
    assert len(notes) == 1
    assert notes[0]["value"] == "Human verified"


def test_compactor_preserves_human_items_and_clears_priority_on_demotion(tmp_path: Path) -> None:
    from labpaper.schemas import PAPER_ITEM_FILES, PAPER_ITEMS, PAPER_SOURCES

    backend = FakeGcsBackend()
    fig_path = "papers/39637nnn/39637862/fig/fig1.png"

    # Release 1: paper promoted via lab_curated with a human-uploaded figure and item link.
    upload_inbox_batch(
        backend,
        "lims",
        "b-rel1",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched", "priority": True},
            ),
            DeltaOp(
                op="upsert",
                table="paper_sources",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "source_type": "lab_curated",
                    "source_id": "manual:curator",
                    "active": True,
                },
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "kind": "figure",
                    "name": "fig1.png",
                    "path": fig_path,
                    "size": 10,
                    "md5": "c" * 32,
                    "tier": "manual",
                    "state": "held",
                    "source": "human_upload",
                    "uploader": "curator",
                },
            ),
            DeltaOp(
                op="upsert",
                table="paper_items",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "item_id": "fig1",
                    "item_type": "main_fig",
                    "label": "Figure 1",
                    "state": "held",
                    "discovered_from": "jats_xml",
                    "note": "Human high-res upload",
                },
            ),
            DeltaOp(
                op="upsert",
                table="paper_item_files",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "item_id": "fig1",
                    "file_kind": "figure",
                    "file_name": "fig1.png",
                    "role": "human_upload",
                },
            ),
        ],
        payloads={fig_path: b"HUMAN_FIG"},
        role="lims",
        created_at="2026-04-01T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-p1")
    rel1_papers = read_table(tmp_path / "w1" / "releases" / "rel-p1", PAPERS)
    assert rel1_papers[0]["priority"] is True

    # Release 2: human demotes lab_curated (active=False); bot tries to clobber item & reactivate.
    upload_inbox_batch(
        backend,
        "lims",
        "b-rel2-demote",
        [
            DeltaOp(
                op="upsert",
                table="paper_sources",
                role="human",
                ts="2026-04-02T09:00:00Z",
                actor="pi",
                row={
                    "paper": "39637862",
                    "source_type": "lab_curated",
                    "source_id": "manual:curator",
                    "active": False,
                    "note": "demoted",
                },
            ),
        ],
        role="human",
        created_at="2026-04-02T09:00:00Z",
    )
    compact(backend, tmp_path / "w2", release_id="rel-p2")
    rel2_dir = tmp_path / "w2" / "releases" / "rel-p2"
    assert read_table(rel2_dir, PAPERS)[0]["priority"] is False

    # Release 3: bot batch tries to overwrite human-backed paper_items, paper_item_files, and demoted source.
    upload_inbox_batch(
        backend,
        "hpc",
        "b-rel3-bot",
        [
            DeltaOp(
                op="upsert",
                table="paper_items",
                role="bot",
                ts="2026-04-03T09:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "item_id": "fig1",
                    "item_type": "main_fig",
                    "label": "Figure 1",
                    "state": "degraded",
                    "discovered_from": "jats_xml",
                    "note": "bot downgrade",
                },
            ),
            DeltaOp(
                op="upsert",
                table="paper_item_files",
                role="bot",
                ts="2026-04-03T09:00:00Z",
                actor="pmc-sync",
                row={
                    "paper": "39637862",
                    "item_id": "fig1",
                    "file_kind": "figure",
                    "file_name": "fig1.png",
                    "role": "primary",
                },
            ),
            DeltaOp(
                op="upsert",
                table="paper_sources",
                role="bot",
                ts="2026-04-03T09:00:00Z",
                actor="bot",
                row={
                    "paper": "39637862",
                    "source_type": "lab_curated",
                    "source_id": "manual:curator",
                    "active": True,
                },
            ),
        ],
        role="bot",
        created_at="2026-04-03T09:00:00Z",
    )
    compact(backend, tmp_path / "w3", release_id="rel-p3")
    rel3_dir = tmp_path / "w3" / "releases" / "rel-p3"
    assert read_table(rel3_dir, PAPER_ITEMS)[0]["state"] == "held"
    assert read_table(rel3_dir, PAPER_ITEMS)[0]["note"] == "Human high-res upload"
    assert read_table(rel3_dir, PAPER_ITEM_FILES)[0]["role"] == "human_upload"
    assert read_table(rel3_dir, PAPER_SOURCES)[0]["active"] is False
    assert read_table(rel3_dir, PAPERS)[0]["priority"] is False


def test_compactor_same_role_utc_lww_and_curation_audit_trail(tmp_path: Path) -> None:
    backend = FakeGcsBackend()

    # Batch 1 arrives first with a NEWER UTC timestamp; Batch 2 arrives later with an OLDER ts.
    upload_inbox_batch(
        backend,
        "lims",
        "b-newer",
        [
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="lims",
                ts="2026-04-01T12:00:00Z",
                actor="bob",
                row={
                    "paper": "39637862",
                    "note_id": "n1",
                    "kind": "note",
                    "value": "Newer edit wins",
                    "author": "bob",
                    "updated_at": "2026-04-01T12:00:00Z",
                    "deleted": False,
                },
            ),
        ],
        role="lims",
        created_at="2026-04-01T10:00:00Z",
    )
    upload_inbox_batch(
        backend,
        "lims",
        "b-older",
        [
            DeltaOp(
                op="upsert",
                table="curation_notes",
                role="human",
                ts="2026-04-01T11:00:00Z",
                actor="alice",
                row={
                    "paper": "39637862",
                    "note_id": "n1",
                    "kind": "note",
                    "value": "Stale edit loses",
                    "author": "alice",
                    "updated_at": "2026-04-01T11:00:00Z",
                    "deleted": False,
                },
            ),
        ],
        role="human",
        created_at="2026-04-01T10:05:00Z",
    )

    result = compact(backend, tmp_path / "w1", release_id="rel-lww")
    assert result.audit_entries >= 1

    rel_dir = tmp_path / "w1" / "releases" / "rel-lww"
    notes = read_table(rel_dir, CURATION_NOTES)
    assert len(notes) == 1
    assert notes[0]["value"] == "Newer edit wins"

    audits = read_table(rel_dir, CURATION_AUDIT)
    assert any(a["target_table"] == "curation_notes" and a["actor"] == "alice" for a in audits)


def test_delete_guard_refuses_excessive_deletes_and_honors_accepted_deletes(
    tmp_path: Path,
) -> None:
    assert delete_limit(10) == 1
    assert delete_limit(100) == 5
    assert delete_limit(10, accepted=3) == 3
    check_delete_guard(10, 1)
    with pytest.raises(DeleteGuardError):
        check_delete_guard(10, 2)

    backend = FakeGcsBackend()
    # Seed 10 recorded paper files in rel-1.
    seed_ops = [
        DeltaOp(
            op="upsert",
            table="files",
            role="bot",
            ts="2026-04-01T08:00:00Z",
            actor="bot",
            row={
                "paper": str(100000 + i),
                "kind": "pdf",
                "name": f"{100000 + i}.pdf",
                "path": f"papers/100nnn/{100000 + i}/{100000 + i}.pdf",
                "size": 10,
                "md5": f"{i:032x}",
                "tier": "pmc",
                "state": "held",
                "source": "pmc",
            },
        )
        for i in range(10)
    ]
    upload_inbox_batch(
        backend, "hpc", "b-seed", seed_ops, role="bot", created_at="2026-04-01T08:00:00Z"
    )
    compact(backend, tmp_path / "w1", release_id="rel-1")

    # Deleting 2 of 10 files (> max(1, 5% of 10)) must be refused before publishing rel-2.
    delete_ops = [
        DeltaOp(
            op="delete",
            table="files",
            role="bot",
            ts="2026-04-02T08:00:00Z",
            actor="bot",
            row={"paper": str(100000 + i), "kind": "pdf", "name": f"{100000 + i}.pdf"},
        )
        for i in range(2)
    ]
    upload_inbox_batch(
        backend, "hpc", "b-del", delete_ops, role="bot", created_at="2026-04-02T08:00:00Z"
    )

    with pytest.raises(DeleteGuardError):
        compact(backend, tmp_path / "w2", release_id="rel-2")

    # Head was NOT flipped and rel-2 was NOT uploaded.
    head = json.loads(backend.get_bytes("current/head.json")[0].decode("utf-8"))
    assert head["release_id"] == "rel-1"
    assert backend.head("releases/rel-2/manifest.parquet") is None

    # Passing accepted_deletes=2 explicitly allows the compaction to succeed.
    res = compact(backend, tmp_path / "w3", release_id="rel-2", accepted_deletes=2)
    assert res.release_id == "rel-2"
    head_after = json.loads(backend.get_bytes("current/head.json")[0].decode("utf-8"))
    assert head_after["release_id"] == "rel-2"


def test_lims_signed_url_and_stream_decompressed() -> None:
    backend = FakeGcsBackend()
    xml_plain = b"<article><title>Zstd stream test</title></article>"
    xml_zst = zstandard.ZstdCompressor(level=3).compress(xml_plain)
    xml_rel = "papers/39637nnn/39637862/39637862.xml.zst"
    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"
    backend.put_bytes(xml_rel, xml_zst)
    backend.put_bytes(pdf_rel, b"%PDF-1.7 test")

    lims = LimsClient(backend, signed_url_ttl_seconds=600)

    url = lims.signed_url(pdf_rel)
    assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in url
    assert "X-Goog-Expires=600" in url
    assert pdf_rel in url

    custom_url = lims.signed_url(pdf_rel, ttl_seconds=120)
    assert "X-Goog-Expires=120" in custom_url

    # Path traversal and non-papers/ paths must be rejected.
    for bad in (
        "../etc/passwd",
        "papers/../current/head.json",
        "current/head.json",
        "/papers/a.pdf",
    ):
        with pytest.raises(ValueError, match="papers/"):
            lims.signed_url(bad)
        with pytest.raises(ValueError, match="papers/"):
            lims.stream_decompressed(bad)

    # Stream decompression works on .xml.zst and passes plain files through untouched.
    assert lims.stream_decompressed(xml_rel) == xml_plain
    assert lims.stream_decompressed(pdf_rel) == b"%PDF-1.7 test"


def test_lims_sync_catalog_handles_304_and_atomically_swaps_sqlite(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    upload_inbox_batch(
        backend,
        "lims",
        "b-1",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="alice",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="paper_info",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="alice",
                row={"paper": "39637862", "pmid": 39637862, "title": "Release One Paper"},
            ),
        ],
        role="lims",
        created_at="2026-04-01T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-1")

    lims = LimsClient(backend)
    local_db = tmp_path / "lims" / "catalog.sqlite"

    # Initial poll downloads and atomically swaps catalog.sqlite.
    updated, gen1, rel1 = lims.sync_catalog(local_db)
    assert updated is True
    assert rel1 == "rel-1"
    assert gen1 > 0
    with PaperReader.open_catalog(local_db) as reader:
        p = reader.paper("39637862")
        assert p is not None
        assert p.info is not None
        assert p.info.title == "Release One Paper"

    # Second poll with last_generation hits 304 NotModified -> no-op.
    mtime_before = local_db.stat().st_mtime_ns
    updated2, gen2, rel2 = lims.sync_catalog(local_db, last_generation=gen1)
    assert updated2 is False
    assert gen2 == gen1
    assert rel2 is None
    assert local_db.stat().st_mtime_ns == mtime_before

    # After a new release flips head.json, third poll atomically swaps to rel-2.
    upload_inbox_batch(
        backend,
        "lims",
        "b-2",
        [
            DeltaOp(
                op="upsert",
                table="paper_info",
                role="lims",
                ts="2026-04-02T08:00:00Z",
                actor="alice",
                row={"paper": "39637862", "pmid": 39637862, "title": "Release Two Paper"},
            ),
        ],
        role="lims",
        created_at="2026-04-02T08:00:00Z",
    )
    compact(backend, tmp_path / "w2", release_id="rel-2")

    updated3, gen3, rel3 = lims.sync_catalog(local_db, last_generation=gen1)
    assert updated3 is True
    assert gen3 > gen1
    assert rel3 == "rel-2"
    with PaperReader.open_catalog(local_db) as reader:
        p = reader.paper("39637862")
        assert p is not None
        assert p.info is not None
        assert p.info.title == "Release Two Paper"


def test_hpc_three_phase_offline_workflow_and_selective_pull(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")

    pdf1 = b"%PDF-1.7 paper-one"
    pdf2 = b"%PDF-1.7 paper-two"

    md5_1 = hashlib.md5(pdf1, usedforsecurity=False).hexdigest()
    md5_2 = hashlib.md5(pdf2, usedforsecurity=False).hexdigest()

    # Seed GCS with two papers via canonical compactor.
    upload_inbox_batch(
        backend,
        "gcp",
        "b-seed",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="bot",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="bot",
                row={
                    "paper": "39637862",
                    "kind": "pdf",
                    "name": "39637862.pdf",
                    "path": "papers/39637nnn/39637862/39637862.pdf",
                    "size": len(pdf1),
                    "md5": md5_1,
                    "tier": "pmc",
                    "state": "held",
                    "source": "pmc",
                },
            ),
            DeltaOp(
                op="upsert",
                table="papers",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="bot",
                row={"paper": "10.1101/2026.01.01.000001", "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-01T08:00:00Z",
                actor="bot",
                row={
                    "paper": "10.1101/2026.01.01.000001",
                    "kind": "pdf",
                    "name": "10.1101%2F2026.01.01.000001.pdf",
                    "path": "papers/doi/10.1101%2F2026.01.01.000001/10.1101%2F2026.01.01.000001.pdf",
                    "size": len(pdf2),
                    "md5": md5_2,
                    "tier": "host",
                    "state": "held",
                    "source": "host",
                },
            ),
        ],
        payloads={
            "papers/39637nnn/39637862/39637862.pdf": pdf1,
            "papers/doi/10.1101%2F2026.01.01.000001/10.1101%2F2026.01.01.000001.pdf": pdf2,
        },
        role="bot",
        created_at="2026-04-01T08:00:00Z",
    )
    compact(backend, tmp_path / "compactor-work", release_id="rel-hpc-1")

    local_store = tmp_path / "hpc-store"
    staging_dir = tmp_path / "staging"

    # Phase 1 (login node, bounded network transfer): selectively pull only paper 39637862.
    stage_summary = pull_delta(
        backend,
        rclone,
        "gcs:test-bucket",
        staging_dir,
        local_store,
        paper_keys=["39637862"],
    )
    assert stage_summary["release_id"] == "rel-hpc-1"
    assert stage_summary["pulled_files"] == ["papers/39637nnn/39637862/39637862.pdf"]
    assert any(
        verb == "copy" and files == ("papers/39637nnn/39637862/39637862.pdf",)
        for verb, _, files in rclone.calls
    )

    # Phase 2 (offline compute node, ZERO network): apply staged release to shared storage.
    ops_before_offline = len(backend.ops)
    rclone_before_offline = len(rclone.calls)
    applied_rel = apply_offline(staging_dir, local_store)
    assert applied_rel == "rel-hpc-1"
    assert len(backend.ops) == ops_before_offline
    assert len(rclone.calls) == rclone_before_offline

    with open_paper_store(local_store) as reader:
        p1 = reader.paper("39637862")
        assert p1 is not None
        assert p1.files[0].read_bytes() == pdf1

    # Compute node prepares an outbound local batch (offline).
    outbound_dir = tmp_path / "outbound-batch"
    new_suppl = b"gene\tcount\nTP53\t42\n"
    new_suppl_path = "papers/39637nnn/39637862/suppl/table_s1.tsv"
    write_local_batch(
        outbound_dir,
        "hpc",
        "b-hpc-out-1",
        [
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-02T09:00:00Z",
                actor="hpc-worker",
                row={
                    "paper": "39637862",
                    "kind": "supplement",
                    "name": "table_s1.tsv",
                    "path": new_suppl_path,
                    "size": len(new_suppl),
                    "md5": hashlib.md5(new_suppl, usedforsecurity=False).hexdigest(),
                    "tier": "pmc",
                    "state": "held",
                    "source": "pmc",
                },
            ),
        ],
        payloads={new_suppl_path: new_suppl},
        role="bot",
        created_at="2026-04-02T09:00:00Z",
    )

    # Phase 3 (login node, network-only): push batch via rclone --files-from-raw + CAS _READY.json.
    pushed = push_batch(backend, rclone, "gcs:test-bucket", outbound_dir, "hpc", "b-hpc-out-1")
    assert pushed.batch_id == "b-hpc-out-1"
    assert backend.head("inbox/hpc/b-hpc-out-1/_READY.json") is not None
    assert backend.get_bytes(f"inbox/hpc/b-hpc-out-1/payload/{new_suppl_path}")[0] == new_suppl

    # Compactor folds the pushed HPC batch into rel-hpc-2 cleanly.
    res2 = compact(backend, tmp_path / "compactor-work-2", release_id="rel-hpc-2")
    assert res2.batches_merged == 1
    assert backend.get_bytes(new_suppl_path)[0] == new_suppl


class _FakeReply:
    def __init__(self, status: int = 200, body: bytes = b'{"code":0}') -> None:
        self.status = status
        self._body = body

    def getheader(self, name: str, default: str | None = None) -> str | None:
        _ = name
        return default

    def read(self, amt: int | None = None) -> bytes:
        return self._body if amt is None else self._body[:amt]


class _RecordingTransport:
    def __init__(self, *, status: int = 200) -> None:
        self.status = status
        self.requests: list[dict[str, Any]] = []

    @contextmanager
    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> Iterator[_FakeReply]:
        self.requests.append(
            {
                "method": method,
                "url": url,
                "body": body,
                "headers": dict(headers or {}),
                "timeout": timeout,
            }
        )
        yield _FakeReply(status=self.status)


def test_status_health_and_feishu_alerts_only_on_failure_or_staleness(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    now = dt.datetime(2026, 4, 2, 12, 0, 0, tzinfo=dt.UTC)
    secret_hook = "https://open.feishu.cn/open-apis/bot/v2/hook/secret-token-xyz"

    healthy_status = StoreStatus(
        last_run_at="2026-04-02T00:00:00Z",
        outcome="ok",
        release_id="rel-10",
        counts={"fetched": {"": 42}},
        batches_merged=3,
    )
    write_status(backend, healthy_status)
    write_status(tmp_path, healthy_status)
    assert read_status(backend) == healthy_status
    assert read_status(tmp_path) == healthy_status
    assert STALE_HOURS == 36
    assert evaluate_health(healthy_status, now=now) == (True, None)

    # Healthy run stays completely silent (0 HTTP requests).
    transport = _RecordingTransport()
    assert maybe_alert_feishu(healthy_status, secret_hook, transport, now=now) is False
    assert transport.requests == []

    # Failure triggers ONE concise JSON POST.
    failed_status = StoreStatus(
        last_run_at="2026-04-02T11:30:00Z",
        outcome="error",
        release_id="rel-10",
        error="delete guard refused 20 files",
    )
    healthy_flag, reason = evaluate_health(failed_status, now=now)
    assert healthy_flag is False
    assert reason is not None
    assert "delete guard" in reason
    assert maybe_alert_feishu(failed_status, secret_hook, transport, now=now) is True
    assert len(transport.requests) == 1
    assert transport.requests[0]["method"] == "POST"
    payload = json.loads(transport.requests[0]["body"].decode("utf-8"))
    assert payload["msg_type"] == "text"
    assert "delete guard" in payload["content"]["text"]

    # Stale (>36h) triggers ONE concise JSON POST.
    stale_status = StoreStatus(
        last_run_at="2026-03-31T20:00:00Z",
        outcome="ok",
        release_id="rel-09",
    )
    stale_transport = _RecordingTransport()
    assert maybe_alert_feishu(stale_status, secret_hook, stale_transport, now=now) is True
    assert len(stale_transport.requests) == 1
    stale_payload = json.loads(stale_transport.requests[0]["body"].decode("utf-8"))
    assert "stale" in stale_payload["content"]["text"].lower()

    # Webhook URL secret must never leak into error messages on HTTP error.
    failing_transport = _RecordingTransport(status=500)
    with pytest.raises(LabPaperError) as exc_info:
        maybe_alert_feishu(failed_status, secret_hook, failing_transport, now=now)
    assert "secret-token-xyz" not in str(exc_info.value)


def test_cli_status_apply_and_help_commands(tmp_path: Path) -> None:
    runner = CliRunner()

    help_res = runner.invoke(app, ["--help"])
    assert help_res.exit_code == 0
    plain_help = _ANSI_RE.sub("", help_res.output)
    for verb in ("status", "compact", "pull-delta", "apply", "push-batch"):
        assert verb in plain_help

    store_dir = tmp_path / "store"
    now_iso = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    write_status(
        store_dir,
        StoreStatus(
            last_run_at=now_iso,
            outcome="ok",
            release_id="rel-cli-1",
            counts={"fetched": {"": 5}},
            batches_merged=1,
        ),
    )

    ok_res = runner.invoke(app, ["status", "--root", str(store_dir), "--check-health"])
    assert ok_res.exit_code == 0
    assert "rel-cli-1" in ok_res.output

    # Unhealthy status exits non-zero when --check-health is passed.
    write_status(
        store_dir,
        StoreStatus(
            last_run_at=now_iso,
            outcome="error",
            release_id="rel-cli-1",
            error="compaction conflict",
        ),
    )
    bad_res = runner.invoke(app, ["status", "--root", str(store_dir), "--check-health"])
    assert bad_res.exit_code == 1
    assert "compaction conflict" in bad_res.output

    # `--feishu-webhook` invokes maybe_alert_feishu on unhealthy status.
    alert_calls: list[tuple[StoreStatus, str | None]] = []
    import labpaper.cli as cli_mod

    orig_alert = cli_mod.maybe_alert_feishu
    try:

        def _fake_alert(
            st: StoreStatus, webhook: str | None, _transport: Any, **_kwargs: Any
        ) -> bool:
            alert_calls.append((st, webhook))
            return True

        cli_mod.maybe_alert_feishu = _fake_alert  # type: ignore[assignment]
        hook_res = runner.invoke(
            app,
            [
                "status",
                "--root",
                str(store_dir),
                "--check-health",
                "--feishu-webhook",
                "https://open.feishu.cn/open-apis/bot/v2/hook/test-hook",
            ],
        )
        assert hook_res.exit_code == 1
        assert len(alert_calls) == 1
        assert alert_calls[0][1] == "https://open.feishu.cn/open-apis/bot/v2/hook/test-hook"
    finally:
        cli_mod.maybe_alert_feishu = orig_alert  # type: ignore[assignment]

    # `labpaper apply` applies a staged release offline.
    backend = FakeGcsBackend()
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")
    upload_inbox_batch(
        backend,
        "lims",
        "b-cli",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-01T08:00:00Z",
                actor="alice",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
        ],
        role="lims",
        created_at="2026-04-01T08:00:00Z",
    )
    compact(backend, tmp_path / "cwork", release_id="rel-cli-apply")
    staging = tmp_path / "cli-stage"
    target_store = tmp_path / "cli-store"
    pull_delta(backend, rclone, "gcs:test-bucket", staging, target_store)

    apply_res = runner.invoke(
        app,
        ["apply", "--staging-dir", str(staging), "--store", str(target_store)],
    )
    assert apply_res.exit_code == 0
    assert apply_res.output.strip() == "rel-cli-apply"


def test_gcs_backend_passes_project_to_storage_client_and_cli_exposes_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types

    client_calls: list[dict[str, Any]] = []
    sa_calls: list[tuple[str, dict[str, Any]]] = []
    blob_ops: list[tuple[str, str, dict[str, Any]]] = []

    class _FakeBlob:
        def __init__(self, name: str, *, chunk_size: int | None = None) -> None:
            self.name = name
            self.chunk_size = chunk_size
            self.generation = 7
            self.size = 4
            self.md5_hash = None

        def download_to_filename(self, filename: str, **kwargs: Any) -> None:
            blob_ops.append(("download_to_filename", self.name, {"filename": filename, **kwargs}))
            Path(filename).write_bytes(b"data")

        def upload_from_filename(self, filename: str, **kwargs: Any) -> None:
            blob_ops.append(
                (
                    "upload_from_filename",
                    self.name,
                    {"filename": filename, "chunk_size": self.chunk_size, **kwargs},
                )
            )

    class _FakeBucket:
        def __init__(self, name: str) -> None:
            self.name = name

        def get_blob(self, name: str) -> _FakeBlob:
            return _FakeBlob(name)

        def blob(self, name: str, *, chunk_size: int | None = None) -> _FakeBlob:
            return _FakeBlob(name, chunk_size=chunk_size)

    class _FakeClient:
        def __init__(self, **kwargs: Any) -> None:
            client_calls.append(kwargs)

        @classmethod
        def from_service_account_json(cls, path: str, **kwargs: Any) -> _FakeClient:
            sa_calls.append((path, kwargs))
            return cls()

        def bucket(self, name: str) -> _FakeBucket:
            return _FakeBucket(name)

    fake_storage = types.ModuleType("google.cloud.storage")
    fake_storage.Client = _FakeClient  # type: ignore[attr-defined]
    fake_google_cloud = types.ModuleType("google.cloud")
    fake_google_cloud.storage = fake_storage  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google.cloud", fake_google_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)

    # Default with GOOGLE_CLOUD_PROJECT unset passes project=None explicitly.
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    b_none = GoogleCloudStorageBackend("my-bucket")
    assert b_none.head("current/head.json") is not None
    assert client_calls[-1] == {"project": None}

    # Explicit project is forwarded to storage.Client.
    b_explicit = GoogleCloudStorageBackend("my-bucket", project="explicit-proj")
    assert b_explicit.head("current/head.json") is not None
    assert client_calls[-1] == {"project": "explicit-proj"}

    # GOOGLE_CLOUD_PROJECT env fallback is forwarded when project is omitted.
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-proj")
    b_env = GoogleCloudStorageBackend("my-bucket")
    assert b_env.head("current/head.json") is not None
    assert client_calls[-1] == {"project": "env-proj"}

    # Service account path forwards project only when provided.
    sa_path = tmp_path / "sa.json"
    sa_path.write_text("{}", encoding="utf-8")
    b_sa = GoogleCloudStorageBackend("my-bucket", credentials_path=sa_path, project="sa-proj")
    assert b_sa.head("current/head.json") is not None
    assert sa_calls[-1] == (str(sa_path), {"project": "sa-proj"})

    # Streaming file download/upload helpers delegate to filename APIs.
    dst = tmp_path / "downloaded.bin"
    assert b_explicit.download_file("releases/r1/files.parquet", dst) == 7
    assert dst.read_bytes() == b"data"
    assert (
        b_explicit.upload_file("releases/r1/out.bin", dst, content_type="application/octet-stream")
        == 7
    )
    assert [op[0] for op in blob_ops] == ["download_to_filename", "upload_from_filename"]
    assert blob_ops[0][2]["timeout"] == 300.0
    assert blob_ops[1][2]["chunk_size"] == 8 * 1024 * 1024
    assert blob_ops[1][2]["timeout"] == 300.0

    # All GCS-capable CLI commands expose --project.
    runner = CliRunner()
    for cmd in ("migrate-from-labdata", "status", "compact", "pull-delta", "push-batch"):
        res = runner.invoke(app, [cmd, "--help"])
        assert res.exit_code == 0, res.output
        plain = _ANSI_RE.sub("", res.output)
        assert "--project" in plain, f"{cmd} missing --project"
