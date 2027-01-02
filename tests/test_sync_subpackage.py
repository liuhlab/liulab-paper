"""Tests for the ``labpaper.sync`` subpackage seams."""

from __future__ import annotations

from pathlib import Path

import pytest

from _fake_gcs import FakeGcsBackend, FakeRcloneRunner


def test_gcs_backend_protocol_and_fake_streaming_file_transfers(tmp_path: Path) -> None:
    import labpaper.sync.gcs as gcs_mod
    from labpaper.errors import PreconditionFailedError
    from labpaper.sync.gcs import GcsBackend

    assert not hasattr(gcs_mod, "Backend")

    backend = FakeGcsBackend()
    assert isinstance(backend, GcsBackend)

    src = tmp_path / "sample.parquet"
    payload = b"PAR1-streaming-payload-bytes"
    src.write_bytes(payload)

    gen = backend.upload_file(
        "releases/rel-1/papers.parquet",
        src,
        content_type="application/octet-stream",
        if_generation_match=0,
    )
    assert gen > 0

    with pytest.raises(PreconditionFailedError):
        backend.upload_file("releases/rel-1/papers.parquet", src, if_generation_match=0)

    dst = tmp_path / "nested" / "downloaded.parquet"
    dl_gen = backend.download_file("releases/rel-1/papers.parquet", dst)
    assert dl_gen == gen
    assert dst.read_bytes() == payload

    missing_dst = tmp_path / "missing.parquet"
    with pytest.raises(FileNotFoundError):
        backend.download_file("releases/rel-1/absent.parquet", missing_dst)
    assert not missing_dst.exists()

    op_names = [op for op, _, _ in backend.ops]
    assert "upload_file" in op_names
    assert "download_file" in op_names


def test_inbox_verify_and_commit_local_batch_with_and_without_rclone(tmp_path: Path) -> None:
    from labpaper.errors import PreconditionFailedError, StoreCorruptError
    from labpaper.sync.inbox import (
        DeltaOp,
        commit_local_batch,
        verify_local_batch,
        write_local_batch,
    )

    payload_rel = "papers/39637nnn/39637862/fig/fig1.png"
    payload_bytes = b"\x89PNG\r\n\x1a\nfig1"
    ops = [
        DeltaOp(
            op="upsert",
            table="papers",
            role="lims",
            ts="2026-04-10T10:00:00Z",
            actor="curator",
            row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
        )
    ]

    # 1. Local verification passes on a well-formed batch.
    direct_dir = tmp_path / "batch-direct"
    write_local_batch(
        direct_dir,
        "lims",
        "b-direct",
        ops,
        payloads={payload_rel: payload_bytes},
        role="lims",
        created_at="2026-04-10T10:00:00Z",
    )
    verified = verify_local_batch(direct_dir, site="lims", batch_id="b-direct")
    assert verified.marker.batch_id == "b-direct"
    assert verified.marker.op_count == 1
    assert len(verified.ops) == 1

    # 2. Corrupt delta SHA-256, missing payload, or site/batch mismatch fails verify_local_batch.
    bad_sha_dir = tmp_path / "batch-bad-sha"
    write_local_batch(bad_sha_dir, "lims", "b-bad", ops, role="lims")
    (bad_sha_dir / "delta.jsonl").write_bytes(b"corrupted\n")
    with pytest.raises(StoreCorruptError, match="sha256 mismatch"):
        verify_local_batch(bad_sha_dir)

    missing_payload_dir = tmp_path / "batch-missing-payload"
    write_local_batch(
        missing_payload_dir,
        "lims",
        "b-miss",
        ops,
        payloads={payload_rel: payload_bytes},
        role="lims",
    )
    (missing_payload_dir / "payload" / payload_rel).unlink()
    with pytest.raises(StoreCorruptError, match="missing payload"):
        verify_local_batch(missing_payload_dir)

    with pytest.raises(StoreCorruptError, match="does not match"):
        verify_local_batch(direct_dir, site="hpc", batch_id="b-direct")

    # 3. Direct commit (no rclone) streams payload via upload_file and commits _READY.json last.
    backend = FakeGcsBackend()
    marker = commit_local_batch(backend, direct_dir, site="lims", batch_id="b-direct")
    assert marker.batch_id == "b-direct"
    assert backend.get_bytes(f"inbox/lims/b-direct/payload/{payload_rel}")[0] == payload_bytes
    mutations = [(op, name, meta) for op, name, meta in backend.ops if op in ("upload_file", "put")]
    assert [op for op, _, _ in mutations] == ["upload_file", "put", "put"]
    assert mutations[-1][1] == "inbox/lims/b-direct/_READY.json"
    assert mutations[-1][2]["if_generation_match"] == 0

    # Duplicate commit raises PreconditionFailedError (HTTP 412).
    with pytest.raises(PreconditionFailedError):
        commit_local_batch(backend, direct_dir, site="lims", batch_id="b-direct")

    # 4. Rclone-assisted commit uploads payload via rclone --files-from-raw --no-traverse.
    rclone_dir = tmp_path / "batch-rclone"
    write_local_batch(
        rclone_dir,
        "hpc",
        "b-rclone",
        ops,
        payloads={payload_rel: payload_bytes},
        role="bot",
        created_at="2026-04-10T10:05:00Z",
    )
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")
    rc_marker = commit_local_batch(
        backend,
        rclone_dir,
        site="hpc",
        batch_id="b-rclone",
        rclone=rclone,
        remote_root="gcs:test-bucket",
    )
    assert rc_marker.batch_id == "b-rclone"
    assert len(rclone.calls) == 1
    assert rclone.calls[0][0] == "copy"
    assert rclone.calls[0][2] == (payload_rel,)
    assert backend.get_bytes(f"inbox/hpc/b-rclone/payload/{payload_rel}")[0] == payload_bytes
    assert backend.head("inbox/hpc/b-rclone/_READY.json") is not None


def test_compactor_stages_release_and_streams_artifacts_via_gcs_file_methods(
    tmp_path: Path,
) -> None:
    import datetime as dt

    from labpaper.store.release import read_gcs_head
    from labpaper.store.schemas import PAPERS, read_table
    from labpaper.sync.compactor import compact
    from labpaper.sync.inbox import DeltaOp, upload_inbox_batch
    from labpaper.sync.status import read_status

    backend = FakeGcsBackend()
    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"

    upload_inbox_batch(
        backend,
        "lims",
        "b-1",
        [
            DeltaOp(
                op="upsert",
                table="papers",
                role="lims",
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="paper_sources",
                role="lims",
                ts="2026-04-10T08:00:00Z",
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
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={
                    "paper": "39637862",
                    "kind": "pdf",
                    "name": "39637862.pdf",
                    "path": pdf_rel,
                    "size": 12,
                    "md5": "a" * 32,
                    "tier": "human_upload",
                    "state": "held",
                    "source": "human_upload",
                    "uploader": "curator",
                },
            ),
        ],
        payloads={pdf_rel: b"%PDF-1.7 one"},
        role="lims",
        created_at="2026-04-10T08:00:00Z",
    )
    backend.ops.clear()

    res1 = compact(backend, tmp_path / "w1", today=dt.date(2026, 4, 10), release_id="rel-s1")
    assert res1.release_id == "rel-s1"
    assert res1.batches_merged == 1

    # Release Parquets and catalog.sqlite must be uploaded via streaming upload_file.
    uploaded_keys = {key for op, key, _ in backend.ops if op == "upload_file"}
    assert "releases/rel-s1/papers.parquet" in uploaded_keys
    assert "releases/rel-s1/manifest.parquet" in uploaded_keys
    assert "releases/rel-s1/catalog.sqlite" in uploaded_keys

    # Head matches canonical ReleaseHead and status.json is updated.
    head, gen = read_gcs_head(backend)
    assert head is not None
    assert gen == res1.head_generation
    assert head.release_id == "rel-s1"
    assert head.catalog == "releases/rel-s1/catalog.sqlite"
    assert head.delta_file == "releases/rel-s1/delta-from-initial.txt"
    assert read_status(backend).release_id == "rel-s1"
    assert read_table(tmp_path / "w1" / "releases" / "rel-s1", PAPERS)[0]["priority"] is True

    # Second compaction streams previous release tables via download_file and clears priority on demotion.
    upload_inbox_batch(
        backend,
        "lims",
        "b-2",
        [
            DeltaOp(
                op="upsert",
                table="paper_sources",
                role="human",
                ts="2026-04-11T08:00:00Z",
                actor="pi",
                row={
                    "paper": "39637862",
                    "source_type": "lab_curated",
                    "source_id": "manual:curator",
                    "active": False,
                },
            ),
        ],
        role="human",
        created_at="2026-04-11T08:00:00Z",
    )
    backend.ops.clear()

    res2 = compact(backend, tmp_path / "w2", today=dt.date(2026, 4, 11), release_id="rel-s2")
    assert res2.previous_release_id == "rel-s1"
    downloaded_keys = {key for op, key, _ in backend.ops if op == "download_file"}
    assert "releases/rel-s1/manifest.parquet" in downloaded_keys
    assert "releases/rel-s1/papers.parquet" in downloaded_keys
    assert read_table(tmp_path / "w2" / "releases" / "rel-s2", PAPERS)[0]["priority"] is False


def test_hpc_push_batch_delegates_to_unified_inbox_seam(tmp_path: Path) -> None:
    import hashlib

    from labpaper.errors import PreconditionFailedError, StoreCorruptError
    from labpaper.sync.hpc import push_batch
    from labpaper.sync.inbox import DeltaOp, write_local_batch

    backend = FakeGcsBackend()
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")

    suppl_rel = "papers/39637nnn/39637862/suppl/table_s1.tsv"
    suppl_bytes = b"gene\tscore\nTP53\t99\n"
    ops = [
        DeltaOp(
            op="upsert",
            table="files",
            role="bot",
            ts="2026-04-12T08:00:00Z",
            actor="hpc-node",
            row={
                "paper": "39637862",
                "kind": "supplement",
                "name": "table_s1.tsv",
                "path": suppl_rel,
                "size": len(suppl_bytes),
                "md5": hashlib.md5(suppl_bytes, usedforsecurity=False).hexdigest(),
                "tier": "pmc",
                "state": "held",
                "source": "pmc",
            },
        )
    ]

    # Corrupt batch (missing payload) is rejected before any GCS/rclone call.
    bad_dir = tmp_path / "bad-batch"
    write_local_batch(bad_dir, "hpc", "b-bad", ops, payloads={suppl_rel: suppl_bytes}, role="bot")
    (bad_dir / "payload" / suppl_rel).unlink()
    with pytest.raises(StoreCorruptError, match="missing payload"):
        push_batch(backend, rclone, "gcs:test-bucket", bad_dir, "hpc", "b-bad")
    assert backend.ops == []
    assert rclone.calls == []

    # Valid batch transfers payload via rclone and commits _READY.json with ifGenerationMatch=0.
    good_dir = tmp_path / "good-batch"
    write_local_batch(
        good_dir,
        "hpc",
        "b-hpc-1",
        ops,
        payloads={suppl_rel: suppl_bytes},
        role="bot",
        created_at="2026-04-12T08:00:00Z",
    )
    marker = push_batch(backend, rclone, "gcs:test-bucket", good_dir, "hpc", "b-hpc-1")
    assert marker.batch_id == "b-hpc-1"
    assert len(rclone.calls) == 1
    assert rclone.calls[0][0] == "copy"
    assert rclone.calls[0][2] == (suppl_rel,)
    assert backend.get_bytes(f"inbox/hpc/b-hpc-1/payload/{suppl_rel}")[0] == suppl_bytes
    ready_puts = [
        meta
        for op, key, meta in backend.ops
        if op == "put" and key == "inbox/hpc/b-hpc-1/_READY.json"
    ]
    assert ready_puts == [{"if_generation_match": 0}]

    # Duplicate push fails with HTTP 412 PreconditionFailedError.
    with pytest.raises(PreconditionFailedError):
        push_batch(backend, rclone, "gcs:test-bucket", good_dir, "hpc", "b-hpc-1")


def test_delete_guard_parity_across_compactor_and_offline_hpc_apply(tmp_path: Path) -> None:
    import hashlib

    from labpaper.errors import DeleteGuardError
    from labpaper.store.release import current_release_id
    from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store
    from labpaper.sync.compactor import compact
    from labpaper.sync.gcs import check_delete_guard, delete_limit
    from labpaper.sync.hpc import apply_offline, pull_delta
    from labpaper.sync.inbox import DeltaOp, upload_inbox_batch

    # Shared helper enforces max(1, 5% of recorded, accepted).
    assert delete_limit(10) == 1
    assert delete_limit(40) == 2
    check_delete_guard(10, 1)
    with pytest.raises(DeleteGuardError):
        check_delete_guard(10, 2)

    backend = FakeGcsBackend()
    rclone = FakeRcloneRunner(backend, remote_prefix="gcs:test-bucket")

    # Seed 2 recorded paper files in rel-dg-1 (delete_limit(2) == 1).
    payloads: dict[str, bytes] = {}
    seed_ops: list[DeltaOp] = []
    tiny_papers: list[TinyPaper] = []
    for i in range(2):
        pkey = str(200000 + i)
        rel = f"papers/200nnn/{pkey}/{pkey}.pdf"
        body = f"%PDF-1.7 paper-{i}".encode()
        payloads[rel] = body
        tiny_papers.append(TinyPaper(key=pkey, files=(TinyFile("pdf", f"{pkey}.pdf", body),)))
        seed_ops.append(
            DeltaOp(
                op="upsert",
                table="files",
                role="bot",
                ts="2026-04-10T08:00:00Z",
                actor="bot",
                row={
                    "paper": pkey,
                    "kind": "pdf",
                    "name": f"{pkey}.pdf",
                    "path": rel,
                    "size": len(body),
                    "md5": hashlib.md5(body, usedforsecurity=False).hexdigest(),
                    "tier": "pmc",
                    "state": "held",
                    "source": "pmc",
                },
            )
        )
    upload_inbox_batch(
        backend,
        "gcp",
        "b-seed",
        seed_ops,
        payloads=payloads,
        role="bot",
        created_at="2026-04-10T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-dg-1", update_status=False)

    # Seed local HPC store at rel-dg-1 with the same 2 files.
    hpc_store = build_tiny_store(
        tmp_path / "hpc-store",
        tiny_papers,
        release_id="rel-dg-1",
        build_sqlite=False,
    )

    # Deleting 2 of 2 files (> limit 1) is refused by Compactor until accepted_deletes=2.
    del_ops = [
        DeltaOp(
            op="delete",
            table="files",
            role="bot",
            ts="2026-04-11T08:00:00Z",
            actor="bot",
            row={"paper": str(200000 + i), "kind": "pdf", "name": f"{200000 + i}.pdf"},
        )
        for i in range(2)
    ]
    upload_inbox_batch(
        backend, "gcp", "b-del", del_ops, role="bot", created_at="2026-04-11T08:00:00Z"
    )
    with pytest.raises(DeleteGuardError):
        compact(backend, tmp_path / "w2", release_id="rel-dg-2", update_status=False)

    compact(
        backend,
        tmp_path / "w3",
        release_id="rel-dg-2",
        accepted_deletes=2,
        update_status=False,
    )

    # Pull rel-dg-2 (streaming Parquets via download_file) and verify offline HPC delete-guard parity.
    stage2 = tmp_path / "stage-2"
    backend.ops.clear()
    pull_delta(backend, rclone, "gcs:test-bucket", stage2, hpc_store)
    assert "releases/rel-dg-2/files.parquet" in {
        key for op, key, _ in backend.ops if op == "download_file"
    }
    with pytest.raises(DeleteGuardError):
        apply_offline(stage2, hpc_store)
    assert current_release_id(hpc_store) == "rel-dg-1"

    assert apply_offline(stage2, hpc_store, accepted_deletes=2) == "rel-dg-2"
    assert current_release_id(hpc_store) == "rel-dg-2"


def test_lims_client_304_noop_keeps_catalog_and_pinned_reader_untouched(tmp_path: Path) -> None:
    from labpaper.sync.compactor import compact
    from labpaper.sync.inbox import DeltaOp, upload_inbox_batch
    from labpaper.sync.lims import LimsClient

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
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="paper_info",
                role="lims",
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "title": "Initial LIMS Release"},
            ),
        ],
        role="lims",
        created_at="2026-04-10T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-lims-1")

    local_db = tmp_path / "lims" / "catalog.sqlite"
    backend.ops.clear()
    with LimsClient(backend, catalog_path=local_db) as lims:
        reader1 = lims.refresh()
        assert reader1.release_id == "rel-lims-1"
        assert lims.release_id == "rel-lims-1"
        assert lims.generation is not None
        assert lims.generation > 0
        # Catalog downloaded via streaming download_file.
        assert "releases/rel-lims-1/catalog.sqlite" in {
            key for op, key, _ in backend.ops if op == "download_file"
        }

        # Second poll hits 304 NotModified -> no-op, same mtime, same pinned reader instance.
        mtime_before = local_db.stat().st_mtime_ns
        backend.ops.clear()
        updated, gen, rel = lims.sync_catalog()
        assert (updated, gen, rel) == (False, lims.generation, None)
        assert local_db.stat().st_mtime_ns == mtime_before
        assert lims.refresh() is reader1
        assert [op for op, _, _ in backend.ops if op == "download_file"] == []


def test_lims_client_atomic_catalog_swap_reloads_and_closes_superseded_reader(
    tmp_path: Path,
) -> None:
    from labpaper.errors import StoreCorruptError
    from labpaper.sync.compactor import compact
    from labpaper.sync.inbox import DeltaOp, upload_inbox_batch
    from labpaper.sync.lims import LimsClient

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
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            ),
            DeltaOp(
                op="upsert",
                table="paper_info",
                role="lims",
                ts="2026-04-10T08:00:00Z",
                actor="curator",
                row={"paper": "39637862", "pmid": 39637862, "title": "Version One"},
            ),
        ],
        role="lims",
        created_at="2026-04-10T08:00:00Z",
    )
    compact(backend, tmp_path / "w1", release_id="rel-swap-1")

    local_db = tmp_path / "lims" / "catalog.sqlite"
    with LimsClient(backend, catalog_path=local_db) as lims:
        reader1 = lims.refresh()
        p1 = reader1.paper("39637862")
        assert p1 is not None
        assert p1.info is not None
        assert p1.info.title == "Version One"

        # Publish rel-swap-2.
        upload_inbox_batch(
            backend,
            "lims",
            "b-2",
            [
                DeltaOp(
                    op="upsert",
                    table="paper_info",
                    role="lims",
                    ts="2026-04-11T08:00:00Z",
                    actor="curator",
                    row={"paper": "39637862", "pmid": 39637862, "title": "Version Two"},
                ),
            ],
            role="lims",
            created_at="2026-04-11T08:00:00Z",
        )
        compact(backend, tmp_path / "w2", release_id="rel-swap-2")

        reader2 = lims.refresh()
        assert reader2 is not reader1
        assert reader2.release_id == "rel-swap-2"
        p2 = reader2.paper("39637862")
        assert p2 is not None
        assert p2.info is not None
        assert p2.info.title == "Version Two"

        # Superseded reader was closed cleanly.
        with pytest.raises(StoreCorruptError, match="closed"):
            reader1.paper("39637862")

    # Context exit closes the active reader cleanly as well.
    with pytest.raises(StoreCorruptError, match="closed"):
        reader2.paper("39637862")


def test_lims_client_signed_url_and_stream_decompressed_confined_to_papers() -> None:
    from labpaper.store.layout import compress_bytes
    from labpaper.sync.lims import LimsClient

    backend = FakeGcsBackend()
    xml_plain = b"<article><body><p>Confinement check</p></body></article>"
    xml_rel = "papers/39637nnn/39637862/39637862.xml.zst"
    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"
    backend.put_bytes(xml_rel, compress_bytes(xml_plain))
    backend.put_bytes(pdf_rel, b"%PDF-1.7 plain")

    lims = LimsClient(backend, signed_url_ttl_seconds=300)
    url = lims.signed_url(pdf_rel)
    assert "X-Goog-Expires=300" in url
    assert pdf_rel in url
    assert lims.stream_decompressed(xml_rel) == xml_plain
    assert lims.stream_decompressed(pdf_rel) == b"%PDF-1.7 plain"

    for bad in (
        "../etc/passwd",
        "papers/../current/head.json",
        "current/head.json",
        "/papers/39637nnn/39637862/39637862.pdf",
        "papers\\39637nnn\\a.pdf",
    ):
        with pytest.raises(ValueError, match="paper"):
            lims.signed_url(bad)
        with pytest.raises(ValueError, match="paper"):
            lims.stream_decompressed(bad)


def test_migrate_streams_via_gcs_protocol_without_isinstance_or_pubmed(tmp_path: Path) -> None:
    import ast
    import datetime as dt
    import hashlib
    import inspect

    import pyarrow as pa
    import pyarrow.parquet as pq

    import labpaper.keys as keys_mod
    import labpaper.sync.migrate as migrate_mod
    from labpaper.store.release import read_gcs_head
    from labpaper.sync.migrate import migrate_gcs

    # Source uses protocol download_file/upload_file directly with zero concrete GCS checks,
    # uses labpaper.keys.normalize_orcid, and imports neither pubmed nor private HTTP modules.
    source_text = inspect.getsource(migrate_mod)
    assert "GoogleCloudStorageBackend" not in source_text
    assert migrate_mod.normalize_orcid is keys_mod.normalize_orcid

    tree = ast.parse(source_text)
    imported_modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_modules.add(node.module)
    for forbidden in ("pubmed", "_http", "acquire.http"):
        assert not any(forbidden in mod for mod in imported_modules), (
            f"migrate must not import {forbidden}: {sorted(imported_modules)}"
        )

    # Seed minimal legacy GCS store with ORCID author metadata.
    seed_dir = tmp_path / "legacy-seed"
    seed_dir.mkdir(parents=True)
    pdf_bytes = b"%PDF-1.4\n%%EOF\n"
    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"
    pdf_md5 = hashlib.md5(pdf_bytes, usedforsecurity=False).hexdigest()
    day = dt.date(2025, 11, 5)

    papers_schema = pa.schema(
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
    author_struct = pa.struct(
        [
            ("name", pa.string()),
            ("affiliations", pa.list_(pa.string())),
            ("orcid", pa.string()),
        ]
    )
    info_schema = pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            ("pmid", pa.int64()),
            ("pmcid", pa.string()),
            ("doi", pa.string()),
            ("title", pa.string()),
            ("journal", pa.string()),
            ("published", pa.date32()),
            ("authors", pa.list_(author_struct)),
            ("abstract", pa.string()),
            ("publication_type", pa.list_(pa.string())),
        ]
    )
    files_schema = pa.schema(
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

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "paper": "39637862",
                    "pmid": 39637862,
                    "pmcid": None,
                    "doi": "10.1038/s41586-025-00001-x",
                    "other_dois": None,
                    "openalex": None,
                    "published": day,
                    "status": "fetched",
                    "reason": None,
                    "xml_tier": None,
                    "pdf_tier": "host",
                    "added": day,
                    "looked_up": day,
                    "work_type": "article",
                    "openalex_pdf": False,
                    "host_pdf_urls": None,
                    "retracted": False,
                }
            ],
            schema=papers_schema,
        ),
        seed_dir / "papers.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "paper": "39637862",
                    "pmid": 39637862,
                    "pmcid": None,
                    "doi": "10.1038/s41586-025-00001-x",
                    "title": "Streaming Protocol Migration",
                    "journal": "Nature",
                    "published": day,
                    "authors": [
                        {
                            "name": "Ada Lovelace",
                            "affiliations": ["Salk"],
                            "orcid": "https://orcid.org/0000-0002-1825-0097",
                        }
                    ],
                    "abstract": "Streaming migration verification.",
                    "publication_type": ["Journal Article"],
                }
            ],
            schema=info_schema,
        ),
        seed_dir / "paper_info.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "paper": "39637862",
                    "kind": "pdf",
                    "name": "39637862.pdf",
                    "path": pdf_rel,
                    "size": len(pdf_bytes),
                    "md5": pdf_md5,
                    "url": "https://example.org/p.pdf",
                    "tier": "host",
                    "label": None,
                    "caption": None,
                    "fetched": day,
                    "gone": None,
                    "etag": None,
                }
            ],
            schema=files_schema,
        ),
        seed_dir / "files.parquet",
    )

    backend = FakeGcsBackend(bucket="legacy-stream-bucket")
    backend.put_bytes("labdata-papers.toml", b"format_version = 1\n")
    backend.put_bytes(pdf_rel, pdf_bytes)
    for name in ("papers.parquet", "paper_info.parquet", "files.parquet"):
        backend.put_bytes(name, (seed_dir / name).read_bytes())
    backend.ops.clear()

    report = migrate_gcs(backend, tmp_path / "work", release_id="rel-mig-stream", today=day)
    assert report.release_id == "rel-mig-stream"
    assert report.papers_migrated == 1
    assert report.authors_t1_backfilled == 1
    assert report.mode == "gcs"

    downloaded = {key for op, key, _ in backend.ops if op == "download_file"}
    uploaded = {key for op, key, _ in backend.ops if op == "upload_file"}
    assert {"papers.parquet", "paper_info.parquet", "files.parquet"} <= downloaded
    assert "releases/rel-mig-stream/papers.parquet" in uploaded
    assert "releases/rel-mig-stream/catalog.sqlite" in uploaded

    head, _ = read_gcs_head(backend)
    assert head is not None
    assert head.release_id == "rel-mig-stream"
    assert head.catalog == "releases/rel-mig-stream/catalog.sqlite"
