"""Incremental ``papers/`` delta-mirror tests for :class:`labpaper.sync.lims.LimsClient`."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

from _fake_gcs import FakeGcsBackend
from labpaper.errors import DeleteGuardError, StoreCorruptError
from labpaper.store.layout import RELEASES, compress_bytes, decompress_bytes
from labpaper.store.release import stage_release, write_gcs_head
from labpaper.sync import LimsClient, LocalMirrorSink, MirrorResult, PaperMirrorSink
from labpaper.sync.compactor import compact
from labpaper.sync.inbox import DeltaOp, upload_inbox_batch


def _md5_hex(data: bytes) -> str:
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def _clone_backend(src: FakeGcsBackend) -> FakeGcsBackend:
    clone = FakeGcsBackend(bucket=src.bucket)
    clone._blobs = dict(src._blobs)
    clone._next_gen = src._next_gen
    return clone


def _stage_gcs_release(
    backend: FakeGcsBackend,
    work_dir: Path,
    *,
    release_id: str,
    papers: list[dict[str, Any]],
    paper_info: list[dict[str, Any]],
    files: list[dict[str, Any]],
    payloads: dict[str, bytes],
) -> None:
    rdir = work_dir / release_id
    staged = stage_release(
        rdir,
        release_id,
        {"papers": papers, "paper_info": paper_info, "files": files},
        build_catalog=True,
    )
    for artifact in sorted(rdir.iterdir()):
        if artifact.is_file():
            backend.upload_file(f"{RELEASES}/{release_id}/{artifact.name}", artifact)
    for rel_path, blob in payloads.items():
        backend.put_bytes(rel_path, blob)
    write_gcs_head(backend, staged.head)


def _file_row(
    paper: str,
    *,
    kind: str,
    name: str,
    rel_path: str,
    plain_bytes: bytes,
) -> dict[str, Any]:
    return {
        "paper": paper,
        "kind": kind,
        "name": name,
        "path": rel_path,
        "size": len(plain_bytes),
        "md5": _md5_hex(plain_bytes),
        "state": "held",
        "source": "human_upload",
    }


def _publish_release(
    backend: FakeGcsBackend,
    work_dir: Path,
    *,
    release_id: str,
    batch_id: str,
    ts: str,
    ops: list[DeltaOp],
    payloads: dict[str, bytes] | None = None,
    accepted_deletes: int = 0,
) -> None:
    upload_inbox_batch(
        backend,
        "lims",
        batch_id,
        ops,
        payloads=payloads,
        role="lims",
        created_at=ts,
    )
    compact(
        backend,
        work_dir,
        release_id=release_id,
        accepted_deletes=accepted_deletes,
    )


def _paper_and_file_ops(
    paper: str,
    *,
    kind: str,
    name: str,
    rel_path: str,
    plain_bytes: bytes,
    ts: str,
    title: str = "Mirror Test Paper",
    include_paper: bool = True,
) -> list[DeltaOp]:
    ops: list[DeltaOp] = []
    if include_paper:
        paper_row: dict[str, Any] = {"paper": paper, "status": "fetched"}
        info_row: dict[str, Any] = {"paper": paper, "title": title}
        if paper.isdigit():
            paper_row["pmid"] = int(paper)
            info_row["pmid"] = int(paper)
        ops.extend(
            [
                DeltaOp(
                    op="upsert",
                    table="papers",
                    role="lims",
                    ts=ts,
                    actor="curator",
                    row=paper_row,
                ),
                DeltaOp(
                    op="upsert",
                    table="paper_info",
                    role="lims",
                    ts=ts,
                    actor="curator",
                    row=info_row,
                ),
            ]
        )
    ops.append(
        DeltaOp(
            op="upsert",
            table="files",
            role="lims",
            ts=ts,
            actor="curator",
            row=_file_row(paper, kind=kind, name=name, rel_path=rel_path, plain_bytes=plain_bytes),
        )
    )
    return ops


@pytest.fixture(scope="module")
def seeded_single_release(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    work = tmp_path_factory.mktemp("seeded-mirror")
    backend = FakeGcsBackend()
    pdf_plain = b"%PDF-1.7 initial paper"
    xml_plain = b"<article><body><p>Mirrored JATS XML</p></body></article>"
    tsv_plain = b"gene\tlog2fc\nTP53\t2.4\n"

    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"
    xml_rel = "papers/39637nnn/39637862/39637862.xml.zst"
    tsv_rel = "papers/39637nnn/39637862/suppl/table1.tsv.zst"

    _stage_gcs_release(
        backend,
        work,
        release_id="rel-mirror-1",
        papers=[{"paper": "39637862", "pmid": 39637862, "status": "fetched"}],
        paper_info=[{"paper": "39637862", "pmid": 39637862, "title": "Mirror Test Paper"}],
        files=[
            _file_row(
                "39637862", kind="pdf", name="39637862.pdf", rel_path=pdf_rel, plain_bytes=pdf_plain
            ),
            _file_row(
                "39637862", kind="xml", name="39637862.xml", rel_path=xml_rel, plain_bytes=xml_plain
            ),
            _file_row(
                "39637862",
                kind="supplement",
                name="table1.tsv",
                rel_path=tsv_rel,
                plain_bytes=tsv_plain,
            ),
        ],
        payloads={
            pdf_rel: pdf_plain,
            xml_rel: compress_bytes(xml_plain),
            tsv_rel: compress_bytes(tsv_plain),
        },
    )
    return {
        "backend": backend,
        "pdf_plain": pdf_plain,
        "xml_plain": xml_plain,
        "tsv_plain": tsv_plain,
        "pdf_rel": pdf_rel,
        "xml_rel": xml_rel,
        "tsv_rel": tsv_rel,
    }


def test_initial_mirror_and_noop_resync_across_restarts(
    tmp_path: Path,
    seeded_single_release: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _clone_backend(seeded_single_release["backend"])
    pdf_plain = seeded_single_release["pdf_plain"]
    pdf_rel = seeded_single_release["pdf_rel"]
    xml_rel = seeded_single_release["xml_rel"]
    tsv_rel = seeded_single_release["tsv_rel"]

    local_db = tmp_path / "lims" / "catalog.sqlite"
    mirror_dir = tmp_path / "lims" / "mirror"
    expected = (pdf_rel, xml_rel, tsv_rel)

    save_calls = 0
    orig_save = LocalMirrorSink._save_state

    def _counting_save(
        self: LocalMirrorSink, state: dict[str, tuple[int | None, str | None]]
    ) -> None:
        nonlocal save_calls
        save_calls += 1
        orig_save(self, state)

    monkeypatch.setattr(LocalMirrorSink, "_save_state", _counting_save)

    backend.ops.clear()
    with LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as lims:
        updated, _, rel_id = lims.sync_catalog()
        assert updated is True
        assert rel_id == "rel-mirror-1"

        res1 = lims.sync_papers()
        assert isinstance(res1, MirrorResult)
        assert res1.release_id == "rel-mirror-1"
        assert res1.downloaded == expected
        assert res1.skipped == ()
        assert res1.deleted == ()
        # Batched state persistence writes .mirror-state.json once for all 3 files.
        assert save_calls == 1
        assert (mirror_dir / pdf_rel).read_bytes() == pdf_plain
        assert (mirror_dir / xml_rel).is_file()

        # Re-syncing the same release downloads zero paper objects and writes no state file.
        backend.ops.clear()
        res2 = lims.sync_papers()
        assert res2.downloaded == ()
        assert res2.skipped == expected
        assert res2.deleted == ()
        assert save_calls == 1
        paper_ops = [op for op in backend.ops if op[1].startswith("papers/")]
        assert paper_ops == []

    # Fresh client on a pre-synced catalog populates MirrorResult.release_id without sync_catalog().
    backend.ops.clear()
    with LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as lims_presynced:
        assert lims_presynced.release_id is None
        res3 = lims_presynced.sync_papers()
        assert res3.release_id == "rel-mirror-1"
        assert res3.downloaded == ()
        assert res3.skipped == expected
        assert res3.deleted == ()
        assert backend.ops == []


class _InMemoryMirrorSink:
    """Minimal pluggable object sink (e.g. COS stand-in) implementing ``PaperMirrorSink``."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.meta: dict[str, tuple[int | None, str | None]] = {}

    def list_mirrored(self) -> dict[str, tuple[int | None, str | None]]:
        return dict(self.meta)

    def put_file(
        self,
        rel_path: str,
        src_path: Path,
        *,
        size: int | None = None,
        md5: str | None = None,
    ) -> None:
        self.objects[rel_path] = src_path.read_bytes()
        self.meta[rel_path] = (size, md5)

    def get_bytes(self, rel_path: str) -> bytes:
        if rel_path not in self.objects:
            raise FileNotFoundError(rel_path)
        return self.objects[rel_path]

    def delete(self, rel_path: str) -> None:
        self.objects.pop(rel_path, None)
        self.meta.pop(rel_path, None)


def test_delta_only_download_on_release_advance_for_local_and_custom_sink(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    rel_a = "papers/39637nnn/39637862/39637862.pdf"
    rel_b = "papers/39637nnn/39637863/39637863.pdf"
    rel_c = "papers/39637nnn/39637864/39637864.pdf"

    pdf_a = b"%PDF-1.7 paper A unchanged"
    pdf_b_v1 = b"%PDF-1.7 paper B v1"
    pdf_b_v2 = b"%PDF-1.7 paper B v2 revised content"
    pdf_c = b"%PDF-1.7 paper C added"

    _stage_gcs_release(
        backend,
        tmp_path / "w1",
        release_id="rel-delta-1",
        papers=[
            {"paper": "39637862", "pmid": 39637862, "status": "fetched"},
            {"paper": "39637863", "pmid": 39637863, "status": "fetched"},
        ],
        paper_info=[
            {"paper": "39637862", "pmid": 39637862, "title": "Paper A"},
            {"paper": "39637863", "pmid": 39637863, "title": "Paper B"},
        ],
        files=[
            _file_row(
                "39637862", kind="pdf", name="39637862.pdf", rel_path=rel_a, plain_bytes=pdf_a
            ),
            _file_row(
                "39637863", kind="pdf", name="39637863.pdf", rel_path=rel_b, plain_bytes=pdf_b_v1
            ),
        ],
        payloads={rel_a: pdf_a, rel_b: pdf_b_v1},
    )

    local_db = tmp_path / "local" / "catalog.sqlite"
    mirror_dir = tmp_path / "local" / "mirror"
    custom_db = tmp_path / "custom" / "catalog.sqlite"
    custom_sink = _InMemoryMirrorSink()
    assert isinstance(custom_sink, PaperMirrorSink)
    assert isinstance(LocalMirrorSink(mirror_dir), PaperMirrorSink)

    with (
        LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as local_lims,
        LimsClient(backend, catalog_path=custom_db, mirror_sink=custom_sink) as custom_lims,
    ):
        local_lims.sync_catalog()
        r1 = local_lims.sync_papers()
        assert r1.downloaded == (rel_a, rel_b)

        custom_lims.sync_catalog()
        cr1 = custom_lims.sync_papers()
        assert cr1.downloaded == (rel_a, rel_b)

        # Advance release: keep A unchanged, update B, add C.
        _stage_gcs_release(
            backend,
            tmp_path / "w2",
            release_id="rel-delta-2",
            papers=[
                {"paper": "39637862", "pmid": 39637862, "status": "fetched"},
                {"paper": "39637863", "pmid": 39637863, "status": "fetched"},
                {"paper": "39637864", "pmid": 39637864, "status": "fetched"},
            ],
            paper_info=[
                {"paper": "39637862", "pmid": 39637862, "title": "Paper A"},
                {"paper": "39637863", "pmid": 39637863, "title": "Paper B"},
                {"paper": "39637864", "pmid": 39637864, "title": "Paper C"},
            ],
            files=[
                _file_row(
                    "39637862", kind="pdf", name="39637862.pdf", rel_path=rel_a, plain_bytes=pdf_a
                ),
                _file_row(
                    "39637863",
                    kind="pdf",
                    name="39637863.pdf",
                    rel_path=rel_b,
                    plain_bytes=pdf_b_v2,
                ),
                _file_row(
                    "39637864", kind="pdf", name="39637864.pdf", rel_path=rel_c, plain_bytes=pdf_c
                ),
            ],
            payloads={rel_b: pdf_b_v2, rel_c: pdf_c},
        )

        # Local mirror downloads only modified B and added C; never re-downloads A.
        backend.ops.clear()
        local_lims.sync_catalog()
        r2 = local_lims.sync_papers()
        assert r2.release_id == "rel-delta-2"
        assert r2.downloaded == (rel_b, rel_c)
        assert r2.skipped == (rel_a,)
        assert r2.deleted == ()
        paper_downloads = [
            k for op, k, _ in backend.ops if op == "download_file" and k.startswith("papers/")
        ]
        assert paper_downloads == [rel_b, rel_c]
        assert (mirror_dir / rel_a).read_bytes() == pdf_a
        assert (mirror_dir / rel_b).read_bytes() == pdf_b_v2
        assert (mirror_dir / rel_c).read_bytes() == pdf_c

        # Custom pluggable sink also downloads only modified B and added C.
        backend.ops.clear()
        custom_lims.sync_catalog()
        cr2 = custom_lims.sync_papers()
        assert cr2.downloaded == (rel_b, rel_c)
        assert cr2.skipped == (rel_a,)
        assert custom_sink.objects[rel_a] == pdf_a
        assert custom_sink.objects[rel_b] == pdf_b_v2
        assert custom_sink.objects[rel_c] == pdf_c
        custom_downloads = [
            k for op, k, _ in backend.ops if op == "download_file" and k.startswith("papers/")
        ]
        assert custom_downloads == [rel_b, rel_c]


def test_checksum_and_size_mismatch_rejection_preserves_mirrored_files(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    pdf_rel = "papers/39637nnn/39637862/39637862.pdf"
    xml_rel = "papers/39637nnn/39637862/39637862.xml.zst"

    pdf_v1 = b"%PDF-1.7 good-v1"
    pdf_v2 = b"%PDF-1.7 good-v2-longer"
    xml_v1 = b"<article><body><p>Valid XML v1</p></body></article>"
    xml_v2 = b"<article><body><p>Valid XML v2 updated</p></body></article>"

    _stage_gcs_release(
        backend,
        tmp_path / "w1",
        release_id="rel-chk-1",
        papers=[{"paper": "39637862", "pmid": 39637862, "status": "fetched"}],
        paper_info=[{"paper": "39637862", "pmid": 39637862, "title": "Checksum Paper"}],
        files=[
            _file_row(
                "39637862", kind="pdf", name="39637862.pdf", rel_path=pdf_rel, plain_bytes=pdf_v1
            ),
            _file_row(
                "39637862", kind="xml", name="39637862.xml", rel_path=xml_rel, plain_bytes=xml_v1
            ),
        ],
        payloads={pdf_rel: pdf_v1, xml_rel: compress_bytes(xml_v1)},
    )

    local_db = tmp_path / "lims" / "catalog.sqlite"
    mirror_dir = tmp_path / "lims" / "mirror"
    with LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as lims:
        lims.sync_catalog()
        lims.sync_papers()
        assert (mirror_dir / pdf_rel).read_bytes() == pdf_v1
        assert decompress_bytes((mirror_dir / xml_rel).read_bytes()) == xml_v1

        # Advance release to expect pdf_v2 and xml_v2.
        _stage_gcs_release(
            backend,
            tmp_path / "w2",
            release_id="rel-chk-2",
            papers=[{"paper": "39637862", "pmid": 39637862, "status": "fetched"}],
            paper_info=[{"paper": "39637862", "pmid": 39637862, "title": "Checksum Paper"}],
            files=[
                _file_row(
                    "39637862",
                    kind="pdf",
                    name="39637862.pdf",
                    rel_path=pdf_rel,
                    plain_bytes=pdf_v2,
                ),
                _file_row(
                    "39637862",
                    kind="xml",
                    name="39637862.xml",
                    rel_path=xml_rel,
                    plain_bytes=xml_v2,
                ),
            ],
            payloads={pdf_rel: pdf_v2, xml_rel: compress_bytes(xml_v2)},
        )
        lims.sync_catalog()

        # 1) Same-length corrupted PDF bytes -> MD5 mismatch; v1 file stays intact.
        bad_same_len = b"X" * len(pdf_v2)
        backend.put_bytes(pdf_rel, bad_same_len)
        with pytest.raises(StoreCorruptError, match="MD5 mismatch"):
            lims.sync_papers()
        assert (mirror_dir / pdf_rel).read_bytes() == pdf_v1

        # 2) Truncated PDF bytes -> size mismatch; v1 file stays intact.
        backend.put_bytes(pdf_rel, b"%PDF-trunc")
        with pytest.raises(StoreCorruptError, match="size mismatch"):
            lims.sync_papers()
        assert (mirror_dir / pdf_rel).read_bytes() == pdf_v1

        # 3) Restore valid PDF, corrupt .xml.zst bytes -> fails cleanly; v1 XML stays intact.
        backend.put_bytes(pdf_rel, pdf_v2)
        backend.put_bytes(xml_rel, b"not-valid-zstd-frame")
        with pytest.raises(StoreCorruptError, match="corrupt"):
            lims.sync_papers()
        assert (mirror_dir / pdf_rel).read_bytes() == pdf_v2
        assert decompress_bytes((mirror_dir / xml_rel).read_bytes()) == xml_v1

        # 4) Restore valid .xml.zst -> finishes cleanly (skipping already-updated pdf_v2).
        backend.put_bytes(xml_rel, compress_bytes(xml_v2))
        res = lims.sync_papers()
        assert res.downloaded == (xml_rel,)
        assert res.skipped == (pdf_rel,)
        assert decompress_bytes((mirror_dir / xml_rel).read_bytes()) == xml_v2


def test_delete_guard_blocks_large_prune_until_explicitly_approved(tmp_path: Path) -> None:
    backend = FakeGcsBackend()
    ts1 = "2026-04-10T08:00:00Z"
    ops1: list[DeltaOp] = []
    payloads1: dict[str, bytes] = {}
    rels: list[str] = []

    for idx in range(4):
        pmid = str(39637870 + idx)
        rel = f"papers/39637nnn/{pmid}/{pmid}.pdf"
        data = f"%PDF-1.7 paper-{idx}".encode()
        rels.append(rel)
        payloads1[rel] = data
        ops1.extend(
            _paper_and_file_ops(
                pmid,
                kind="pdf",
                name=f"{pmid}.pdf",
                rel_path=rel,
                plain_bytes=data,
                ts=ts1,
            )
        )

    _publish_release(
        backend,
        tmp_path / "w1",
        release_id="rel-dg-1",
        batch_id="b-1",
        ts=ts1,
        ops=ops1,
        payloads=payloads1,
    )

    local_db = tmp_path / "lims" / "catalog.sqlite"
    mirror_dir = tmp_path / "lims" / "mirror"
    with LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as lims:
        lims.sync_catalog()
        r1 = lims.sync_papers()
        assert r1.downloaded == tuple(sorted(rels))

        # Publish rel-dg-2 removing 2 of 4 files (50% > 5%, exceeds min-1 guard).
        ts2 = "2026-04-11T08:00:00Z"
        delete_ops = [
            DeltaOp(
                op="delete",
                table="files",
                role="lims",
                ts=ts2,
                actor="curator",
                row={"paper": str(39637870 + idx), "kind": "pdf", "name": f"{39637870 + idx}.pdf"},
            )
            for idx in (2, 3)
        ]
        _publish_release(
            backend,
            tmp_path / "w2",
            release_id="rel-dg-2",
            batch_id="b-2",
            ts=ts2,
            ops=delete_ops,
            accepted_deletes=2,
        )
        lims.sync_catalog()

        # Default prune enforces the 5% (min 1) delete guard and leaves files untouched.
        with pytest.raises(DeleteGuardError):
            lims.sync_papers()
        for rel in rels:
            assert (mirror_dir / rel).is_file()

        # prune=False skips deletion without tripping the guard.
        res_noprune = lims.sync_papers(prune=False)
        assert res_noprune.deleted == ()
        for rel in rels:
            assert (mirror_dir / rel).is_file()

        # Explicit accepted_deletes=2 approves pruning the 2 removed files.
        res_approved = lims.sync_papers(accepted_deletes=2)
        assert res_approved.downloaded == ()
        assert res_approved.skipped == (rels[0], rels[1])
        assert res_approved.deleted == (rels[2], rels[3])
        assert (mirror_dir / rels[0]).is_file()
        assert (mirror_dir / rels[1]).is_file()
        assert not (mirror_dir / rels[2]).exists()
        assert not (mirror_dir / rels[3]).exists()


def test_read_mirrored_transparent_zst_decompression_and_path_confinement(
    tmp_path: Path,
    seeded_single_release: dict[str, Any],
) -> None:
    backend = _clone_backend(seeded_single_release["backend"])
    xml_plain = seeded_single_release["xml_plain"]
    tsv_plain = seeded_single_release["tsv_plain"]
    pdf_plain = seeded_single_release["pdf_plain"]
    xml_rel = seeded_single_release["xml_rel"]
    tsv_rel = seeded_single_release["tsv_rel"]
    pdf_rel = seeded_single_release["pdf_rel"]

    local_db = tmp_path / "lims" / "catalog.sqlite"
    mirror_dir = tmp_path / "lims" / "mirror"
    with LimsClient(backend, catalog_path=local_db, mirror_dir=mirror_dir) as lims:
        lims.sync_catalog()
        lims.sync_papers()

        # Mirrored reads serve locally with zero GCS calls and transparent .zst decompression.
        backend.ops.clear()
        assert lims.read_mirrored(xml_rel) == xml_plain
        assert lims.read_mirrored(tsv_rel) == tsv_plain
        assert lims.read_mirrored(pdf_rel) == pdf_plain
        raw_zst = lims.read_mirrored(xml_rel, decompress=False)
        assert raw_zst != xml_plain
        assert decompress_bytes(raw_zst) == xml_plain
        assert backend.ops == []

        with pytest.raises(FileNotFoundError):
            lims.read_mirrored("papers/39637nnn/39637862/missing.pdf")

        for bad in (
            "../etc/passwd",
            "papers/../current/head.json",
            "current/head.json",
            "/papers/39637nnn/39637862/39637862.pdf",
            "papers\\39637nnn\\a.pdf",
        ):
            with pytest.raises(ValueError, match="paper"):
                lims.read_mirrored(bad)


def test_metadata_only_mode_unchanged_and_mirror_guards(
    tmp_path: Path,
    seeded_single_release: dict[str, Any],
) -> None:
    import labpaper

    assert labpaper.LocalMirrorSink is LocalMirrorSink
    assert labpaper.MirrorResult is MirrorResult
    assert labpaper.PaperMirrorSink is PaperMirrorSink

    backend = _clone_backend(seeded_single_release["backend"])
    xml_plain = seeded_single_release["xml_plain"]
    pdf_rel = seeded_single_release["pdf_rel"]
    xml_rel = seeded_single_release["xml_rel"]

    local_db = tmp_path / "lims" / "catalog.sqlite"
    backend.ops.clear()
    with LimsClient(backend, catalog_path=local_db, signed_url_ttl_seconds=600) as lims:
        assert lims.mirror_dir is None
        assert lims.mirror_sink is None

        reader = lims.refresh()
        assert reader.release_id == "rel-mirror-1"
        paper = reader.paper("39637862")
        assert paper is not None
        assert [
            k for op, k, _ in backend.ops if op == "download_file" and k.startswith("papers/")
        ] == []

        assert "X-Goog-Expires=600" in lims.signed_url(pdf_rel)
        assert lims.stream_decompressed(xml_rel) == xml_plain

        with pytest.raises(ValueError, match="mirror_dir or mirror_sink"):
            lims.sync_papers()
        with pytest.raises(ValueError, match="mirror_dir or mirror_sink"):
            lims.read_mirrored(pdf_rel)

    with pytest.raises(ValueError, match="at most one"):
        LimsClient(backend, mirror_dir=tmp_path / "m", mirror_sink=_InMemoryMirrorSink())

    with (
        LimsClient(
            backend, catalog_path=tmp_path / "missing.sqlite", mirror_dir=tmp_path / "m2"
        ) as unsynced,
        pytest.raises(StoreCorruptError, match=r"catalog\.sqlite"),
    ):
        unsynced.sync_papers()
