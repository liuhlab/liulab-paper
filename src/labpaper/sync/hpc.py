"""Three-phase offline CPU HPC split-plane workflow (login pull -> offline apply -> login push)."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Iterable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import Any

from labpaper.errors import StoreCorruptError
from labpaper.store.catalog import CATALOG_FILENAME, build_catalog
from labpaper.store.layout import (
    CURRENT_HEAD,
    MARKER,
    RELEASES,
    atomic_copy,
    init_store,
    open_plain,
    temp_beside,
    validate_papers_relpath,
    write_atomic,
)
from labpaper.store.lock import store_lock
from labpaper.store.release import (
    ReleaseHead,
    current_release_id,
    read_gcs_head,
    release_dir,
    resolve_paper_keys,
    verify_release_manifest,
    write_head,
)
from labpaper.store.schemas import FILES, PAPERS, RELEASE_TABLES, read_table
from labpaper.sync.gcs import GcsBackend, RcloneRunner, check_delete_guard
from labpaper.sync.inbox import INBOX_PREFIX, ReadyMarker, commit_local_batch

#: Metadata file written by :func:`pull_delta` and consumed offline by :func:`apply_offline`.
STAGE_MANIFEST = "stage.json"


def _download_atomic(backend: GcsBackend, object_name: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(dest, "dl")
    try:
        backend.download_file(object_name, tmp)
        tmp.replace(dest)
    finally:
        tmp.unlink(missing_ok=True)


def _plain_md5(path: Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    with open_plain(path) as fh:
        while chunk := fh.read(65_536):
            digest.update(chunk)
    return digest.hexdigest()


def pull_delta(
    backend: GcsBackend,
    rclone: RcloneRunner,
    remote_root: str,
    staging_dir: Path,
    local_store: Path,
    *,
    paper_keys: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Phase 1 (login node, network-only): pull release tables and bounded ``papers/`` delta.

    Performs zero document parsing or SQLite indexing on the login node: streams the active
    release metadata to ``staging_dir`` via :meth:`GcsBackend.download_file` and executes a
    single bounded ``rclone copy --files-from-raw --no-traverse`` into ``staging_dir``.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    rclone : RcloneRunner
        Guarded ``rclone`` data-plane runner.
    remote_root : str
        Remote bucket root passed to ``rclone`` (e.g. ``"gcs:my-bucket"``).
    staging_dir : pathlib.Path
        Local staging directory on shared storage for offline handoff.
    local_store : pathlib.Path
        Target local store root (read-only check for currently active release/files).
    paper_keys : iterable of str, optional
        Optional subset of paper keys (PMIDs, DOIs, or alias DOIs) to restrict payload
        downloads.

    Returns
    -------
    dict
        Stage summary persisted to ``<staging_dir>/stage.json``.
    """
    head, head_gen = read_gcs_head(backend)
    if head is None:
        raise FileNotFoundError(f"object {CURRENT_HEAD!r} not found in bucket")

    remote_release_id = head.release_id
    local_root = Path(local_store)
    local_rel = current_release_id(local_root) if (local_root / CURRENT_HEAD).is_file() else None

    stage = Path(staging_dir)
    staged_rdir = stage / RELEASES / remote_release_id
    staged_rdir.mkdir(parents=True, exist_ok=True)

    remote_rdir = f"{RELEASES}/{remote_release_id}"
    for spec in RELEASE_TABLES:
        _download_atomic(backend, f"{remote_rdir}/{spec.name}.parquet", spec.path(staged_rdir))
    with suppress(FileNotFoundError):
        _download_atomic(
            backend,
            f"{remote_rdir}/{CATALOG_FILENAME}",
            staged_rdir / CATALOG_FILENAME,
        )

    selective_keys: list[str] | None = None
    needed_files: list[str] = []

    if paper_keys is not None:
        selected = resolve_paper_keys(paper_keys, read_table(staged_rdir, PAPERS))
        selective_keys = sorted(selected)
        for row in read_table(staged_rdir, FILES):
            raw_path = row.get("path")
            if raw_path and str(row["paper"]) in selected:
                clean = validate_papers_relpath(str(raw_path))
                if not (local_root / clean).is_file():
                    needed_files.append(clean)
    else:
        delta_candidates: list[str] | None = None
        if local_rel is not None and local_rel == head.previous_release_id:
            delta_obj = head.delta_file or f"{remote_rdir}/delta-from-{local_rel}.txt"
            try:
                raw_delta, _ = backend.get_bytes(delta_obj)
                write_atomic(staged_rdir / Path(delta_obj).name, raw_delta)
                delta_candidates = [
                    validate_papers_relpath(line.strip())
                    for line in raw_delta.decode("utf-8").splitlines()
                    if line.strip()
                ]
            except FileNotFoundError:
                delta_candidates = None

        if delta_candidates is not None:
            needed_files = sorted(set(delta_candidates))
        else:
            needed_set: set[str] = set()
            for row in read_table(staged_rdir, FILES):
                raw_path = row.get("path")
                if raw_path:
                    clean = validate_papers_relpath(str(raw_path))
                    if not (local_root / clean).is_file():
                        needed_set.add(clean)
            needed_files = sorted(needed_set)

    needed_files = sorted(set(needed_files))
    if needed_files:
        rclone.run(
            "copy",
            [remote_root.rstrip("/"), str(stage), "--no-traverse"],
            files_from_raw=needed_files,
        )

    summary: dict[str, Any] = {
        "release_id": remote_release_id,
        "previous_release_id": head.previous_release_id,
        "head_generation": head_gen,
        "head": head.to_dict(),
        "remote_root": remote_root.rstrip("/"),
        "pulled_files": needed_files,
        "selective_keys": selective_keys,
    }
    write_atomic(stage / STAGE_MANIFEST, json.dumps(summary, indent=2, sort_keys=True) + "\n")
    return summary


def apply_offline(
    staging_dir: Path,
    local_store: Path,
    *,
    accepted_deletes: int = 0,
) -> str:
    """Phase 2 (offline compute node, zero network): verify and promote a staged release locally.

    Verifies every table SHA-256 against ``manifest.parquet``, verifies pulled payload MD5s,
    enforces the shared 5% (min 1) delete guard, promotes the immutable release directory and
    ``catalog.sqlite``, and atomically swaps ``current/head.json`` under ``store_lock``.

    Parameters
    ----------
    staging_dir : pathlib.Path
        Staging directory produced by :func:`pull_delta`.
    local_store : pathlib.Path
        Target local store root on shared storage (initialized if absent).
    accepted_deletes : int
        Explicit delete-guard approval count when routine deletes exceed 5% (min 1).

    Returns
    -------
    str
        The activated local ``release_id``.
    """
    stage = Path(staging_dir)
    stage_manifest_path = stage / STAGE_MANIFEST
    if not stage_manifest_path.is_file():
        raise StoreCorruptError(f"staging manifest missing: {stage_manifest_path}")
    try:
        summary = json.loads(stage_manifest_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise StoreCorruptError(f"invalid {stage_manifest_path}: {exc}") from exc
    if not isinstance(summary, dict) or not isinstance(summary.get("release_id"), str):
        raise StoreCorruptError(f"{stage_manifest_path} is missing a valid release_id")

    rel_id = str(summary["release_id"])
    staged_rdir = stage / RELEASES / rel_id
    verify_release_manifest(staged_rdir)

    staged_files_rows = read_table(staged_rdir, FILES)
    staged_md5_by_path: dict[str, str] = {
        str(r["path"]): str(r["md5"]) for r in staged_files_rows if r.get("path") and r.get("md5")
    }
    pulled_files = [validate_papers_relpath(str(p)) for p in summary.get("pulled_files") or ()]
    for rel_path in pulled_files:
        staged_file = stage / rel_path
        if not staged_file.is_file():
            raise StoreCorruptError(f"staged payload file missing: {rel_path}")
        expected_md5 = staged_md5_by_path.get(rel_path)
        if expected_md5 and _plain_md5(staged_file) != expected_md5:
            raise StoreCorruptError(f"MD5 mismatch for staged payload {rel_path}")

    dst_root = Path(local_store).expanduser().absolute()
    if not (dst_root / MARKER).is_file():
        init_store(dst_root, write_pointer=False)

    with store_lock(dst_root, "apply-offline"):
        prev_rel = current_release_id(dst_root)
        if prev_rel is not None and summary.get("selective_keys") is None:
            prev_rdir = release_dir(dst_root, prev_rel)
            if prev_rdir.is_dir():
                prev_paths = {str(r["path"]) for r in read_table(prev_rdir, FILES) if r.get("path")}
                new_paths = {str(r["path"]) for r in staged_files_rows if r.get("path")}
                check_delete_guard(
                    len(prev_paths),
                    len(prev_paths - new_paths),
                    accepted_deletes=accepted_deletes,
                )

        for rel_path in pulled_files:
            atomic_copy(stage / rel_path, dst_root / rel_path)

        target_rdir = release_dir(dst_root, rel_id)
        if not target_rdir.exists():
            temp_rdir = dst_root / RELEASES / f".{rel_id}.stage"
            shutil.rmtree(temp_rdir, ignore_errors=True)
            shutil.copytree(staged_rdir, temp_rdir)
            if not (temp_rdir / CATALOG_FILENAME).is_file():
                build_catalog(temp_rdir)
            temp_rdir.replace(target_rdir)
        elif not (target_rdir / CATALOG_FILENAME).is_file():
            build_catalog(target_rdir)

        raw_head = summary.get("head")
        head = (
            ReleaseHead.from_dict(raw_head, source=str(stage_manifest_path))
            if isinstance(raw_head, Mapping)
            else ReleaseHead(release_id=rel_id, previous_release_id=prev_rel)
        )
        write_head(dst_root, head)

    return rel_id


def push_batch(
    backend: GcsBackend,
    rclone: RcloneRunner,
    remote_root: str,
    batch_dir: Path,
    site: str,
    batch_id: str,
    *,
    inbox_prefix: str = INBOX_PREFIX,
) -> ReadyMarker:
    """Phase 3 (login node, network-only): upload a compute-produced local batch to GCS inbox.

    Delegates local integrity verification, bounded ``rclone`` payload transfer, and
    ``_READY.json`` ``ifGenerationMatch=0`` commit to :func:`labpaper.sync.inbox.commit_local_batch`.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    rclone : RcloneRunner
        Guarded ``rclone`` runner.
    remote_root : str
        Remote bucket root passed to ``rclone`` (e.g. ``"gcs:my-bucket"``).
    batch_dir : pathlib.Path
        Local batch directory written offline (containing ``delta.jsonl``, ``_READY.json``,
        and optional ``payload/``).
    site : str
        Producer site identifier matching the batch marker.
    batch_id : str
        Immutable batch identifier matching the batch marker.
    inbox_prefix : str
        GCS inbox prefix (default ``"inbox/"``).

    Returns
    -------
    ReadyMarker
        The committed batch marker.

    Raises
    ------
    PreconditionFailedError
        If ``inbox/<site>/<batch_id>/_READY.json`` already exists in GCS.
    StoreCorruptError
        If the local batch directory is missing required files or fails SHA-256 verification.
    """
    return commit_local_batch(
        backend,
        batch_dir,
        site=site,
        batch_id=batch_id,
        rclone=rclone,
        remote_root=remote_root,
        inbox_prefix=inbox_prefix,
    )
