"""Three-phase offline CPU HPC split-plane workflow (login pull -> offline apply -> login push)."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from labpaper._gcs import GcsBackend, PreconditionFailedError, RcloneRunner
from labpaper.catalog import CATALOG_FILENAME, build_catalog
from labpaper.compactor import check_delete_guard
from labpaper.errors import StoreCorruptError
from labpaper.inbox import (
    DELTA_FILENAME,
    INBOX_PREFIX,
    PAYLOAD_DIR,
    READY_FILENAME,
    ReadyMarker,
    batch_prefix,
    parse_delta,
    validate_payload_path,
)
from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.lock import store_lock
from labpaper.paths import (
    CURRENT_HEAD,
    MARKER,
    RELEASES,
    init_store,
    temp_beside,
    write_atomic,
)
from labpaper.schemas import (
    FILES,
    MANIFEST,
    PAPERS,
    RELEASE_TABLES,
    file_sha256,
    read_table,
)
from labpaper.tables import current_release_id, open_plain, release_dir

#: Metadata file written by :func:`pull_delta` and consumed offline by :func:`apply_offline`.
STAGE_MANIFEST = "stage.json"


def _copy_atomic(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(dst, "copy")
    try:
        shutil.copy2(src, tmp)
        tmp.replace(dst)
    finally:
        tmp.unlink(missing_ok=True)


def _plain_md5(path: Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    with open_plain(path) as fh:
        while chunk := fh.read(65_536):
            digest.update(chunk)
    return digest.hexdigest()


def _select_paper_keys(staged_rdir: Path, raw_keys: Iterable[str]) -> set[str]:
    papers_rows = read_table(staged_rdir, PAPERS)
    by_key = {str(r["paper"]): r for r in papers_rows}
    doi_index: dict[str, str] = {}
    for pkey, row in by_key.items():
        if row.get("doi"):
            doi_index.setdefault(norm_doi(str(row["doi"])), pkey)
        for alias in row.get("other_dois") or ():
            if alias:
                doi_index.setdefault(norm_doi(str(alias)), pkey)

    selected: set[str] = set()
    for raw in raw_keys:
        norm = paper_key(raw)
        if norm in by_key:
            selected.add(norm)
        elif not norm.isdigit() and not is_local_key(norm):
            resolved = doi_index.get(norm)
            if resolved is not None:
                selected.add(resolved)
    return selected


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

    Performs zero document parsing or SQLite indexing on the login node: downloads only the
    active release metadata and executes a single bounded ``rclone copy --files-from-raw
    --no-traverse`` into ``staging_dir``.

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
        Optional subset of paper keys to restrict payload downloads.

    Returns
    -------
    dict
        Stage summary persisted to ``<staging_dir>/stage.json``.
    """
    raw_head, head_gen = backend.get_bytes(CURRENT_HEAD)
    try:
        head = json.loads(raw_head.decode("utf-8"))
    except ValueError as exc:
        raise StoreCorruptError(f"invalid {CURRENT_HEAD}: {exc}") from exc
    if not isinstance(head, dict) or not isinstance(head.get("release_id"), str):
        raise StoreCorruptError(f"{CURRENT_HEAD} is missing a valid release_id")

    remote_release_id = str(head["release_id"])
    local_root = Path(local_store)
    local_rel = current_release_id(local_root) if (local_root / CURRENT_HEAD).is_file() else None

    stage = Path(staging_dir)
    staged_rdir = stage / RELEASES / remote_release_id
    staged_rdir.mkdir(parents=True, exist_ok=True)

    # Download release tables + manifest (and pre-built catalog.sqlite when present).
    remote_rdir = f"{RELEASES}/{remote_release_id}"
    for spec in RELEASE_TABLES:
        raw_table, _ = backend.get_bytes(f"{remote_rdir}/{spec.name}.parquet")
        write_atomic(spec.path(staged_rdir), raw_table)
    try:
        raw_catalog, _ = backend.get_bytes(f"{remote_rdir}/{CATALOG_FILENAME}")
        write_atomic(staged_rdir / CATALOG_FILENAME, raw_catalog)
    except FileNotFoundError:
        pass

    selective_keys: list[str] | None = None
    needed_files: list[str] = []

    if paper_keys is not None:
        selected = _select_paper_keys(staged_rdir, paper_keys)
        selective_keys = sorted(selected)
        for row in read_table(staged_rdir, FILES):
            raw_path = row.get("path")
            if raw_path and str(row["paper"]) in selected:
                clean = validate_payload_path(str(raw_path))
                if not (local_root / clean).is_file():
                    needed_files.append(clean)
    else:
        delta_candidates: list[str] | None = None
        if local_rel is not None and local_rel == head.get("previous_release_id"):
            delta_obj = str(head.get("delta_file") or f"{remote_rdir}/delta-from-{local_rel}.txt")
            try:
                raw_delta, _ = backend.get_bytes(delta_obj)
                write_atomic(staged_rdir / Path(delta_obj).name, raw_delta)
                delta_candidates = [
                    validate_payload_path(line.strip())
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
                    clean = validate_payload_path(str(raw_path))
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
        "previous_release_id": head.get("previous_release_id"),
        "head_generation": head_gen,
        "head": head,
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
    enforces the 5% (min 1) delete guard, promotes the immutable release directory and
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
    if not staged_rdir.is_dir() or not MANIFEST.path(staged_rdir).is_file():
        raise StoreCorruptError(f"staged release {rel_id!r} is incomplete at {staged_rdir}")

    # Verify every Parquet table's SHA-256 against manifest.parquet offline.
    for entry in read_table(staged_rdir, MANIFEST):
        table_path = staged_rdir / str(entry["filename"])
        if not table_path.is_file():
            raise StoreCorruptError(f"staged release missing table file: {table_path.name}")
        expected_sha = str(entry.get("sha256") or "")
        if expected_sha:
            actual_sha = file_sha256(table_path)
            if actual_sha != expected_sha:
                raise StoreCorruptError(
                    f"checksum mismatch for {table_path.name}: expected {expected_sha}, got {actual_sha}"
                )

    staged_files_rows = read_table(staged_rdir, FILES)
    staged_md5_by_path: dict[str, str] = {
        str(r["path"]): str(r["md5"]) for r in staged_files_rows if r.get("path") and r.get("md5")
    }
    pulled_files = [validate_payload_path(str(p)) for p in summary.get("pulled_files") or ()]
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

        # Promote staged paper payloads atomically into local_store/papers/...
        for rel_path in pulled_files:
            _copy_atomic(stage / rel_path, dst_root / rel_path)

        # Promote immutable release directory and ensure catalog.sqlite exists.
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

        head_payload = summary.get("head")
        if not isinstance(head_payload, Mapping):
            head_payload = {
                "release_id": rel_id,
                "previous_release_id": prev_rel,
                "manifest": f"{RELEASES}/{rel_id}/{MANIFEST.name}.parquet",
            }
        write_atomic(
            dst_root / CURRENT_HEAD,
            json.dumps(dict(head_payload), indent=2, sort_keys=True) + "\n",
        )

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

    Uploads payload files via ``rclone copy --files-from-raw --no-traverse``, then uploads
    ``delta.jsonl``, and commits ``_READY.json`` last with ``ifGenerationMatch=0``.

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
    bdir = Path(batch_dir)
    delta_path = bdir / DELTA_FILENAME
    ready_path = bdir / READY_FILENAME
    if not delta_path.is_file() or not ready_path.is_file():
        raise StoreCorruptError(
            f"local batch at {bdir} must contain {DELTA_FILENAME} and {READY_FILENAME}"
        )

    delta_bytes = delta_path.read_bytes()
    try:
        parsed_ready = json.loads(ready_path.read_text(encoding="utf-8"))
        if not isinstance(parsed_ready, Mapping):
            raise ValueError("_READY.json must be a JSON object")
        marker = ReadyMarker.from_dict(parsed_ready)
    except ValueError as exc:
        raise StoreCorruptError(f"invalid {ready_path}: {exc}") from exc

    if marker.site != site or marker.batch_id != batch_id:
        raise StoreCorruptError(
            f"batch marker ({marker.site}, {marker.batch_id}) does not match ({site}, {batch_id})"
        )
    actual_sha = hashlib.sha256(delta_bytes).hexdigest()
    if actual_sha != marker.delta_sha256:
        raise StoreCorruptError(
            f"delta.jsonl sha256 mismatch: expected {marker.delta_sha256}, got {actual_sha}"
        )
    ops = parse_delta(delta_bytes)
    if len(ops) != marker.op_count:
        raise StoreCorruptError(
            f"delta.jsonl op_count mismatch: expected {marker.op_count}, got {len(ops)}"
        )

    prefix = batch_prefix(site, batch_id, inbox_prefix=inbox_prefix)
    ready_key = f"{prefix}{READY_FILENAME}"
    if backend.head(ready_key) is not None:
        raise PreconditionFailedError(f"inbox batch already committed: {ready_key}")

    if marker.payloads:
        payload_root = bdir / PAYLOAD_DIR
        for rel in marker.payloads:
            if not (payload_root / rel).is_file():
                raise StoreCorruptError(f"local batch missing payload file: {rel}")
        rclone.run(
            "copy",
            [
                str(payload_root),
                f"{remote_root.rstrip('/')}/{prefix}{PAYLOAD_DIR}",
                "--no-traverse",
            ],
            files_from_raw=list(marker.payloads),
        )

    backend.put_bytes(
        f"{prefix}{DELTA_FILENAME}",
        delta_bytes,
        content_type="application/x-ndjson",
    )
    backend.put_bytes(
        ready_key,
        marker.to_json().encode("utf-8"),
        content_type="application/json",
        if_generation_match=0,
    )
    return marker
