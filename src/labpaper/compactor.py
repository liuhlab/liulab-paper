"""Single canonical GCS compactor with role precedence, UTC LWW, audit trail, and delete guard."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa

from labpaper._gcs import DeleteGuardError, GcsBackend, RcloneRunner
from labpaper.catalog import CATALOG_FILENAME, build_catalog
from labpaper.errors import StoreCorruptError
from labpaper.inbox import (
    COMPACTED_FILENAME,
    DELTA_FILENAME,
    INBOX_PREFIX,
    PAYLOAD_DIR,
    READY_FILENAME,
    DeltaOp,
    ReadyMarker,
    batch_prefix,
    list_ready_batches,
    parse_delta,
    validate_payload_path,
)
from labpaper.keys import paper_key
from labpaper.paths import CURRENT_HEAD, RELEASES, utc_stamp
from labpaper.schemas import (
    CURATED_AUTHOR_LINKS,
    CURATED_AUTHORS,
    CURATION_AUDIT,
    CURATION_NOTES,
    FILES,
    MANIFEST,
    PAPER_ITEM_FILES,
    PAPER_ITEMS,
    PAPER_SOURCES,
    PAPERS,
    RELEASE_DATA_TABLES,
    TABLES_BY_NAME,
    TableSpec,
    read_table,
    whole_row,
    write_table,
    write_table_with_digest,
)
from labpaper.status import StoreStatus, write_status

#: Maximum share of recorded paper files a routine compaction may delete without approval.
MAX_DELETE_SHARE = 0.05

#: Roles with human-curation precedence over automated ``bot`` rows.
HUMAN_ROLES: frozenset[str] = frozenset({"human", "lims"})

#: Tables whose rows inherently represent human curation protected from bot overwrites.
_HUMAN_OWNED_TABLES: frozenset[str] = frozenset(
    {CURATED_AUTHORS.name, CURATED_AUTHOR_LINKS.name, CURATION_NOTES.name}
)

_HUMAN_SOURCE_TYPES: frozenset[str] = frozenset({"lab_curated", "promoted_geo", "tier2_author"})


def delete_limit(recorded: int, accepted: int = 0) -> int:
    """Return the maximum number of paper files a compaction may delete.

    Always allows at least 1 deletion, 5% of ``recorded``, or explicit ``accepted``,
    whichever is largest.
    """
    return int(max(1, MAX_DELETE_SHARE * max(0, recorded), max(0, accepted)))


def check_delete_guard(
    recorded_files: int,
    deleted_files: int,
    *,
    accepted_deletes: int = 0,
) -> None:
    """Enforce the 5% (minimum 1 file) delete guard before publishing a release.

    Raises
    ------
    DeleteGuardError
        If ``deleted_files`` is positive and exceeds :func:`delete_limit`.
    """
    if deleted_files <= 0:
        return
    limit = delete_limit(recorded_files, accepted=accepted_deletes)
    if deleted_files > limit:
        raise DeleteGuardError(
            f"refusing to delete {deleted_files} of {recorded_files} recorded paper files "
            f"(limit {limit}; pass accepted_deletes={deleted_files} to approve)"
        )


@dataclass(frozen=True, slots=True)
class CompactionResult:
    """Summary of one canonical compaction run."""

    release_id: str
    previous_release_id: str | None
    batches_merged: int
    ops_applied: int
    audit_entries: int
    head_generation: int


def _new_release_id(today: dt.date | None = None) -> str:
    now = dt.datetime.now(dt.UTC)
    if today is not None:
        stamp = f"{today.strftime('%Y%m%d')}T{now.strftime('%H%M%SZ')}"
    else:
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{os.urandom(3).hex()}"


def _parse_utc_ts(raw: str | None) -> dt.datetime:
    if not raw:
        return dt.datetime.min.replace(tzinfo=dt.UTC)
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed.astimezone(dt.UTC)


def _role_rank(role: str) -> int:
    return 2 if role in HUMAN_ROLES else 1


def _coerce_row(spec: TableSpec, raw_row: Mapping[str, Any]) -> dict[str, Any]:
    row = dict(raw_row)
    if "paper" in spec.schema.names and row.get("paper") is not None:
        row["paper"] = paper_key(str(row["paper"]))
    for field in spec.schema:
        val = row.get(field.name)
        if val is None:
            continue
        if pa.types.is_date(field.type) and isinstance(val, str):
            row[field.name] = dt.date.fromisoformat(val) if val else None
        elif pa.types.is_integer(field.type) and isinstance(val, str) and val:
            row[field.name] = int(val)
        elif pa.types.is_floating(field.type) and isinstance(val, str) and val:
            row[field.name] = float(val)
    return whole_row(spec, row)


def _row_pk(spec: TableSpec, row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row[col] for col in spec.key)


def _format_target_key(pk: tuple[Any, ...]) -> str:
    return ":".join(str(part) for part in pk)


def _existing_row_rank(
    table_name: str,
    row: Mapping[str, Any],
    *,
    human_file_keys: frozenset[tuple[str, str, str]] = frozenset(),
    human_backed_items: frozenset[tuple[str, str]] = frozenset(),
) -> int:
    if table_name in _HUMAN_OWNED_TABLES:
        return 2
    if table_name == FILES.name and (
        row.get("source") == "human_upload"
        or row.get("tier") == "human_upload"
        or bool(row.get("uploader"))
    ):
        return 2
    if table_name == PAPER_SOURCES.name and (
        row.get("source_type") in _HUMAN_SOURCE_TYPES or row.get("active") is False
    ):
        return 2
    if table_name == PAPER_ITEM_FILES.name:
        file_key = (str(row["paper"]), str(row["file_kind"]), str(row["file_name"]))
        if row.get("role") == "human_upload" or file_key in human_file_keys:
            return 2
    if table_name == PAPER_ITEMS.name:
        item_key = (str(row["paper"]), str(row["item_id"]))
        note_str = str(row.get("note") or "")
        if (
            row.get("discovered_from") == "human_upload"
            or item_key in human_backed_items
            or (
                row.get("state") == "superseded"
                and note_str.startswith(("demoted", "author retired"))
            )
        ):
            return 2
    return 1


def _existing_row_ts(row: Mapping[str, Any]) -> dt.datetime:
    for col in ("updated_at", "added_at", "timestamp"):
        val = row.get(col)
        if isinstance(val, str) and val:
            try:
                return _parse_utc_ts(val)
            except ValueError:
                continue
    return dt.datetime.min.replace(tzinfo=dt.UTC)


def _status_tallies(
    papers_rows: Mapping[tuple[Any, ...], dict[str, Any]],
) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    for row in papers_rows.values():
        status = str(row.get("status") or "")
        reason = str(row.get("reason") or "")
        bucket = counts.setdefault(status, {})
        bucket[reason] = bucket.get(reason, 0) + 1
    return {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}


def _sync_priority_flags(
    papers_map: dict[tuple[Any, ...], dict[str, Any]],
    sources_map: Mapping[tuple[Any, ...], dict[str, Any]],
) -> None:
    priority_papers = {
        str(row["paper"])
        for row in sources_map.values()
        if row.get("source_type") != "geo_link" and row.get("active") is not False
    }
    for row in papers_map.values():
        row["priority"] = str(row["paper"]) in priority_papers


def _load_previous_tables(
    backend: GcsBackend,
    previous_release_id: str | None,
    prev_dir: Path,
) -> tuple[dict[str, dict[tuple[Any, ...], dict[str, Any]]], list[dict[str, Any]]]:
    keyed: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {
        spec.name: {} for spec in RELEASE_DATA_TABLES if spec.key
    }
    audit_rows: list[dict[str, Any]] = []
    if previous_release_id is None:
        return keyed, audit_rows

    prev_dir.mkdir(parents=True, exist_ok=True)
    manifest_counts: dict[str, int] | None = None
    try:
        raw_manifest, _ = backend.get_bytes(
            f"{RELEASES}/{previous_release_id}/{MANIFEST.name}.parquet"
        )
        MANIFEST.path(prev_dir).write_bytes(raw_manifest)
        manifest_counts = {
            str(r["table"]): int(r["rows"] or 0) for r in read_table(prev_dir, MANIFEST)
        }
    except FileNotFoundError:
        manifest_counts = None

    for spec in RELEASE_DATA_TABLES:
        if manifest_counts is not None and manifest_counts.get(spec.name) == 0:
            continue
        obj_name = f"{RELEASES}/{previous_release_id}/{spec.name}.parquet"
        try:
            raw, _ = backend.get_bytes(obj_name)
        except FileNotFoundError:
            continue
        local_path = spec.path(prev_dir)
        local_path.write_bytes(raw)
        rows = read_table(prev_dir, spec)
        if spec.name == CURATION_AUDIT.name:
            audit_rows.extend(rows)
        elif spec.key:
            keyed[spec.name] = {_row_pk(spec, row): row for row in rows}
    return keyed, audit_rows


def _read_current_head(backend: GcsBackend) -> tuple[dict[str, Any] | None, int]:
    try:
        raw, gen = backend.get_bytes(CURRENT_HEAD)
    except FileNotFoundError:
        return None, 0
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except ValueError as exc:
        raise StoreCorruptError(f"invalid {CURRENT_HEAD}: {exc}") from exc
    if not isinstance(parsed, dict) or not isinstance(parsed.get("release_id"), str):
        raise StoreCorruptError(f"{CURRENT_HEAD} is missing a valid release_id")
    return parsed, gen


def _load_batch_ops(
    backend: GcsBackend,
    site: str,
    batch_id: str,
    marker: ReadyMarker,
    *,
    inbox_prefix: str = INBOX_PREFIX,
) -> list[DeltaOp]:
    prefix = batch_prefix(site, batch_id, inbox_prefix=inbox_prefix)
    delta_key = f"{prefix}{DELTA_FILENAME}"
    try:
        delta_bytes, _ = backend.get_bytes(delta_key)
    except FileNotFoundError as exc:
        raise StoreCorruptError(f"ready batch missing {delta_key}") from exc
    actual_sha = hashlib.sha256(delta_bytes).hexdigest()
    if actual_sha != marker.delta_sha256:
        raise StoreCorruptError(
            f"{delta_key} sha256 mismatch: expected {marker.delta_sha256}, got {actual_sha}"
        )
    ops = parse_delta(delta_bytes)
    if len(ops) != marker.op_count:
        raise StoreCorruptError(
            f"{delta_key} op_count mismatch: expected {marker.op_count}, got {len(ops)}"
        )
    return ops


def compact(
    backend: GcsBackend,
    work_dir: Path,
    *,
    today: dt.date | None = None,
    release_id: str | None = None,
    accepted_deletes: int = 0,
    rclone: RcloneRunner | None = None,
    remote_prefix: str = "",
    inbox_prefix: str = INBOX_PREFIX,
    update_status: bool = True,
) -> CompactionResult:
    """Fold all ready inbox batches into one immutable GCS release and CAS-flip ``current/head.json``.

    Enforces role precedence (``human``/``lims`` always beat ``bot``; automated passes never
    silently delete or overwrite ``human_upload`` files), resolves same-role concurrent edits
    by UTC ``ts`` last-write-wins with an append-only ``curation_audit`` trail, enforces the
    5% (min 1) delete guard prior to publishing, and aborts cleanly on HTTP 412 CAS conflicts.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    work_dir : pathlib.Path
        Local scratch directory for staging Parquet tables and ``catalog.sqlite``.
    today : datetime.date, optional
        UTC date used when generating a default ``release_id``.
    release_id : str, optional
        Explicit release identifier; auto-generated when omitted.
    accepted_deletes : int
        Operator-approved delete count override for the 5% (min 1) delete guard.
    rclone : RcloneRunner, optional
        Optional guarded ``rclone`` runner for copying payload files into ``papers/``.
    remote_prefix : str
        Remote bucket prefix (e.g. ``"gcs:my-bucket"``) paired with ``rclone``.
    inbox_prefix : str
        GCS inbox prefix to scan (default ``"inbox/"``).
    update_status : bool
        When True (default), update ``current/status.json`` after compaction succeeds.

    Returns
    -------
    CompactionResult
        Details of the committed release (or no-op summary if zero ready batches exist).
    """
    head, expected_gen = _read_current_head(backend)
    previous_release_id: str | None = str(head["release_id"]) if head is not None else None
    ready_batches = list_ready_batches(backend, prefix=inbox_prefix)
    if not ready_batches and previous_release_id is not None:
        if update_status:
            raw_counts = head.get("counts") if isinstance(head, dict) else None
            counts = raw_counts if isinstance(raw_counts, dict) else {}
            write_status(
                backend,
                StoreStatus(
                    last_run_at=utc_stamp(),
                    outcome="ok",
                    release_id=previous_release_id,
                    counts=counts,
                    batches_merged=0,
                ),
            )
        return CompactionResult(
            release_id=previous_release_id,
            previous_release_id=previous_release_id,
            batches_merged=0,
            ops_applied=0,
            audit_entries=0,
            head_generation=expected_gen,
        )

    work = Path(work_dir)
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)

    keyed, audit_rows = _load_previous_tables(backend, previous_release_id, work / "prev")

    # Track previous physical files for delete-guard & delta computation.
    prev_files_by_path: dict[str, tuple[str | None, int | None]] = {}
    for row in keyed[FILES.name].values():
        path_val = row.get("path")
        if path_val:
            prev_files_by_path[str(path_val)] = (
                str(row["md5"]) if row.get("md5") else None,
                int(row["size"]) if row.get("size") is not None else None,
            )

    human_file_keys = frozenset(
        (str(row["paper"]), str(row["kind"]), str(row["name"]))
        for row in keyed[FILES.name].values()
        if _existing_row_rank(FILES.name, row) >= 2
    )
    human_backed_items = frozenset(
        (str(row["paper"]), str(row["item_id"]))
        for row in keyed[PAPER_ITEM_FILES.name].values()
        if row.get("role") == "human_upload"
        or (str(row["paper"]), str(row["file_kind"]), str(row["file_name"])) in human_file_keys
    )

    # Track per-row (role_rank, utc_ts) for deterministic conflict resolution across batches.
    row_state: dict[tuple[str, tuple[Any, ...]], tuple[int, dt.datetime]] = {}
    for table_name, table_map in keyed.items():
        for pk, row in table_map.items():
            row_state[(table_name, pk)] = (
                _existing_row_rank(
                    table_name,
                    row,
                    human_file_keys=human_file_keys,
                    human_backed_items=human_backed_items,
                ),
                _existing_row_ts(row),
            )

    # Protect any path currently owned by a human_upload file from bot payload overwrites.
    human_upload_paths: set[str] = {
        str(row["path"])
        for row in keyed[FILES.name].values()
        if row.get("path") and _existing_row_rank(FILES.name, row) >= 2
    }

    loaded_batches: list[tuple[str, str, ReadyMarker, list[DeltaOp]]] = []
    for site, batch_id, marker in ready_batches:
        ops = _load_batch_ops(backend, site, batch_id, marker, inbox_prefix=inbox_prefix)
        loaded_batches.append((site, batch_id, marker, ops))

    ops_applied = 0
    new_audit_entries = 0
    payload_plan: list[tuple[str, str, list[str]]] = []

    for site, batch_id, marker, ops in loaded_batches:
        batch_rank = _role_rank(marker.role)
        for op in ops:
            spec = TABLES_BY_NAME[op.table]
            if op.op == "append":
                if spec.name == CURATION_AUDIT.name:
                    coerced = _coerce_row(spec, op.row)
                    if not coerced.get("timestamp"):
                        coerced["timestamp"] = op.ts
                    audit_rows.append(coerced)
                    ops_applied += 1
                    new_audit_entries += 1
                continue

            coerced = _coerce_row(spec, op.row)
            pk = _row_pk(spec, coerced)
            state_key = (spec.name, pk)
            inc_rank = _role_rank(op.role)
            inc_ts = _parse_utc_ts(op.ts)

            existing_row = keyed[spec.name].get(pk)
            existing_meta = row_state.get(state_key)

            # Role precedence: bot NEVER overwrites or deletes a human/lims row.
            if existing_meta is not None and inc_rank < existing_meta[0]:
                continue

            # Human/lims beats bot unconditionally; record audit if replacing existing row.
            if existing_meta is not None and inc_rank > existing_meta[0]:
                if op.op == "delete":
                    keyed[spec.name].pop(pk, None)
                else:
                    keyed[spec.name][pk] = coerced
                row_state[state_key] = (inc_rank, inc_ts)
                if spec.name == FILES.name and coerced.get("path"):
                    human_upload_paths.add(str(coerced["path"]))
                audit_rows.append(
                    whole_row(
                        CURATION_AUDIT,
                        {
                            "timestamp": op.ts,
                            "actor": op.actor,
                            "role": op.role,
                            "site": site,
                            "batch_id": batch_id,
                            "target_table": spec.name,
                            "target_key": _format_target_key(pk),
                            "action": f"human_override_{op.op}",
                            "detail_json": json.dumps(
                                {"previous_present": existing_row is not None},
                                sort_keys=True,
                            ),
                        },
                    )
                )
                ops_applied += 1
                new_audit_entries += 1
                continue

            # Same-role concurrent/subsequent edit: resolve by UTC ts LWW + audit entry.
            if existing_meta is not None and inc_rank == existing_meta[0]:
                prev_ts = existing_meta[1]
                if inc_ts < prev_ts:
                    if inc_rank >= 2:
                        audit_rows.append(
                            whole_row(
                                CURATION_AUDIT,
                                {
                                    "timestamp": op.ts,
                                    "actor": op.actor,
                                    "role": op.role,
                                    "site": site,
                                    "batch_id": batch_id,
                                    "target_table": spec.name,
                                    "target_key": _format_target_key(pk),
                                    "action": "lww_skipped_stale",
                                    "detail_json": json.dumps(
                                        {"winner_ts": prev_ts.isoformat(), "incoming_ts": op.ts},
                                        sort_keys=True,
                                    ),
                                },
                            )
                        )
                        new_audit_entries += 1
                    continue

                if op.op == "delete":
                    keyed[spec.name].pop(pk, None)
                else:
                    keyed[spec.name][pk] = coerced
                row_state[state_key] = (inc_rank, inc_ts)
                if inc_rank >= 2:
                    if spec.name == FILES.name and coerced.get("path"):
                        human_upload_paths.add(str(coerced["path"]))
                    audit_rows.append(
                        whole_row(
                            CURATION_AUDIT,
                            {
                                "timestamp": op.ts,
                                "actor": op.actor,
                                "role": op.role,
                                "site": site,
                                "batch_id": batch_id,
                                "target_table": spec.name,
                                "target_key": _format_target_key(pk),
                                "action": f"lww_{op.op}",
                                "detail_json": json.dumps(
                                    {
                                        "previous_ts": prev_ts.isoformat(),
                                        "incoming_ts": op.ts,
                                    },
                                    sort_keys=True,
                                ),
                            },
                        )
                    )
                    new_audit_entries += 1
                ops_applied += 1
                continue

            # Brand-new row (not previously present).
            if op.op == "delete":
                continue
            keyed[spec.name][pk] = coerced
            row_state[state_key] = (inc_rank, inc_ts)
            if spec.name == FILES.name and inc_rank >= 2 and coerced.get("path"):
                human_upload_paths.add(str(coerced["path"]))
            ops_applied += 1

        if marker.payloads:
            allowed_payloads = [
                validate_payload_path(rel)
                for rel in marker.payloads
                if not (batch_rank < 2 and rel in human_upload_paths)
            ]
            if allowed_payloads:
                payload_plan.append((site, batch_id, allowed_payloads))

    _sync_priority_flags(keyed[PAPERS.name], keyed[PAPER_SOURCES.name])

    # Compute file deletions & additions and enforce 5% (min 1) delete guard BEFORE publishing!
    new_files_by_path: dict[str, tuple[str | None, int | None]] = {}
    for row in keyed[FILES.name].values():
        path_val = row.get("path")
        if path_val:
            new_files_by_path[str(path_val)] = (
                str(row["md5"]) if row.get("md5") else None,
                int(row["size"]) if row.get("size") is not None else None,
            )

    deleted_paths = set(prev_files_by_path) - set(new_files_by_path)
    check_delete_guard(
        len(prev_files_by_path),
        len(deleted_paths),
        accepted_deletes=accepted_deletes,
    )

    changed_paths = {
        path
        for path, sig in new_files_by_path.items()
        if path not in prev_files_by_path or prev_files_by_path[path] != sig
    }
    for _, _, rels in payload_plan:
        changed_paths.update(rels)

    # Copy batch payloads into canonical papers/ paths (never deleting or running rclone sync).
    for site, batch_id, rels in payload_plan:
        prefix = batch_prefix(site, batch_id, inbox_prefix=inbox_prefix)
        if rclone is not None and remote_prefix:
            base = remote_prefix.rstrip("/")
            src_remote = f"{base}/{prefix}{PAYLOAD_DIR}"
            rclone.run("copy", [src_remote, base, "--no-traverse"], files_from_raw=rels)
        else:
            for rel in rels:
                payload_bytes, _ = backend.get_bytes(f"{prefix}{PAYLOAD_DIR}/{rel}")
                backend.put_bytes(rel, payload_bytes)

    # Build immutable release artifacts locally.
    new_release_id = release_id or _new_release_id(today)
    local_release_dir = work / RELEASES / new_release_id
    local_release_dir.mkdir(parents=True, exist_ok=True)

    manifest_rows: list[dict[str, Any]] = []
    for spec in RELEASE_DATA_TABLES:
        rows_to_write = (
            audit_rows if spec.name == CURATION_AUDIT.name else list(keyed[spec.name].values())
        )
        written, byte_size, digest = write_table_with_digest(
            local_release_dir, spec, rows_to_write, atomic=False
        )
        manifest_rows.append(
            {
                "table": spec.name,
                "filename": written.name,
                "rows": len(rows_to_write),
                "bytes": byte_size,
                "sha256": digest,
            }
        )
    write_table(local_release_dir, MANIFEST, manifest_rows, atomic=False)
    build_catalog(local_release_dir)

    delta_name = f"delta-from-{previous_release_id or 'initial'}.txt"
    delta_text = "\n".join(sorted(changed_paths))
    if delta_text:
        delta_text += "\n"
    (local_release_dir / delta_name).write_text(delta_text, encoding="utf-8")

    # Upload immutable release files to GCS.
    remote_release_prefix = f"{RELEASES}/{new_release_id}"
    for artifact in sorted(local_release_dir.iterdir()):
        if not artifact.is_file():
            continue
        ctype = (
            "text/plain"
            if artifact.suffix == ".txt"
            else "application/vnd.sqlite3"
            if artifact.name == CATALOG_FILENAME
            else "application/octet-stream"
        )
        backend.put_bytes(
            f"{remote_release_prefix}/{artifact.name}",
            artifact.read_bytes(),
            content_type=ctype,
        )

    # Atomically advance current/head.json via ifGenerationMatch CAS.
    head_payload = {
        "release_id": new_release_id,
        "previous_release_id": previous_release_id,
        "created_at": utc_stamp(),
        "counts": _status_tallies(keyed[PAPERS.name]),
        "manifest": f"{remote_release_prefix}/{MANIFEST.name}.parquet",
        "catalog": f"{remote_release_prefix}/{CATALOG_FILENAME}",
        "delta_file": f"{remote_release_prefix}/{delta_name}",
    }
    new_head_gen = backend.put_bytes(
        CURRENT_HEAD,
        (json.dumps(head_payload, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        content_type="application/json",
        if_generation_match=expected_gen,
    )

    # Mark processed batches compacted only AFTER head.json CAS succeeds.
    compacted_stamp = utc_stamp()
    for site, batch_id, _, _ in loaded_batches:
        prefix = batch_prefix(site, batch_id, inbox_prefix=inbox_prefix)
        marker_payload = json.dumps(
            {
                "batch_id": batch_id,
                "site": site,
                "release_id": new_release_id,
                "compacted_at": compacted_stamp,
            },
            indent=2,
            sort_keys=True,
        )
        backend.put_bytes(
            f"{prefix}{COMPACTED_FILENAME}",
            (marker_payload + "\n").encode("utf-8"),
            content_type="application/json",
        )
        backend.delete(f"{prefix}{READY_FILENAME}")

    if update_status:
        write_status(
            backend,
            StoreStatus(
                last_run_at=compacted_stamp,
                outcome="ok",
                release_id=new_release_id,
                counts=head_payload["counts"],
                batches_merged=len(loaded_batches),
            ),
        )

    return CompactionResult(
        release_id=new_release_id,
        previous_release_id=previous_release_id,
        batches_merged=len(loaded_batches),
        ops_applied=ops_applied,
        audit_entries=new_audit_entries,
        head_generation=new_head_gen,
    )
