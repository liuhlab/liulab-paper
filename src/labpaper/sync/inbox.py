"""Unified append-only producer inbox batch creation, verification, and CAS commit."""

from __future__ import annotations

import hashlib
import json
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper.errors import PreconditionFailedError, StoreCorruptError
from labpaper.store.layout import utc_stamp, validate_papers_relpath, write_atomic
from labpaper.store.schemas import ATTEMPTS, MANIFEST, TABLES_BY_NAME
from labpaper.sync.gcs import GcsBackend, RcloneRunner

#: GCS prefix holding all per-site append-only inbox batches.
INBOX_PREFIX = "inbox/"

#: NDJSON delta log filename inside each inbox batch.
DELTA_FILENAME = "delta.jsonl"

#: Subdirectory holding binary payload files inside each inbox batch.
PAYLOAD_DIR = "payload"

#: Completion marker uploaded last with ``ifGenerationMatch=0``.
READY_FILENAME = "_READY.json"

#: Marker written after a batch is folded into a canonical release.
COMPACTED_FILENAME = "_COMPACTED.json"

#: Supported delta operation verbs.
VALID_OPS: frozenset[str] = frozenset({"upsert", "delete", "append"})

#: Supported producer roles for deterministic conflict resolution.
VALID_ROLES: frozenset[str] = frozenset({"human", "lims", "bot"})

#: Tables that inbox delta batches are permitted to mutate.
MUTABLE_TABLES: frozenset[str] = frozenset(TABLES_BY_NAME) - {MANIFEST.name, ATTEMPTS.name}


def _validate_segment(label: str, value: str) -> str:
    if (
        not value
        or "/" in value
        or "\\" in value
        or "\x00" in value
        or ".." in value
        or any(ch.isspace() for ch in value)
    ):
        raise ValueError(f"invalid {label}: {value!r}")
    return value


def validate_payload_path(rel_path: str) -> str:
    """Validate that a payload relative path stays strictly inside ``papers/``.

    Delegates to :func:`labpaper.store.layout.validate_papers_relpath`.
    """
    return validate_papers_relpath(rel_path)


def batch_prefix(site: str, batch_id: str, *, inbox_prefix: str = INBOX_PREFIX) -> str:
    """Return the canonical GCS prefix ``inbox/<site>/<batch_id>/``."""
    clean_site = _validate_segment("site", site)
    clean_batch = _validate_segment("batch_id", batch_id)
    base = inbox_prefix.strip("/")
    return f"{base}/{clean_site}/{clean_batch}/" if base else f"{clean_site}/{clean_batch}/"


@dataclass(frozen=True, slots=True)
class DeltaOp:
    """One NDJSON line in an inbox batch's ``delta.jsonl``."""

    op: str
    table: str
    role: str
    ts: str
    actor: str
    row: dict[str, Any]

    def __post_init__(self) -> None:
        """Validate operation verb, target table, producer role, timestamp, and actor."""
        if self.op not in VALID_OPS:
            raise ValueError(f"invalid delta op {self.op!r}; expected one of {sorted(VALID_OPS)}")
        if self.table not in MUTABLE_TABLES:
            raise ValueError(f"table {self.table!r} is not writable through inbox batches")
        if self.role not in VALID_ROLES:
            raise ValueError(f"invalid role {self.role!r}; expected one of {sorted(VALID_ROLES)}")
        if not self.ts:
            raise ValueError("delta op ts cannot be empty")
        if not self.actor:
            raise ValueError("delta op actor cannot be empty")

    def to_dict(self) -> dict[str, Any]:
        """Serialize this operation to a JSON-compatible dictionary."""
        return {
            "op": self.op,
            "table": self.table,
            "role": self.role,
            "ts": self.ts,
            "actor": self.actor,
            "row": dict(self.row),
        }

    def to_json(self) -> str:
        """Serialize this operation to a compact single-line JSON string."""
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"), default=str)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DeltaOp:
        """Parse and validate a :class:`DeltaOp` from a decoded JSON mapping."""
        raw_row = data.get("row")
        if not isinstance(raw_row, Mapping):
            raise ValueError("delta op missing mapping 'row'")
        return cls(
            op=str(data.get("op") or ""),
            table=str(data.get("table") or ""),
            role=str(data.get("role") or ""),
            ts=str(data.get("ts") or ""),
            actor=str(data.get("actor") or ""),
            row=dict(raw_row),
        )


@dataclass(frozen=True, slots=True)
class ReadyMarker:
    """Completion marker written last as ``_READY.json`` to seal an inbox batch."""

    batch_id: str
    site: str
    role: str
    created_at: str
    delta_sha256: str
    op_count: int
    payloads: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Validate batch metadata fields and payload relative paths."""
        _validate_segment("batch_id", self.batch_id)
        _validate_segment("site", self.site)
        if self.role not in VALID_ROLES:
            raise ValueError(f"invalid role {self.role!r}; expected one of {sorted(VALID_ROLES)}")
        if self.op_count < 0:
            raise ValueError(f"op_count cannot be negative: {self.op_count}")
        for rel in self.payloads:
            validate_payload_path(rel)

    def to_dict(self) -> dict[str, Any]:
        """Serialize this marker to a JSON-compatible dictionary."""
        return {
            "batch_id": self.batch_id,
            "site": self.site,
            "role": self.role,
            "created_at": self.created_at,
            "delta_sha256": self.delta_sha256,
            "op_count": self.op_count,
            "payloads": list(self.payloads),
        }

    def to_json(self) -> str:
        """Serialize this marker as pretty-printed canonical JSON."""
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ReadyMarker:
        """Parse and validate a :class:`ReadyMarker` from a decoded JSON mapping."""
        raw_payloads = data.get("payloads") or ()
        if not isinstance(raw_payloads, list | tuple):
            raise ValueError("_READY.json 'payloads' must be a list")
        payloads = tuple(validate_payload_path(str(p)) for p in raw_payloads)
        return cls(
            batch_id=str(data.get("batch_id") or ""),
            site=str(data.get("site") or ""),
            role=str(data.get("role") or ""),
            created_at=str(data.get("created_at") or ""),
            delta_sha256=str(data.get("delta_sha256") or ""),
            op_count=int(data.get("op_count", 0)),
            payloads=payloads,
        )


@dataclass(frozen=True, slots=True)
class VerifiedLocalBatch:
    """Verified on-disk inbox batch ready for upload and ``_READY.json`` CAS commit."""

    batch_dir: Path
    marker: ReadyMarker
    delta_bytes: bytes
    ops: tuple[DeltaOp, ...]


def serialize_delta(ops: Sequence[DeltaOp]) -> bytes:
    """Serialize ``ops`` to UTF-8 NDJSON bytes."""
    if not ops:
        return b""
    return ("\n".join(op.to_json() for op in ops) + "\n").encode("utf-8")


def parse_delta(data: bytes) -> list[DeltaOp]:
    """Parse UTF-8 NDJSON bytes into validated :class:`DeltaOp` records.

    Raises
    ------
    StoreCorruptError
        If any non-empty line is malformed JSON or fails :class:`DeltaOp` validation.
    """
    ops: list[DeltaOp] = []
    text = data.decode("utf-8")
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            parsed = json.loads(stripped)
            if not isinstance(parsed, Mapping):
                raise ValueError("delta line must be a JSON object")
            ops.append(DeltaOp.from_dict(parsed))
        except ValueError as exc:
            raise StoreCorruptError(f"invalid delta.jsonl line {lineno}: {exc}") from exc
    return ops


def verify_delta_bytes(
    delta_bytes: bytes,
    marker: ReadyMarker,
    *,
    label: str = DELTA_FILENAME,
) -> list[DeltaOp]:
    """Verify ``delta_bytes`` against ``marker.delta_sha256`` and ``marker.op_count``.

    Raises
    ------
    StoreCorruptError
        If the SHA-256 digest, JSON lines, or operation count disagree with ``marker``.
    """
    actual_sha = hashlib.sha256(delta_bytes).hexdigest()
    if actual_sha != marker.delta_sha256:
        raise StoreCorruptError(
            f"{label} sha256 mismatch: expected {marker.delta_sha256}, got {actual_sha}"
        )
    ops = parse_delta(delta_bytes)
    if len(ops) != marker.op_count:
        raise StoreCorruptError(
            f"{label} op_count mismatch: expected {marker.op_count}, got {len(ops)}"
        )
    return ops


def _build_batch_artifacts(
    site: str,
    batch_id: str,
    ops: Sequence[DeltaOp],
    payloads: Mapping[str, bytes] | None,
    role: str,
    created_at: str | None,
) -> tuple[bytes, dict[str, bytes], ReadyMarker]:
    clean_site = _validate_segment("site", site)
    clean_batch = _validate_segment("batch_id", batch_id)
    delta_bytes = serialize_delta(ops)
    delta_sha = hashlib.sha256(delta_bytes).hexdigest()
    norm_payloads: dict[str, bytes] = {}
    for raw_rel, content in sorted((payloads or {}).items()):
        norm_rel = validate_payload_path(raw_rel)
        norm_payloads[norm_rel] = bytes(content)
    marker = ReadyMarker(
        batch_id=clean_batch,
        site=clean_site,
        role=role,
        created_at=created_at or utc_stamp(),
        delta_sha256=delta_sha,
        op_count=len(ops),
        payloads=tuple(sorted(norm_payloads)),
    )
    return delta_bytes, norm_payloads, marker


def write_local_batch(
    out_dir: Path,
    site: str,
    batch_id: str,
    ops: Sequence[DeltaOp],
    *,
    payloads: Mapping[str, bytes] | None = None,
    role: str = "lims",
    created_at: str | None = None,
) -> Path:
    """Write a complete inbox batch locally with payloads, ``delta.jsonl``, and ``_READY.json`` last.

    Parameters
    ----------
    out_dir : pathlib.Path
        Directory where batch files will be written (created if missing).
    site : str
        Producer site identifier (e.g. ``"lims"``, ``"hpc"``, ``"gcp"``).
    batch_id : str
        Unique immutable batch identifier.
    ops : sequence of DeltaOp
        Ordered delta operations for ``delta.jsonl``.
    payloads : mapping of str to bytes, optional
        Binary payload files keyed by canonical ``papers/...`` relative paths.
    role : str
        Producer role recorded in ``_READY.json``.
    created_at : str, optional
        ISO-8601 UTC timestamp; defaults to current UTC time.

    Returns
    -------
    pathlib.Path
        Path to ``out_dir``.
    """
    delta_bytes, norm_payloads, marker = _build_batch_artifacts(
        site, batch_id, ops, payloads, role, created_at
    )
    target = Path(out_dir)
    target.mkdir(parents=True, exist_ok=True)
    for rel, content in norm_payloads.items():
        write_atomic(target / PAYLOAD_DIR / rel, content)
    write_atomic(target / DELTA_FILENAME, delta_bytes)
    write_atomic(target / READY_FILENAME, marker.to_json())
    return target


def verify_local_batch(
    batch_dir: Path,
    *,
    site: str | None = None,
    batch_id: str | None = None,
) -> VerifiedLocalBatch:
    """Verify an on-disk inbox batch's ``_READY.json``, ``delta.jsonl``, and payload files.

    Parameters
    ----------
    batch_dir : pathlib.Path
        Local batch directory containing ``delta.jsonl``, ``_READY.json``, and optional
        ``payload/`` files.
    site : str, optional
        Expected producer site; checked against ``_READY.json`` when provided.
    batch_id : str, optional
        Expected batch identifier; checked against ``_READY.json`` when provided.

    Returns
    -------
    VerifiedLocalBatch
        Parsed marker, raw delta bytes, and validated operations.

    Raises
    ------
    StoreCorruptError
        If required files are missing, JSON is invalid, ``site``/``batch_id`` disagrees,
        ``delta.jsonl`` fails SHA-256 or ``op_count`` verification, or any declared payload
        file is absent.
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

    if (site is not None and marker.site != site) or (
        batch_id is not None and marker.batch_id != batch_id
    ):
        raise StoreCorruptError(
            f"batch marker ({marker.site}, {marker.batch_id}) does not match "
            f"({site or marker.site}, {batch_id or marker.batch_id})"
        )

    ops = verify_delta_bytes(delta_bytes, marker, label=DELTA_FILENAME)

    if marker.payloads:
        payload_root = bdir / PAYLOAD_DIR
        for rel in marker.payloads:
            if not (payload_root / rel).is_file():
                raise StoreCorruptError(f"local batch missing payload file: {rel}")

    return VerifiedLocalBatch(
        batch_dir=bdir,
        marker=marker,
        delta_bytes=delta_bytes,
        ops=tuple(ops),
    )


def commit_local_batch(
    backend: GcsBackend,
    batch_dir: Path,
    *,
    site: str | None = None,
    batch_id: str | None = None,
    rclone: RcloneRunner | None = None,
    remote_root: str = "",
    inbox_prefix: str = INBOX_PREFIX,
) -> ReadyMarker:
    """Verify a local inbox batch, upload payloads and ``delta.jsonl``, and CAS-commit ``_READY.json``.

    Uploads payload files via ``rclone copy --files-from-raw --no-traverse`` when ``rclone``
    is supplied, or streams each file via :meth:`GcsBackend.upload_file` otherwise. Writes
    ``_READY.json`` last with ``ifGenerationMatch=0`` so duplicate batch IDs fail with
    :class:`PreconditionFailedError` without overwriting committed payloads.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    batch_dir : pathlib.Path
        Local batch directory written by :func:`write_local_batch`.
    site : str, optional
        Expected producer site verified against ``_READY.json``.
    batch_id : str, optional
        Expected batch identifier verified against ``_READY.json``.
    rclone : RcloneRunner, optional
        Optional guarded ``rclone`` runner for bulk payload upload.
    remote_root : str
        Remote bucket root paired with ``rclone`` (e.g. ``"gcs:my-bucket"``).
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
        If local batch verification fails.
    ValueError
        If ``rclone`` is provided for a batch with payloads but ``remote_root`` is empty.
    """
    verified = verify_local_batch(batch_dir, site=site, batch_id=batch_id)
    marker = verified.marker
    prefix = batch_prefix(marker.site, marker.batch_id, inbox_prefix=inbox_prefix)
    ready_key = f"{prefix}{READY_FILENAME}"
    if backend.head(ready_key) is not None:
        raise PreconditionFailedError(f"inbox batch already committed: {ready_key}")

    if marker.payloads:
        payload_root = verified.batch_dir / PAYLOAD_DIR
        if rclone is not None:
            clean_remote = remote_root.rstrip("/")
            if not clean_remote:
                raise ValueError("remote_root is required when rclone is provided")
            rclone.run(
                "copy",
                [
                    str(payload_root),
                    f"{clean_remote}/{prefix}{PAYLOAD_DIR}",
                    "--no-traverse",
                ],
                files_from_raw=list(marker.payloads),
            )
        else:
            for rel in marker.payloads:
                backend.upload_file(f"{prefix}{PAYLOAD_DIR}/{rel}", payload_root / rel)

    backend.put_bytes(
        f"{prefix}{DELTA_FILENAME}",
        verified.delta_bytes,
        content_type="application/x-ndjson",
    )
    backend.put_bytes(
        ready_key,
        marker.to_json().encode("utf-8"),
        content_type="application/json",
        if_generation_match=0,
    )
    return marker


def upload_inbox_batch(
    backend: GcsBackend,
    site: str,
    batch_id: str,
    ops: Sequence[DeltaOp],
    *,
    payloads: Mapping[str, bytes] | None = None,
    role: str = "lims",
    created_at: str | None = None,
    inbox_prefix: str = INBOX_PREFIX,
    rclone: RcloneRunner | None = None,
    remote_root: str = "",
) -> ReadyMarker:
    """Upload payloads and ``delta.jsonl``, then commit ``_READY.json`` with ``ifGenerationMatch=0``.

    Rejects duplicate committed batch IDs with :class:`PreconditionFailedError` without
    overwriting an already-ready batch's payloads. When ``rclone`` is provided with payloads,
    stages the batch locally in a temporary directory and delegates to :func:`commit_local_batch`.

    Returns
    -------
    ReadyMarker
        The committed batch marker.

    Raises
    ------
    PreconditionFailedError
        If ``_READY.json`` already exists for ``(site, batch_id)``.
    """
    if rclone is not None and payloads:
        with tempfile.TemporaryDirectory(prefix="labpaper-inbox-") as tmp:
            bdir = write_local_batch(
                Path(tmp) / batch_id,
                site,
                batch_id,
                ops,
                payloads=payloads,
                role=role,
                created_at=created_at,
            )
            return commit_local_batch(
                backend,
                bdir,
                site=site,
                batch_id=batch_id,
                rclone=rclone,
                remote_root=remote_root,
                inbox_prefix=inbox_prefix,
            )

    delta_bytes, norm_payloads, marker = _build_batch_artifacts(
        site, batch_id, ops, payloads, role, created_at
    )
    prefix = batch_prefix(site, batch_id, inbox_prefix=inbox_prefix)
    ready_key = f"{prefix}{READY_FILENAME}"
    if backend.head(ready_key) is not None:
        raise PreconditionFailedError(f"inbox batch already committed: {ready_key}")

    for rel, content in norm_payloads.items():
        backend.put_bytes(f"{prefix}{PAYLOAD_DIR}/{rel}", content)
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


def list_ready_batches(
    backend: GcsBackend,
    *,
    prefix: str = INBOX_PREFIX,
) -> list[tuple[str, str, ReadyMarker]]:
    """List ready, uncompacted inbox batches sorted by ``(created_at, batch_id, site)``.

    Ignores incomplete batches lacking ``_READY.json`` and batches already marked with
    ``_COMPACTED.json``.
    """
    base = prefix.strip("/")
    list_arg = f"{base}/" if base else ""
    objects = backend.list_prefix(list_arg)

    compacted_prefixes: set[str] = set()
    ready_keys: list[tuple[str, str, str]] = []
    for obj in objects:
        rel = obj.name[len(list_arg) :] if list_arg and obj.name.startswith(list_arg) else obj.name
        parts = rel.split("/")
        if len(parts) != 3:
            continue
        site, batch_id, filename = parts
        if filename == COMPACTED_FILENAME:
            compacted_prefixes.add(f"{site}/{batch_id}")
        elif filename == READY_FILENAME:
            ready_keys.append((site, batch_id, obj.name))

    batches: list[tuple[str, str, ReadyMarker]] = []
    for site, batch_id, obj_name in ready_keys:
        if f"{site}/{batch_id}" in compacted_prefixes:
            continue
        raw, _ = backend.get_bytes(obj_name)
        try:
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, Mapping):
                raise ValueError("_READY.json must be a JSON object")
            marker = ReadyMarker.from_dict(parsed)
        except ValueError as exc:
            raise StoreCorruptError(f"invalid {obj_name}: {exc}") from exc
        if marker.site != site or marker.batch_id != batch_id:
            raise StoreCorruptError(
                f"{obj_name} site/batch mismatch: marker=({marker.site}, {marker.batch_id})"
            )
        batches.append((site, batch_id, marker))

    batches.sort(key=lambda item: (item[2].created_at, item[1], item[0]))
    return batches
