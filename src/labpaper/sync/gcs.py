"""GCS control-plane protocol/backend, guarded ``rclone`` runner, and shared delete guard."""

from __future__ import annotations

import base64
import datetime as dt
import os
import subprocess
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from labpaper.errors import (
    DeleteGuardError as DeleteGuardError,
)
from labpaper.errors import (
    GcsError as GcsError,
)
from labpaper.errors import (
    NotModifiedError as NotModifiedError,
)
from labpaper.errors import (
    PreconditionFailedError as PreconditionFailedError,
)
from labpaper.errors import (
    RcloneError as RcloneError,
)

#: The only ``rclone`` subcommands permitted by ``labpaper`` (``sync`` is strictly forbidden).
ALLOWED_RCLONE_VERBS: frozenset[str] = frozenset({"copy", "copyto", "delete", "lsjson"})

#: Maximum GCS V4 signed URL lifetime in seconds (7 days).
MAX_SIGNED_URL_SECONDS = 7 * 86_400

#: Default resumable upload chunk size (8 MiB, multiple of 256 KiB required by GCS).
UPLOAD_CHUNK_SIZE = 8 * 1024 * 1024

#: Default per-request socket timeout in seconds for streaming GCS file transfers.
TRANSFER_TIMEOUT = 300.0

#: Maximum share of recorded paper files a routine sync or compaction may delete without approval.
MAX_DELETE_SHARE = 0.05


def delete_limit(recorded: int, accepted: int = 0) -> int:
    """Return the maximum number of paper files a sync or compaction may delete.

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
    """Enforce the 5% (minimum 1 file) delete guard before publishing or activating a release.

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
class GcsObject:
    """Metadata for one object in a GCS bucket."""

    name: str
    generation: int
    size: int
    md5_hex: str | None = None


@runtime_checkable
class GcsBackend(Protocol):
    """Control-plane and streaming file interface over one GCS bucket (or prefix)."""

    def get_bytes(
        self,
        name: str,
        *,
        if_generation_not_match: int | None = None,
    ) -> tuple[bytes, int]:
        """Download object bytes and generation, raising :class:`NotModifiedError` on 304."""
        ...

    def put_bytes(
        self,
        name: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        """Upload bytes with optional CAS ``if_generation_match``; return the new generation."""
        ...

    def download_file(self, name: str, dest: Path) -> int:
        """Stream ``name`` directly to ``dest`` on disk; return the object generation."""
        ...

    def upload_file(
        self,
        name: str,
        src: Path,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        """Stream ``src`` from disk to ``name`` with optional CAS precondition; return generation."""
        ...

    def head(self, name: str) -> GcsObject | None:
        """Return object metadata if ``name`` exists, or ``None`` if absent."""
        ...

    def list_prefix(self, prefix: str) -> list[GcsObject]:
        """Return all objects under ``prefix`` sorted by object name."""
        ...

    def delete(self, name: str) -> None:
        """Delete ``name`` if present (no-op when already absent)."""
        ...

    def sign_v4_url(
        self,
        name: str,
        *,
        expiration_seconds: int = 900,
        method: str = "GET",
    ) -> str:
        """Mint a short-lived GCS V4 signed URL for ``name``."""
        ...


def _decode_md5_hex(md5_b64: str | None) -> str | None:
    if not md5_b64:
        return None
    try:
        return base64.b64decode(md5_b64).hex()
    except ValueError:
        return None


class GoogleCloudStorageBackend:
    """Real :class:`GcsBackend` over ``google-cloud-storage`` with lazy imports.

    Imports ``google.cloud.storage`` inside methods rather than at module import time so lean
    callers and fast unit-test collection never pay gRPC/protobuf import overhead.

    Parameters
    ----------
    bucket_name : str
        Target GCS bucket name.
    prefix : str
        Optional key prefix within the bucket (normalized without leading slash).
    credentials_path : pathlib.Path or str, optional
        Path to a service-account JSON key file; falls back to Application Default Credentials
        when omitted.
    project : str, optional
        GCP project ID forwarded to ``google.cloud.storage.Client``. Defaults to
        ``GOOGLE_CLOUD_PROJECT`` when set, or ``None`` so ADC without a default project
        can still access buckets by name.
    chunk_size : int, optional
        Resumable upload chunk size in bytes (defaults to 8 MiB).
    transfer_timeout : float
        Per-request socket timeout in seconds for streaming uploads/downloads.
    client : Any, optional
        Pre-constructed ``google.cloud.storage.Client`` (primarily for injection).
    """

    def __init__(
        self,
        bucket_name: str,
        *,
        prefix: str = "",
        credentials_path: Path | str | None = None,
        project: str | None = None,
        chunk_size: int | None = UPLOAD_CHUNK_SIZE,
        transfer_timeout: float = TRANSFER_TIMEOUT,
        client: Any | None = None,
    ) -> None:
        if not bucket_name or "/" in bucket_name:
            raise ValueError(f"invalid GCS bucket name: {bucket_name!r}")
        self._bucket_name = bucket_name
        clean_prefix = prefix.strip("/")
        self._prefix = f"{clean_prefix}/" if clean_prefix else ""
        self._credentials_path = Path(credentials_path) if credentials_path is not None else None
        self._project = (
            project if project is not None else (os.environ.get("GOOGLE_CLOUD_PROJECT") or None)
        )
        self._chunk_size = chunk_size
        self._transfer_timeout = transfer_timeout
        self._client = client

    def _full_name(self, name: str) -> str:
        clean = name.lstrip("/")
        return f"{self._prefix}{clean}"

    def _strip_prefix(self, full_name: str) -> str:
        if self._prefix and full_name.startswith(self._prefix):
            return full_name[len(self._prefix) :]
        return full_name

    def _get_bucket(self) -> Any:
        if self._client is None:
            from google.cloud import storage

            if self._credentials_path is not None:
                kwargs: dict[str, Any] = {}
                if self._project is not None:
                    kwargs["project"] = self._project
                self._client = storage.Client.from_service_account_json(
                    str(self._credentials_path), **kwargs
                )
            else:
                self._client = storage.Client(project=self._project)
        return self._client.bucket(self._bucket_name)

    def get_bytes(
        self,
        name: str,
        *,
        if_generation_not_match: int | None = None,
    ) -> tuple[bytes, int]:
        """Download ``name`` from GCS, raising :class:`NotModifiedError` on 304."""
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name))
        try:
            kwargs: dict[str, Any] = {}
            if if_generation_not_match is not None:
                kwargs["if_generation_not_match"] = if_generation_not_match
            data = bytes(blob.download_as_bytes(**kwargs))
        except gexc.NotModified as exc:
            raise NotModifiedError(f"object {name!r} unchanged") from exc
        except gexc.NotFound as exc:
            raise FileNotFoundError(f"object {name!r} not found in bucket") from exc
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed reading {name!r}: {exc.message}") from exc
        generation = int(blob.generation) if blob.generation is not None else 0
        return data, generation

    def put_bytes(
        self,
        name: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        """Upload ``data`` to ``name`` with optional ``if_generation_match`` precondition."""
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name))
        try:
            kwargs: dict[str, Any] = {"content_type": content_type}
            if if_generation_match is not None:
                kwargs["if_generation_match"] = if_generation_match
            blob.upload_from_string(data, **kwargs)
        except gexc.PreconditionFailed as exc:
            raise PreconditionFailedError(
                f"precondition failed uploading {name!r} (if_generation_match={if_generation_match})"
            ) from exc
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed uploading {name!r}: {exc.message}") from exc
        return int(blob.generation) if blob.generation is not None else 0

    def download_file(self, name: str, dest: Path) -> int:
        """Stream ``name`` directly to ``dest`` on disk without buffering in RAM."""
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name))
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            blob.download_to_filename(str(dest), timeout=self._transfer_timeout)
        except gexc.NotFound as exc:
            dest.unlink(missing_ok=True)
            raise FileNotFoundError(f"object {name!r} not found in bucket") from exc
        except gexc.GoogleAPICallError as exc:
            dest.unlink(missing_ok=True)
            raise GcsError(f"failed reading {name!r}: {exc.message}") from exc
        return int(blob.generation) if blob.generation is not None else 0

    def upload_file(
        self,
        name: str,
        src: Path,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        """Stream ``src`` from disk to ``name`` using resumable chunked uploads."""
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name), chunk_size=self._chunk_size)
        try:
            kwargs: dict[str, Any] = {
                "content_type": content_type,
                "timeout": self._transfer_timeout,
            }
            if if_generation_match is not None:
                kwargs["if_generation_match"] = if_generation_match
            blob.upload_from_filename(str(src), **kwargs)
        except gexc.PreconditionFailed as exc:
            raise PreconditionFailedError(
                f"precondition failed uploading {name!r} (if_generation_match={if_generation_match})"
            ) from exc
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed uploading {name!r}: {exc.message}") from exc
        return int(blob.generation) if blob.generation is not None else 0

    def head(self, name: str) -> GcsObject | None:
        """Fetch metadata for ``name``, returning ``None`` if the object does not exist."""
        from google.api_core import exceptions as gexc

        bucket = self._get_bucket()
        try:
            blob = bucket.get_blob(self._full_name(name))
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed inspecting {name!r}: {exc.message}") from exc
        if blob is None:
            return None
        return GcsObject(
            name=self._strip_prefix(str(blob.name)),
            generation=int(blob.generation or 0),
            size=int(blob.size or 0),
            md5_hex=_decode_md5_hex(blob.md5_hash),
        )

    def list_prefix(self, prefix: str) -> list[GcsObject]:
        """List objects under ``prefix`` sorted by relative object name."""
        from google.api_core import exceptions as gexc

        bucket = self._get_bucket()
        full_prefix = self._full_name(prefix)
        try:
            blobs = list(bucket.list_blobs(prefix=full_prefix))
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed listing prefix {prefix!r}: {exc.message}") from exc
        objects = [
            GcsObject(
                name=self._strip_prefix(str(blob.name)),
                generation=int(blob.generation or 0),
                size=int(blob.size or 0),
                md5_hex=_decode_md5_hex(blob.md5_hash),
            )
            for blob in blobs
        ]
        objects.sort(key=lambda item: item.name)
        return objects

    def delete(self, name: str) -> None:
        """Delete ``name`` if present; silently succeeds when already absent."""
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name))
        try:
            blob.delete()
        except gexc.NotFound:
            return
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed deleting {name!r}: {exc.message}") from exc

    def sign_v4_url(
        self,
        name: str,
        *,
        expiration_seconds: int = 900,
        method: str = "GET",
    ) -> str:
        """Mint a short-lived GCS V4 signed URL for ``name``."""
        if expiration_seconds <= 0 or expiration_seconds > MAX_SIGNED_URL_SECONDS:
            raise ValueError(
                f"expiration_seconds must be in 1..{MAX_SIGNED_URL_SECONDS}, got {expiration_seconds}"
            )
        from google.api_core import exceptions as gexc

        blob = self._get_bucket().blob(self._full_name(name))
        try:
            return str(
                blob.generate_signed_url(
                    version="v4",
                    expiration=dt.timedelta(seconds=expiration_seconds),
                    method=method.upper(),
                )
            )
        except gexc.GoogleAPICallError as exc:
            raise GcsError(f"failed signing URL for {name!r}: {exc.message}") from exc


@runtime_checkable
class RcloneRunner(Protocol):
    """Guarded data-plane interface for bounded ``rclone`` transfers."""

    def run(
        self,
        verb: str,
        args: Sequence[str],
        *,
        files_from_raw: Sequence[str] | None = None,
    ) -> str:
        """Run an allowed ``rclone`` verb and return stdout."""
        ...


def validate_rclone_command(
    verb: str,
    args: Sequence[str],
    *,
    files_from_raw: Sequence[str] | None = None,
) -> list[str]:
    """Validate an ``rclone`` invocation and enforce the no-``sync`` / no-traverse guardrails.

    Raises
    ------
    RcloneError
        If ``verb`` is ``sync``, is not in :data:`ALLOWED_RCLONE_VERBS`, or omits required
        ``--files-from-raw`` / ``--no-traverse`` flags on ``copy`` or ``delete``.
    """
    clean_verb = verb.strip()
    if clean_verb == "sync":
        raise RcloneError(
            "rclone sync is strictly forbidden; use copy with --files-from-raw --no-traverse"
        )
    if clean_verb not in ALLOWED_RCLONE_VERBS:
        raise RcloneError(
            f"rclone verb {clean_verb!r} is not allowed; permitted: {sorted(ALLOWED_RCLONE_VERBS)}"
        )

    cmd_args = list(args)
    if clean_verb in ("copy", "delete"):
        has_files_flag = any(
            a == "--files-from-raw" or a.startswith("--files-from-raw=") for a in cmd_args
        )
        if files_from_raw is None and not has_files_flag:
            raise RcloneError(f"rclone {clean_verb} requires --files-from-raw")
        if files_from_raw is None and "--no-traverse" not in cmd_args:
            raise RcloneError(f"rclone {clean_verb} requires --no-traverse")
        if files_from_raw is not None and "--no-traverse" not in cmd_args:
            cmd_args.append("--no-traverse")

    if files_from_raw is not None:
        for entry in files_from_raw:
            if not entry or "\x00" in entry or "\n" in entry or "\r" in entry:
                raise RcloneError(f"invalid entry in files_from_raw: {entry!r}")

    return cmd_args


class SubprocessRclone:
    """Guarded ``rclone`` runner executing allowed verbs via :func:`subprocess.run`.

    Refuses ``rclone sync`` and any verb outside :data:`ALLOWED_RCLONE_VERBS`, and requires
    ``--files-from-raw`` plus ``--no-traverse`` on every ``copy`` or ``delete`` call.

    Parameters
    ----------
    executable : str
        Path or name of the ``rclone`` binary.
    runner : callable, optional
        Subprocess callable matching :func:`subprocess.run` (for unit testing without spawning).
    """

    def __init__(
        self,
        *,
        executable: str = "rclone",
        runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    ) -> None:
        self._executable = executable
        self._runner = runner or subprocess.run

    def run(
        self,
        verb: str,
        args: Sequence[str],
        *,
        files_from_raw: Sequence[str] | None = None,
    ) -> str:
        """Execute an allowed ``rclone`` verb and return stdout.

        Raises
        ------
        RcloneError
            If the verb/flags violate guardrails or ``rclone`` exits non-zero.
        """
        cmd_args = validate_rclone_command(verb, args, files_from_raw=files_from_raw)
        tmp_path: Path | None = None
        try:
            if files_from_raw is not None:
                fd, name = tempfile.mkstemp(prefix="labpaper-rclone-", suffix=".txt")
                os.close(fd)
                tmp_path = Path(name)
                payload = "\n".join(files_from_raw)
                if payload:
                    payload += "\n"
                tmp_path.write_text(payload, encoding="utf-8")
                cmd_args.extend(["--files-from-raw", str(tmp_path)])

            proc = self._runner(
                [self._executable, verb, *cmd_args],
                check=False,
                capture_output=True,
                text=True,
            )
        except OSError as exc:
            raise RcloneError(f"failed invoking {self._executable}: {exc}") from exc
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or "").strip().splitlines()
            summary = detail[-1] if detail else f"exit code {proc.returncode}"
            raise RcloneError(f"rclone {verb} failed ({proc.returncode}): {summary}")
        return proc.stdout
