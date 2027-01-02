"""LIMS VM client: catalog sync, pinned reader reload, signed URLs, streaming, and delta mirror."""

from __future__ import annotations

import contextlib
import hashlib
import json
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

import zstandard

from labpaper.errors import NotModifiedError, StoreCorruptError
from labpaper.read.reader import PaperReader
from labpaper.store.catalog import CATALOG_FILENAME, open_catalog_connection
from labpaper.store.layout import (
    CURRENT_HEAD,
    PAPERS,
    RELEASES,
    ZSTD_SUFFIX,
    atomic_copy,
    decompress_bytes,
    open_plain,
    resolve_papers_path,
    temp_beside,
    validate_papers_relpath,
    write_atomic,
)
from labpaper.store.release import read_gcs_head
from labpaper.sync.gcs import GcsBackend, check_delete_guard

#: Default lifetime for minted GCS V4 signed URLs (15 minutes).
DEFAULT_SIGNED_URL_TTL_SECONDS = 900

#: Local mirror state index stored beside ``papers/`` by :class:`LocalMirrorSink`.
MIRROR_STATE_FILENAME = ".mirror-state.json"


@dataclass(frozen=True, slots=True)
class MirrorResult:
    """Summary of one incremental ``papers/`` delta-mirror pass."""

    release_id: str | None
    downloaded: tuple[str, ...]
    skipped: tuple[str, ...]
    deleted: tuple[str, ...]


@runtime_checkable
class PaperMirrorSink(Protocol):
    """Pluggable storage sink for mirrored ``papers/`` objects (local disk or object store)."""

    def list_mirrored(self) -> dict[str, tuple[int | None, str | None]]:
        """Return mirrored ``papers/...`` paths mapped to ``(uncompressed_size, uncompressed_md5)``."""
        ...

    def put_file(
        self,
        rel_path: str,
        src_path: Path,
        *,
        size: int | None = None,
        md5: str | None = None,
    ) -> None:
        """Atomically store verified payload bytes from ``src_path`` at ``rel_path``."""
        ...

    def get_bytes(self, rel_path: str) -> bytes:
        """Return raw stored bytes for ``rel_path`` (still compressed if ``.zst``)."""
        ...

    def delete(self, rel_path: str) -> None:
        """Delete ``rel_path`` from the mirror if present."""
        ...


class LocalMirrorSink:
    """Local filesystem :class:`PaperMirrorSink` with atomic writes and persisted state.

    Stores mirrored payloads under ``<root>/papers/...`` and persists verified uncompressed
    ``(size, md5)`` metadata in ``<root>/.mirror-state.json`` so re-instantiated clients skip
    unchanged files without extra GCS calls or re-hashing.

    Parameters
    ----------
    root : pathlib.Path
        Local mirror root directory.
    """

    def __init__(self, root: Path) -> None:
        self._root = Path(root)
        self._state_path = self._root / MIRROR_STATE_FILENAME
        self._batch_state: dict[str, tuple[int | None, str | None]] | None = None
        self._batch_dirty = False

    @property
    def root(self) -> Path:
        """Root directory of this local mirror."""
        return self._root

    @contextmanager
    def batch(self) -> Iterator[None]:
        """Batch ``.mirror-state.json`` writes into one atomic flush on exit (even on error)."""
        if self._batch_state is not None:
            yield
            return
        self._batch_state = self._load_state()
        self._batch_dirty = False
        try:
            yield
        finally:
            state = self._batch_state
            dirty = self._batch_dirty
            self._batch_state = None
            self._batch_dirty = False
            if dirty and state is not None:
                self._save_state(state)

    def path_for(self, rel_path: str) -> Path:
        """Return the resolved path inside ``<root>/papers/`` for ``rel_path``."""
        return resolve_papers_path(self._root, rel_path)

    def _load_state(self) -> dict[str, tuple[int | None, str | None]]:
        if not self._state_path.is_file():
            return {}
        try:
            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise StoreCorruptError(f"invalid mirror state {self._state_path}: {exc}") from exc
        if not isinstance(raw, dict) or not isinstance(raw.get("files"), dict):
            raise StoreCorruptError(f"invalid mirror state schema in {self._state_path}")
        state: dict[str, tuple[int | None, str | None]] = {}
        for rel_path, entry in raw["files"].items():
            if not isinstance(rel_path, str) or not isinstance(entry, dict):
                raise StoreCorruptError(f"invalid mirror state entry in {self._state_path}")
            clean = validate_papers_relpath(rel_path)
            raw_size = entry.get("size")
            raw_md5 = entry.get("md5")
            size = (
                int(raw_size)
                if isinstance(raw_size, int) and not isinstance(raw_size, bool)
                else None
            )
            md5 = str(raw_md5) if isinstance(raw_md5, str) and raw_md5 else None
            state[clean] = (size, md5)
        return state

    def _save_state(self, state: dict[str, tuple[int | None, str | None]]) -> None:
        payload = {
            "version": 1,
            "files": {
                rel: {"size": size, "md5": md5} for rel, (size, md5) in sorted(state.items())
            },
        }
        write_atomic(self._state_path, json.dumps(payload, indent=2, sort_keys=True) + "\n")

    def list_mirrored(self) -> dict[str, tuple[int | None, str | None]]:
        """Return currently present mirrored files mapped to persisted ``(size, md5)``."""
        recorded = self._batch_state if self._batch_state is not None else self._load_state()
        papers_root = self._root / PAPERS
        if not papers_root.is_dir():
            return {}
        result: dict[str, tuple[int | None, str | None]] = {}
        for path in sorted(papers_root.rglob("*")):
            if not path.is_file() or path.name.startswith("."):
                continue
            rel = validate_papers_relpath(path.relative_to(self._root).as_posix())
            result[rel] = recorded.get(rel, (None, None))
        return result

    def put_file(
        self,
        rel_path: str,
        src_path: Path,
        *,
        size: int | None = None,
        md5: str | None = None,
    ) -> None:
        """Atomically copy ``src_path`` under ``<root>/papers/`` and persist ``(size, md5)``."""
        clean = validate_papers_relpath(rel_path)
        dest = resolve_papers_path(self._root, clean)
        atomic_copy(src_path, dest)
        if self._batch_state is not None:
            self._batch_state[clean] = (size, md5)
            self._batch_dirty = True
            return
        state = self._load_state()
        state[clean] = (size, md5)
        self._save_state(state)

    def get_bytes(self, rel_path: str) -> bytes:
        """Read raw stored bytes for ``rel_path`` inside ``<root>/papers/``."""
        target = resolve_papers_path(self._root, rel_path)
        return target.read_bytes()

    def delete(self, rel_path: str) -> None:
        """Remove ``rel_path`` from ``<root>/papers/`` and drop its state entry."""
        clean = validate_papers_relpath(rel_path)
        target = resolve_papers_path(self._root, clean)
        target.unlink(missing_ok=True)
        papers_root = (self._root / PAPERS).resolve()
        parent = target.parent
        while parent != papers_root and parent.is_relative_to(papers_root):
            try:
                parent.rmdir()
            except OSError:
                break
            parent = parent.parent
        if self._batch_state is not None:
            if clean in self._batch_state:
                del self._batch_state[clean]
                self._batch_dirty = True
            return
        state = self._load_state()
        if clean in state:
            del state[clean]
            self._save_state(state)


def _read_catalog_state(
    catalog_path: Path,
) -> tuple[str | None, dict[str, tuple[int | None, str | None]]]:
    conn = open_catalog_connection(catalog_path)
    try:
        release_id: str | None = None
        try:
            meta = conn.execute("SELECT release_id FROM meta LIMIT 1").fetchone()
            if meta is not None and meta["release_id"]:
                release_id = str(meta["release_id"])
        except sqlite3.OperationalError:
            release_id = None
        rows = conn.execute(
            "SELECT path, size, md5 FROM files WHERE path IS NOT NULL AND path != '' ORDER BY path"
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        raise StoreCorruptError(f"failed reading files table from {catalog_path}: {exc}") from exc
    finally:
        conn.close()

    active: dict[str, tuple[int | None, str | None]] = {}
    for row in rows:
        clean = validate_papers_relpath(str(row["path"]))
        size = int(row["size"]) if row["size"] is not None else None
        md5 = str(row["md5"]) if row["md5"] else None
        active[clean] = (size, md5)
    return release_id, active


def _matches_recorded(
    recorded: tuple[int | None, str | None],
    expected: tuple[int | None, str | None],
) -> bool:
    cur_size, cur_md5 = recorded
    exp_size, exp_md5 = expected
    size_ok = exp_size is None or cur_size == exp_size
    md5_ok = exp_md5 is None or cur_md5 == exp_md5
    return size_ok and md5_ok


def _measure_plain(path: Path, rel_path: str) -> tuple[int, str]:
    digest = hashlib.md5(usedforsecurity=False)
    total = 0
    try:
        with open_plain(path) as fh:
            while chunk := fh.read(65_536):
                total += len(chunk)
                digest.update(chunk)
    except (OSError, zstandard.ZstdError) as exc:
        raise StoreCorruptError(f"corrupt downloaded file {rel_path}: {exc}") from exc
    return total, digest.hexdigest()


class LimsClient:
    """Read-sync client for ``liulab-lims``, with optional incremental ``papers/`` mirroring.

    Owns one read-sync lifecycle: polls ``current/head.json`` with ``ifGenerationNotMatch``,
    streams and atomically swaps local ``catalog.sqlite``, opens or reloads a pinned
    :class:`~labpaper.read.reader.PaperReader` (closing superseded readers cleanly), and
    serves V4 signed URLs or on-demand decompressed small files confined to ``papers/``.
    When configured with ``mirror_dir`` or ``mirror_sink``, also supports incremental
    checksum-verified ``papers/`` mirroring with delete-guard enforcement.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    catalog_path : pathlib.Path, optional
        Default local path for the read-only ``catalog.sqlite`` snapshot.
    signed_url_ttl_seconds : int
        Default V4 signed URL lifetime in seconds (default ``900``).
    mirror_dir : pathlib.Path, optional
        Local directory for opt-in incremental ``papers/`` mirroring via
        :class:`LocalMirrorSink`.
    mirror_sink : PaperMirrorSink, optional
        Custom pluggable sink for opt-in incremental ``papers/`` mirroring.
    """

    def __init__(
        self,
        backend: GcsBackend,
        *,
        catalog_path: Path | None = None,
        signed_url_ttl_seconds: int = DEFAULT_SIGNED_URL_TTL_SECONDS,
        mirror_dir: Path | None = None,
        mirror_sink: PaperMirrorSink | None = None,
    ) -> None:
        if signed_url_ttl_seconds <= 0:
            raise ValueError(f"signed_url_ttl_seconds must be positive: {signed_url_ttl_seconds}")
        if mirror_dir is not None and mirror_sink is not None:
            raise ValueError("pass at most one of mirror_dir or mirror_sink")
        self._backend = backend
        self._catalog_path: Path | None = Path(catalog_path) if catalog_path is not None else None
        self._signed_url_ttl_seconds = signed_url_ttl_seconds
        if mirror_dir is not None:
            self._mirror_dir: Path | None = Path(mirror_dir)
            self._mirror_sink: PaperMirrorSink | None = LocalMirrorSink(self._mirror_dir)
        else:
            self._mirror_sink = mirror_sink
            self._mirror_dir = (
                mirror_sink.root if isinstance(mirror_sink, LocalMirrorSink) else None
            )
        self._generation: int | None = None
        self._release_id: str | None = None
        self._reader: PaperReader | None = None

    @property
    def catalog_path(self) -> Path | None:
        """Active local path of ``catalog.sqlite``, or ``None`` if unset."""
        return self._catalog_path

    @property
    def mirror_dir(self) -> Path | None:
        """Configured local mirror root directory, or ``None`` if unset."""
        return self._mirror_dir

    @property
    def mirror_sink(self) -> PaperMirrorSink | None:
        """Configured :class:`PaperMirrorSink`, or ``None`` in metadata-only mode."""
        return self._mirror_sink

    @property
    def generation(self) -> int | None:
        """Last synced GCS object generation of ``current/head.json``."""
        return self._generation

    @property
    def release_id(self) -> str | None:
        """Release identifier of the currently synced ``catalog.sqlite``."""
        return self._release_id

    @property
    def reader(self) -> PaperReader:
        """Return the active pinned :class:`PaperReader`, opening it lazily if synced.

        Raises
        ------
        StoreCorruptError
            If no local catalog path is configured or ``catalog.sqlite`` does not exist yet.
        """
        if self._reader is None:
            if self._catalog_path is None or not self._catalog_path.is_file():
                raise StoreCorruptError(
                    "no synced catalog.sqlite available; call sync_catalog() or refresh() first"
                )
            self._reader = PaperReader.open_catalog(
                self._catalog_path,
                release_id=self._release_id,
            )
        return self._reader

    def close(self) -> None:
        """Close any open pinned :class:`PaperReader` held by this client."""
        if self._reader is not None:
            old = self._reader
            self._reader = None
            old.close()

    def __enter__(self) -> LimsClient:
        """Enter the client context manager."""
        return self

    def __exit__(self, *exc: object) -> None:
        """Close any open reader on context exit."""
        self.close()

    def signed_url(self, rel_path: str, *, ttl_seconds: int | None = None) -> str:
        """Mint a short-lived GCS V4 signed URL for a file strictly under ``papers/``.

        Parameters
        ----------
        rel_path : str
            Canonical store-relative path under ``papers/``.
        ttl_seconds : int, optional
            Override the client's default signed URL lifetime in seconds.

        Returns
        -------
        str
            Signed HTTPS URL valid for ``GET``.

        Raises
        ------
        ValueError
            If ``rel_path`` escapes ``papers/`` or ``ttl_seconds`` is non-positive.
        """
        clean_path = validate_papers_relpath(rel_path)
        ttl = self._signed_url_ttl_seconds if ttl_seconds is None else ttl_seconds
        if ttl <= 0:
            raise ValueError(f"ttl_seconds must be positive: {ttl}")
        return self._backend.sign_v4_url(clean_path, expiration_seconds=ttl, method="GET")

    def stream_decompressed(self, rel_path: str) -> bytes:
        """Fetch a small paper object from GCS and decompress ``.zst`` on the fly in memory.

        Parameters
        ----------
        rel_path : str
            Canonical store-relative path under ``papers/`` (e.g. ``.xml.zst``, ``.tsv.zst``,
            or an uncompressed file).

        Returns
        -------
        bytes
            Plain uncompressed object bytes.

        Raises
        ------
        ValueError
            If ``rel_path`` escapes ``papers/``.
        FileNotFoundError
            If the object does not exist in GCS.
        """
        clean_path = validate_papers_relpath(rel_path)
        raw, _ = self._backend.get_bytes(clean_path)
        if clean_path.endswith(ZSTD_SUFFIX):
            return decompress_bytes(raw)
        return raw

    def _swap_reader(self, db_path: Path, release_id: str) -> PaperReader:
        new_reader = PaperReader.open_catalog(db_path, release_id=release_id)
        old_reader = self._reader
        self._reader = new_reader
        if old_reader is not None:
            old_reader.close()
        return new_reader

    def sync_catalog(
        self,
        local_sqlite_path: Path | None = None,
        *,
        last_generation: int | None = None,
    ) -> tuple[bool, int, str | None]:
        """Poll ``current/head.json`` with ``ifGenerationNotMatch`` and atomically swap ``catalog.sqlite``.

        Streams ``catalog.sqlite`` via :meth:`GcsBackend.download_file` into a sibling
        temporary file and replaces ``local_sqlite_path`` atomically. If a pinned
        :class:`PaperReader` is open on this client, reloads it over the swapped catalog
        and closes the superseded reader cleanly.

        Parameters
        ----------
        local_sqlite_path : pathlib.Path, optional
            Destination path for the local read-only ``catalog.sqlite`` snapshot; defaults
            to ``catalog_path`` configured on the client.
        last_generation : int, optional
            Generation returned by the previous poll; defaults to this client's last synced
            generation for the same catalog path.

        Returns
        -------
        tuple of (bool, int, str or None)
            ``(updated, generation, release_id)``. When ``current/head.json`` is unchanged,
            returns ``(False, generation, None)`` without touching the local file or reader.

        Raises
        ------
        ValueError
            If neither ``local_sqlite_path`` nor ``catalog_path`` was provided.
        FileNotFoundError
            If ``current/head.json`` does not exist in GCS yet.
        StoreCorruptError
            If ``current/head.json`` is invalid JSON or missing ``release_id``.
        """
        dest = Path(local_sqlite_path) if local_sqlite_path is not None else self._catalog_path
        if dest is None:
            raise ValueError("local_sqlite_path is required when catalog_path is not configured")

        same_target = (
            self._catalog_path is not None
            and dest.resolve() == self._catalog_path.resolve()
            and dest.is_file()
        )
        effective_gen = (
            last_generation
            if last_generation is not None
            else (self._generation if same_target else None)
        )

        try:
            head, generation = read_gcs_head(
                self._backend,
                if_generation_not_match=effective_gen,
            )
        except NotModifiedError:
            return (False, 0 if effective_gen is None else effective_gen, None)

        if head is None:
            raise FileNotFoundError(f"object {CURRENT_HEAD!r} not found in bucket")

        release_id = head.release_id
        catalog_obj = head.catalog or f"{RELEASES}/{release_id}/{CATALOG_FILENAME}"

        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = temp_beside(dest, "sqlite")
        try:
            self._backend.download_file(catalog_obj, tmp)
            tmp.replace(dest)
        finally:
            tmp.unlink(missing_ok=True)

        self._catalog_path = dest
        self._generation = generation
        self._release_id = release_id
        if self._reader is not None:
            self._swap_reader(dest, release_id)

        return (True, generation, release_id)

    def refresh(self, local_sqlite_path: Path | None = None) -> PaperReader:
        """Poll ``current/head.json``, swap ``catalog.sqlite`` if newer, and return the pinned reader.

        Reuses the existing pinned :class:`PaperReader` when ``current/head.json`` returns
        HTTP 304 Not Modified, or opens a fresh reader over the newly swapped catalog and
        closes the superseded reader.
        """
        updated, _, release_id = self.sync_catalog(local_sqlite_path)
        if updated and self._reader is None and self._catalog_path is not None:
            return self._swap_reader(self._catalog_path, release_id or "")
        return self.reader

    def sync_papers(
        self,
        *,
        prune: bool = True,
        accepted_deletes: int = 0,
    ) -> MirrorResult:
        """Incrementally mirror active-release ``papers/`` files into the configured sink.

        Reads active ``files`` entries from the synced ``catalog.sqlite``, skips files whose
        recorded uncompressed ``(size, md5)`` already matches the sink, verifies uncompressed
        byte size and MD5 on a temporary download before atomic placement, and enforces the
        shared 5% (minimum 1 file) delete guard before pruning removed files.

        Parameters
        ----------
        prune : bool
            When ``True`` (default), remove mirrored files absent from the active release.
        accepted_deletes : int
            Explicit delete-guard approval count when routine pruning exceeds 5% (min 1).

        Returns
        -------
        MirrorResult
            Sorted tuples of downloaded, skipped, and deleted ``papers/`` paths.

        Raises
        ------
        ValueError
            If no ``mirror_dir`` or ``mirror_sink`` was configured on this client.
        StoreCorruptError
            If no synced ``catalog.sqlite`` is available or a downloaded file fails
            decompression, uncompressed size, or uncompressed MD5 verification.
        DeleteGuardError
            If pruning would remove more files than allowed by :func:`check_delete_guard`.
        """
        if self._mirror_sink is None:
            raise ValueError("mirror_dir or mirror_sink is required to sync mirrored papers")
        if self._catalog_path is None or not self._catalog_path.is_file():
            raise StoreCorruptError(
                "no synced catalog.sqlite available; call sync_catalog() or refresh() first"
            )

        catalog_release_id, active = _read_catalog_state(self._catalog_path)
        effective_release_id = (
            self._release_id if self._release_id is not None else catalog_release_id
        )
        existing = self._mirror_sink.list_mirrored()

        to_delete = sorted(set(existing) - set(active)) if prune else []
        if prune and to_delete:
            check_delete_guard(len(existing), len(to_delete), accepted_deletes=accepted_deletes)

        to_download: list[tuple[str, tuple[int | None, str | None]]] = []
        skipped: list[str] = []
        for rel_path, expected in sorted(active.items()):
            if rel_path in existing and _matches_recorded(existing[rel_path], expected):
                skipped.append(rel_path)
            else:
                to_download.append((rel_path, expected))

        downloaded: list[str] = []
        deleted: list[str] = []
        batch_cm = (
            self._mirror_sink.batch()
            if isinstance(self._mirror_sink, LocalMirrorSink)
            else contextlib.nullcontext()
        )
        with batch_cm:
            if to_download:
                with tempfile.TemporaryDirectory(prefix="labpaper-mirror-") as tmp_root:
                    tmp_dir = Path(tmp_root)
                    for rel_path, (exp_size, exp_md5) in to_download:
                        tmp_file = tmp_dir / Path(rel_path).name
                        try:
                            self._backend.download_file(rel_path, tmp_file)
                            actual_size, actual_md5 = _measure_plain(tmp_file, rel_path)
                            if exp_size is not None and actual_size != exp_size:
                                raise StoreCorruptError(
                                    f"size mismatch for {rel_path}: "
                                    f"expected {exp_size}, got {actual_size}"
                                )
                            if exp_md5 is not None and actual_md5 != exp_md5:
                                raise StoreCorruptError(
                                    f"MD5 mismatch for {rel_path}: "
                                    f"expected {exp_md5}, got {actual_md5}"
                                )
                            self._mirror_sink.put_file(
                                rel_path,
                                tmp_file,
                                size=actual_size,
                                md5=actual_md5,
                            )
                            downloaded.append(rel_path)
                        finally:
                            tmp_file.unlink(missing_ok=True)

            for rel_path in to_delete:
                self._mirror_sink.delete(rel_path)
                deleted.append(rel_path)

        return MirrorResult(
            release_id=effective_release_id,
            downloaded=tuple(downloaded),
            skipped=tuple(skipped),
            deleted=tuple(deleted),
        )

    def read_mirrored(self, rel_path: str, *, decompress: bool = True) -> bytes:
        """Read a mirrored paper file, transparently decompressing ``.zst`` by default.

        Parameters
        ----------
        rel_path : str
            Canonical store-relative path under ``papers/``.
        decompress : bool
            When ``True`` (default), decompress ``.zst`` files before returning.

        Returns
        -------
        bytes
            Plain uncompressed bytes (or raw stored bytes when ``decompress=False``).

        Raises
        ------
        ValueError
            If no ``mirror_dir`` or ``mirror_sink`` is configured, or ``rel_path`` escapes
            ``papers/``.
        FileNotFoundError
            If ``rel_path`` is not present in the mirror.
        """
        if self._mirror_sink is None:
            raise ValueError("mirror_dir or mirror_sink is required to read mirrored papers")
        clean_path = validate_papers_relpath(rel_path)
        raw = self._mirror_sink.get_bytes(clean_path)
        if decompress and clean_path.endswith(ZSTD_SUFFIX):
            return decompress_bytes(raw)
        return raw
