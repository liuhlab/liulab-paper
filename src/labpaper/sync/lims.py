"""Metadata-only LIMS VM client: catalog sync, pinned reader reload, signed URLs, and streaming."""

from __future__ import annotations

from pathlib import Path

from labpaper.errors import NotModifiedError, StoreCorruptError
from labpaper.read.reader import PaperReader
from labpaper.store.catalog import CATALOG_FILENAME
from labpaper.store.layout import (
    CURRENT_HEAD,
    RELEASES,
    ZSTD_SUFFIX,
    decompress_bytes,
    temp_beside,
    validate_papers_relpath,
)
from labpaper.store.release import read_gcs_head
from labpaper.sync.gcs import GcsBackend

#: Default lifetime for minted GCS V4 signed URLs (15 minutes).
DEFAULT_SIGNED_URL_TTL_SECONDS = 900


class LimsClient:
    """Metadata-only read-sync client for ``liulab-lims`` without mirroring ``papers/``.

    Owns one read-sync lifecycle: polls ``current/head.json`` with ``ifGenerationNotMatch``,
    streams and atomically swaps local ``catalog.sqlite``, opens or reloads a pinned
    :class:`~labpaper.read.reader.PaperReader` (closing superseded readers cleanly), and
    serves V4 signed URLs or on-demand decompressed small files confined to ``papers/``.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    catalog_path : pathlib.Path, optional
        Default local path for the read-only ``catalog.sqlite`` snapshot.
    signed_url_ttl_seconds : int
        Default V4 signed URL lifetime in seconds (default ``900``).
    """

    def __init__(
        self,
        backend: GcsBackend,
        *,
        catalog_path: Path | None = None,
        signed_url_ttl_seconds: int = DEFAULT_SIGNED_URL_TTL_SECONDS,
    ) -> None:
        if signed_url_ttl_seconds <= 0:
            raise ValueError(f"signed_url_ttl_seconds must be positive: {signed_url_ttl_seconds}")
        self._backend = backend
        self._catalog_path: Path | None = Path(catalog_path) if catalog_path is not None else None
        self._signed_url_ttl_seconds = signed_url_ttl_seconds
        self._generation: int | None = None
        self._release_id: str | None = None
        self._reader: PaperReader | None = None

    @property
    def catalog_path(self) -> Path | None:
        """Active local path of ``catalog.sqlite``, or ``None`` if unset."""
        return self._catalog_path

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
