"""Metadata-only LIMS VM helpers: V4 signed URLs, on-demand ``.zst`` streaming, and catalog sync."""

from __future__ import annotations

import io
import json
from pathlib import Path

import zstandard

from labpaper._gcs import GcsBackend, NotModifiedError
from labpaper.catalog import CATALOG_FILENAME
from labpaper.errors import StoreCorruptError
from labpaper.inbox import validate_payload_path
from labpaper.paths import CURRENT_HEAD, RELEASES, ZSTD_SUFFIX, temp_beside

#: Default lifetime for minted GCS V4 signed URLs (15 minutes).
DEFAULT_SIGNED_URL_TTL_SECONDS = 900


class LimsClient:
    """Lightweight metadata-only client for ``liulab-lims`` without mirroring ``papers/``.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend.
    signed_url_ttl_seconds : int
        Default V4 signed URL lifetime in seconds (default ``900``).
    """

    def __init__(
        self,
        backend: GcsBackend,
        *,
        signed_url_ttl_seconds: int = DEFAULT_SIGNED_URL_TTL_SECONDS,
    ) -> None:
        if signed_url_ttl_seconds <= 0:
            raise ValueError(f"signed_url_ttl_seconds must be positive: {signed_url_ttl_seconds}")
        self._backend = backend
        self._signed_url_ttl_seconds = signed_url_ttl_seconds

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
        clean_path = validate_payload_path(rel_path)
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
        clean_path = validate_payload_path(rel_path)
        raw, _ = self._backend.get_bytes(clean_path)
        if clean_path.endswith(ZSTD_SUFFIX):
            dctx = zstandard.ZstdDecompressor()
            with dctx.stream_reader(io.BytesIO(raw)) as reader:
                return reader.read()
        return raw

    def sync_catalog(
        self,
        local_sqlite_path: Path,
        *,
        last_generation: int | None = None,
    ) -> tuple[bool, int, str | None]:
        """Poll ``current/head.json`` with ``ifGenerationNotMatch`` and atomically swap ``catalog.sqlite``.

        Parameters
        ----------
        local_sqlite_path : pathlib.Path
            Destination path for the local read-only ``catalog.sqlite`` snapshot.
        last_generation : int, optional
            Generation returned by the previous poll; triggers HTTP 304 no-op when unchanged.

        Returns
        -------
        tuple of (bool, int, str or None)
            ``(updated, generation, release_id)``. When ``current/head.json`` is unchanged,
            returns ``(False, last_generation, None)`` without touching ``local_sqlite_path``.

        Raises
        ------
        StoreCorruptError
            If ``current/head.json`` is invalid JSON or missing ``release_id``.
        """
        try:
            raw_head, generation = self._backend.get_bytes(
                CURRENT_HEAD,
                if_generation_not_match=last_generation,
            )
        except NotModifiedError:
            return (False, 0 if last_generation is None else last_generation, None)

        try:
            head = json.loads(raw_head.decode("utf-8"))
        except ValueError as exc:
            raise StoreCorruptError(f"invalid {CURRENT_HEAD}: {exc}") from exc
        if not isinstance(head, dict) or not isinstance(head.get("release_id"), str):
            raise StoreCorruptError(f"{CURRENT_HEAD} is missing a valid release_id")

        release_id = str(head["release_id"])
        catalog_obj = str(head.get("catalog") or f"{RELEASES}/{release_id}/{CATALOG_FILENAME}")
        catalog_bytes, _ = self._backend.get_bytes(catalog_obj)

        dest = Path(local_sqlite_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = temp_beside(dest, "sqlite")
        try:
            tmp.write_bytes(catalog_bytes)
            tmp.replace(dest)
        finally:
            tmp.unlink(missing_ok=True)
        return (True, generation, release_id)
