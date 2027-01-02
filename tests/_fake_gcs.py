"""Reusable in-memory/local fake GCS backend and strict ``rclone`` runner for tests."""

from __future__ import annotations

import hashlib
import json
import urllib.parse
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper.sync.gcs import (
    ALLOWED_RCLONE_VERBS,
    GcsObject,
    NotModifiedError,
    PreconditionFailedError,
    RcloneError,
)


@dataclass
class _StoredBlob:
    data: bytes
    generation: int
    content_type: str


class FakeGcsBackend:
    """In-memory fake implementing :class:`labpaper.sync.gcs.GcsBackend` with CAS preconditions.

    Supports ``ifGenerationMatch`` (HTTP 412 :class:`PreconditionFailedError`),
    ``ifGenerationNotMatch`` (HTTP 304 :class:`NotModifiedError`), streaming file transfers
    (``download_file`` and ``upload_file``), prefix listing, V4 signed URL generation,
    operation logging, and optional pre-put fault hooks.
    """

    def __init__(
        self,
        *,
        bucket: str = "test-bucket",
        before_put: Callable[[str, FakeGcsBackend], None] | None = None,
    ) -> None:
        self.bucket = bucket
        self.before_put = before_put
        self._blobs: dict[str, _StoredBlob] = {}
        self._next_gen = 1
        self.ops: list[tuple[str, str, dict[str, Any]]] = []

    def _norm(self, name: str) -> str:
        return name.lstrip("/")

    def get_bytes(
        self,
        name: str,
        *,
        if_generation_not_match: int | None = None,
    ) -> tuple[bytes, int]:
        key = self._norm(name)
        self.ops.append(("get", key, {"if_generation_not_match": if_generation_not_match}))
        blob = self._blobs.get(key)
        if blob is None:
            raise FileNotFoundError(f"gs://{self.bucket}/{key} not found")
        if if_generation_not_match is not None and blob.generation == if_generation_not_match:
            raise NotModifiedError(f"gs://{self.bucket}/{key} unchanged at gen {blob.generation}")
        return blob.data, blob.generation

    def put_bytes(
        self,
        name: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        key = self._norm(name)
        if self.before_put is not None:
            self.before_put(key, self)
        self.ops.append(("put", key, {"if_generation_match": if_generation_match}))
        existing = self._blobs.get(key)
        current_gen = 0 if existing is None else existing.generation
        if if_generation_match is not None and current_gen != if_generation_match:
            raise PreconditionFailedError(
                f"precondition failed on {key}: expected gen {if_generation_match}, got {current_gen}"
            )
        gen = self._next_gen
        self._next_gen += 1
        self._blobs[key] = _StoredBlob(data=bytes(data), generation=gen, content_type=content_type)
        return gen

    def download_file(self, name: str, dest: Path) -> int:
        key = self._norm(name)
        self.ops.append(("download_file", key, {}))
        blob = self._blobs.get(key)
        if blob is None:
            raise FileNotFoundError(f"gs://{self.bucket}/{key} not found")
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(blob.data)
        return blob.generation

    def upload_file(
        self,
        name: str,
        src: Path,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int:
        key = self._norm(name)
        if self.before_put is not None:
            self.before_put(key, self)
        self.ops.append(("upload_file", key, {"if_generation_match": if_generation_match}))
        existing = self._blobs.get(key)
        current_gen = 0 if existing is None else existing.generation
        if if_generation_match is not None and current_gen != if_generation_match:
            raise PreconditionFailedError(
                f"precondition failed on {key}: expected gen {if_generation_match}, got {current_gen}"
            )
        gen = self._next_gen
        self._next_gen += 1
        self._blobs[key] = _StoredBlob(
            data=Path(src).read_bytes(), generation=gen, content_type=content_type
        )
        return gen

    def head(self, name: str) -> GcsObject | None:
        key = self._norm(name)
        self.ops.append(("head", key, {}))
        blob = self._blobs.get(key)
        if blob is None:
            return None
        return GcsObject(
            name=key,
            generation=blob.generation,
            size=len(blob.data),
            md5_hex=hashlib.md5(blob.data, usedforsecurity=False).hexdigest(),
        )

    def list_prefix(self, prefix: str) -> list[GcsObject]:
        clean = self._norm(prefix)
        self.ops.append(("list", clean, {}))
        result: list[GcsObject] = []
        for key in sorted(self._blobs):
            if key.startswith(clean):
                blob = self._blobs[key]
                result.append(
                    GcsObject(
                        name=key,
                        generation=blob.generation,
                        size=len(blob.data),
                        md5_hex=hashlib.md5(blob.data, usedforsecurity=False).hexdigest(),
                    )
                )
        return result

    def delete(self, name: str) -> None:
        key = self._norm(name)
        self.ops.append(("delete", key, {}))
        self._blobs.pop(key, None)

    def sign_v4_url(
        self,
        name: str,
        *,
        expiration_seconds: int = 900,
        method: str = "GET",
    ) -> str:
        key = self._norm(name)
        if expiration_seconds <= 0 or expiration_seconds > 7 * 86_400:
            raise ValueError(f"invalid expiration_seconds: {expiration_seconds}")
        self.ops.append(
            ("sign", key, {"expiration_seconds": expiration_seconds, "method": method.upper()})
        )
        encoded = urllib.parse.quote(key, safe="/")
        query = urllib.parse.urlencode(
            {
                "X-Goog-Algorithm": "GOOG4-RSA-SHA256",
                "X-Goog-Expires": str(expiration_seconds),
                "X-Goog-Method": method.upper(),
            }
        )
        return f"https://storage.googleapis.com/{self.bucket}/{encoded}?{query}"

    def keys(self) -> list[str]:
        """Return sorted keys currently stored in the fake bucket."""
        return sorted(self._blobs)


class FakeRcloneRunner:
    """Fake ``rclone`` runner transferring between local directories and a :class:`FakeGcsBackend`.

    Enforces the same verb allowlist and ``--files-from-raw`` / ``--no-traverse`` guardrails
    as :class:`labpaper.sync.gcs.SubprocessRclone`.
    """

    def __init__(self, backend: FakeGcsBackend, *, remote_prefix: str = "gcs:test-bucket") -> None:
        self.backend = backend
        self.remote_prefix = remote_prefix.rstrip("/")
        self.calls: list[tuple[str, tuple[str, ...], tuple[str, ...] | None]] = []

    def _is_remote(self, spec: str) -> bool:
        return spec == self.remote_prefix or spec.startswith(f"{self.remote_prefix}/")

    def _remote_rel(self, spec: str) -> str:
        if spec == self.remote_prefix:
            return ""
        return spec.removeprefix(f"{self.remote_prefix}/").strip("/")

    def _join_remote(self, base: str, rel: str) -> str:
        clean = rel.lstrip("/")
        return f"{base}/{clean}" if base else clean

    def run(
        self,
        verb: str,
        args: Sequence[str],
        *,
        files_from_raw: Sequence[str] | None = None,
    ) -> str:
        if verb == "sync":
            raise RcloneError("rclone sync is strictly forbidden")
        if verb not in ALLOWED_RCLONE_VERBS:
            raise RcloneError(f"rclone verb {verb!r} is not allowed")
        arg_list = list(args)
        if verb in ("copy", "delete"):
            has_files_from = files_from_raw is not None or any(
                a == "--files-from-raw" or a.startswith("--files-from-raw=") for a in arg_list
            )
            if not has_files_from:
                raise RcloneError(f"rclone {verb} requires --files-from-raw")
            if "--no-traverse" not in arg_list:
                raise RcloneError(f"rclone {verb} requires --no-traverse")

        self.calls.append(
            (verb, tuple(arg_list), tuple(files_from_raw) if files_from_raw is not None else None)
        )
        positional = [a for a in arg_list if not a.startswith("-")]
        rel_list = list(files_from_raw or ())

        if verb == "copy":
            src, dst = positional[0], positional[1]
            for rel in rel_list:
                clean_rel = rel.lstrip("/")
                if self._is_remote(src) and self._is_remote(dst):
                    src_key = self._join_remote(self._remote_rel(src), clean_rel)
                    dst_key = self._join_remote(self._remote_rel(dst), clean_rel)
                    data, _ = self.backend.get_bytes(src_key)
                    self.backend.put_bytes(dst_key, data)
                elif self._is_remote(src):
                    src_key = self._join_remote(self._remote_rel(src), clean_rel)
                    data, _ = self.backend.get_bytes(src_key)
                    target = Path(dst) / clean_rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(data)
                elif self._is_remote(dst):
                    src_file = Path(src) / clean_rel
                    dst_key = self._join_remote(self._remote_rel(dst), clean_rel)
                    self.backend.put_bytes(dst_key, src_file.read_bytes())
                else:
                    src_file = Path(src) / clean_rel
                    target = Path(dst) / clean_rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(src_file.read_bytes())
            return ""

        if verb == "copyto":
            src, dst = positional[0], positional[1]
            if self._is_remote(src) and not self._is_remote(dst):
                data, _ = self.backend.get_bytes(self._remote_rel(src))
                target = Path(dst)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
            elif not self._is_remote(src) and self._is_remote(dst):
                self.backend.put_bytes(self._remote_rel(dst), Path(src).read_bytes())
            elif self._is_remote(src) and self._is_remote(dst):
                data, _ = self.backend.get_bytes(self._remote_rel(src))
                self.backend.put_bytes(self._remote_rel(dst), data)
            return ""

        if verb == "delete":
            target_root = positional[0]
            base = self._remote_rel(target_root)
            for rel in rel_list:
                self.backend.delete(self._join_remote(base, rel))
            return ""

        if verb == "lsjson":
            target_root = positional[0]
            prefix = self._remote_rel(target_root)
            objs = self.backend.list_prefix(prefix)
            entries = [
                {
                    "Path": obj.name.removeprefix(f"{prefix}/") if prefix else obj.name,
                    "Size": obj.size,
                    "Hashes": {"md5": obj.md5_hex} if obj.md5_hex else {},
                }
                for obj in objs
            ]
            return json.dumps(entries)

        return ""
