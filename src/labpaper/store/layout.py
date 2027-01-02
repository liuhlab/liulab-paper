"""Store layout constants, root config, atomic file I/O, path confinement, and zstd codecs."""

from __future__ import annotations

import datetime as dt
import io
import os
import shutil
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, BinaryIO, cast

import zstandard

from labpaper.errors import (
    LabPaperError,
    NotAStoreError,
    StoreCorruptError,
    StoreNotConfiguredError,
)
from labpaper.keys import paper_dir, paper_key, stored_name

#: Store marker file at the root of every ``labpaper`` store.
MARKER = "labpaper.toml"

#: Layout format version written into ``labpaper.toml``.
FORMAT_VERSION = 1

#: Active release pointer folder and files.
CURRENT = "current"
CURRENT_HEAD = "current/head.json"
CURRENT_STATUS = "current/status.json"

#: Immutable release snapshots directory.
RELEASES = "releases"

#: Per-paper file storage directory.
PAPERS = "papers"

#: Crash-recovery journal for unsaved daily downloads and attempts.
JOURNAL = ".daily-journal.jsonl"

#: Cross-host hard-link lock file.
LOCK = ".lock"

#: Temporary staging folder cleaned on recovery.
TMP = ".tmp"

#: Queued file move/delete operations during two-phase commit.
PENDING = ".pending-files.json"

#: Staged release metadata pointer during two-phase commit.
SAVING = ".saving-tables.json"

#: Environment variable naming the paper store root.
ROOT_ENV = "LABPAPER_ROOT"

#: Per-user XDG pointer file basename.
POINTER_FILENAME = "store.toml"

#: Extension appended to zstd-compressed stored files.
ZSTD_SUFFIX = ".zst"

#: Zstandard compression level used for stored paper files.
ZSTD_LEVEL = 10

#: Extensions stored zstd-compressed (XML, plain text, and uncompressed image/bio formats).
COMPRESSED: frozenset[str] = frozenset(
    {
        ".xml",
        ".csv",
        ".tsv",
        ".txt",
        ".tab",
        ".json",
        ".htm",
        ".html",
        ".md",
        ".rtf",
        ".xls",
        ".doc",
        ".ppt",
        ".eps",
        ".ps",
        ".svg",
        ".tif",
        ".tiff",
        ".bmp",
        ".fa",
        ".fasta",
        ".bed",
        ".gtf",
        ".gff",
        ".vcf",
        ".sdf",
        ".pdb",
        ".r",
        ".py",
        ".sh",
    }
)

_TOML_ESCAPES = {'"': '\\"', "\\": "\\\\", "\n": "\\n", "\t": "\\t", "\r": "\\r"}


def compressed(name: str) -> bool:
    """Return whether a paper file with ``name`` is stored zstd-compressed."""
    return Path(name).suffix.lower() in COMPRESSED


def utc_stamp() -> str:
    """Return the current UTC timestamp to the second as ``YYYY-MM-DDTHH:MM:SSZ``."""
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def config_dir() -> Path:
    """Return the per-user XDG configuration directory for ``liulab-paper``."""
    base = os.environ.get("XDG_CONFIG_HOME")
    root = Path(base).expanduser() if base else Path.home() / ".config"
    return root / "liulab-paper"


def pointer_path() -> Path:
    """Return the per-user pointer file path (which may not exist yet)."""
    return config_dir() / POINTER_FILENAME


def _toml_line(key: str, value: str | int | bool) -> str:
    if isinstance(value, bool):
        return f"{key} = {'true' if value else 'false'}"
    if isinstance(value, int):
        return f"{key} = {value}"
    escaped = "".join(
        _TOML_ESCAPES.get(ch) or (f"\\u{ord(ch):04x}" if ord(ch) < 0x20 or ord(ch) == 0x7F else ch)
        for ch in value
    )
    return f'{key} = "{escaped}"'


def temp_beside(path: Path, tag: str = "tmp") -> Path:
    """Return a hidden temporary path next to ``path``, unique to this process."""
    return path.with_name(f".{path.name}.{os.getpid()}.{tag}")


def write_atomic(path: Path, data: str | bytes) -> None:
    """Write ``data`` to a temporary file beside ``path`` and replace ``path`` atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(path)
    try:
        if isinstance(data, bytes):
            tmp.write_bytes(data)
        else:
            tmp.write_text(data, encoding="utf-8")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def atomic_create(path: Path, text: str) -> bool:
    """Create ``path`` via atomic hard link if absent; return True iff this call won."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(path, "new")
    tmp.write_text(text, encoding="utf-8")
    try:
        os.link(tmp, path)
    except FileExistsError:
        return False
    finally:
        tmp.unlink(missing_ok=True)
    return True


def atomic_copy(src: Path, dst: Path) -> None:
    """Copy ``src`` to ``dst`` atomically via a sibling temporary file."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(dst, "copy")
    try:
        shutil.copy2(src, tmp)
        tmp.replace(dst)
    finally:
        tmp.unlink(missing_ok=True)


def validate_papers_relpath(rel_path: str) -> str:
    """Validate that ``rel_path`` stays strictly inside ``papers/`` and return POSIX form.

    Raises
    ------
    ValueError
        If ``rel_path`` is empty, absolute, contains backslashes, NUL bytes, or ``..``, or
        does not point to a file beneath ``papers/``.
    """
    if not rel_path or "\\" in rel_path or "\x00" in rel_path:
        raise ValueError(f"invalid paper file path: {rel_path!r}")
    rel = Path(rel_path)
    if rel.is_absolute() or ".." in rel.parts or len(rel.parts) < 2 or rel.parts[0] != PAPERS:
        raise ValueError(f"paper file path must stay under {PAPERS}/: {rel_path!r}")
    return rel.as_posix()


def resolve_papers_path(root: Path, rel_path: str) -> Path:
    """Validate ``rel_path`` and confirm its resolved path stays inside ``<root>/papers/``.

    Raises
    ------
    ValueError
        If ``rel_path`` is malformed or escapes ``<root>/papers/`` (including via symlinks).
    """
    clean = validate_papers_relpath(rel_path)
    papers_root = (root / PAPERS).resolve()
    resolved = (root / clean).resolve()
    if not resolved.is_relative_to(papers_root):
        raise ValueError(f"paper file path escapes {PAPERS}/: {rel_path!r}")
    return resolved


def default_file_subdir(kind: str) -> str:
    """Return the default paper subdirectory for ``kind`` (``fig``, ``suppl``, or ``""``)."""
    if kind == "figure":
        return "fig"
    if kind == "supplement":
        return "suppl"
    return ""


def stored_rel_path(
    paper: str,
    kind: str,
    name: str,
    *,
    subdir: str | None = None,
) -> str:
    """Compute the canonical store-relative POSIX path for a stored paper file.

    Applies key normalization, 200-byte UTF-8 filename capping, kind-based subdirectory
    routing, and ``.zst`` suffixing for compressible extensions.
    """
    key = paper_key(paper)
    capped = stored_name(name)
    stored_fname = f"{capped}{ZSTD_SUFFIX}" if compressed(name) else capped
    sub = default_file_subdir(kind) if subdir is None else subdir
    base_dir = paper_dir(key) / sub if sub else paper_dir(key)
    return (base_dir / stored_fname).as_posix()


def open_plain(path: Path) -> BinaryIO:
    """Open a stored paper file for binary reading, decompressing ``.zst`` transparently."""
    if path.name.endswith(ZSTD_SUFFIX):
        return cast(BinaryIO, zstandard.open(path, "rb", dctx=zstandard.ZstdDecompressor()))
    return path.open("rb")


def open_stored_writer(path: Path, *, compress: bool) -> BinaryIO:
    """Open ``path`` for binary writing, optionally zstd-compressed at :data:`ZSTD_LEVEL`."""
    if compress:
        return cast(
            BinaryIO,
            zstandard.open(path, "wb", cctx=zstandard.ZstdCompressor(level=ZSTD_LEVEL)),
        )
    return path.open("wb")


def compress_bytes(data: bytes, *, level: int = ZSTD_LEVEL) -> bytes:
    """Compress ``data`` with zstd at ``level``."""
    return zstandard.ZstdCompressor(level=level).compress(data)


def decompress_bytes(data: bytes) -> bytes:
    """Decompress zstd-encoded ``data`` (supports frames with or without content size)."""
    dctx = zstandard.ZstdDecompressor()
    with dctx.stream_reader(io.BytesIO(data)) as reader:
        return reader.read()


def save_pointer(root: str | os.PathLike[str]) -> Path:
    """Write the per-user pointer file naming ``root``."""
    resolved = Path(root).expanduser().absolute()
    target = pointer_path()
    content = "[store]\n" + _toml_line("root", str(resolved)) + "\n"
    write_atomic(target, content)
    return target


def read_marker(root: Path) -> dict[str, Any]:
    """Read and parse ``labpaper.toml`` under ``root``.

    Raises
    ------
    NotAStoreError
        If ``labpaper.toml`` does not exist.
    StoreCorruptError
        If ``labpaper.toml`` cannot be parsed as TOML.
    """
    marker = root / MARKER
    if not marker.is_file():
        raise NotAStoreError(f"{root} is not a paper store: missing {MARKER}")
    try:
        with marker.open("rb") as fh:
            return tomllib.load(fh)
    except tomllib.TOMLDecodeError as exc:
        raise StoreCorruptError(f"{marker} is not valid TOML: {exc}") from exc


def resolve_root(root: str | os.PathLike[str] | None = None) -> Path:
    """Resolve the paper store root from argument, ``LABPAPER_ROOT``, or the XDG pointer.

    Raises
    ------
    StoreNotConfiguredError
        If no store root is configured in any source.
    StoreCorruptError
        If the XDG pointer file exists but is invalid TOML.
    """
    if root is not None:
        return Path(root).expanduser().absolute()
    env_val = os.environ.get(ROOT_ENV)
    if env_val:
        return Path(env_val).expanduser().absolute()
    pointer = pointer_path()
    if pointer.is_file():
        try:
            with pointer.open("rb") as fh:
                parsed = tomllib.load(fh)
        except tomllib.TOMLDecodeError as exc:
            raise StoreCorruptError(f"{pointer} is not valid TOML: {exc}") from exc
        raw = parsed.get("store", {}).get("root")
        if isinstance(raw, str) and raw:
            return Path(raw).expanduser().absolute()
    raise StoreNotConfiguredError(
        f"paper store not configured: pass root=..., set {ROOT_ENV}, or initialize a store"
    )


def init_store(
    root: str | os.PathLike[str],
    *,
    write_pointer: bool = False,
    settings: Mapping[str, str | int | bool] | None = None,
) -> Path:
    """Initialize a ``labpaper`` store root with ``labpaper.toml`` and core directories.

    Parameters
    ----------
    root : str or os.PathLike
        Directory to initialize; created if missing.
    write_pointer : bool
        When True, also update the per-user XDG pointer file.
    settings : mapping, optional
        Extra scalar settings written into ``labpaper.toml``.

    Returns
    -------
    pathlib.Path
        Absolute path to the initialized store root.

    Raises
    ------
    LabPaperError
        If ``labpaper.toml`` already exists at ``root``.
    """
    path = Path(root).expanduser().absolute()
    path.mkdir(parents=True, exist_ok=True)
    lines = [_toml_line("format_version", FORMAT_VERSION)]
    for key, val in (settings or {}).items():
        if key != "format_version":
            lines.append(_toml_line(key, val))
    marker = path / MARKER
    if not atomic_create(marker, "\n".join(lines) + "\n"):
        raise LabPaperError(f"{marker} already exists; store is already initialized")
    (path / RELEASES).mkdir(exist_ok=True)
    (path / PAPERS).mkdir(exist_ok=True)
    if write_pointer:
        save_pointer(path)
    return path
