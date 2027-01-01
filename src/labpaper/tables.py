"""Deepened ``PaperTables``: atomic two-phase immutable releases, journal replay, and rekey."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import tempfile
import threading
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, BinaryIO, cast

import zstandard

from labpaper.errors import StoreCorruptError
from labpaper.keys import article_base, is_local_key, norm_doi, paper_dir, paper_key, stored_name
from labpaper.paths import (
    CURRENT_HEAD,
    JOURNAL,
    PENDING,
    RELEASES,
    SAVING,
    TMP,
    ZSTD_LEVEL,
    ZSTD_SUFFIX,
    compressed,
    utc_stamp,
    write_atomic,
)
from labpaper.schemas import (
    ATTEMPTS,
    AUTHORS_T1,
    CURATED_AUTHOR_LINKS,
    CURATED_AUTHORS,
    CURATION_AUDIT,
    CURATION_NOTES,
    FILES,
    MANIFEST,
    PAPER_AUTHORS,
    PAPER_INFO,
    PAPER_ITEM_FILES,
    PAPER_ITEMS,
    PAPER_SOURCES,
    PAPERS,
    RELEASE_DATA_TABLES,
    TableSpec,
    read_table,
    whole_row,
    write_table,
    write_table_with_digest,
)

# Directories at depth >= 3 (papers/<group>/<key>/...) are pruned when empty after file moves.
_PAPER_DEPTH = 3
_STAGE_RELEASES = f"{TMP}/releases"
_CHUNK_SIZE = 65_536

_Op = list[str]


def open_plain(path: Path) -> BinaryIO:
    """Open a stored paper file for binary reading, decompressing ``.zst`` transparently."""
    if path.name.endswith(ZSTD_SUFFIX):
        return cast(BinaryIO, zstandard.open(path, "rb", dctx=zstandard.ZstdDecompressor()))
    return path.open("rb")


def _open_stored_writer(path: Path, compress: bool) -> BinaryIO:
    if compress:
        return cast(
            BinaryIO,
            zstandard.open(path, "wb", cctx=zstandard.ZstdCompressor(level=ZSTD_LEVEL)),
        )
    return path.open("wb")


class _PaperFolder:
    """Private atomic file-staging and two-phase move/delete coordinator under one store root."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self._ops: list[_Op] = []
        self._lock = threading.Lock()

    def temp_dir(self) -> Path:
        path = self.root / TMP
        path.mkdir(parents=True, exist_ok=True)
        return path

    def recover(self, named: Collection[str]) -> None:
        pending = self.root / PENDING
        if pending.is_file():
            try:
                ops = json.loads(pending.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise StoreCorruptError(f"{pending} is not valid JSON: {exc}") from exc
            self._apply(ops, set(named))
            pending.unlink(missing_ok=True)
        shutil.rmtree(self.root / TMP, ignore_errors=True)

    @contextmanager
    def writing(self, path: str | Path, *, compress: bool = False) -> Iterator[BinaryIO]:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(suffix=".part", dir=self.temp_dir())
        os.close(fd)
        tmp = Path(name)
        try:
            with _open_stored_writer(tmp, compress) as fh:
                yield fh
            tmp.replace(target)
        finally:
            tmp.unlink(missing_ok=True)

    def move(self, src: str, dst: str) -> None:
        with self._lock:
            self._ops.append(["move", src, dst])

    def delete(self, path: str) -> None:
        with self._lock:
            self._ops.append(["delete", path])

    def commit(self, save_fn: Callable[[], None], named: Collection[str]) -> None:
        with self._lock:
            ops = list(self._ops)
        pending = self.root / PENDING
        if ops:
            write_atomic(pending, json.dumps(ops))
        for op in ops:
            if op[0] == "move":
                self._place(op, named)
        save_fn()
        if not ops:
            return
        left = self._apply(ops, set(named), keep=True)
        with self._lock:
            self._ops[: len(ops)] = left
            if self._ops:
                write_atomic(pending, json.dumps(self._ops))
            else:
                pending.unlink(missing_ok=True)

    def _place(self, op: _Op, named: Collection[str]) -> None:
        src, dst = self.root / op[1], self.root / op[2]
        if op[2] not in named or op[1] in named or not src.exists():
            return
        if dst.exists() and src.samefile(dst):
            return
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.temp_dir() / f"{os.getpid()}-{threading.get_ident()}.link"
        tmp.unlink(missing_ok=True)
        try:
            try:
                os.link(src, tmp)
            except OSError:
                shutil.copy2(src, tmp)
            tmp.replace(dst)
        finally:
            tmp.unlink(missing_ok=True)

    def _apply(self, ops: list[_Op], named: set[str], *, keep: bool = False) -> list[_Op]:
        left: list[_Op] = []
        for op in ops:
            if op[0] == "move":
                src, dst = op[1], op[2]
                ready = dst in named and src not in named
                src_path = self.root / src
                dst_path = self.root / dst
                if src_path.exists():
                    if ready:
                        if dst_path.exists():
                            src_path.unlink(missing_ok=True)
                        else:
                            dst_path.parent.mkdir(parents=True, exist_ok=True)
                            src_path.replace(dst_path)
                        self._prune(src_path.parent)
                    elif dst not in named:
                        dst_path.unlink(missing_ok=True)
                        self._prune(dst_path.parent)
            else:
                src = op[1]
                ready = src not in named
                if ready:
                    src_path = self.root / src
                    src_path.unlink(missing_ok=True)
                    self._prune(src_path.parent)
            if keep and not ready:
                left.append(op)
        return left

    def _prune(self, folder: Path) -> None:
        while len(folder.relative_to(self.root).parts) >= _PAPER_DEPTH:
            try:
                folder.rmdir()
            except OSError:
                return
            folder = folder.parent


def current_head(root: Path) -> dict[str, Any] | None:
    """Read ``current/head.json`` under ``root``, returning ``None`` if no release exists yet.

    Raises
    ------
    StoreCorruptError
        If ``current/head.json`` exists but is unreadable or missing ``release_id``.
    """
    path = root / CURRENT_HEAD
    if not path.is_file():
        return None
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise StoreCorruptError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict) or not isinstance(parsed.get("release_id"), str):
        raise StoreCorruptError(f"{path} is missing a valid release_id")
    return parsed


def current_release_id(root: Path) -> str | None:
    """Return the active release ID from ``current/head.json``, or ``None`` if unpopulated."""
    head = current_head(root)
    return None if head is None else str(head["release_id"])


def release_dir(root: Path, release_id: str) -> Path:
    """Return ``<root>/releases/<release_id>``."""
    return root / RELEASES / release_id


def filtered_read(
    root: Path,
    spec: TableSpec,
    *,
    release_id: str | None = None,
    filters: list[Any] | None = None,
    columns: list[str] | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Read rows from a snapshot-checked immutable release with optional PyArrow filters/columns.

    Raises
    ------
    StoreCorruptError
        If no active release exists, the release directory is missing, or ``manifest.parquet``
        is absent.
    """
    resolved = release_id or current_release_id(root)
    if resolved is None:
        raise StoreCorruptError(f"{root} has no active release in {CURRENT_HEAD}")
    rdir = release_dir(root, resolved)
    if not rdir.is_dir() or not MANIFEST.path(rdir).is_file():
        raise StoreCorruptError(f"release {resolved!r} at {rdir} is incomplete or missing manifest")
    rows = read_table(rdir, spec, filters=filters, columns=columns)
    return resolved, rows


def _finish_save(root: Path) -> None:
    """Complete a staged release swap recorded in ``.saving-tables.json``."""
    saving = root / SAVING
    if not saving.is_file():
        return
    try:
        payload = json.loads(saving.read_text(encoding="utf-8"))
    except ValueError:
        saving.unlink(missing_ok=True)
        return
    rel_id = payload.get("release_id") if isinstance(payload, dict) else None
    if isinstance(rel_id, str) and release_dir(root, rel_id).is_dir():
        write_atomic(root / CURRENT_HEAD, json.dumps(payload, indent=2, sort_keys=True) + "\n")
    saving.unlink(missing_ok=True)
    shutil.rmtree(root / _STAGE_RELEASES, ignore_errors=True)


def heal(root: Path, today: dt.date) -> None:
    """Complete interrupted two-phase saves, pending file moves/deletes, and journal replay."""
    _finish_save(root)
    if (root / PENDING).is_file() or (root / JOURNAL).is_file():
        PaperTables.load(root, today)


def _file_key(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return (str(row["paper"]), str(row["kind"]), str(row["name"]))


def _item_key(row: Mapping[str, Any]) -> tuple[str, str]:
    return (str(row["paper"]), str(row["item_id"]))


def _item_file_key(row: Mapping[str, Any]) -> tuple[str, str, str, str]:
    return (str(row["paper"]), str(row["item_id"]), str(row["file_kind"]), str(row["file_name"]))


def _source_key(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return (str(row["paper"]), str(row["source_type"]), str(row["source_id"]))


def _paper_author_key(row: Mapping[str, Any]) -> tuple[str, int]:
    return (str(row["paper"]), int(row["position"]))


def _curated_link_key(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return (str(row["author_id"]), str(row["link_kind"]), str(row["target_id"]))


def _note_key(row: Mapping[str, Any]) -> tuple[str, str]:
    return (str(row["paper"]), str(row["note_id"]))


def _default_subdir(kind: str) -> str:
    if kind == "figure":
        return "fig"
    if kind == "supplement":
        return "suppl"
    return ""


def _new_release_id() -> str:
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{os.urandom(3).hex()}"


class PaperTables:
    """Mutable store session over all canonical release tables and private file staging.

    Load with :meth:`load` while holding :func:`labpaper.lock.store_lock`. Changes land
    atomically into a new immutable ``releases/<release_id>/`` snapshot when :meth:`save`
    runs, updating ``current/head.json`` last.
    """

    def __init__(self, root: Path, *, release_id: str | None = None) -> None:
        self.root = root
        self.release_id = release_id if release_id is not None else current_release_id(root)
        rdir = release_dir(root, self.release_id) if self.release_id else None
        manifest_counts: dict[str, int] | None = None
        if rdir is not None and MANIFEST.path(rdir).is_file():
            manifest_counts = {
                str(r["table"]): int(r["rows"] or 0) for r in read_table(rdir, MANIFEST)
            }

        def _load(spec: TableSpec) -> list[dict[str, Any]]:
            if rdir is None:
                return []
            if manifest_counts is not None and manifest_counts.get(spec.name) == 0:
                return []
            return read_table(rdir, spec)

        self._papers: dict[str, dict[str, Any]] = {r["paper"]: r for r in _load(PAPERS)}
        self._info: dict[str, dict[str, Any]] = {r["paper"]: r for r in _load(PAPER_INFO)}
        self._files: dict[tuple[str, str, str], dict[str, Any]] = {
            _file_key(r): r for r in _load(FILES)
        }
        self._items: dict[tuple[str, str], dict[str, Any]] = {
            _item_key(r): r for r in _load(PAPER_ITEMS)
        }
        self._item_files: dict[tuple[str, str, str, str], dict[str, Any]] = {
            _item_file_key(r): r for r in _load(PAPER_ITEM_FILES)
        }
        self._sources: dict[tuple[str, str, str], dict[str, Any]] = {
            _source_key(r): r for r in _load(PAPER_SOURCES)
        }
        self._authors_t1: dict[str, dict[str, Any]] = {
            r["author_key"]: r for r in _load(AUTHORS_T1)
        }
        self._paper_authors: dict[tuple[str, int], dict[str, Any]] = {
            _paper_author_key(r): r for r in _load(PAPER_AUTHORS)
        }
        self._curated_authors: dict[str, dict[str, Any]] = {
            r["author_id"]: r for r in _load(CURATED_AUTHORS)
        }
        self._curated_author_links: dict[tuple[str, str, str], dict[str, Any]] = {
            _curated_link_key(r): r for r in _load(CURATED_AUTHOR_LINKS)
        }
        self._curation_notes: dict[tuple[str, str], dict[str, Any]] = {
            _note_key(r): r for r in _load(CURATION_NOTES)
        }
        self._curation_audit: list[dict[str, Any]] = _load(CURATION_AUDIT)
        self._attempts: list[dict[str, Any]] = _load(ATTEMPTS)
        self._folder = _PaperFolder(root)
        self._journal = False

    @classmethod
    def load(cls, root: Path, today: dt.date, *, journal: bool = False) -> PaperTables:
        """Load the active release at ``root`` after recovering any interrupted commit or journal."""
        _finish_save(root)
        state = cls(root)
        state._folder.recover(state.named())
        journal_path = root / JOURNAL
        if journal_path.is_file():
            state._take_in(journal_path.read_text(encoding="utf-8"))
            state.save(today)
        state._journal = journal
        return state

    @property
    def papers(self) -> Mapping[str, dict[str, Any]]:
        """``papers`` rows keyed by canonical paper key."""
        return self._papers

    @property
    def info(self) -> Mapping[str, dict[str, Any]]:
        """``paper_info`` rows keyed by canonical paper key."""
        return self._info

    @property
    def files(self) -> Collection[dict[str, Any]]:
        """All ``files`` rows."""
        return self._files.values()

    @property
    def items(self) -> Collection[dict[str, Any]]:
        """All ``paper_items`` rows."""
        return self._items.values()

    @property
    def item_files(self) -> Collection[dict[str, Any]]:
        """All ``paper_item_files`` rows."""
        return self._item_files.values()

    @property
    def sources(self) -> Collection[dict[str, Any]]:
        """All ``paper_sources`` rows."""
        return self._sources.values()

    @property
    def authors_t1(self) -> Mapping[str, dict[str, Any]]:
        """``authors_t1`` rows keyed by ``author_key``."""
        return self._authors_t1

    @property
    def paper_authors(self) -> Collection[dict[str, Any]]:
        """All ``paper_authors`` rows."""
        return self._paper_authors.values()

    @property
    def curated_authors(self) -> Mapping[str, dict[str, Any]]:
        """``curated_authors`` rows keyed by ``author_id``."""
        return self._curated_authors

    @property
    def curated_author_links(self) -> Collection[dict[str, Any]]:
        """All ``curated_author_links`` rows."""
        return self._curated_author_links.values()

    @property
    def curation_notes(self) -> Collection[dict[str, Any]]:
        """All ``curation_notes`` rows."""
        return self._curation_notes.values()

    @property
    def curation_audit(self) -> Sequence[dict[str, Any]]:
        """All ``curation_audit`` rows."""
        return self._curation_audit

    @property
    def attempts(self) -> Sequence[dict[str, Any]]:
        """All job-internal ``attempts`` rows."""
        return self._attempts

    def add_paper(self, row: Mapping[str, Any]) -> None:
        """Add a new ``papers`` row; raises ``ValueError`` if already present."""
        key = paper_key(str(row["paper"]))
        if key in self._papers:
            raise ValueError(f"paper {key} already exists")
        self._papers[key] = whole_row(PAPERS, {**row, "paper": key})

    def put_paper(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``papers`` row."""
        key = paper_key(str(row["paper"]))
        self._papers[key] = whole_row(PAPERS, {**row, "paper": key})

    def put_info(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``paper_info`` row."""
        key = paper_key(str(row["paper"]))
        self._info[key] = whole_row(PAPER_INFO, {**row, "paper": key})

    def put_item(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``paper_items`` row."""
        full = whole_row(PAPER_ITEMS, {**row, "paper": paper_key(str(row["paper"]))})
        self._items[_item_key(full)] = full

    def put_item_file(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``paper_item_files`` link row."""
        full = whole_row(PAPER_ITEM_FILES, {**row, "paper": paper_key(str(row["paper"]))})
        self._item_files[_item_file_key(full)] = full

    def put_source(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``paper_sources`` entry-provenance row."""
        full = whole_row(PAPER_SOURCES, {**row, "paper": paper_key(str(row["paper"]))})
        self._sources[_source_key(full)] = full

    def put_author_t1(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a Tier-1 ``authors_t1`` row."""
        full = whole_row(AUTHORS_T1, row)
        self._authors_t1[str(full["author_key"])] = full

    def put_paper_author(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``paper_authors`` byline row."""
        full = whole_row(PAPER_AUTHORS, {**row, "paper": paper_key(str(row["paper"]))})
        self._paper_authors[_paper_author_key(full)] = full

    def put_curated_author(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a Tier-2 ``curated_authors`` row."""
        full = whole_row(CURATED_AUTHORS, row)
        self._curated_authors[str(full["author_id"])] = full

    def put_curated_author_link(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a Tier-2 ``curated_author_links`` override row."""
        full = whole_row(CURATED_AUTHOR_LINKS, row)
        self._curated_author_links[_curated_link_key(full)] = full

    def drop_curated_author_link(
        self, author_id: str, link_kind: str, target_id: str
    ) -> dict[str, Any] | None:
        """Remove one Tier-2 ``curated_author_links`` row if present and return it."""
        return self._curated_author_links.pop((author_id, link_kind, target_id), None)

    def put_curation_note(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a shared ``curation_notes`` row."""
        full = whole_row(CURATION_NOTES, {**row, "paper": paper_key(str(row["paper"]))})
        self._curation_notes[_note_key(full)] = full

    def append_audit(self, row: Mapping[str, Any]) -> None:
        """Append an entry to ``curation_audit``."""
        full = whole_row(CURATION_AUDIT, row)
        if not full.get("timestamp"):
            full["timestamp"] = utc_stamp()
        self._curation_audit.append(full)

    def drop_papers(self, keys: Collection[str]) -> None:
        """Remove papers that have no rows in ``files`` from paper-scoped tables."""
        with_files = {f["paper"] for f in self.files}
        to_drop = {paper_key(k) for k in keys} - with_files
        if not to_drop:
            return
        for key in to_drop:
            self._papers.pop(key, None)
            self._info.pop(key, None)
        self._attempts[:] = [a for a in self._attempts if a["paper"] not in to_drop]
        for k in [k for k in self._items if k[0] in to_drop]:
            del self._items[k]
        for k in [k for k in self._item_files if k[0] in to_drop]:
            del self._item_files[k]
        for k in [k for k in self._sources if k[0] in to_drop]:
            del self._sources[k]
        for k in [k for k in self._paper_authors if k[0] in to_drop]:
            del self._paper_authors[k]
        for k in [k for k in self._curation_notes if k[0] in to_drop]:
            del self._curation_notes[k]

    def writing(
        self, path: str | Path, *, compress: bool = False
    ) -> AbstractContextManager[BinaryIO]:
        """Open ``path`` (relative to store root) for atomic write, optionally zstd-compressed."""
        return self._folder.writing(path, compress=compress)

    def temp_dir(self) -> Path:
        """Return the store's temporary directory, created if missing."""
        return self._folder.temp_dir()

    def write_file(
        self,
        paper: str,
        kind: str,
        name: str,
        data: bytes | BinaryIO,
        *,
        subdir: str | None = None,
        tier: str | None = None,
        state: str | None = "held",
        source: str | None = None,
        url: str | None = None,
        label: str | None = None,
        caption: str | None = None,
        fetched: dt.date | None = None,
        etag: str | None = None,
        width: int | None = None,
        height: int | None = None,
        effective_dpi: float | None = None,
        mime: str | None = None,
        note: str | None = None,
        uploader: str | None = None,
    ) -> dict[str, Any]:
        """Atomically store a paper file, capping names at 200 UTF-8 bytes and recording plain MD5.

        Compresses files whose extension is in :data:`labpaper.paths.COMPRESSED` with zstd while
        always computing ``size`` and ``md5`` on the uncompressed bytes.
        """
        key = paper_key(paper)
        capped = stored_name(name)
        use_zstd = compressed(name)
        stored_fname = f"{capped}{ZSTD_SUFFIX}" if use_zstd else capped
        sub = _default_subdir(kind) if subdir is None else subdir
        base_dir = paper_dir(key) / sub if sub else paper_dir(key)
        rel_path = (base_dir / stored_fname).as_posix()

        digest = hashlib.md5(usedforsecurity=False)
        total_size = 0
        with self._folder.writing(rel_path, compress=use_zstd) as fh:
            if isinstance(data, bytes):
                digest.update(data)
                total_size = len(data)
                fh.write(data)
            else:
                while chunk := data.read(_CHUNK_SIZE):
                    digest.update(chunk)
                    total_size += len(chunk)
                    fh.write(chunk)

        row = {
            "paper": key,
            "kind": kind,
            "name": name,
            "path": rel_path,
            "size": total_size,
            "md5": digest.hexdigest(),
            "url": url,
            "tier": tier,
            "label": label,
            "caption": caption,
            "fetched": fetched,
            "etag": etag,
            "state": state,
            "source": source or tier,
            "width": width,
            "height": height,
            "effective_dpi": effective_dpi,
            "mime": mime,
            "note": note,
            "uploader": uploader,
        }
        self.put_file(row)
        return self._files[_file_key(row)]

    def put_file(self, row: Mapping[str, Any]) -> None:
        """Insert or replace a ``files`` row; queues deletion of any replaced file path."""
        full = whole_row(FILES, {**row, "paper": paper_key(str(row["paper"]))})
        self._journal_line("file", full)
        key = _file_key(full)
        old = self._files.get(key)
        if old is not None and old["path"] and old["path"] != full["path"]:
            self._folder.delete(str(old["path"]))
        self._files[key] = full

    def drop_file(self, row: Mapping[str, Any]) -> None:
        """Remove a ``files`` row and queue deletion of its stored path."""
        key = (paper_key(str(row["paper"])), str(row["kind"]), str(row["name"]))
        old = self._files.pop(key)
        if old["path"]:
            self._folder.delete(str(old["path"]))

    def attempt(self, row: Mapping[str, Any]) -> None:
        """Record a job-internal fetch attempt row."""
        full = whole_row(ATTEMPTS, {**row, "paper": paper_key(str(row["paper"]))})
        self._journal_line("attempt", full)
        self._attempts.append(full)

    def resolve_key(self, text: str) -> str | None:
        """Resolve a PMID, DOI, DOI alias (``other_dois``), or ``local:`` key to its canonical key."""
        normalized = paper_key(text)
        if normalized in self._papers:
            return normalized
        if normalized.isdigit() or is_local_key(normalized):
            return None
        for key, row in self._papers.items():
            primary_doi = row.get("doi")
            if primary_doi and norm_doi(str(primary_doi)) == normalized:
                return key
            for alias in row.get("other_dois") or ():
                if norm_doi(str(alias)) == normalized:
                    return key
        return None

    def rekey(self, old_key: str, new_key: str, own_doi: str | None = None) -> str:
        """Transition a paper from ``old_key`` to ``new_key`` (e.g. ``local:`` -> DOI -> PMID).

        Moves all stored files via two-phase commit, updates every paper-scoped table without
        leaving dangling pointers, and preserves prior DOI aliases in ``other_dois``.

        Raises
        ------
        KeyError
            If ``old_key`` is not in ``papers``.
        """
        src_key = paper_key(old_key)
        dst_key = paper_key(new_key)
        norm_own_doi = norm_doi(own_doi) if own_doi else None

        if src_key == dst_key:
            row = self._papers[src_key]
            if norm_own_doi and not row.get("doi"):
                row["doi"] = norm_own_doi
            return dst_key

        old_row = self._papers.pop(src_key)
        old_info = self._info.pop(src_key, None)

        dst_is_doi = not dst_key.isdigit() and not is_local_key(dst_key)
        src_is_doi = not src_key.isdigit() and not is_local_key(src_key)

        existed = dst_key in self._papers
        if not existed:
            pmid = int(dst_key) if dst_key.isdigit() else old_row.get("pmid")
            self._papers[dst_key] = {**old_row, "paper": dst_key, "pmid": pmid, "doi": None}

        target = self._papers[dst_key]
        if dst_key.isdigit():
            target["pmid"] = int(dst_key)
        chosen_doi = (
            (target.get("doi") if existed else None)
            or norm_own_doi
            or (dst_key if dst_is_doi else None)
            or old_row.get("doi")
            or (src_key if src_is_doi else None)
        )
        target["doi"] = norm_doi(str(chosen_doi)) if chosen_doi else None

        alias_candidates: set[str] = set()
        for raw in target.get("other_dois") or ():
            alias_candidates.add(norm_doi(str(raw)))
        for raw in old_row.get("other_dois") or ():
            alias_candidates.add(norm_doi(str(raw)))
        if src_is_doi:
            alias_candidates.add(src_key)
        if old_row.get("doi"):
            alias_candidates.add(norm_doi(str(old_row["doi"])))
        if norm_own_doi:
            alias_candidates.add(norm_own_doi)
        if target["doi"]:
            alias_candidates.discard(str(target["doi"]))
        target["other_dois"] = sorted(alias_candidates) or None
        target["priority"] = bool(target.get("priority") or old_row.get("priority"))

        if old_info is not None and dst_key not in self._info:
            self._info[dst_key] = {
                **old_info,
                "paper": dst_key,
                "pmid": target["pmid"],
                "doi": target["doi"],
            }

        old_dir, new_dir = paper_dir(src_key), paper_dir(dst_key)
        old_base, new_base = article_base(src_key), article_base(dst_key)
        taken = {(f["kind"], f["name"]) for f in self.files if f["paper"] == dst_key}
        renamed_files: dict[tuple[str, str], str] = {}

        for row in [f for f in self.files if f["paper"] == src_key]:
            del self._files[_file_key(row)]
            name = str(row["name"])
            orig_name = name
            if row["kind"] in ("xml", "pdf") and name.startswith(old_base):
                name = new_base + name[len(old_base) :]
            path = row["path"]
            if (row["kind"], name) in taken:
                if path:
                    self._folder.delete(str(path))
                continue
            if path:
                rel = Path(str(path)).relative_to(old_dir)
                if row["kind"] in ("xml", "pdf") and rel.name.startswith(old_base):
                    new_rel = rel.with_name(new_base + rel.name[len(old_base) :])
                else:
                    new_rel = rel
                new_path = (new_dir / new_rel).as_posix()
                self._folder.move(str(path), new_path)
                path = new_path
            moved = {**row, "paper": dst_key, "name": name, "path": path}
            self._files[_file_key(moved)] = moved
            taken.add((moved["kind"], moved["name"]))
            if name != orig_name:
                renamed_files[(str(row["kind"]), orig_name)] = name

        self._rekey_secondary_tables(src_key, dst_key, renamed_files)
        return dst_key

    def _rekey_secondary_tables(
        self,
        src_key: str,
        dst_key: str,
        renamed_files: Mapping[tuple[str, str], str],
    ) -> None:
        for attempt in self._attempts:
            if attempt["paper"] == src_key:
                attempt["paper"] = dst_key

        for key in [k for k in self._items if k[0] == src_key]:
            row = self._items.pop(key)
            moved = {**row, "paper": dst_key}
            self._items.setdefault(_item_key(moved), moved)

        for key in [k for k in self._item_files if k[0] == src_key]:
            row = self._item_files.pop(key)
            new_fname = renamed_files.get((str(row["file_kind"]), str(row["file_name"])))
            moved = {**row, "paper": dst_key, "file_name": new_fname or row["file_name"]}
            self._item_files.setdefault(_item_file_key(moved), moved)

        for key in [k for k in self._sources if k[0] == src_key]:
            row = self._sources.pop(key)
            moved = {**row, "paper": dst_key}
            self._sources.setdefault(_source_key(moved), moved)

        for key in [k for k in self._paper_authors if k[0] == src_key]:
            row = self._paper_authors.pop(key)
            moved = {**row, "paper": dst_key}
            self._paper_authors.setdefault(_paper_author_key(moved), moved)

        for key in [k for k in self._curation_notes if k[0] == src_key]:
            row = self._curation_notes.pop(key)
            moved = {**row, "paper": dst_key}
            self._curation_notes.setdefault(_note_key(moved), moved)

    def status_tallies(self) -> dict[str, dict[str, int]]:
        """Return nested paper counts grouped by ``status`` then ``reason``."""
        counts: dict[str, dict[str, int]] = {}
        for row in self._papers.values():
            status = str(row.get("status") or "")
            reason = str(row.get("reason") or "")
            bucket = counts.setdefault(status, {})
            bucket[reason] = bucket.get(reason, 0) + 1
        return {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}

    def named(self) -> set[str]:
        """Return every non-empty file path referenced by the ``files`` table."""
        return {str(f["path"]) for f in self.files if f["path"]}

    def held(self) -> set[str]:
        """Return paper keys that hold at least one XML or PDF file on disk."""
        return {str(f["paper"]) for f in self.files if f["kind"] in ("xml", "pdf") and f["path"]}

    def save(self, today: dt.date, *, release_id: str | None = None) -> str:
        """Atomically commit all tables to a new immutable release and swap ``current/head.json``.

        Parameters
        ----------
        today : datetime.date
            UTC date for the commit context.
        release_id : str, optional
            Explicit immutable release ID; auto-generated when omitted.

        Returns
        -------
        str
            The committed ``release_id``.
        """
        _ = today
        self._sync_priority_flags()
        new_id = release_id or _new_release_id()
        prev_id = self.release_id

        def _write_release() -> None:
            self._save_release(new_id, prev_id)

        self._folder.commit(_write_release, self.named())
        (self.root / JOURNAL).unlink(missing_ok=True)
        self.release_id = new_id
        return new_id

    def _sync_priority_flags(self) -> None:
        priority_papers = {
            str(s["paper"])
            for s in self._sources.values()
            if s["source_type"] != "geo_link" and s.get("active") is not False
        }
        for key, row in self._papers.items():
            if key in priority_papers:
                row["priority"] = True

    def _table_rows(self) -> list[tuple[TableSpec, Iterable[Mapping[str, Any]]]]:
        return [
            (PAPERS, self._papers.values()),
            (PAPER_INFO, self._info.values()),
            (FILES, self._files.values()),
            (PAPER_ITEMS, self._items.values()),
            (PAPER_ITEM_FILES, self._item_files.values()),
            (PAPER_SOURCES, self._sources.values()),
            (AUTHORS_T1, self._authors_t1.values()),
            (PAPER_AUTHORS, self._paper_authors.values()),
            (CURATED_AUTHORS, self._curated_authors.values()),
            (CURATED_AUTHOR_LINKS, self._curated_author_links.values()),
            (CURATION_NOTES, self._curation_notes.values()),
            (CURATION_AUDIT, self._curation_audit),
            (ATTEMPTS, self._attempts),
        ]

    def _save_release(self, new_id: str, prev_id: str | None) -> None:
        stage_root = self.root / _STAGE_RELEASES
        shutil.rmtree(stage_root, ignore_errors=True)
        stage_dir = stage_root / new_id
        stage_dir.mkdir(parents=True, exist_ok=True)

        manifest_rows: list[dict[str, Any]] = []
        data_names = {spec.name for spec in RELEASE_DATA_TABLES}
        for spec, rows in self._table_rows():
            materialized = list(rows)
            written, byte_size, digest = write_table_with_digest(
                stage_dir, spec, materialized, atomic=False
            )
            if spec.name in data_names:
                manifest_rows.append(
                    {
                        "table": spec.name,
                        "filename": written.name,
                        "rows": len(materialized),
                        "bytes": byte_size,
                        "sha256": digest,
                    }
                )
        write_table(stage_dir, MANIFEST, manifest_rows, atomic=False)

        target_dir = release_dir(self.root, new_id)
        target_dir.parent.mkdir(parents=True, exist_ok=True)
        if target_dir.exists():
            if new_id == current_release_id(self.root):
                raise StoreCorruptError(f"cannot overwrite active release {new_id!r}")
            shutil.rmtree(target_dir)
        stage_dir.replace(target_dir)

        head_payload = {
            "release_id": new_id,
            "previous_release_id": prev_id,
            "created_at": utc_stamp(),
            "counts": self.status_tallies(),
            "manifest": f"{RELEASES}/{new_id}/{MANIFEST.name}.parquet",
        }
        write_atomic(self.root / SAVING, json.dumps(head_payload, indent=2, sort_keys=True) + "\n")
        _finish_save(self.root)

    def _journal_line(self, kind: str, row: Mapping[str, Any]) -> None:
        if not self._journal:
            return
        with (self.root / JOURNAL).open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"kind": kind, "row": row}, default=str) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def _take_in(self, text: str) -> None:
        for line in text.splitlines():
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if not isinstance(entry, dict) or "row" not in entry or "kind" not in entry:
                continue
            row = dict(entry["row"])
            for col in ("date", "fetched", "gone"):
                if isinstance(row.get(col), str) and row[col]:
                    row[col] = dt.date.fromisoformat(row[col])
            if entry["kind"] == "file":
                self.put_file(row)
            elif entry["kind"] == "attempt":
                full = whole_row(ATTEMPTS, {**row, "paper": paper_key(str(row["paper"]))})
                if full not in self._attempts:
                    self._attempts.append(full)
