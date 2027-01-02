"""Deep, thread-safe, lock-free ``PaperReader`` over immutable releases and ``catalog.sqlite``."""

from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from labpaper.errors import StoreCorruptError
from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.read.text import extract_sections, jats_sections
from labpaper.store.catalog import CATALOG_FILENAME, open_catalog_connection
from labpaper.store.layout import (
    CURRENT_HEAD,
    open_plain,
    read_marker,
    resolve_papers_path,
    resolve_root,
)
from labpaper.store.release import (
    build_doi_index,
    current_release_id,
    release_dir,
    resolve_paper_key,
)
from labpaper.store.schemas import (
    CURATION_NOTES,
    FILES,
    MANIFEST,
    PAPER_INFO,
    PAPER_ITEMS,
    PAPER_REKEYS,
    PAPERS,
    read_table,
)


@dataclass(frozen=True, slots=True)
class AuthorEntry:
    """One author entry from normalized paper metadata."""

    name: str
    affiliations: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class PaperInfo:
    """Normalized bibliographic metadata for one paper."""

    paper: str
    pmid: int | None
    pmcid: str | None
    doi: str | None
    title: str | None
    journal: str | None
    published: dt.date | None
    authors: tuple[AuthorEntry, ...]
    abstract: str | None
    publication_types: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class PaperFile:
    """One physical file record attached to a paper."""

    paper: str
    kind: str
    name: str
    path: str | None
    size: int | None
    md5: str | None
    url: str | None
    tier: str | None
    label: str | None
    caption: str | None
    state: str | None
    source: str | None
    width: int | None
    height: int | None
    effective_dpi: float | None
    mime: str | None
    _root: Path | None = field(default=None, repr=False, compare=False)

    def open(self) -> BinaryIO:
        """Open the stored file for binary reading, decompressing ``.zst`` transparently.

        Raises
        ------
        FileNotFoundError
            If this reader is catalog-only, the file has no local path, or the file is missing.
        StoreCorruptError
            If the recorded path attempts traversal outside ``papers/``.
        """
        if self._root is None or not self.path:
            raise FileNotFoundError(
                f"no local file available for {self.paper} ({self.kind}:{self.name})"
            )
        try:
            full = resolve_papers_path(self._root, self.path)
        except ValueError as exc:
            raise StoreCorruptError(str(exc)) from exc
        if not full.is_file():
            raise FileNotFoundError(f"stored file not found on disk: {full}")
        return open_plain(full)

    def read_bytes(self) -> bytes:
        """Read and return the uncompressed file bytes."""
        with self.open() as fh:
            return fh.read()


@dataclass(frozen=True, slots=True)
class PaperItem:
    """One logical figure or supplement item tracked for a paper."""

    paper: str
    item_id: str
    item_type: str
    label: str | None
    caption: str | None
    state: str
    reason: str | None
    expected_name: str | None


@dataclass(frozen=True, slots=True)
class Paper:
    """Unified typed view of a paper, its metadata, physical files, and logical items."""

    key: str
    pmid: int | None
    pmcid: str | None
    doi: str | None
    other_dois: tuple[str, ...]
    openalex: str | None
    published: dt.date | None
    status: str | None
    reason: str | None
    priority: bool
    info: PaperInfo | None
    files: tuple[PaperFile, ...]
    items: tuple[PaperItem, ...]
    starred: bool = False
    collections: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()


def _parse_date(value: Any) -> dt.date | None:
    if value is None or value == "":
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if isinstance(value, str):
        return dt.date.fromisoformat(value)
    return None


def _parse_json_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _opt_str(value: Any) -> str | None:
    return None if value is None else str(value)


def _opt_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _opt_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _build_info(row: Mapping[str, Any]) -> PaperInfo:
    authors: list[AuthorEntry] = []
    for raw_author in _parse_json_list(row.get("authors")):
        if isinstance(raw_author, Mapping):
            name = str(raw_author.get("name") or "")
            affs = tuple(str(a) for a in (raw_author.get("affiliations") or ()) if a is not None)
            if name:
                authors.append(AuthorEntry(name=name, affiliations=affs))
    pub_types = tuple(
        str(pt) for pt in _parse_json_list(row.get("publication_type")) if pt is not None
    )
    return PaperInfo(
        paper=str(row["paper"]),
        pmid=_opt_int(row.get("pmid")),
        pmcid=_opt_str(row.get("pmcid")),
        doi=_opt_str(row.get("doi")),
        title=_opt_str(row.get("title")),
        journal=_opt_str(row.get("journal")),
        published=_parse_date(row.get("published")),
        authors=tuple(authors),
        abstract=_opt_str(row.get("abstract")),
        publication_types=pub_types,
    )


def _build_file(row: Mapping[str, Any], root: Path | None) -> PaperFile:
    return PaperFile(
        paper=str(row["paper"]),
        kind=str(row["kind"]),
        name=str(row["name"]),
        path=_opt_str(row.get("path")),
        size=_opt_int(row.get("size")),
        md5=_opt_str(row.get("md5")),
        url=_opt_str(row.get("url")),
        tier=_opt_str(row.get("tier")),
        label=_opt_str(row.get("label")),
        caption=_opt_str(row.get("caption")),
        state=_opt_str(row.get("state")),
        source=_opt_str(row.get("source")),
        width=_opt_int(row.get("width")),
        height=_opt_int(row.get("height")),
        effective_dpi=_opt_float(row.get("effective_dpi")),
        mime=_opt_str(row.get("mime")),
        _root=root,
    )


def _build_item(row: Mapping[str, Any]) -> PaperItem:
    return PaperItem(
        paper=str(row["paper"]),
        item_id=str(row["item_id"]),
        item_type=str(row.get("item_type") or ""),
        label=_opt_str(row.get("label")),
        caption=_opt_str(row.get("caption")),
        state=str(row.get("state") or ""),
        reason=_opt_str(row.get("note")),
        expected_name=_opt_str(row.get("href")),
    )


def _extract_curation_facets(
    note_rows: Iterable[Mapping[str, Any]],
) -> tuple[bool, tuple[str, ...], tuple[str, ...]]:
    starred = False
    collections: set[str] = set()
    tags: set[str] = set()
    for row in note_rows:
        if row.get("deleted"):
            continue
        kind = str(row.get("kind") or "")
        value = str(row.get("value") or "").strip()
        if kind == "star":
            starred = True
        elif kind == "collection" and value:
            collections.add(value)
        elif kind == "tag" and value:
            tags.add(value)
    return starred, tuple(sorted(collections)), tuple(sorted(tags))


def _build_paper(
    paper_row: Mapping[str, Any],
    info_row: Mapping[str, Any] | None,
    file_rows: Iterable[Mapping[str, Any]],
    item_rows: Iterable[Mapping[str, Any]],
    root: Path | None,
    *,
    note_rows: Iterable[Mapping[str, Any]] = (),
) -> Paper:
    other_dois = tuple(
        norm_doi(str(d)) for d in _parse_json_list(paper_row.get("other_dois")) if d is not None
    )
    starred, collections, tags = _extract_curation_facets(note_rows)
    return Paper(
        key=str(paper_row["paper"]),
        pmid=_opt_int(paper_row.get("pmid")),
        pmcid=_opt_str(paper_row.get("pmcid")),
        doi=_opt_str(paper_row.get("doi")),
        other_dois=other_dois,
        openalex=_opt_str(paper_row.get("openalex")),
        published=_parse_date(paper_row.get("published")),
        status=_opt_str(paper_row.get("status")),
        reason=_opt_str(paper_row.get("reason")),
        priority=bool(paper_row.get("priority")),
        info=_build_info(info_row) if info_row is not None else None,
        files=tuple(_build_file(r, root) for r in file_rows),
        items=tuple(_build_item(r) for r in item_rows),
        starred=starred,
        collections=collections,
        tags=tags,
    )


def _follow_rekey(start: str, rekey_map: Mapping[str, str]) -> str | None:
    if start not in rekey_map:
        return None
    cur = start
    visited: set[str] = {cur}
    while cur in rekey_map:
        nxt = rekey_map[cur]
        if nxt in visited:
            return None if nxt == start else cur
        visited.add(nxt)
        cur = nxt
    return cur


def _resolve_all_rekeys(rekey_map: Mapping[str, str]) -> dict[str, str]:
    resolved: dict[str, str] = {}
    for old_key in sorted(rekey_map):
        target = _follow_rekey(old_key, rekey_map)
        if target is not None:
            resolved[old_key] = target
    return resolved


class _ReadBackend(Protocol):
    @property
    def release_id(self) -> str: ...

    def resolve_key(self, normalized: str) -> str | None: ...

    def resolve_rekey(self, normalized: str) -> str | None: ...

    def rekeys(self) -> dict[str, str]: ...

    def get_paper(self, canonical_key: str) -> Paper | None: ...

    def list_papers(
        self,
        *,
        collection: str | None = None,
        tag: str | None = None,
        starred: bool | None = None,
    ) -> list[Paper]: ...

    def lost_items(self, canonical_key: str | None) -> list[PaperItem]: ...

    def search(self, query: str, limit: int) -> list[Paper]: ...

    def close(self) -> None: ...


class _ParquetBackend:
    """In-memory immutable snapshot loaded once from a Parquet release directory."""

    def __init__(self, rdir: Path, release_id: str, root: Path) -> None:
        self._release_id = release_id
        self._root = root
        try:
            paper_rows = read_table(rdir, PAPERS)
            info_rows = read_table(rdir, PAPER_INFO)
            file_rows = read_table(rdir, FILES)
            item_rows = read_table(rdir, PAPER_ITEMS)
            note_rows = read_table(rdir, CURATION_NOTES)
            rekey_rows = read_table(rdir, PAPER_REKEYS)
        except (pa.ArrowInvalid, OSError) as exc:
            raise StoreCorruptError(f"failed reading Parquet release at {rdir}: {exc}") from exc

        info_by_key = {str(r["paper"]): r for r in info_rows}
        files_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in file_rows:
            files_by_key.setdefault(str(row["paper"]), []).append(row)
        items_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in item_rows:
            items_by_key.setdefault(str(row["paper"]), []).append(row)
        notes_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in note_rows:
            notes_by_key.setdefault(str(row["paper"]), []).append(row)
        self._rekey_map: dict[str, str] = {str(r["old_key"]): str(r["new_key"]) for r in rekey_rows}

        self._papers: dict[str, Paper] = {}
        self._doi_index: dict[str, str] = build_doi_index(paper_rows)
        self._search_corpus: list[tuple[str, str]] = []

        for row in paper_rows:
            pkey = str(row["paper"])
            paper_obj = _build_paper(
                row,
                info_by_key.get(pkey),
                files_by_key.get(pkey, ()),
                items_by_key.get(pkey, ()),
                root,
                note_rows=notes_by_key.get(pkey, ()),
            )
            self._papers[pkey] = paper_obj

            info = paper_obj.info
            parts = [
                pkey,
                paper_obj.doi or "",
                str(paper_obj.pmid) if paper_obj.pmid is not None else "",
                paper_obj.pmcid or "",
                info.title or "" if info else "",
                info.abstract or "" if info else "",
                info.journal or "" if info else "",
                " ".join(a.name for a in info.authors) if info else "",
            ]
            self._search_corpus.append((pkey, " ".join(parts).lower()))

    @property
    def release_id(self) -> str:
        return self._release_id

    def resolve_key(self, normalized: str) -> str | None:
        if normalized in self._papers:
            return normalized
        rekeyed = self.resolve_rekey(normalized)
        if rekeyed is not None and rekeyed in self._papers:
            return rekeyed
        return resolve_paper_key(normalized, self._papers, self._doi_index)

    def resolve_rekey(self, normalized: str) -> str | None:
        return _follow_rekey(normalized, self._rekey_map)

    def rekeys(self) -> dict[str, str]:
        return _resolve_all_rekeys(self._rekey_map)

    def get_paper(self, canonical_key: str) -> Paper | None:
        return self._papers.get(canonical_key)

    def list_papers(
        self,
        *,
        collection: str | None = None,
        tag: str | None = None,
        starred: bool | None = None,
    ) -> list[Paper]:
        col_norm = collection.strip().lower() if collection is not None else None
        tag_norm = tag.strip().lower() if tag is not None else None
        if (collection is not None and not col_norm) or (tag is not None and not tag_norm):
            return []
        out: list[Paper] = []
        for pkey in sorted(self._papers):
            paper_obj = self._papers[pkey]
            if starred is not None and paper_obj.starred is not starred:
                continue
            if col_norm is not None and not any(
                c.lower() == col_norm for c in paper_obj.collections
            ):
                continue
            if tag_norm is not None and not any(t.lower() == tag_norm for t in paper_obj.tags):
                continue
            out.append(paper_obj)
        return out

    def lost_items(self, canonical_key: str | None) -> list[PaperItem]:
        if canonical_key is not None:
            p = self._papers.get(canonical_key)
            return [item for item in p.items if item.state == "lost"] if p is not None else []
        out: list[PaperItem] = []
        for pkey in sorted(self._papers):
            for item in self._papers[pkey].items:
                if item.state == "lost":
                    out.append(item)
        return out

    def search(self, query: str, limit: int) -> list[Paper]:
        tokens = [tok.lower() for tok in query.split() if tok.strip()]
        if not tokens:
            return []
        hits: list[Paper] = []
        for pkey, haystack in self._search_corpus:
            if all(tok in haystack for tok in tokens):
                hits.append(self._papers[pkey])
                if len(hits) >= limit:
                    break
        return hits

    def close(self) -> None:
        return None


def _fts5_safe_query(query: str) -> str:
    tokens = [tok for tok in query.split() if tok.strip()]
    return " ".join('"' + tok.replace('"', '""') + '"' for tok in tokens)


class _SqliteBackend:
    """Thread-safe lock-free read-only backend over an immutable ``catalog.sqlite``."""

    def __init__(self, db_path: Path, root: Path | None, expected_release: str | None) -> None:
        self._db_path = db_path.resolve()
        self._root = root
        self._local = threading.local()
        self._conns: list[sqlite3.Connection] = []
        self._conns_lock = threading.Lock()
        self._closed = False

        # Validate schema and read release_id on open.
        conn = self._conn()
        try:
            meta = conn.execute("SELECT release_id FROM meta LIMIT 1").fetchone()
            conn.execute("SELECT 1 FROM papers LIMIT 1").fetchone()
            table_names = {
                str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
        except sqlite3.DatabaseError as exc:
            self.close()
            raise StoreCorruptError(f"invalid catalog database {self._db_path}: {exc}") from exc
        if meta is None or not meta["release_id"]:
            self.close()
            raise StoreCorruptError(f"catalog database {self._db_path} is missing meta.release_id")
        self._release_id = str(meta["release_id"])
        self._has_curation_notes = CURATION_NOTES.name in table_names
        self._has_paper_rekeys = PAPER_REKEYS.name in table_names
        if expected_release is not None and self._release_id != expected_release:
            self.close()
            raise StoreCorruptError(
                f"catalog release_id {self._release_id!r} does not match expected "
                f"{expected_release!r}"
            )

    def _conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            return conn
        if self._closed:
            raise StoreCorruptError("cannot query a closed PaperReader")
        conn = open_catalog_connection(self._db_path)
        self._local.conn = conn
        with self._conns_lock:
            self._conns.append(conn)
        return conn

    @property
    def release_id(self) -> str:
        return self._release_id

    def _load_rekey_map(self) -> dict[str, str]:
        if not self._has_paper_rekeys:
            return {}
        rows = self._conn().execute("SELECT old_key, new_key FROM paper_rekeys").fetchall()
        return {str(r["old_key"]): str(r["new_key"]) for r in rows}

    def resolve_rekey(self, normalized: str) -> str | None:
        if not self._has_paper_rekeys:
            return None
        conn = self._conn()
        row = conn.execute(
            "SELECT new_key FROM paper_rekeys WHERE old_key = ?", (normalized,)
        ).fetchone()
        if row is None:
            return None
        cur = str(row["new_key"])
        visited: set[str] = {normalized}
        if cur in visited:
            return None
        visited.add(cur)
        while True:
            nxt_row = conn.execute(
                "SELECT new_key FROM paper_rekeys WHERE old_key = ?", (cur,)
            ).fetchone()
            if nxt_row is None:
                return cur
            nxt = str(nxt_row["new_key"])
            if nxt in visited:
                return None if nxt == normalized else cur
            visited.add(nxt)
            cur = nxt

    def rekeys(self) -> dict[str, str]:
        return _resolve_all_rekeys(self._load_rekey_map())

    def resolve_key(self, normalized: str) -> str | None:
        conn = self._conn()
        row = conn.execute("SELECT paper FROM papers WHERE paper = ?", (normalized,)).fetchone()
        if row is not None:
            return str(row["paper"])
        rekeyed = self.resolve_rekey(normalized)
        if rekeyed is not None:
            row = conn.execute("SELECT paper FROM papers WHERE paper = ?", (rekeyed,)).fetchone()
            if row is not None:
                return str(row["paper"])
        if normalized.isdigit() or is_local_key(normalized):
            return None
        row = conn.execute(
            "SELECT paper FROM papers WHERE lower(doi) = ? LIMIT 1", (normalized,)
        ).fetchone()
        if row is not None:
            return str(row["paper"])
        candidates = conn.execute(
            "SELECT paper, other_dois FROM papers WHERE other_dois IS NOT NULL AND other_dois LIKE ?",
            (f"%{normalized}%",),
        ).fetchall()
        for cand in candidates:
            aliases = [norm_doi(str(a)) for a in _parse_json_list(cand["other_dois"])]
            if normalized in aliases:
                return str(cand["paper"])
        return None

    def get_paper(self, canonical_key: str) -> Paper | None:
        conn = self._conn()
        paper_row = conn.execute(
            "SELECT * FROM papers WHERE paper = ?", (canonical_key,)
        ).fetchone()
        if paper_row is None:
            return None
        info_row = conn.execute(
            "SELECT * FROM paper_info WHERE paper = ?", (canonical_key,)
        ).fetchone()
        file_rows = conn.execute(
            "SELECT * FROM files WHERE paper = ? ORDER BY kind, name", (canonical_key,)
        ).fetchall()
        item_rows = conn.execute(
            "SELECT * FROM paper_items WHERE paper = ? ORDER BY item_id", (canonical_key,)
        ).fetchall()
        note_rows = (
            conn.execute(
                "SELECT kind, value, deleted FROM curation_notes WHERE paper = ?",
                (canonical_key,),
            ).fetchall()
            if self._has_curation_notes
            else ()
        )
        return _build_paper(
            dict(paper_row),
            dict(info_row) if info_row is not None else None,
            [dict(r) for r in file_rows],
            [dict(r) for r in item_rows],
            self._root,
            note_rows=[dict(r) for r in note_rows],
        )

    def list_papers(
        self,
        *,
        collection: str | None = None,
        tag: str | None = None,
        starred: bool | None = None,
    ) -> list[Paper]:
        col_norm = collection.strip().lower() if collection is not None else None
        tag_norm = tag.strip().lower() if tag is not None else None
        if (collection is not None and not col_norm) or (tag is not None and not tag_norm):
            return []
        if not self._has_curation_notes and (
            starred is True or col_norm is not None or tag_norm is not None
        ):
            return []

        clauses: list[str] = []
        params: list[Any] = []
        active_clause = "(cn.deleted IS NULL OR cn.deleted = 0)"
        if starred is True:
            clauses.append(
                f"EXISTS (SELECT 1 FROM curation_notes cn "
                f"WHERE cn.paper = papers.paper AND cn.kind = 'star' AND {active_clause})"
            )
        elif starred is False and self._has_curation_notes:
            clauses.append(
                f"NOT EXISTS (SELECT 1 FROM curation_notes cn "
                f"WHERE cn.paper = papers.paper AND cn.kind = 'star' AND {active_clause})"
            )
        if col_norm is not None:
            clauses.append(
                f"EXISTS (SELECT 1 FROM curation_notes cn "
                f"WHERE cn.paper = papers.paper AND cn.kind = 'collection' "
                f"AND lower(cn.value) = ? AND {active_clause})"
            )
            params.append(col_norm)
        if tag_norm is not None:
            clauses.append(
                f"EXISTS (SELECT 1 FROM curation_notes cn "
                f"WHERE cn.paper = papers.paper AND cn.kind = 'tag' "
                f"AND lower(cn.value) = ? AND {active_clause})"
            )
            params.append(tag_norm)

        where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = (
            self._conn()
            .execute(
                f"SELECT paper FROM papers{where_sql} ORDER BY paper",
                params,
            )
            .fetchall()
        )
        out: list[Paper] = []
        for row in rows:
            paper_obj = self.get_paper(str(row["paper"]))
            if paper_obj is not None:
                out.append(paper_obj)
        return out

    def lost_items(self, canonical_key: str | None) -> list[PaperItem]:
        conn = self._conn()
        if canonical_key is not None:
            rows = conn.execute(
                "SELECT * FROM paper_items WHERE paper = ? AND state = 'lost' ORDER BY item_id",
                (canonical_key,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM paper_items WHERE state = 'lost' ORDER BY paper, item_id"
            ).fetchall()
        return [_build_item(dict(r)) for r in rows]

    def search(self, query: str, limit: int) -> list[Paper]:
        conn = self._conn()
        sql = (
            "SELECT paper FROM papers_fts WHERE papers_fts MATCH ? "
            "ORDER BY bm25(papers_fts) LIMIT ?"
        )
        try:
            rows = conn.execute(sql, (query, limit)).fetchall()
        except sqlite3.OperationalError:
            safe = _fts5_safe_query(query)
            if not safe:
                return []
            rows = conn.execute(sql, (safe, limit)).fetchall()
        out: list[Paper] = []
        for row in rows:
            paper_obj = self.get_paper(str(row["paper"]))
            if paper_obj is not None:
                out.append(paper_obj)
        return out

    def close(self) -> None:
        self._closed = True
        with self._conns_lock:
            conns = list(self._conns)
            self._conns.clear()
        for conn in conns:
            conn.close()
        if hasattr(self._local, "conn"):
            delattr(self._local, "conn")


class PaperReader:
    """Thread-safe, lock-free read interface over a pinned release or ``catalog.sqlite``.

    Use :meth:`open` for a local store (with full files and Parquet/SQLite release snapshots)
    or :meth:`open_catalog` for metadata-only SQLite reads (such as LIMS).
    """

    def __init__(self, backend: _ReadBackend, root: Path | None) -> None:
        self._backend = backend
        self._root = root

    @classmethod
    def open(
        cls,
        root: Path | str | os.PathLike[str] | None = None,
        *,
        release_id: str | None = None,
    ) -> PaperReader:
        """Open a pinned immutable release under ``root`` for lock-free concurrent reads.

        Parameters
        ----------
        root : pathlib.Path or str, optional
            Store root directory; falls back to ``LABPAPER_ROOT`` or the XDG pointer.
        release_id : str, optional
            Specific release ID to pin; defaults to the active release in ``current/head.json``.

        Returns
        -------
        PaperReader
            Reader pinned to the resolved immutable release.

        Raises
        ------
        StoreNotConfiguredError
            If no store root is configured.
        NotAStoreError
            If ``root`` does not contain ``labpaper.toml``.
        StoreCorruptError
            If ``labpaper.toml``, ``current/head.json``, or the target release is missing or
            unreadable.
        """
        store_root = resolve_root(root)
        read_marker(store_root)
        resolved_id = release_id if release_id is not None else current_release_id(store_root)
        if resolved_id is None:
            raise StoreCorruptError(f"{store_root} has no active release in {CURRENT_HEAD}")
        rdir = release_dir(store_root, resolved_id)
        if not rdir.is_dir() or not MANIFEST.path(rdir).is_file():
            raise StoreCorruptError(
                f"release {resolved_id!r} at {rdir} is incomplete or missing manifest"
            )
        try:
            read_table(rdir, MANIFEST)
            papers_pq = PAPERS.path(rdir)
            if papers_pq.is_file():
                _ = pq.ParquetFile(papers_pq).metadata
        except (pa.ArrowInvalid, OSError) as exc:
            raise StoreCorruptError(f"corrupt Parquet release at {rdir}: {exc}") from exc

        catalog_path = rdir / CATALOG_FILENAME
        backend: _ReadBackend
        if catalog_path.is_file():
            backend = _SqliteBackend(catalog_path, store_root, expected_release=resolved_id)
        else:
            backend = _ParquetBackend(rdir, resolved_id, store_root)
        return cls(backend, store_root)

    @classmethod
    def open_catalog(
        cls,
        db_path: Path | str | os.PathLike[str],
        *,
        release_id: str | None = None,
    ) -> PaperReader:
        """Open a standalone read-only ``catalog.sqlite`` without Parquet or paper files.

        Parameters
        ----------
        db_path : pathlib.Path or str
            Path to an immutable ``catalog.sqlite`` file.
        release_id : str, optional
            Optional expected release ID to verify against ``meta.release_id``.

        Returns
        -------
        PaperReader
            Metadata-only reader backed by ``?mode=ro&immutable=1`` SQLite connections.
        """
        backend = _SqliteBackend(Path(db_path), root=None, expected_release=release_id)
        return cls(backend, root=None)

    @property
    def release_id(self) -> str:
        """Immutable release identifier pinned by this reader."""
        return self._backend.release_id

    @property
    def root(self) -> Path | None:
        """Local store root directory, or ``None`` for catalog-only readers."""
        return self._root

    def close(self) -> None:
        """Release any open read-only SQLite connections held by this reader."""
        self._backend.close()

    def __enter__(self) -> PaperReader:
        """Enter the reader context manager."""
        return self

    def __exit__(self, *exc: object) -> None:
        """Close the reader on context exit."""
        self.close()

    def _resolve(self, key: str) -> str | None:
        return self._backend.resolve_key(paper_key(key))

    def resolve_key(self, key: str) -> str | None:
        """Resolve a PMID, DOI, alias DOI, rekeyed key, or ``local:<ulid>`` to its canonical key."""
        return self._resolve(key)

    def resolve_rekey(self, key: str) -> str | None:
        """Follow ``paper_rekeys`` transitively from ``key``; return final key or ``None``."""
        return self._backend.resolve_rekey(paper_key(key))

    def rekeys(self) -> dict[str, str]:
        """Return a mapping of every ``old_key`` to its transitively resolved final key."""
        return self._backend.rekeys()

    def paper(self, key: str) -> Paper | None:
        """Look up one paper by PMID, DOI, alias DOI (``other_dois``), or ``local:<ulid>``."""
        canonical = self._resolve(key)
        if canonical is None:
            return None
        return self._backend.get_paper(canonical)

    def papers(self, keys: Iterable[str]) -> dict[str, Paper]:
        """Look up multiple papers cleanly.

        Keys in the returned mapping are normalized via :func:`labpaper.keys.paper_key`
        (matching the caller's input identifier even when resolved via a DOI alias); keys not
        present in the store are omitted.
        """
        out: dict[str, Paper] = {}
        for raw in keys:
            normalized = paper_key(raw)
            if normalized in out:
                continue
            canonical = self._backend.resolve_key(normalized)
            if canonical is None:
                continue
            found = self._backend.get_paper(canonical)
            if found is not None:
                out[normalized] = found
        return out

    def list_papers(
        self,
        *,
        collection: str | None = None,
        tag: str | None = None,
        starred: bool | None = None,
    ) -> list[Paper]:
        """Return papers sorted by canonical key, optionally filtered by curation facets."""
        return self._backend.list_papers(collection=collection, tag=tag, starred=starred)

    def starred_papers(self) -> list[Paper]:
        """Return all currently starred papers sorted by canonical key."""
        return self.list_papers(starred=True)

    def sections(self, key: str) -> list[tuple[str, str]]:
        """Extract ordered ``(section, text)`` pairs for ``key``, hiding XML/PDF priority.

        Prefers JATS XML over PDF and strips reference lists. Lazy-imports ``pymupdf`` only
        when XML is absent or yields no sections and a local PDF exists.
        """
        found = self.paper(key)
        if found is None or self._root is None:
            return []
        xml_file = next(
            (f for f in found.files if f.kind == "xml" and f.path and f.state != "superseded"),
            None,
        )
        if xml_file is not None:
            xml_sections = jats_sections(xml_file.read_bytes())
            if xml_sections:
                return xml_sections
        pdf_file = next(
            (f for f in found.files if f.kind == "pdf" and f.path and f.state != "superseded"),
            None,
        )
        if pdf_file is not None:
            return extract_sections(xml_bytes=None, pdf_bytes=pdf_file.read_bytes())
        return []

    def figures(self, key: str, *, include_superseded: bool = False) -> list[PaperFile]:
        """Return figure files attached to ``key`` (excluding superseded copies by default)."""
        found = self.paper(key)
        if found is None:
            return []
        return [
            f
            for f in found.files
            if f.kind == "figure" and (include_superseded or f.state != "superseded")
        ]

    def supplements(self, key: str, *, include_superseded: bool = False) -> list[PaperFile]:
        """Return supplement files attached to ``key`` (excluding superseded copies by default)."""
        found = self.paper(key)
        if found is None:
            return []
        return [
            f
            for f in found.files
            if f.kind == "supplement" and (include_superseded or f.state != "superseded")
        ]

    def lost_items(self, key: str | None = None) -> list[PaperItem]:
        """Return logical items in the ``lost`` state for ``key`` or across the whole store."""
        if key is None:
            return self._backend.lost_items(None)
        canonical = self._resolve(key)
        if canonical is None:
            return []
        return self._backend.lost_items(canonical)

    def search(self, query: str, *, limit: int = 20) -> list[Paper]:
        """Search papers by full text (FTS5 when backed by ``catalog.sqlite``)."""
        if not query.strip() or limit <= 0:
            return []
        return self._backend.search(query.strip(), limit)


def open_paper_store(
    root: Path | str | os.PathLike[str] | None = None,
    *,
    release_id: str | None = None,
) -> PaperReader:
    """Open the configured paper store as a lock-free :class:`PaperReader`."""
    return PaperReader.open(root, release_id=release_id)
