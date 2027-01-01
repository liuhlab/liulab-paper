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

from labpaper.catalog import CATALOG_FILENAME, open_catalog_connection
from labpaper.errors import StoreCorruptError
from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.paths import CURRENT_HEAD, read_marker, resolve_root
from labpaper.paths import PAPERS as PAPERS_DIR
from labpaper.schemas import FILES, MANIFEST, PAPER_INFO, PAPER_ITEMS, PAPERS, read_table
from labpaper.tables import current_release_id, open_plain, release_dir
from labpaper.text import extract_sections, jats_sections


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


def _validate_paper_relpath(rel_path: str) -> Path:
    if not rel_path or "\\" in rel_path or "\x00" in rel_path:
        raise StoreCorruptError(f"invalid stored file path: {rel_path!r}")
    rel = Path(rel_path)
    if rel.is_absolute() or ".." in rel.parts or len(rel.parts) < 2 or rel.parts[0] != PAPERS_DIR:
        raise StoreCorruptError(f"stored file path escapes {PAPERS_DIR}/: {rel_path!r}")
    return rel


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
        rel = _validate_paper_relpath(self.path)
        full = self._root / rel
        papers_root = (self._root / PAPERS_DIR).resolve()
        if not full.resolve().is_relative_to(papers_root):
            raise StoreCorruptError(f"stored file path escapes {PAPERS_DIR}/: {self.path!r}")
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


def _build_paper(
    paper_row: Mapping[str, Any],
    info_row: Mapping[str, Any] | None,
    file_rows: Iterable[Mapping[str, Any]],
    item_rows: Iterable[Mapping[str, Any]],
    root: Path | None,
) -> Paper:
    other_dois = tuple(
        norm_doi(str(d)) for d in _parse_json_list(paper_row.get("other_dois")) if d is not None
    )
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
    )


class _ReadBackend(Protocol):
    @property
    def release_id(self) -> str: ...

    def resolve_key(self, normalized: str) -> str | None: ...

    def get_paper(self, canonical_key: str) -> Paper | None: ...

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
        except (pa.ArrowInvalid, OSError) as exc:
            raise StoreCorruptError(f"failed reading Parquet release at {rdir}: {exc}") from exc

        info_by_key = {str(r["paper"]): r for r in info_rows}
        files_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in file_rows:
            files_by_key.setdefault(str(row["paper"]), []).append(row)
        items_by_key: dict[str, list[dict[str, Any]]] = {}
        for row in item_rows:
            items_by_key.setdefault(str(row["paper"]), []).append(row)

        self._papers: dict[str, Paper] = {}
        self._doi_index: dict[str, str] = {}
        self._search_corpus: list[tuple[str, str]] = []

        for row in paper_rows:
            pkey = str(row["paper"])
            paper_obj = _build_paper(
                row,
                info_by_key.get(pkey),
                files_by_key.get(pkey, ()),
                items_by_key.get(pkey, ()),
                root,
            )
            self._papers[pkey] = paper_obj
            if paper_obj.doi:
                self._doi_index.setdefault(norm_doi(paper_obj.doi), pkey)
            for alias in paper_obj.other_dois:
                self._doi_index.setdefault(alias, pkey)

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
        if normalized.isdigit() or is_local_key(normalized):
            return None
        return self._doi_index.get(normalized)

    def get_paper(self, canonical_key: str) -> Paper | None:
        return self._papers.get(canonical_key)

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
        except sqlite3.DatabaseError as exc:
            self.close()
            raise StoreCorruptError(f"invalid catalog database {self._db_path}: {exc}") from exc
        if meta is None or not meta["release_id"]:
            self.close()
            raise StoreCorruptError(f"catalog database {self._db_path} is missing meta.release_id")
        self._release_id = str(meta["release_id"])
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

    def resolve_key(self, normalized: str) -> str | None:
        conn = self._conn()
        row = conn.execute("SELECT paper FROM papers WHERE paper = ?", (normalized,)).fetchone()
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
        return _build_paper(
            dict(paper_row),
            dict(info_row) if info_row is not None else None,
            [dict(r) for r in file_rows],
            [dict(r) for r in item_rows],
            self._root,
        )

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
