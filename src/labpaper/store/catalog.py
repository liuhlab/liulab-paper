"""Read-only SQLite FTS5 catalog builder and connection helper."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import urllib.parse
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from labpaper.errors import StoreCorruptError
from labpaper.store.layout import temp_beside, utc_stamp
from labpaper.store.schemas import (
    AUTHORS_T1,
    CURATED_AUTHOR_LINKS,
    CURATED_AUTHORS,
    CURATION_NOTES,
    FILES,
    PAPER_AUTHORS,
    PAPER_INFO,
    PAPER_ITEM_FILES,
    PAPER_ITEMS,
    PAPER_REKEYS,
    PAPER_SOURCES,
    PAPERS,
    TableSpec,
)

#: Default catalog SQLite filename stored inside each immutable release directory.
CATALOG_FILENAME = "catalog.sqlite"

_CATALOG_BATCH_SIZE = 10_000

#: Canonical tables mirrored into ``catalog.sqlite`` (12 of the 13 release data tables).
#: Both job-internal ``attempts`` and append-only operational ``curation_audit`` stay
#: Parquet-only out of ``catalog.sqlite`` by design (ADR-0002).
CATALOG_TABLES: tuple[TableSpec, ...] = (
    PAPERS,
    PAPER_INFO,
    FILES,
    PAPER_ITEMS,
    PAPER_ITEM_FILES,
    PAPER_SOURCES,
    AUTHORS_T1,
    PAPER_AUTHORS,
    CURATED_AUTHORS,
    CURATED_AUTHOR_LINKS,
    CURATION_NOTES,
    PAPER_REKEYS,
)

_INDEX_DDL: tuple[str, ...] = (
    "CREATE INDEX idx_files_paper_kind_state ON files(paper, kind, state)",
    "CREATE INDEX idx_paper_items_paper_state ON paper_items(paper, state)",
    "CREATE INDEX idx_paper_sources_paper_source_type ON paper_sources(paper, source_type)",
    "CREATE INDEX idx_papers_doi ON papers(doi)",
    "CREATE INDEX idx_paper_authors_paper ON paper_authors(paper)",
    "CREATE INDEX idx_curation_notes_paper ON curation_notes(paper)",
    "CREATE INDEX idx_curation_notes_kind_deleted ON curation_notes(kind, deleted, paper)",
    "CREATE INDEX idx_paper_rekeys_new_key ON paper_rekeys(new_key)",
)


def _sqlite_type(arrow_type: pa.DataType) -> str:
    if pa.types.is_integer(arrow_type) or pa.types.is_boolean(arrow_type):
        return "INTEGER"
    if pa.types.is_floating(arrow_type):
        return "REAL"
    return "TEXT"


def _create_table_sql(spec: TableSpec) -> str:
    cols: list[str] = []
    for field in spec.schema:
        col_type = _sqlite_type(field.type)
        null_clause = " NOT NULL" if not field.nullable else ""
        cols.append(f'"{field.name}" {col_type}{null_clause}')
    if spec.key:
        pk = ", ".join(f'"{k}"' for k in spec.key)
        cols.append(f"PRIMARY KEY ({pk})")
    return f'CREATE TABLE "{spec.name}" ({", ".join(cols)})'


def _encode_value(value: Any) -> str | int | float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if isinstance(value, (int, float, str)):
        return value
    return str(value)


def _authors_text(authors_json: str | None, byline_names: Sequence[str]) -> str:
    names: list[str] = []
    seen: set[str] = set()
    if authors_json:
        parsed = json.loads(authors_json)
        if isinstance(parsed, list):
            for entry in parsed:
                name = str(entry.get("name") or "").strip() if isinstance(entry, Mapping) else ""
                if name and name not in seen:
                    seen.add(name)
                    names.append(name)
    for raw_name in byline_names:
        name = raw_name.strip()
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return "; ".join(names)


def _populate_papers_fts(conn: sqlite3.Connection) -> None:
    paper_cur = conn.execute(
        "SELECT p.paper, p.pmid, p.doi, p.pmcid, "
        "i.pmid, i.doi, i.pmcid, i.title, i.abstract, i.journal, i.authors "
        "FROM papers p "
        "LEFT JOIN paper_info i ON i.paper = p.paper "
        "ORDER BY p.paper"
    )
    author_cur = conn.execute(
        "SELECT paper, display_name FROM paper_authors ORDER BY paper, position"
    )
    insert_cur = conn.cursor()
    insert_fts_sql = (
        "INSERT INTO papers_fts "
        "(paper, title, abstract, journal, doi, pmid, pmcid, authors_text) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
    )
    try:
        next_author = author_cur.fetchone()
        while True:
            chunk = paper_cur.fetchmany(_CATALOG_BATCH_SIZE)
            if not chunk:
                break
            fts_rows: list[tuple[str, str, str, str, str, str, str, str]] = []
            for (
                pkey,
                p_pmid,
                p_doi,
                p_pmcid,
                i_pmid,
                i_doi,
                i_pmcid,
                i_title,
                i_abstract,
                i_journal,
                i_authors_json,
            ) in chunk:
                while next_author is not None and next_author[0] < pkey:
                    next_author = author_cur.fetchone()
                byline_names: list[str] = []
                while next_author is not None and next_author[0] == pkey:
                    if next_author[1]:
                        byline_names.append(str(next_author[1]))
                    next_author = author_cur.fetchone()
                pmid_val = p_pmid if p_pmid is not None else i_pmid
                doi_val = p_doi or i_doi
                pmcid_val = p_pmcid or i_pmcid
                fts_rows.append(
                    (
                        pkey,
                        str(i_title or ""),
                        str(i_abstract or ""),
                        str(i_journal or ""),
                        str(doi_val or ""),
                        str(pmid_val) if pmid_val is not None else "",
                        str(pmcid_val or ""),
                        _authors_text(i_authors_json, byline_names),
                    )
                )
            insert_cur.executemany(insert_fts_sql, fts_rows)
    finally:
        paper_cur.close()
        author_cur.close()
        insert_cur.close()


def build_catalog(
    release_dir: Path,
    out_path: Path | None = None,
    *,
    release_id: str | None = None,
) -> Path:
    """Build a self-contained read-only FTS5 ``catalog.sqlite`` from a release directory.

    Streams canonical Parquet tables one at a time from ``release_dir`` (omitting job-internal
    ``attempts`` and operational ``curation_audit``), populates ``meta``, all catalog tables,
    secondary indexes, and the ``papers_fts`` FTS5 virtual table, and swaps the file into
    place atomically.

    Parameters
    ----------
    release_dir : pathlib.Path
        Immutable release directory containing canonical Parquet files.
    out_path : pathlib.Path, optional
        Output SQLite file path (defaults to ``release_dir / "catalog.sqlite"``).
    release_id : str, optional
        Release identifier stored in ``meta.release_id`` (defaults to ``release_dir.name``).

    Returns
    -------
    pathlib.Path
        Path to the created SQLite catalog file.

    Raises
    ------
    StoreCorruptError
        If ``release_dir`` does not exist or a Parquet table cannot be read.
    """
    rdir = Path(release_dir)
    if not rdir.is_dir():
        raise StoreCorruptError(f"release directory does not exist: {rdir}")

    dest = Path(out_path) if out_path is not None else rdir / CATALOG_FILENAME
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(dest, "sqlite")
    tmp.unlink(missing_ok=True)

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(tmp)
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=FILE")
        conn.execute("PRAGMA cache_size=-32000")
        conn.execute("CREATE TABLE meta (release_id TEXT NOT NULL, created_at TEXT NOT NULL)")
        conn.execute(
            "INSERT INTO meta (release_id, created_at) VALUES (?, ?)",
            (release_id or rdir.name, utc_stamp()),
        )

        for spec in CATALOG_TABLES:
            conn.execute(_create_table_sql(spec))
            parquet_path = spec.path(rdir)
            if not parquet_path.is_file():
                continue
            col_names = spec.schema.names
            col_sql = ", ".join(f'"{c}"' for c in col_names)
            placeholders = ", ".join("?" for _ in col_names)
            insert_sql = f'INSERT INTO "{spec.name}" ({col_sql}) VALUES ({placeholders})'
            try:
                pf = pq.ParquetFile(parquet_path)
                available = set(pf.schema_arrow.names)
                read_cols = [c for c in col_names if c in available]
                if not read_cols:
                    continue
                for batch in pf.iter_batches(
                    batch_size=_CATALOG_BATCH_SIZE,
                    columns=read_cols,
                    use_threads=False,
                ):
                    rows = batch.to_pylist()
                    if not rows:
                        continue
                    payload = [
                        tuple(_encode_value(row.get(col)) for col in col_names) for row in rows
                    ]
                    conn.executemany(insert_sql, payload)
                pa.default_memory_pool().release_unused()
            except (pa.ArrowInvalid, OSError, sqlite3.DatabaseError) as exc:
                raise StoreCorruptError(
                    f"failed reading {spec.name}.parquet from {rdir}: {exc}"
                ) from exc

        for ddl in _INDEX_DDL:
            conn.execute(ddl)

        conn.execute(
            "CREATE VIRTUAL TABLE papers_fts USING fts5("
            "paper, title, abstract, journal, doi, pmid, pmcid, authors_text)"
        )
        _populate_papers_fts(conn)

        conn.commit()
        conn.close()
        conn = None
        tmp.replace(dest)
    finally:
        if conn is not None:
            conn.close()
        tmp.unlink(missing_ok=True)

    return dest


def open_catalog_connection(db_path: Path) -> sqlite3.Connection:
    """Open ``catalog.sqlite`` strictly read-only with ``?mode=ro&immutable=1``.

    Safe for multi-threaded readers (such as LIMS Gunicorn workers) when used on an
    atomically replaced immutable catalog file.

    Parameters
    ----------
    db_path : pathlib.Path
        Path to an existing ``catalog.sqlite`` file.

    Returns
    -------
    sqlite3.Connection
        Read-only immutable SQLite connection with ``sqlite3.Row`` row factory.

    Raises
    ------
    StoreCorruptError
        If ``db_path`` does not exist or cannot be opened as a SQLite database.
    """
    resolved = Path(db_path).resolve()
    if not resolved.is_file():
        raise StoreCorruptError(f"catalog database does not exist: {resolved}")
    uri = f"file:{urllib.parse.quote(str(resolved))}?mode=ro&immutable=1"
    try:
        conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
    except sqlite3.DatabaseError as exc:
        raise StoreCorruptError(f"cannot open catalog database {resolved}: {exc}") from exc
    conn.row_factory = sqlite3.Row
    return conn
