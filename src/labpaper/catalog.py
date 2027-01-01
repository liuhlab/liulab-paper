"""Read-only SQLite FTS5 catalog builder and connection helper."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from labpaper.errors import StoreCorruptError
from labpaper.paths import temp_beside, utc_stamp
from labpaper.schemas import (
    AUTHORS_T1,
    CURATED_AUTHOR_LINKS,
    CURATED_AUTHORS,
    CURATION_NOTES,
    FILES,
    PAPER_AUTHORS,
    PAPER_INFO,
    PAPER_ITEM_FILES,
    PAPER_ITEMS,
    PAPER_SOURCES,
    PAPERS,
    TableSpec,
    read_table,
)

#: Default catalog SQLite filename stored inside each immutable release directory.
CATALOG_FILENAME = "catalog.sqlite"

#: Canonical tables mirrored into ``catalog.sqlite`` (omitting job-internal ``attempts``).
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
)

_INDEX_DDL: tuple[str, ...] = (
    "CREATE INDEX idx_files_paper_kind_state ON files(paper, kind, state)",
    "CREATE INDEX idx_paper_items_paper_state ON paper_items(paper, state)",
    "CREATE INDEX idx_paper_sources_paper_source_type ON paper_sources(paper, source_type)",
    "CREATE INDEX idx_papers_doi ON papers(doi)",
    "CREATE INDEX idx_paper_authors_paper ON paper_authors(paper)",
    "CREATE INDEX idx_curation_notes_paper ON curation_notes(paper)",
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


def _authors_text(
    info_row: Mapping[str, Any] | None,
    byline_rows: list[Mapping[str, Any]],
) -> str:
    names: list[str] = []
    seen: set[str] = set()
    if info_row is not None:
        for entry in info_row.get("authors") or ():
            name = str(entry.get("name") or "").strip() if isinstance(entry, Mapping) else ""
            if name and name not in seen:
                seen.add(name)
                names.append(name)
    for row in byline_rows:
        name = str(row.get("display_name") or "").strip()
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return "; ".join(names)


def build_catalog(release_dir: Path, out_path: Path | None = None) -> Path:
    """Build a self-contained read-only FTS5 ``catalog.sqlite`` from a release directory.

    Reads the canonical Parquet tables from ``release_dir`` (omitting job-internal
    ``attempts``), populates ``meta``, all catalog tables, the ``papers_fts`` FTS5 virtual
    table, and secondary indexes, and swaps the file into place atomically.

    Parameters
    ----------
    release_dir : pathlib.Path
        Immutable release directory containing canonical Parquet files.
    out_path : pathlib.Path, optional
        Output SQLite file path (defaults to ``release_dir / "catalog.sqlite"``).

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

    loaded: dict[str, list[dict[str, Any]]] = {}
    for spec in CATALOG_TABLES:
        try:
            loaded[spec.name] = read_table(rdir, spec)
        except (pa.ArrowInvalid, OSError) as exc:
            raise StoreCorruptError(
                f"failed reading {spec.name}.parquet from {rdir}: {exc}"
            ) from exc

    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(tmp)
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("CREATE TABLE meta (release_id TEXT NOT NULL, created_at TEXT NOT NULL)")
        conn.execute(
            "INSERT INTO meta (release_id, created_at) VALUES (?, ?)",
            (rdir.name, utc_stamp()),
        )

        for spec in CATALOG_TABLES:
            conn.execute(_create_table_sql(spec))
            rows = loaded[spec.name]
            if not rows:
                continue
            col_names = spec.schema.names
            col_sql = ", ".join(f'"{c}"' for c in col_names)
            placeholders = ", ".join("?" for _ in col_names)
            insert_sql = f'INSERT INTO "{spec.name}" ({col_sql}) VALUES ({placeholders})'
            payload = [tuple(_encode_value(row.get(col)) for col in col_names) for row in rows]
            conn.executemany(insert_sql, payload)

        conn.execute(
            "CREATE VIRTUAL TABLE papers_fts USING fts5("
            "paper, title, abstract, journal, doi, pmid, pmcid, authors_text)"
        )

        info_by_paper: dict[str, dict[str, Any]] = {r["paper"]: r for r in loaded["paper_info"]}
        bylines_by_paper: dict[str, list[Mapping[str, Any]]] = {}
        for row in loaded["paper_authors"]:
            bylines_by_paper.setdefault(str(row["paper"]), []).append(row)

        fts_rows: list[tuple[str, str, str, str, str, str, str, str]] = []
        for paper_row in loaded["papers"]:
            pkey = str(paper_row["paper"])
            info = info_by_paper.get(pkey)
            pmid_val = paper_row.get("pmid")
            if pmid_val is None and info is not None:
                pmid_val = info.get("pmid")
            doi_val = paper_row.get("doi") or (info.get("doi") if info else None)
            pmcid_val = paper_row.get("pmcid") or (info.get("pmcid") if info else None)
            fts_rows.append(
                (
                    pkey,
                    str(info.get("title") or "") if info else "",
                    str(info.get("abstract") or "") if info else "",
                    str(info.get("journal") or "") if info else "",
                    str(doi_val or ""),
                    str(pmid_val) if pmid_val is not None else "",
                    str(pmcid_val or ""),
                    _authors_text(info, bylines_by_paper.get(pkey, [])),
                )
            )
        if fts_rows:
            conn.executemany(
                "INSERT INTO papers_fts "
                "(paper, title, abstract, journal, doi, pmid, pmcid, authors_text) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                fts_rows,
            )

        for ddl in _INDEX_DDL:
            conn.execute(ddl)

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
