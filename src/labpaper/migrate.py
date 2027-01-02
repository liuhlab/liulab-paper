"""Zero-redownload in-place migration from legacy ``liulab-data`` paper stores."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import tomllib
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from labpaper._gcs import GcsBackend, GoogleCloudStorageBackend, PreconditionFailedError
from labpaper.catalog import CATALOG_FILENAME, build_catalog
from labpaper.errors import LabPaperError
from labpaper.keys import norm_doi, paper_key
from labpaper.paths import (
    CURRENT_HEAD,
    FORMAT_VERSION,
    MARKER,
    RELEASES,
    atomic_create,
    read_marker,
    utc_stamp,
)
from labpaper.pubmed import normalize_orcid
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
    ROW_GROUP_ROWS,
    TableSpec,
    whole_row,
    write_table,
    write_table_with_digest,
)

#: Legacy store marker filename created by ``liulab-data``.
LEGACY_MARKER = "labdata-papers.toml"

#: Legacy copy record tracking paper files copied to GCS.
LEGACY_COPY_RECORD = ".copied-files.parquet"

#: Legacy root Parquet tables required for migration.
LEGACY_REQUIRED_TABLES: tuple[str, ...] = (
    "papers.parquet",
    "paper_info.parquet",
    "files.parquet",
)

#: Legacy root Parquet table migrated when present.
LEGACY_ATTEMPTS_TABLE = "attempts.parquet"

_MIGRATE_BATCH_SIZE = 20_000
_DIGEST_CHUNK_SIZE = 1_048_576
_EMPTY_CANONICAL_TABLES: tuple[TableSpec, ...] = (
    PAPER_ITEMS,
    PAPER_ITEM_FILES,
    CURATED_AUTHORS,
    CURATED_AUTHOR_LINKS,
    CURATION_NOTES,
    CURATION_AUDIT,
)


class MigrationError(LabPaperError):
    """Raised when legacy store validation fails or migration refuses to overwrite state."""


@dataclass(frozen=True, slots=True)
class MigrationReport:
    """Summary returned by :func:`migrate_local` and :func:`migrate_gcs`."""

    release_id: str
    papers_migrated: int
    files_verified: int
    paper_sources_backfilled: int
    authors_t1_backfilled: int
    paper_authors_backfilled: int
    copied_files_checked: int
    mode: str


@dataclass(frozen=True, slots=True)
class _MigrationStats:
    papers_migrated: int
    files_verified: int
    paper_sources_backfilled: int
    authors_t1_backfilled: int
    paper_authors_backfilled: int
    copied_files_checked: int
    status_tallies: dict[str, dict[str, int]]


def _default_release_id(today: dt.date | None = None) -> str:
    now = dt.datetime.now(dt.UTC)
    if today is not None:
        stamp = f"{today.strftime('%Y%m%d')}T{now.strftime('%H%M%SZ')}"
    else:
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{os.urandom(3).hex()}"


def _validate_release_id(release_id: str) -> str:
    cleaned = release_id.strip()
    if (
        not cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or ".." in cleaned
        or "\x00" in cleaned
        or cleaned.startswith(".")
    ):
        raise MigrationError(f"invalid release_id: {release_id!r}")
    return cleaned


def _validate_legacy_marker(raw: bytes, source_label: str) -> dict[str, Any]:
    try:
        parsed = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise MigrationError(f"{source_label} is not valid TOML: {exc}") from exc
    if not isinstance(parsed, dict):
        raise MigrationError(f"{source_label} must decode to a TOML table")
    return parsed


def _file_size_and_sha256(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_DIGEST_CHUNK_SIZE):
            digest.update(chunk)
            total += len(chunk)
    return total, digest.hexdigest()


def _iter_parquet_batches(
    path: Path,
    *,
    columns: list[str] | None = None,
) -> Iterator[list[dict[str, Any]]]:
    try:
        pf = pq.ParquetFile(path)
        read_cols = columns
        if columns is not None:
            available = set(pf.schema_arrow.names)
            read_cols = [c for c in columns if c in available]
            if not read_cols:
                return
        for batch in pf.iter_batches(
            batch_size=_MIGRATE_BATCH_SIZE,
            columns=read_cols,
            use_threads=False,
        ):
            rows = batch.to_pylist()
            if rows:
                yield rows
    except (pa.ArrowInvalid, OSError) as exc:
        raise MigrationError(f"failed reading legacy Parquet file {path.name}: {exc}") from exc


def _verify_copied_files_streaming(
    files_path: Path,
    copied_path: Path | None,
) -> tuple[int, int]:
    with tempfile.TemporaryDirectory(prefix="labpaper-verify-") as tmp_dir:
        db_path = Path(tmp_dir) / "verify.sqlite"
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("PRAGMA journal_mode=OFF")
            conn.execute("PRAGMA synchronous=OFF")
            conn.execute("PRAGMA temp_store=FILE")
            conn.execute("PRAGMA cache_size=-16000")
            conn.execute(
                "CREATE TABLE held ("
                "path TEXT PRIMARY KEY, "
                "md5 TEXT, "
                "size INTEGER, "
                "conflict INTEGER NOT NULL DEFAULT 0"
                ") WITHOUT ROWID"
            )
            insert_held = (
                "INSERT INTO held (path, md5, size) VALUES (?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET conflict = 1 "
                "WHERE held.md5 IS NOT excluded.md5 OR held.size IS NOT excluded.size"
            )
            for batch in _iter_parquet_batches(files_path, columns=["path", "size", "md5"]):
                payload: list[tuple[str, str | None, int | None]] = []
                for row in batch:
                    raw_path = row.get("path")
                    if not raw_path:
                        continue
                    size_val = int(row["size"]) if row.get("size") is not None else None
                    md5_val = str(row["md5"]) if row.get("md5") is not None else None
                    payload.append((str(raw_path), md5_val, size_val))
                if payload:
                    conn.executemany(insert_held, payload)

            conflict_row = conn.execute(
                "SELECT path FROM held WHERE conflict = 1 ORDER BY path LIMIT 1"
            ).fetchone()
            if conflict_row is not None:
                raise MigrationError(
                    f"conflicting duplicate path in files.parquet: {conflict_row[0]!r}"
                )

            held_count = int(conn.execute("SELECT COUNT(*) FROM held").fetchone()[0])
            if copied_path is None:
                return held_count, 0

            conn.execute(
                "CREATE TABLE copied ("
                "path TEXT PRIMARY KEY, "
                "md5 TEXT, "
                "size INTEGER, "
                "conflict INTEGER NOT NULL DEFAULT 0"
                ") WITHOUT ROWID"
            )
            insert_copied = (
                "INSERT INTO copied (path, md5, size) VALUES (?, ?, ?) "
                "ON CONFLICT(path) DO UPDATE SET conflict = 1 "
                "WHERE copied.md5 IS NOT excluded.md5 OR copied.size IS NOT excluded.size"
            )
            for batch in _iter_parquet_batches(copied_path, columns=["path", "size", "md5"]):
                payload = []
                for row in batch:
                    raw_path = row.get("path")
                    if not raw_path:
                        continue
                    rel_path = str(raw_path)
                    # Top-level legacy STATE files (no '/') store (None, None, None) and are excluded.
                    if "/" not in rel_path:
                        continue
                    size_val = int(row["size"]) if row.get("size") is not None else None
                    md5_val = str(row["md5"]) if row.get("md5") is not None else None
                    payload.append((rel_path, md5_val, size_val))
                if payload:
                    conn.executemany(insert_copied, payload)

            copied_conflict = conn.execute(
                "SELECT path FROM copied WHERE conflict = 1 ORDER BY path LIMIT 1"
            ).fetchone()
            if copied_conflict is not None:
                raise MigrationError(
                    f"conflicting duplicate paper path in {LEGACY_COPY_RECORD}: "
                    f"{copied_conflict[0]!r}"
                )

            copied_count = int(conn.execute("SELECT COUNT(*) FROM copied").fetchone()[0])
            missing_count, first_missing = conn.execute(
                "SELECT COUNT(*), MIN(h.path) "
                "FROM held h LEFT JOIN copied c ON c.path = h.path "
                "WHERE c.path IS NULL"
            ).fetchone()
            extra_count, first_extra = conn.execute(
                "SELECT COUNT(*), MIN(c.path) "
                "FROM copied c LEFT JOIN held h ON h.path = c.path "
                "WHERE h.path IS NULL"
            ).fetchone()
            if held_count != copied_count or missing_count or extra_count:
                sample_missing = (
                    f" (e.g. missing {first_missing!r})" if first_missing is not None else ""
                )
                sample_extra = f" (e.g. extra {first_extra!r})" if first_extra is not None else ""
                raise MigrationError(
                    f"paper file count mismatch between files.parquet ({held_count}) "
                    f"and {LEGACY_COPY_RECORD} ({copied_count}): "
                    f"{missing_count} missing, {extra_count} extra"
                    f"{sample_missing}{sample_extra}"
                )

            mismatch_count, first_mismatch = conn.execute(
                "SELECT COUNT(*), MIN(h.path) "
                "FROM held h JOIN copied c ON c.path = h.path "
                "WHERE h.md5 IS NOT c.md5 OR h.size IS NOT c.size"
            ).fetchone()
            if mismatch_count:
                raise MigrationError(
                    f"checksum/size mismatch between files.parquet and {LEGACY_COPY_RECORD} "
                    f"on {mismatch_count} paper file(s) (e.g. {first_mismatch!r})"
                )

            return held_count, copied_count
        finally:
            conn.close()


class _StreamingTableWriter:
    """Validate and stream canonical Parquet rows in ``ROW_GROUP_ROWS`` chunks."""

    def __init__(self, directory: Path, spec: TableSpec) -> None:
        self._spec = spec
        self._required = spec.required_columns
        self._allowed = spec.allowed or {}
        directory.mkdir(parents=True, exist_ok=True)
        self._path = spec.path(directory)
        self._writer: pq.ParquetWriter | None = pq.ParquetWriter(
            self._path,
            spec.schema,
            compression="zstd",
            compression_level=3,
        )
        self._buffer: list[dict[str, Any]] = []
        self._rows = 0

    def append(self, row: dict[str, Any]) -> None:
        for col in self._required:
            if row.get(col) is None or row.get(col) == "":
                raise MigrationError(
                    f"canonical schema validation failed: "
                    f"{self._spec.name}: missing required column {col!r} in {dict(row)}"
                )
        for col, values in self._allowed.items():
            val = row.get(col)
            if val is not None and val not in values:
                raise MigrationError(
                    f"canonical schema validation failed: "
                    f"{self._spec.name}: {col} {val!r} is not one of {values}"
                )
        self._buffer.append(row)
        self._rows += 1
        if len(self._buffer) >= ROW_GROUP_ROWS:
            self._flush()

    def _flush(self) -> None:
        if not self._buffer or self._writer is None:
            return
        try:
            table = pa.Table.from_pylist(self._buffer, schema=self._spec.schema)
        except (pa.ArrowInvalid, pa.ArrowTypeError, ValueError) as exc:
            raise MigrationError(f"canonical schema validation failed: {exc}") from exc
        self._writer.write_table(table, row_group_size=ROW_GROUP_ROWS)
        self._buffer.clear()

    def finish(self) -> dict[str, Any]:
        if self._writer is not None:
            try:
                if self._buffer:
                    self._flush()
                elif self._rows == 0:
                    empty = pa.Table.from_pylist([], schema=self._spec.schema)
                    self._writer.write_table(empty)
            finally:
                self._writer.close()
                self._writer = None
        pa.default_memory_pool().release_unused()
        byte_size, digest = _file_size_and_sha256(self._path)
        return {
            "table": self._spec.name,
            "filename": self._path.name,
            "rows": self._rows,
            "bytes": byte_size,
            "sha256": digest,
        }

    def abort(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None
        self._buffer.clear()


def _author_position_label(pos: int, total: int) -> str:
    if pos == 1 or total <= 1:
        return "first"
    if pos == total:
        return "last"
    return "middle"


def _legacy_file_state(row: Mapping[str, Any]) -> str:
    if row.get("path"):
        return "held"
    if row.get("gone") is not None or not row.get("url"):
        return "declared_unavailable"
    return "cataloged_deferred"


def _stream_papers_and_sources(
    legacy_papers_path: Path,
    release_dir: Path,
    *,
    today: dt.date,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, int]]]:
    papers_writer = _StreamingTableWriter(release_dir, PAPERS)
    sources_writer = _StreamingTableWriter(release_dir, PAPER_SOURCES)
    counts: dict[str, dict[str, int]] = {}
    try:
        for batch in _iter_parquet_batches(legacy_papers_path):
            for raw in batch:
                pkey = paper_key(str(raw["paper"]))
                raw_doi = raw.get("doi")
                raw_other = raw.get("other_dois")
                normalized_other = (
                    sorted({norm_doi(str(d)) for d in raw_other if d}) if raw_other else None
                )
                status_val = raw.get("status")
                reason_val = raw.get("reason")
                bucket = counts.setdefault(str(status_val or ""), {})
                rkey = str(reason_val or "")
                bucket[rkey] = bucket.get(rkey, 0) + 1

                papers_writer.append(
                    whole_row(
                        PAPERS,
                        {
                            "paper": pkey,
                            "pmid": raw.get("pmid"),
                            "pmcid": raw.get("pmcid"),
                            "doi": norm_doi(str(raw_doi)) if raw_doi else None,
                            "other_dois": normalized_other,
                            "openalex": raw.get("openalex"),
                            "published": raw.get("published"),
                            "status": status_val,
                            "reason": reason_val,
                            "xml_tier": raw.get("xml_tier"),
                            "pdf_tier": raw.get("pdf_tier"),
                            "added": raw.get("added"),
                            "looked_up": raw.get("looked_up"),
                            "work_type": raw.get("work_type"),
                            "openalex_pdf": raw.get("openalex_pdf"),
                            "host_pdf_urls": raw.get("host_pdf_urls"),
                            "retracted": raw.get("retracted"),
                            "priority": False,
                        },
                    )
                )
                sources_writer.append(
                    whole_row(
                        PAPER_SOURCES,
                        {
                            "paper": pkey,
                            "source_type": "geo_link",
                            "source_id": "legacy:liulab-data",
                            "active": True,
                            "added": raw.get("added") or today,
                            "added_by": "migrate-from-labdata",
                            "note": "migrated from legacy liulab-data store",
                        },
                    )
                )
        papers_meta = papers_writer.finish()
        sources_meta = sources_writer.finish()
    except BaseException:
        papers_writer.abort()
        sources_writer.abort()
        raise
    tallies = {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}
    return papers_meta, sources_meta, tallies


def _stream_info_and_authors(
    legacy_info_path: Path,
    release_dir: Path,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    info_writer = _StreamingTableWriter(release_dir, PAPER_INFO)
    paper_authors_writer = _StreamingTableWriter(release_dir, PAPER_AUTHORS)
    authors_t1_by_key: dict[str, dict[str, Any]] = {}
    try:
        for batch in _iter_parquet_batches(legacy_info_path):
            for raw in batch:
                pkey = paper_key(str(raw["paper"]))
                raw_doi = raw.get("doi")
                info_writer.append(
                    whole_row(
                        PAPER_INFO,
                        {
                            "paper": pkey,
                            "pmid": raw.get("pmid"),
                            "pmcid": raw.get("pmcid"),
                            "doi": norm_doi(str(raw_doi)) if raw_doi else None,
                            "title": raw.get("title"),
                            "journal": raw.get("journal"),
                            "published": raw.get("published"),
                            "authors": raw.get("authors"),
                            "abstract": raw.get("abstract"),
                            "publication_type": raw.get("publication_type"),
                        },
                    )
                )

                named_authors: list[tuple[str, list[str], str | None]] = []
                for entry in raw.get("authors") or ():
                    if not isinstance(entry, Mapping):
                        continue
                    name = str(entry.get("name") or "").strip()
                    if not name:
                        continue
                    affs = [str(a) for a in (entry.get("affiliations") or ()) if a]
                    norm_orc = normalize_orcid(entry.get("orcid"))
                    named_authors.append((name, affs, norm_orc))

                total_authors = len(named_authors)
                for pos, (name, affs, norm_orc) in enumerate(named_authors, start=1):
                    author_key: str | None = None
                    if norm_orc is not None:
                        author_key = f"orcid:{norm_orc}"
                        authors_t1_by_key.setdefault(
                            author_key,
                            whole_row(
                                AUTHORS_T1,
                                {
                                    "author_key": author_key,
                                    "openalex_id": None,
                                    "orcid": norm_orc,
                                    "display_name": name,
                                    "last_known_institutions": None,
                                    "hydrated_at": None,
                                },
                            ),
                        )
                    paper_authors_writer.append(
                        whole_row(
                            PAPER_AUTHORS,
                            {
                                "paper": pkey,
                                "position": pos,
                                "author_key": author_key,
                                "display_name": name,
                                "orcid": norm_orc,
                                "raw_orcid": norm_orc,
                                "author_position": _author_position_label(pos, total_authors),
                                "is_corresponding": None,
                                "equal_contrib": None,
                                "institutions": None,
                                "institution_rors": None,
                                "raw_affiliations": affs,
                                "source": "legacy_paper_info",
                            },
                        )
                    )
        info_meta = info_writer.finish()
        paper_authors_meta = paper_authors_writer.finish()
    except BaseException:
        info_writer.abort()
        paper_authors_writer.abort()
        raise

    try:
        written, byte_size, digest = write_table_with_digest(
            release_dir, AUTHORS_T1, authors_t1_by_key.values(), atomic=False
        )
    except ValueError as exc:
        raise MigrationError(f"canonical schema validation failed: {exc}") from exc
    authors_t1_meta = {
        "table": AUTHORS_T1.name,
        "filename": written.name,
        "rows": len(authors_t1_by_key),
        "bytes": byte_size,
        "sha256": digest,
    }
    return info_meta, paper_authors_meta, authors_t1_meta


def _stream_files(legacy_files_path: Path, release_dir: Path) -> dict[str, Any]:
    files_writer = _StreamingTableWriter(release_dir, FILES)
    try:
        for batch in _iter_parquet_batches(legacy_files_path):
            for raw in batch:
                pkey = paper_key(str(raw["paper"]))
                tier_val = raw.get("tier")
                files_writer.append(
                    whole_row(
                        FILES,
                        {
                            "paper": pkey,
                            "kind": raw.get("kind"),
                            "name": raw.get("name"),
                            "path": raw.get("path"),
                            "size": raw.get("size"),
                            "md5": raw.get("md5"),
                            "url": raw.get("url"),
                            "tier": tier_val,
                            "label": raw.get("label"),
                            "caption": raw.get("caption"),
                            "fetched": raw.get("fetched"),
                            "gone": raw.get("gone"),
                            "etag": raw.get("etag"),
                            "state": _legacy_file_state(raw),
                            "source": str(tier_val) if tier_val else None,
                        },
                    )
                )
        return files_writer.finish()
    except BaseException:
        files_writer.abort()
        raise


def _stream_attempts(legacy_attempts_path: Path, release_dir: Path) -> None:
    attempts_writer = _StreamingTableWriter(release_dir, ATTEMPTS)
    try:
        for batch in _iter_parquet_batches(legacy_attempts_path):
            for raw in batch:
                attempts_writer.append(
                    whole_row(
                        ATTEMPTS,
                        {
                            "paper": paper_key(str(raw["paper"])),
                            "tier": raw.get("tier"),
                            "date": raw.get("date"),
                            "account": raw.get("account"),
                            "outcome": raw.get("outcome"),
                            "detail": raw.get("detail"),
                        },
                    )
                )
        attempts_writer.finish()
    except BaseException:
        attempts_writer.abort()
        raise


def _build_release_streaming(
    legacy_dir: Path,
    release_dir: Path,
    *,
    today: dt.date,
    files_verified: int,
    copied_files_checked: int,
) -> _MigrationStats:
    release_dir.mkdir(parents=True, exist_ok=True)
    manifest_by_table: dict[str, dict[str, Any]] = {}

    papers_meta, sources_meta, status_tallies = _stream_papers_and_sources(
        legacy_dir / "papers.parquet", release_dir, today=today
    )
    manifest_by_table[PAPERS.name] = papers_meta
    manifest_by_table[PAPER_SOURCES.name] = sources_meta

    info_meta, paper_authors_meta, authors_t1_meta = _stream_info_and_authors(
        legacy_dir / "paper_info.parquet", release_dir
    )
    manifest_by_table[PAPER_INFO.name] = info_meta
    manifest_by_table[PAPER_AUTHORS.name] = paper_authors_meta
    manifest_by_table[AUTHORS_T1.name] = authors_t1_meta

    manifest_by_table[FILES.name] = _stream_files(legacy_dir / "files.parquet", release_dir)

    for spec in _EMPTY_CANONICAL_TABLES:
        try:
            written, byte_size, digest = write_table_with_digest(
                release_dir, spec, (), atomic=False
            )
        except ValueError as exc:
            raise MigrationError(f"canonical schema validation failed: {exc}") from exc
        manifest_by_table[spec.name] = {
            "table": spec.name,
            "filename": written.name,
            "rows": 0,
            "bytes": byte_size,
            "sha256": digest,
        }

    manifest_rows = [manifest_by_table[spec.name] for spec in RELEASE_DATA_TABLES]
    write_table(release_dir, MANIFEST, manifest_rows, atomic=False)

    attempts_path = legacy_dir / LEGACY_ATTEMPTS_TABLE
    if attempts_path.is_file():
        _stream_attempts(attempts_path, release_dir)

    build_catalog(release_dir)

    return _MigrationStats(
        papers_migrated=int(papers_meta["rows"]),
        files_verified=files_verified,
        paper_sources_backfilled=int(sources_meta["rows"]),
        authors_t1_backfilled=int(authors_t1_meta["rows"]),
        paper_authors_backfilled=int(paper_authors_meta["rows"]),
        copied_files_checked=copied_files_checked,
        status_tallies=status_tallies,
    )


def _head_payload(release_id: str, stats: _MigrationStats) -> dict[str, Any]:
    prefix = f"{RELEASES}/{release_id}"
    return {
        "release_id": release_id,
        "previous_release_id": None,
        "created_at": utc_stamp(),
        "counts": stats.status_tallies,
        "manifest": f"{prefix}/{MANIFEST.name}.parquet",
        "catalog": f"{prefix}/{CATALOG_FILENAME}",
    }


def _build_report(
    release_id: str,
    stats: _MigrationStats,
    *,
    mode: str,
) -> MigrationReport:
    return MigrationReport(
        release_id=release_id,
        papers_migrated=stats.papers_migrated,
        files_verified=stats.files_verified,
        paper_sources_backfilled=stats.paper_sources_backfilled,
        authors_t1_backfilled=stats.authors_t1_backfilled,
        paper_authors_backfilled=stats.paper_authors_backfilled,
        copied_files_checked=stats.copied_files_checked,
        mode=mode,
    )


def migrate_local(
    root: Path,
    *,
    release_id: str | None = None,
    today: dt.date | None = None,
    dry_run: bool = False,
) -> MigrationReport:
    """Upgrade a local legacy ``liulab-data`` paper store in place without touching ``papers/``.

    Streams legacy ``labdata-papers.toml``, root Parquet tables, and optional
    ``.copied-files.parquet`` one table at a time, verifies exact paper-file counts and
    MD5/size checksums, builds the initial immutable ``releases/<release_id>/`` snapshot
    with ``catalog.sqlite``, writes ``labpaper.toml``, and atomically creates
    ``current/head.json`` (refusing if it already exists). Leaves all legacy metadata
    files untouched as a rollback fallback.

    Parameters
    ----------
    root : pathlib.Path
        Local legacy ``liulab-data`` paper store root directory.
    release_id : str, optional
        Explicit release ID for the initial snapshot; auto-generated when omitted.
    today : datetime.date, optional
        Reference UTC date used for default ``release_id`` and missing ``added`` dates.
    dry_run : bool
        When True, run full validation and build in a temporary directory without writing
        any file into ``root``.

    Returns
    -------
    MigrationReport
        Summary counts and release identifier for the migration.

    Raises
    ------
    MigrationError
        If ``current/head.json`` already exists, legacy files are missing or invalid, or
        ``.copied-files.parquet`` disagrees with ``files.parquet``.
    """
    store_root = Path(root).expanduser().absolute()
    if not store_root.is_dir():
        raise MigrationError(f"legacy store directory does not exist: {store_root}")

    head_path = store_root / CURRENT_HEAD
    if head_path.exists():
        raise MigrationError(
            f"store at {store_root} is already migrated: {CURRENT_HEAD} already exists"
        )

    legacy_marker = store_root / LEGACY_MARKER
    if not legacy_marker.is_file():
        raise MigrationError(f"missing legacy store marker {LEGACY_MARKER} in {store_root}")
    _validate_legacy_marker(legacy_marker.read_bytes(), str(legacy_marker))

    for required_name in LEGACY_REQUIRED_TABLES:
        if not (store_root / required_name).is_file():
            raise MigrationError(f"missing legacy table {required_name} in {store_root}")

    ref_date = today or dt.datetime.now(dt.UTC).date()
    rel_id = (
        _validate_release_id(release_id)
        if release_id is not None
        else _default_release_id(ref_date)
    )

    copied_path = store_root / LEGACY_COPY_RECORD
    files_verified, copied_files_checked = _verify_copied_files_streaming(
        store_root / "files.parquet",
        copied_path if copied_path.is_file() else None,
    )

    if dry_run:
        with tempfile.TemporaryDirectory(prefix="labpaper-migrate-dry-") as tmp:
            stats = _build_release_streaming(
                store_root,
                Path(tmp) / rel_id,
                today=ref_date,
                files_verified=files_verified,
                copied_files_checked=copied_files_checked,
            )
        return _build_report(rel_id, stats, mode="local-dry-run")

    target_release_dir = store_root / RELEASES / rel_id
    if target_release_dir.exists():
        raise MigrationError(f"target release directory already exists: {target_release_dir}")

    releases_root = store_root / RELEASES
    releases_root.mkdir(parents=True, exist_ok=True)
    stage_parent = Path(tempfile.mkdtemp(prefix=".migrate-stage-", dir=releases_root))
    stage_release_dir = stage_parent / rel_id
    try:
        stats = _build_release_streaming(
            store_root,
            stage_release_dir,
            today=ref_date,
            files_verified=files_verified,
            copied_files_checked=copied_files_checked,
        )
        stage_release_dir.replace(target_release_dir)
    finally:
        shutil.rmtree(stage_parent, ignore_errors=True)

    marker_path = store_root / MARKER
    if marker_path.is_file():
        read_marker(store_root)
    else:
        atomic_create(marker_path, f"format_version = {FORMAT_VERSION}\n")

    head_json = json.dumps(_head_payload(rel_id, stats), indent=2, sort_keys=True) + "\n"
    if not atomic_create(head_path, head_json):
        raise MigrationError(f"refused to clobber existing {CURRENT_HEAD} at {store_root}")

    return _build_report(rel_id, stats, mode="local")


def _download_to_file(backend: GcsBackend, object_name: str, dest_path: Path) -> None:
    if isinstance(backend, GoogleCloudStorageBackend):
        backend.download_file(object_name, dest_path)
        return
    raw, _ = backend.get_bytes(object_name)
    dest_path.write_bytes(raw)


def _download_optional_file(backend: GcsBackend, object_name: str, dest_dir: Path) -> Path | None:
    local_path = dest_dir / object_name
    try:
        _download_to_file(backend, object_name, local_path)
    except FileNotFoundError:
        return None
    return local_path


def _upload_from_file(
    backend: GcsBackend,
    object_name: str,
    src_path: Path,
    *,
    content_type: str,
) -> None:
    if isinstance(backend, GoogleCloudStorageBackend):
        backend.upload_file(object_name, src_path, content_type=content_type)
        return
    backend.put_bytes(object_name, src_path.read_bytes(), content_type=content_type)


def migrate_gcs(
    backend: GcsBackend,
    work_dir: Path,
    *,
    release_id: str | None = None,
    today: dt.date | None = None,
    dry_run: bool = False,
) -> MigrationReport:
    """Upgrade a GCS legacy ``liulab-data`` paper store in place without touching ``papers/``.

    Streams legacy metadata objects to ``work_dir``, verifies exact paper-file counts and
    MD5/size checksums against ``.copied-files.parquet`` when present, builds canonical
    Parquet tables plus ``catalog.sqlite`` one table at a time, uploads
    ``releases/<release_id>/*``, and publishes ``current/head.json`` with
    ``ifGenerationMatch=0`` so re-runs cannot clobber an existing head. Leaves all legacy
    metadata objects untouched and writes zero objects under ``papers/``.

    Parameters
    ----------
    backend : GcsBackend
        GCS control-plane backend pointing at the legacy paper store bucket/prefix.
    work_dir : pathlib.Path
        Local scratch directory for downloading legacy metadata and staging the release.
    release_id : str, optional
        Explicit release ID for the initial snapshot; auto-generated when omitted.
    today : datetime.date, optional
        Reference UTC date used for default ``release_id`` and missing ``added`` dates.
    dry_run : bool
        When True, run full validation and local snapshot build without uploading or
        deleting any GCS object.

    Returns
    -------
    MigrationReport
        Summary counts and release identifier for the migration.

    Raises
    ------
    PreconditionFailedError
        If ``current/head.json`` already exists in GCS (or is created concurrently before
        CAS publish).
    MigrationError
        If legacy marker/tables are missing or corrupt, or ``.copied-files.parquet``
        disagrees with ``files.parquet``.
    """
    if backend.head(CURRENT_HEAD) is not None:
        raise PreconditionFailedError(
            f"{CURRENT_HEAD} already exists in bucket; refusing to overwrite"
        )

    try:
        marker_raw, _ = backend.get_bytes(LEGACY_MARKER)
    except FileNotFoundError as exc:
        raise MigrationError(f"missing legacy store marker {LEGACY_MARKER} in GCS") from exc
    _validate_legacy_marker(marker_raw, f"gcs:{LEGACY_MARKER}")

    work = Path(work_dir)
    legacy_dir = work / "legacy"
    if legacy_dir.exists():
        shutil.rmtree(legacy_dir)
    legacy_dir.mkdir(parents=True, exist_ok=True)

    for required_name in LEGACY_REQUIRED_TABLES:
        try:
            _download_to_file(backend, required_name, legacy_dir / required_name)
        except FileNotFoundError as exc:
            raise MigrationError(f"missing legacy table {required_name} in GCS") from exc

    _download_optional_file(backend, LEGACY_ATTEMPTS_TABLE, legacy_dir)
    copied_path = _download_optional_file(backend, LEGACY_COPY_RECORD, legacy_dir)

    ref_date = today or dt.datetime.now(dt.UTC).date()
    rel_id = (
        _validate_release_id(release_id)
        if release_id is not None
        else _default_release_id(ref_date)
    )

    files_verified, copied_files_checked = _verify_copied_files_streaming(
        legacy_dir / "files.parquet",
        copied_path,
    )

    local_release_dir = work / RELEASES / rel_id
    if local_release_dir.exists():
        shutil.rmtree(local_release_dir)
    stats = _build_release_streaming(
        legacy_dir,
        local_release_dir,
        today=ref_date,
        files_verified=files_verified,
        copied_files_checked=copied_files_checked,
    )

    if dry_run:
        return _build_report(rel_id, stats, mode="gcs-dry-run")

    remote_prefix = f"{RELEASES}/{rel_id}"
    attempts_filename = f"{ATTEMPTS.name}.parquet"
    for artifact in sorted(local_release_dir.iterdir()):
        if not artifact.is_file() or artifact.name == attempts_filename:
            continue
        ctype = (
            "application/vnd.sqlite3"
            if artifact.name == CATALOG_FILENAME
            else "application/octet-stream"
        )
        _upload_from_file(
            backend,
            f"{remote_prefix}/{artifact.name}",
            artifact,
            content_type=ctype,
        )

    head_bytes = (json.dumps(_head_payload(rel_id, stats), indent=2, sort_keys=True) + "\n").encode(
        "utf-8"
    )
    backend.put_bytes(
        CURRENT_HEAD,
        head_bytes,
        content_type="application/json",
        if_generation_match=0,
    )

    return _build_report(rel_id, stats, mode="gcs")
