"""Zero-redownload in-place migration from legacy ``liulab-data`` paper stores."""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import tempfile
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from labpaper._gcs import GcsBackend, PreconditionFailedError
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
class _ConvertedTables:
    by_name: dict[str, list[dict[str, Any]]]
    attempts: list[dict[str, Any]] | None
    files_verified: int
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


def _read_parquet_rows(path: Path) -> list[dict[str, Any]]:
    try:
        return pq.ParquetFile(path).read(use_threads=False).to_pylist()
    except (pa.ArrowInvalid, OSError) as exc:
        raise MigrationError(f"failed reading legacy Parquet file {path.name}: {exc}") from exc


def _verify_copied_files(
    files_rows: Sequence[Mapping[str, Any]],
    copied_rows: Sequence[Mapping[str, Any]] | None,
) -> tuple[int, int]:
    held_files: dict[str, tuple[str | None, int | None]] = {}
    for row in files_rows:
        raw_path = row.get("path")
        if not raw_path:
            continue
        rel_path = str(raw_path)
        size_val = int(row["size"]) if row.get("size") is not None else None
        md5_val = str(row["md5"]) if row.get("md5") is not None else None
        sig = (md5_val, size_val)
        if rel_path in held_files and held_files[rel_path] != sig:
            raise MigrationError(f"conflicting duplicate path in files.parquet: {rel_path!r}")
        held_files[rel_path] = sig

    if copied_rows is None:
        return len(held_files), 0

    copied_paper_files: dict[str, tuple[str | None, int | None]] = {}
    for row in copied_rows:
        raw_path = row.get("path")
        if not raw_path:
            continue
        rel_path = str(raw_path)
        # Top-level legacy STATE files (no '/') store (None, None, None) and are excluded.
        if "/" not in rel_path:
            continue
        size_val = int(row["size"]) if row.get("size") is not None else None
        md5_val = str(row["md5"]) if row.get("md5") is not None else None
        sig = (md5_val, size_val)
        if rel_path in copied_paper_files and copied_paper_files[rel_path] != sig:
            raise MigrationError(
                f"conflicting duplicate paper path in {LEGACY_COPY_RECORD}: {rel_path!r}"
            )
        copied_paper_files[rel_path] = sig

    missing_in_copied = sorted(set(held_files) - set(copied_paper_files))
    extra_in_copied = sorted(set(copied_paper_files) - set(held_files))
    if len(held_files) != len(copied_paper_files) or missing_in_copied or extra_in_copied:
        sample_missing = f" (e.g. missing {missing_in_copied[0]!r})" if missing_in_copied else ""
        sample_extra = f" (e.g. extra {extra_in_copied[0]!r})" if extra_in_copied else ""
        raise MigrationError(
            f"paper file count mismatch between files.parquet ({len(held_files)}) "
            f"and {LEGACY_COPY_RECORD} ({len(copied_paper_files)}): "
            f"{len(missing_in_copied)} missing, {len(extra_in_copied)} extra"
            f"{sample_missing}{sample_extra}"
        )

    mismatched: list[str] = []
    for rel_path, expected_sig in held_files.items():
        if copied_paper_files[rel_path] != expected_sig:
            mismatched.append(rel_path)
    if mismatched:
        sample = sorted(mismatched)[0]
        raise MigrationError(
            f"checksum/size mismatch between files.parquet and {LEGACY_COPY_RECORD} "
            f"on {len(mismatched)} paper file(s) (e.g. {sample!r})"
        )

    return len(held_files), len(copied_paper_files)


def _status_tallies(papers_rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    for row in papers_rows:
        status = str(row.get("status") or "")
        reason = str(row.get("reason") or "")
        bucket = counts.setdefault(status, {})
        bucket[reason] = bucket.get(reason, 0) + 1
    return {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}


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


def _convert_legacy_tables(
    *,
    legacy_papers: Sequence[Mapping[str, Any]],
    legacy_info: Sequence[Mapping[str, Any]],
    legacy_files: Sequence[Mapping[str, Any]],
    legacy_attempts: Sequence[Mapping[str, Any]] | None,
    legacy_copied: Sequence[Mapping[str, Any]] | None,
    today: dt.date,
) -> _ConvertedTables:
    files_verified, copied_files_checked = _verify_copied_files(legacy_files, legacy_copied)

    papers_rows: list[dict[str, Any]] = []
    paper_sources_rows: list[dict[str, Any]] = []
    for raw in legacy_papers:
        pkey = paper_key(str(raw["paper"]))
        raw_doi = raw.get("doi")
        raw_other = raw.get("other_dois")
        normalized_other = sorted({norm_doi(str(d)) for d in raw_other if d}) if raw_other else None
        paper_row = whole_row(
            PAPERS,
            {
                "paper": pkey,
                "pmid": raw.get("pmid"),
                "pmcid": raw.get("pmcid"),
                "doi": norm_doi(str(raw_doi)) if raw_doi else None,
                "other_dois": normalized_other,
                "openalex": raw.get("openalex"),
                "published": raw.get("published"),
                "status": raw.get("status"),
                "reason": raw.get("reason"),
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
        papers_rows.append(paper_row)
        paper_sources_rows.append(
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

    info_rows: list[dict[str, Any]] = []
    authors_t1_by_key: dict[str, dict[str, Any]] = {}
    paper_authors_rows: list[dict[str, Any]] = []
    for raw in legacy_info:
        pkey = paper_key(str(raw["paper"]))
        raw_doi = raw.get("doi")
        info_row = whole_row(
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
        info_rows.append(info_row)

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
            paper_authors_rows.append(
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

    files_rows: list[dict[str, Any]] = []
    for raw in legacy_files:
        pkey = paper_key(str(raw["paper"]))
        tier_val = raw.get("tier")
        files_rows.append(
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

    attempts_rows: list[dict[str, Any]] | None = None
    if legacy_attempts is not None:
        attempts_rows = [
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
            for raw in legacy_attempts
        ]

    by_name: dict[str, list[dict[str, Any]]] = {
        PAPERS.name: papers_rows,
        PAPER_INFO.name: info_rows,
        FILES.name: files_rows,
        PAPER_ITEMS.name: [],
        PAPER_ITEM_FILES.name: [],
        PAPER_SOURCES.name: paper_sources_rows,
        AUTHORS_T1.name: list(authors_t1_by_key.values()),
        PAPER_AUTHORS.name: paper_authors_rows,
        CURATED_AUTHORS.name: [],
        CURATED_AUTHOR_LINKS.name: [],
        CURATION_NOTES.name: [],
        CURATION_AUDIT.name: [],
    }

    return _ConvertedTables(
        by_name=by_name,
        attempts=attempts_rows,
        files_verified=files_verified,
        copied_files_checked=copied_files_checked,
        status_tallies=_status_tallies(papers_rows),
    )


def _write_release_snapshot(
    release_dir: Path,
    converted: _ConvertedTables,
) -> None:
    release_dir.mkdir(parents=True, exist_ok=True)
    manifest_rows: list[dict[str, Any]] = []
    for spec in RELEASE_DATA_TABLES:
        rows = converted.by_name[spec.name]
        try:
            written, byte_size, digest = write_table_with_digest(
                release_dir, spec, rows, atomic=False
            )
        except ValueError as exc:
            raise MigrationError(f"canonical schema validation failed: {exc}") from exc
        manifest_rows.append(
            {
                "table": spec.name,
                "filename": written.name,
                "rows": len(rows),
                "bytes": byte_size,
                "sha256": digest,
            }
        )
    write_table(release_dir, MANIFEST, manifest_rows, atomic=False)
    if converted.attempts is not None:
        try:
            write_table(release_dir, ATTEMPTS, converted.attempts, atomic=False)
        except ValueError as exc:
            raise MigrationError(f"canonical schema validation failed: {exc}") from exc
    build_catalog(release_dir)


def _head_payload(release_id: str, converted: _ConvertedTables) -> dict[str, Any]:
    prefix = f"{RELEASES}/{release_id}"
    return {
        "release_id": release_id,
        "previous_release_id": None,
        "created_at": utc_stamp(),
        "counts": converted.status_tallies,
        "manifest": f"{prefix}/{MANIFEST.name}.parquet",
        "catalog": f"{prefix}/{CATALOG_FILENAME}",
    }


def _build_report(
    release_id: str,
    converted: _ConvertedTables,
    *,
    mode: str,
) -> MigrationReport:
    return MigrationReport(
        release_id=release_id,
        papers_migrated=len(converted.by_name[PAPERS.name]),
        files_verified=converted.files_verified,
        paper_sources_backfilled=len(converted.by_name[PAPER_SOURCES.name]),
        authors_t1_backfilled=len(converted.by_name[AUTHORS_T1.name]),
        paper_authors_backfilled=len(converted.by_name[PAPER_AUTHORS.name]),
        copied_files_checked=converted.copied_files_checked,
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

    Reads legacy ``labdata-papers.toml``, root Parquet tables, and optional
    ``.copied-files.parquet``, verifies exact paper-file counts and MD5/size checksums,
    builds the initial immutable ``releases/<release_id>/`` snapshot with ``catalog.sqlite``,
    writes ``labpaper.toml``, and atomically creates ``current/head.json`` (refusing if it
    already exists). Leaves all legacy metadata files untouched as a rollback fallback.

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

    legacy_papers = _read_parquet_rows(store_root / "papers.parquet")
    legacy_info = _read_parquet_rows(store_root / "paper_info.parquet")
    legacy_files = _read_parquet_rows(store_root / "files.parquet")

    attempts_path = store_root / LEGACY_ATTEMPTS_TABLE
    legacy_attempts = _read_parquet_rows(attempts_path) if attempts_path.is_file() else None

    copied_path = store_root / LEGACY_COPY_RECORD
    legacy_copied = _read_parquet_rows(copied_path) if copied_path.is_file() else None

    converted = _convert_legacy_tables(
        legacy_papers=legacy_papers,
        legacy_info=legacy_info,
        legacy_files=legacy_files,
        legacy_attempts=legacy_attempts,
        legacy_copied=legacy_copied,
        today=ref_date,
    )

    if dry_run:
        with tempfile.TemporaryDirectory(prefix="labpaper-migrate-dry-") as tmp:
            _write_release_snapshot(Path(tmp) / rel_id, converted)
        return _build_report(rel_id, converted, mode="local-dry-run")

    target_release_dir = store_root / RELEASES / rel_id
    if target_release_dir.exists():
        raise MigrationError(f"target release directory already exists: {target_release_dir}")

    releases_root = store_root / RELEASES
    releases_root.mkdir(parents=True, exist_ok=True)
    stage_parent = Path(tempfile.mkdtemp(prefix=".migrate-stage-", dir=releases_root))
    stage_release_dir = stage_parent / rel_id
    try:
        _write_release_snapshot(stage_release_dir, converted)
        stage_release_dir.replace(target_release_dir)
    finally:
        shutil.rmtree(stage_parent, ignore_errors=True)

    marker_path = store_root / MARKER
    if marker_path.is_file():
        read_marker(store_root)
    else:
        atomic_create(marker_path, f"format_version = {FORMAT_VERSION}\n")

    head_json = json.dumps(_head_payload(rel_id, converted), indent=2, sort_keys=True) + "\n"
    if not atomic_create(head_path, head_json):
        raise MigrationError(f"refused to clobber existing {CURRENT_HEAD} at {store_root}")

    return _build_report(rel_id, converted, mode="local")


def _download_optional_parquet(
    backend: GcsBackend,
    object_name: str,
    dest_dir: Path,
) -> list[dict[str, Any]] | None:
    try:
        raw, _ = backend.get_bytes(object_name)
    except FileNotFoundError:
        return None
    local_path = dest_dir / object_name
    local_path.write_bytes(raw)
    return _read_parquet_rows(local_path)


def migrate_gcs(
    backend: GcsBackend,
    work_dir: Path,
    *,
    release_id: str | None = None,
    today: dt.date | None = None,
    dry_run: bool = False,
) -> MigrationReport:
    """Upgrade a GCS legacy ``liulab-data`` paper store in place without touching ``papers/``.

    Downloads legacy metadata objects into ``work_dir``, verifies exact paper-file counts
    and MD5/size checksums against ``.copied-files.parquet`` when present, builds canonical
    Parquet tables plus ``catalog.sqlite``, uploads ``releases/<release_id>/*``, and
    publishes ``current/head.json`` with ``ifGenerationMatch=0`` so re-runs cannot clobber
    an existing head. Leaves all legacy metadata objects untouched and writes zero objects
    under ``papers/``.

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

    loaded_required: dict[str, list[dict[str, Any]]] = {}
    for required_name in LEGACY_REQUIRED_TABLES:
        try:
            raw, _ = backend.get_bytes(required_name)
        except FileNotFoundError as exc:
            raise MigrationError(f"missing legacy table {required_name} in GCS") from exc
        local_path = legacy_dir / required_name
        local_path.write_bytes(raw)
        loaded_required[required_name] = _read_parquet_rows(local_path)

    legacy_attempts = _download_optional_parquet(backend, LEGACY_ATTEMPTS_TABLE, legacy_dir)
    legacy_copied = _download_optional_parquet(backend, LEGACY_COPY_RECORD, legacy_dir)

    ref_date = today or dt.datetime.now(dt.UTC).date()
    rel_id = (
        _validate_release_id(release_id)
        if release_id is not None
        else _default_release_id(ref_date)
    )

    converted = _convert_legacy_tables(
        legacy_papers=loaded_required["papers.parquet"],
        legacy_info=loaded_required["paper_info.parquet"],
        legacy_files=loaded_required["files.parquet"],
        legacy_attempts=legacy_attempts,
        legacy_copied=legacy_copied,
        today=ref_date,
    )

    local_release_dir = work / RELEASES / rel_id
    if local_release_dir.exists():
        shutil.rmtree(local_release_dir)
    _write_release_snapshot(local_release_dir, converted)

    if dry_run:
        return _build_report(rel_id, converted, mode="gcs-dry-run")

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
        backend.put_bytes(
            f"{remote_prefix}/{artifact.name}",
            artifact.read_bytes(),
            content_type=ctype,
        )

    head_bytes = (
        json.dumps(_head_payload(rel_id, converted), indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    backend.put_bytes(
        CURRENT_HEAD,
        head_bytes,
        content_type="application/json",
        if_generation_match=0,
    )

    return _build_report(rel_id, converted, mode="gcs")
