"""Canonical release snapshots, ``ReleaseHead`` I/O, DOI alias resolution, and priority rules."""

from __future__ import annotations

import datetime as dt
import json
import os
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from labpaper.errors import StoreCorruptError
from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.store.catalog import CATALOG_FILENAME
from labpaper.store.catalog import build_catalog as build_catalog_db
from labpaper.store.layout import CURRENT_HEAD, RELEASES, utc_stamp, write_atomic
from labpaper.store.schemas import (
    ATTEMPTS,
    MANIFEST,
    PAPERS,
    RELEASE_DATA_TABLES,
    SOURCE_TYPES,
    TableSpec,
    file_sha256,
    read_table,
    write_table,
    write_table_with_digest,
)

#: Entry source types that elevate a paper to :term:`Priority paper` status when active.
NON_GEO_SOURCES: frozenset[str] = frozenset(s for s in SOURCE_TYPES if s != "geo_link")


class _HeadBackend(Protocol):
    """Minimal structural GCS backend protocol for reading and writing ``current/head.json``."""

    def get_bytes(
        self,
        name: str,
        *,
        if_generation_not_match: int | None = None,
    ) -> tuple[bytes, int]: ...

    def put_bytes(
        self,
        name: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_generation_match: int | None = None,
    ) -> int: ...


@dataclass(frozen=True, slots=True)
class ReleaseHead:
    """Canonical ``current/head.json`` pointer schema shared by local and GCS releases."""

    release_id: str
    previous_release_id: str | None = None
    created_at: str = ""
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    manifest: str = ""
    catalog: str | None = None
    delta_file: str | None = None

    def __post_init__(self) -> None:
        """Validate ``release_id`` and populate the default manifest path when omitted."""
        if not self.release_id:
            raise StoreCorruptError(f"{CURRENT_HEAD} is missing a valid release_id")
        if not self.manifest:
            object.__setattr__(
                self, "manifest", f"{RELEASES}/{self.release_id}/{MANIFEST.name}.parquet"
            )

    def to_dict(self) -> dict[str, Any]:
        """Serialize this head record to the canonical JSON dictionary schema."""
        payload: dict[str, Any] = {
            "release_id": self.release_id,
            "previous_release_id": self.previous_release_id,
            "created_at": self.created_at,
            "counts": self.counts,
            "manifest": self.manifest,
        }
        if self.catalog is not None:
            payload["catalog"] = self.catalog
        if self.delta_file is not None:
            payload["delta_file"] = self.delta_file
        return payload

    def to_json(self) -> str:
        """Serialize this head record to deterministic pretty-printed JSON with trailing newline."""
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    def to_bytes(self) -> bytes:
        """Serialize this head record to UTF-8 JSON bytes."""
        return self.to_json().encode("utf-8")

    @classmethod
    def from_dict(
        cls,
        data: Mapping[str, Any],
        *,
        source: str = CURRENT_HEAD,
    ) -> ReleaseHead:
        """Parse and validate a :class:`ReleaseHead` from a decoded JSON mapping.

        Raises
        ------
        StoreCorruptError
            If ``data`` is missing a non-empty string ``release_id``.
        """
        if not isinstance(data, Mapping):
            raise StoreCorruptError(f"{source} is missing a valid release_id")
        raw_rel = data.get("release_id")
        if not isinstance(raw_rel, str) or not raw_rel:
            raise StoreCorruptError(f"{source} is missing a valid release_id")

        raw_prev = data.get("previous_release_id")
        prev_rel = str(raw_prev) if isinstance(raw_prev, str) and raw_prev else None
        raw_created = data.get("created_at")
        created_at = str(raw_created) if isinstance(raw_created, str) else ""
        raw_manifest = data.get("manifest")
        manifest = (
            str(raw_manifest)
            if isinstance(raw_manifest, str) and raw_manifest
            else f"{RELEASES}/{raw_rel}/{MANIFEST.name}.parquet"
        )
        raw_catalog = data.get("catalog")
        catalog = str(raw_catalog) if isinstance(raw_catalog, str) and raw_catalog else None
        raw_delta = data.get("delta_file")
        delta_file = str(raw_delta) if isinstance(raw_delta, str) and raw_delta else None

        counts: dict[str, dict[str, int]] = {}
        raw_counts = data.get("counts")
        if isinstance(raw_counts, Mapping):
            for status, reasons in raw_counts.items():
                if isinstance(reasons, Mapping):
                    counts[str(status)] = {str(r): int(c) for r, c in reasons.items()}

        return cls(
            release_id=raw_rel,
            previous_release_id=prev_rel,
            created_at=created_at,
            counts=counts,
            manifest=manifest,
            catalog=catalog,
            delta_file=delta_file,
        )

    @classmethod
    def from_json(
        cls,
        raw: str | bytes,
        *,
        source: str = CURRENT_HEAD,
    ) -> ReleaseHead:
        """Parse and validate a :class:`ReleaseHead` from JSON text or UTF-8 bytes.

        Raises
        ------
        StoreCorruptError
            If ``raw`` is not valid JSON or lacks a valid ``release_id``.
        """
        try:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            parsed = json.loads(text)
        except (UnicodeDecodeError, ValueError) as exc:
            raise StoreCorruptError(f"{source} is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict):
            raise StoreCorruptError(f"{source} is missing a valid release_id")
        return cls.from_dict(parsed, source=source)


@dataclass(frozen=True, slots=True)
class StagedRelease:
    """Artifacts produced by :func:`stage_release` in a staging directory."""

    release_id: str
    directory: Path
    head: ReleaseHead
    manifest_rows: tuple[dict[str, Any], ...]
    catalog_path: Path | None = None


def new_release_id(*, prefix: str = "", today: dt.date | None = None) -> str:
    """Generate a unique immutable release identifier ``[prefix-]YYYYMMDDTHHMMSSZ-<6hex>``."""
    now = dt.datetime.now(dt.UTC)
    if today is not None:
        stamp = f"{today.strftime('%Y%m%d')}T{now.strftime('%H%M%SZ')}"
    else:
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
    token = f"{stamp}-{os.urandom(3).hex()}"
    return f"{prefix}-{token}" if prefix else token


def status_tallies(papers: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """Return nested paper counts grouped by ``status`` then ``reason``."""
    counts: dict[str, dict[str, int]] = {}
    for row in papers:
        status = str(row.get("status") or "")
        reason = str(row.get("reason") or "")
        bucket = counts.setdefault(status, {})
        bucket[reason] = bucket.get(reason, 0) + 1
    return {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}


def release_dir(root: Path, release_id: str) -> Path:
    """Return ``<root>/releases/<release_id>``."""
    return root / RELEASES / release_id


def read_head(root: Path) -> ReleaseHead | None:
    """Read and parse ``current/head.json`` under ``root``, returning ``None`` if absent.

    Raises
    ------
    StoreCorruptError
        If ``current/head.json`` exists but is invalid JSON or missing ``release_id``.
    """
    path = root / CURRENT_HEAD
    if not path.is_file():
        return None
    return ReleaseHead.from_json(path.read_text(encoding="utf-8"), source=str(path))


def write_head(root: Path, head: ReleaseHead) -> Path:
    """Atomically write ``head`` to ``<root>/current/head.json`` and return its path."""
    path = root / CURRENT_HEAD
    write_atomic(path, head.to_json())
    return path


def current_head(root: Path) -> dict[str, Any] | None:
    """Read ``current/head.json`` under ``root`` as a dictionary, or ``None`` if absent.

    Raises
    ------
    StoreCorruptError
        If ``current/head.json`` exists but is unreadable or missing ``release_id``.
    """
    head = read_head(root)
    return None if head is None else head.to_dict()


def current_release_id(root: Path) -> str | None:
    """Return the active release ID from ``current/head.json``, or ``None`` if unpopulated."""
    head = read_head(root)
    return None if head is None else head.release_id


def read_gcs_head(
    backend: _HeadBackend,
    *,
    if_generation_not_match: int | None = None,
) -> tuple[ReleaseHead | None, int]:
    """Read and parse ``current/head.json`` from ``backend``, returning ``(head, generation)``.

    Returns ``(None, 0)`` when ``current/head.json`` does not exist yet. Propagates
    :class:`labpaper.errors.NotModifiedError` when ``if_generation_not_match`` matches.

    Raises
    ------
    StoreCorruptError
        If the remote ``current/head.json`` is invalid JSON or missing ``release_id``.
    """
    try:
        raw, generation = backend.get_bytes(
            CURRENT_HEAD,
            if_generation_not_match=if_generation_not_match,
        )
    except FileNotFoundError:
        return None, 0
    return ReleaseHead.from_json(raw, source=CURRENT_HEAD), generation


def write_gcs_head(
    backend: _HeadBackend,
    head: ReleaseHead,
    *,
    if_generation_match: int | None = None,
) -> int:
    """Write ``head`` to ``current/head.json`` on ``backend`` and return the new generation."""
    return backend.put_bytes(
        CURRENT_HEAD,
        head.to_bytes(),
        content_type="application/json",
        if_generation_match=if_generation_match,
    )


def stage_release(
    stage_dir: Path,
    release_id: str,
    tables: Mapping[str, Iterable[Mapping[str, Any]]],
    *,
    previous_release_id: str | None = None,
    include_attempts: bool = False,
    build_catalog: bool = False,
    delta_file: str | None = None,
    created_at: str | None = None,
) -> StagedRelease:
    """Stage all 12 canonical data Parquets, ``manifest.parquet``, and optional ``catalog.sqlite``.

    Parameters
    ----------
    stage_dir : pathlib.Path
        Directory where the release files are written (created if missing).
    release_id : str
        Immutable release identifier stamped into ``ReleaseHead`` and ``catalog.sqlite``.
    tables : mapping of str to iterable of mapping
        Rows keyed by table name (missing table names are written as empty tables).
    previous_release_id : str, optional
        Previous active release identifier recorded in ``ReleaseHead``.
    include_attempts : bool
        When True, also write job-internal ``attempts.parquet`` (excluded from ``manifest``).
    build_catalog : bool
        When True, also build ``catalog.sqlite`` and record its path in ``ReleaseHead.catalog``.
    delta_file : str, optional
        Optional store-relative path to a delta file recorded in ``ReleaseHead.delta_file``.
    created_at : str, optional
        UTC ISO timestamp override (defaults to current UTC second).

    Returns
    -------
    StagedRelease
        Staged directory path, canonical :class:`ReleaseHead`, manifest rows, and catalog path.
    """
    stage_dir.mkdir(parents=True, exist_ok=True)
    manifest_rows: list[dict[str, Any]] = []
    papers_rows: list[Mapping[str, Any]] = []

    for spec in RELEASE_DATA_TABLES:
        materialized = list(tables.get(spec.name, ()))
        if spec.name == PAPERS.name:
            papers_rows = materialized
        written, byte_size, digest = write_table_with_digest(
            stage_dir, spec, materialized, atomic=False
        )
        manifest_rows.append(
            {
                "table": spec.name,
                "filename": written.name,
                "rows": len(materialized),
                "bytes": byte_size,
                "sha256": digest,
            }
        )

    if include_attempts:
        write_table_with_digest(
            stage_dir,
            ATTEMPTS,
            list(tables.get(ATTEMPTS.name, ())),
            atomic=False,
        )

    write_table(stage_dir, MANIFEST, manifest_rows, atomic=False)

    catalog_path: Path | None = None
    catalog_rel: str | None = None
    if build_catalog:
        catalog_path = build_catalog_db(stage_dir, release_id=release_id)
        catalog_rel = f"{RELEASES}/{release_id}/{CATALOG_FILENAME}"

    head = ReleaseHead(
        release_id=release_id,
        previous_release_id=previous_release_id,
        created_at=created_at or utc_stamp(),
        counts=status_tallies(papers_rows),
        manifest=f"{RELEASES}/{release_id}/{MANIFEST.name}.parquet",
        catalog=catalog_rel,
        delta_file=delta_file,
    )
    return StagedRelease(
        release_id=release_id,
        directory=stage_dir,
        head=head,
        manifest_rows=tuple(manifest_rows),
        catalog_path=catalog_path,
    )


def verify_release_manifest(rdir: Path) -> list[dict[str, Any]]:
    """Verify ``manifest.parquet`` exists in ``rdir`` and every listed table matches its SHA-256.

    Raises
    ------
    StoreCorruptError
        If ``rdir`` or ``manifest.parquet`` is missing, or any table file is missing or corrupt.
    """
    if not rdir.is_dir() or not MANIFEST.path(rdir).is_file():
        raise StoreCorruptError(f"release directory {rdir} is incomplete or missing manifest")
    entries = read_table(rdir, MANIFEST)
    for entry in entries:
        table_path = rdir / str(entry["filename"])
        if not table_path.is_file():
            raise StoreCorruptError(f"release {rdir.name!r} missing table file: {table_path.name}")
        expected_sha = str(entry.get("sha256") or "")
        if expected_sha:
            actual_sha = file_sha256(table_path)
            if actual_sha != expected_sha:
                raise StoreCorruptError(
                    f"checksum mismatch for {table_path.name}: "
                    f"expected {expected_sha}, got {actual_sha}"
                )
    return entries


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


def build_doi_index(papers: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """Build a normalized ``doi -> canonical paper key`` index over ``doi`` and ``other_dois``."""
    index: dict[str, str] = {}
    for row in papers:
        pkey = str(row["paper"])
        primary = row.get("doi")
        if primary:
            index.setdefault(norm_doi(str(primary)), pkey)
        for alias in row.get("other_dois") or ():
            if alias:
                index.setdefault(norm_doi(str(alias)), pkey)
    return index


def resolve_rekey_chain(rekey_map: Mapping[str, str], key: str) -> str | None:
    """Follow ``old_key -> new_key`` hops transitively with cycle detection.

    Returns the terminal key when ``key`` is present in ``rekey_map``, or ``None`` when
    ``key`` has no rekey entry or leads back to itself in a cycle.
    """
    if key not in rekey_map:
        return None
    cur = key
    visited: set[str] = {cur}
    while cur in rekey_map:
        nxt = rekey_map[cur]
        if nxt in visited:
            return None if nxt == key else cur
        visited.add(nxt)
        cur = nxt
    return cur


def resolve_paper_key(
    text: str,
    paper_keys: Collection[str],
    doi_index: Mapping[str, str],
) -> str | None:
    """Resolve a PMID, DOI, alias DOI (``other_dois``), or ``local:`` key to its canonical key."""
    normalized = paper_key(text)
    if normalized in paper_keys:
        return normalized
    if normalized.isdigit() or is_local_key(normalized):
        return None
    return doi_index.get(normalized)


def resolve_paper_keys(
    raw_keys: Iterable[str],
    papers: Iterable[Mapping[str, Any]],
) -> set[str]:
    """Resolve an iterable of raw keys against ``papers`` rows across PMIDs, DOIs, and aliases."""
    rows = list(papers)
    known = {str(r["paper"]) for r in rows}
    doi_index = build_doi_index(rows)
    selected: set[str] = set()
    for raw in raw_keys:
        resolved = resolve_paper_key(raw, known, doi_index)
        if resolved is not None:
            selected.add(resolved)
    return selected


def priority_paper_keys(sources: Iterable[Mapping[str, Any]]) -> set[str]:
    """Return canonical paper keys that have at least one active non-GEO provenance source."""
    return {
        str(row["paper"])
        for row in sources
        if row.get("source_type") in NON_GEO_SOURCES and row.get("active") is not False
    }


def is_priority_paper(paper: str, sources: Iterable[Mapping[str, Any]]) -> bool:
    """Return whether ``paper`` has at least one active non-GEO provenance source."""
    key = paper_key(paper)
    return any(
        str(row.get("paper")) == key
        and row.get("source_type") in NON_GEO_SOURCES
        and row.get("active") is not False
        for row in sources
    )


def sync_priority_flags(
    papers: Iterable[dict[str, Any]],
    sources: Iterable[Mapping[str, Any]],
) -> set[str]:
    """Recompute ``priority`` on every paper row from active non-GEO sources.

    Clears ``priority`` back to ``False`` when no active non-GEO source remains, matching
    the Compactor rule. Returns the set of active priority paper keys.
    """
    priority_keys = priority_paper_keys(sources)
    for row in papers:
        row["priority"] = str(row["paper"]) in priority_keys
    return priority_keys
