"""PyArrow schemas and deterministic Parquet I/O for all ``labpaper`` release tables."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

#: Target row group size for sorted Parquet tables.
ROW_GROUP_ROWS = 10_000

#: Valid paper standing statuses.
STATUSES: tuple[str, ...] = ("fetched", "waiting", "manual", "skipped")

#: Valid physical file kinds in ``files``.
FILE_KINDS: tuple[str, ...] = ("xml", "pdf", "figure", "supplement")

#: Six-state machine for figures and supplements.
ASSET_STATES: tuple[str, ...] = (
    "held",
    "degraded",
    "cataloged_deferred",
    "declared_unavailable",
    "lost",
    "superseded",
)

#: Logical figure and supplement item types in ``paper_items``.
ITEM_TYPES: tuple[str, ...] = (
    "main_fig",
    "extended_data",
    "supp_fig",
    "supp_table",
    "supp_data",
    "supp_movie",
    "supp_file",
)

#: Entry provenance source types in ``paper_sources``.
SOURCE_TYPES: tuple[str, ...] = ("geo_link", "tier2_author", "lab_curated", "promoted_geo")

#: Tier-2 curated override link kinds in ``curated_author_links``.
CURATED_LINK_KINDS: tuple[str, ...] = (
    "included_openalex_id",
    "excluded_openalex_id",
    "included_paper",
    "excluded_paper",
    "needs_review",
)

#: Shared curation note kinds in ``curation_notes``.
CURATION_NOTE_KINDS: tuple[str, ...] = (
    "note",
    "collection",
    "tag",
    "review_decision",
    "promotion",
    "needs_review",
    "star",
)

_AUTHOR_STRUCT = pa.struct([("name", pa.string()), ("affiliations", pa.list_(pa.string()))])
_INSTITUTION_STRUCT = pa.struct(
    [
        ("id", pa.string()),
        ("name", pa.string()),
        ("ror", pa.string()),
        ("lineage", pa.list_(pa.string())),
    ]
)


@dataclass(frozen=True, slots=True)
class TableSpec:
    """Descriptor for one canonical Parquet table: name, schema, sort order, and key constraints."""

    name: str
    schema: pa.Schema
    sort_by: tuple[str, ...]
    key: tuple[str, ...] = ()
    allowed: Mapping[str, tuple[str, ...]] | None = None

    def path(self, directory: Path) -> Path:
        """Return this table's Parquet file path under ``directory``."""
        return directory / f"{self.name}.parquet"

    @property
    def required_columns(self) -> tuple[str, ...]:
        """Return non-nullable column names from the Arrow schema."""
        return tuple(field.name for field in self.schema if not field.nullable)


PAPERS = TableSpec(
    name="papers",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            ("pmid", pa.int64()),
            ("pmcid", pa.string()),
            ("doi", pa.string()),
            ("other_dois", pa.list_(pa.string())),
            ("openalex", pa.string()),
            ("published", pa.date32()),
            ("status", pa.string()),
            ("reason", pa.string()),
            ("xml_tier", pa.string()),
            ("pdf_tier", pa.string()),
            ("added", pa.date32()),
            ("looked_up", pa.date32()),
            ("work_type", pa.string()),
            ("openalex_pdf", pa.bool_()),
            ("host_pdf_urls", pa.list_(pa.string())),
            ("retracted", pa.bool_()),
            ("priority", pa.bool_()),
        ]
    ),
    sort_by=("paper",),
    key=("paper",),
    allowed={"status": STATUSES},
)

PAPER_INFO = TableSpec(
    name="paper_info",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            ("pmid", pa.int64()),
            ("pmcid", pa.string()),
            ("doi", pa.string()),
            ("title", pa.string()),
            ("journal", pa.string()),
            ("published", pa.date32()),
            ("authors", pa.list_(_AUTHOR_STRUCT)),
            ("abstract", pa.string()),
            ("publication_type", pa.list_(pa.string())),
        ]
    ),
    sort_by=("paper",),
    key=("paper",),
)

FILES = TableSpec(
    name="files",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("kind", pa.string(), nullable=False),
            pa.field("name", pa.string(), nullable=False),
            ("path", pa.string()),
            ("size", pa.int64()),
            ("md5", pa.string()),
            ("url", pa.string()),
            ("tier", pa.string()),
            ("label", pa.string()),
            ("caption", pa.string()),
            ("fetched", pa.date32()),
            ("gone", pa.date32()),
            ("etag", pa.string()),
            ("state", pa.string()),
            ("source", pa.string()),
            ("width", pa.int32()),
            ("height", pa.int32()),
            ("effective_dpi", pa.float64()),
            ("mime", pa.string()),
            ("superseded_by", pa.string()),
            ("note", pa.string()),
            ("uploader", pa.string()),
            ("archive_members", pa.list_(pa.string())),
        ]
    ),
    sort_by=("paper", "kind", "name"),
    key=("paper", "kind", "name"),
    allowed={"kind": FILE_KINDS, "state": ASSET_STATES},
)

PAPER_ITEMS = TableSpec(
    name="paper_items",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("item_id", pa.string(), nullable=False),
            ("item_type", pa.string()),
            ("label", pa.string()),
            ("caption", pa.string()),
            ("state", pa.string()),
            ("href", pa.string()),
            ("discovered_from", pa.string()),
            ("note", pa.string()),
        ]
    ),
    sort_by=("paper", "item_id"),
    key=("paper", "item_id"),
    allowed={"item_type": ITEM_TYPES, "state": ASSET_STATES},
)

PAPER_ITEM_FILES = TableSpec(
    name="paper_item_files",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("item_id", pa.string(), nullable=False),
            pa.field("file_kind", pa.string(), nullable=False),
            pa.field("file_name", pa.string(), nullable=False),
            ("role", pa.string()),
        ]
    ),
    sort_by=("paper", "item_id", "file_kind", "file_name"),
    key=("paper", "item_id", "file_kind", "file_name"),
    allowed={"file_kind": FILE_KINDS},
)

PAPER_SOURCES = TableSpec(
    name="paper_sources",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("source_type", pa.string(), nullable=False),
            pa.field("source_id", pa.string(), nullable=False),
            ("active", pa.bool_()),
            ("added", pa.date32()),
            ("added_by", pa.string()),
            ("note", pa.string()),
        ]
    ),
    sort_by=("paper", "source_type", "source_id"),
    key=("paper", "source_type", "source_id"),
    allowed={"source_type": SOURCE_TYPES},
)

AUTHORS_T1 = TableSpec(
    name="authors_t1",
    schema=pa.schema(
        [
            pa.field("author_key", pa.string(), nullable=False),
            ("openalex_id", pa.string()),
            ("orcid", pa.string()),
            ("display_name", pa.string()),
            ("last_known_institutions", pa.list_(_INSTITUTION_STRUCT)),
            ("hydrated_at", pa.date32()),
        ]
    ),
    sort_by=("author_key",),
    key=("author_key",),
)

PAPER_AUTHORS = TableSpec(
    name="paper_authors",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("position", pa.int32(), nullable=False),
            ("author_key", pa.string()),
            ("display_name", pa.string()),
            ("orcid", pa.string()),
            ("raw_orcid", pa.string()),
            ("author_position", pa.string()),
            ("is_corresponding", pa.bool_()),
            ("equal_contrib", pa.bool_()),
            ("institutions", pa.list_(_INSTITUTION_STRUCT)),
            ("institution_rors", pa.list_(pa.string())),
            ("raw_affiliations", pa.list_(pa.string())),
            ("source", pa.string()),
        ]
    ),
    sort_by=("paper", "position"),
    key=("paper", "position"),
)

CURATED_AUTHORS = TableSpec(
    name="curated_authors",
    schema=pa.schema(
        [
            pa.field("author_id", pa.string(), nullable=False),
            pa.field("canonical_name", pa.string(), nullable=False),
            ("name_variants", pa.list_(pa.string())),
            ("orcids", pa.list_(pa.string())),
            ("research_focus", pa.string()),
            ("career_timeline_json", pa.string()),
            ("active", pa.bool_()),
            ("since_year", pa.int32()),
            ("position_filter", pa.string()),
            ("include_types", pa.list_(pa.string())),
            ("status", pa.string()),
            ("reviewed_at", pa.date32()),
            ("reviewed_by", pa.string()),
            ("notes", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    sort_by=("author_id",),
    key=("author_id",),
)

CURATED_AUTHOR_LINKS = TableSpec(
    name="curated_author_links",
    schema=pa.schema(
        [
            pa.field("author_id", pa.string(), nullable=False),
            pa.field("link_kind", pa.string(), nullable=False),
            pa.field("target_id", pa.string(), nullable=False),
            ("doi", pa.string()),
            ("reason", pa.string()),
            ("added_at", pa.string()),
            ("added_by", pa.string()),
        ]
    ),
    sort_by=("author_id", "link_kind", "target_id"),
    key=("author_id", "link_kind", "target_id"),
    allowed={"link_kind": CURATED_LINK_KINDS},
)

CURATION_NOTES = TableSpec(
    name="curation_notes",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            pa.field("note_id", pa.string(), nullable=False),
            ("kind", pa.string()),
            ("value", pa.string()),
            ("author", pa.string()),
            ("updated_at", pa.string()),
            ("deleted", pa.bool_()),
        ]
    ),
    sort_by=("paper", "note_id"),
    key=("paper", "note_id"),
    allowed={"kind": CURATION_NOTE_KINDS},
)

CURATION_AUDIT = TableSpec(
    name="curation_audit",
    schema=pa.schema(
        [
            pa.field("timestamp", pa.string(), nullable=False),
            ("actor", pa.string()),
            ("role", pa.string()),
            ("site", pa.string()),
            ("batch_id", pa.string()),
            pa.field("target_table", pa.string(), nullable=False),
            pa.field("target_key", pa.string(), nullable=False),
            ("action", pa.string()),
            ("detail_json", pa.string()),
        ]
    ),
    sort_by=("timestamp", "actor", "target_table", "target_key"),
)

PAPER_REKEYS = TableSpec(
    name="paper_rekeys",
    schema=pa.schema(
        [
            pa.field("old_key", pa.string(), nullable=False),
            pa.field("new_key", pa.string(), nullable=False),
            ("rekeyed_at", pa.string()),
        ]
    ),
    sort_by=("old_key",),
    key=("old_key",),
)

MANIFEST = TableSpec(
    name="manifest",
    schema=pa.schema(
        [
            pa.field("table", pa.string(), nullable=False),
            pa.field("filename", pa.string(), nullable=False),
            ("rows", pa.int64()),
            ("bytes", pa.int64()),
            ("sha256", pa.string()),
        ]
    ),
    sort_by=("table",),
    key=("table",),
)

ATTEMPTS = TableSpec(
    name="attempts",
    schema=pa.schema(
        [
            pa.field("paper", pa.string(), nullable=False),
            ("tier", pa.string()),
            ("date", pa.date32()),
            ("account", pa.string()),
            ("outcome", pa.string()),
            ("detail", pa.string()),
        ]
    ),
    sort_by=("paper", "date", "tier", "account", "outcome", "detail"),
)

#: Canonical release data tables (excluding ``manifest`` and job-internal ``attempts``).
RELEASE_DATA_TABLES: tuple[TableSpec, ...] = (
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
    CURATION_AUDIT,
    PAPER_REKEYS,
)

#: All 14 canonical release tables (data tables plus ``manifest``).
RELEASE_TABLES: tuple[TableSpec, ...] = (*RELEASE_DATA_TABLES, MANIFEST)

#: Every Parquet table written in a local store release (release tables plus job-internal attempts).
ALL_TABLES: tuple[TableSpec, ...] = (*RELEASE_TABLES, ATTEMPTS)

#: Mapping of table name to its :class:`TableSpec`.
TABLES_BY_NAME: Mapping[str, TableSpec] = {spec.name: spec for spec in ALL_TABLES}


def whole_row(spec: TableSpec, row: Mapping[str, Any]) -> dict[str, Any]:
    """Return ``row`` populated with every column of ``spec`` (missing columns set to None)."""
    return {**dict.fromkeys(spec.schema.names), **row}


def write_table(
    directory: Path,
    spec: TableSpec,
    rows: Iterable[Mapping[str, Any]],
    *,
    atomic: bool = True,
) -> Path:
    """Validate, sort, and write ``rows`` to ``<directory>/<spec.name>.parquet``.

    Raises
    ------
    ValueError
        If a row contains unknown columns, misses a required non-null column, violates an
        allowed vocabulary, or duplicates a primary key.
    """
    path, _, _ = write_table_with_digest(directory, spec, rows, atomic=atomic)
    return path


def write_table_with_digest(
    directory: Path,
    spec: TableSpec,
    rows: Iterable[Mapping[str, Any]],
    *,
    atomic: bool = True,
) -> tuple[Path, int, str]:
    """Validate, sort, and write ``rows`` to Parquet, returning ``(path, byte_size, sha256)``.

    Raises
    ------
    ValueError
        If a row contains unknown columns, misses a required non-null column, violates an
        allowed vocabulary, or duplicates a primary key.
    """
    names = set(spec.schema.names)
    required = spec.required_columns
    checked: list[Mapping[str, Any]] = []
    for row in rows:
        unknown = set(row) - names
        if unknown:
            raise ValueError(f"{spec.name}: unknown columns {sorted(unknown)}")
        for col in required:
            if row.get(col) is None or row.get(col) == "":
                raise ValueError(f"{spec.name}: missing required column {col!r} in {dict(row)}")
        for col, values in (spec.allowed or {}).items():
            val = row.get(col)
            if val is not None and val not in values:
                raise ValueError(f"{spec.name}: {col} {val!r} is not one of {values}")
        checked.append(row)

    table = pa.Table.from_pylist(checked, schema=spec.schema)
    if len(checked) > 1 and spec.sort_by:
        table = table.sort_by([(col, "ascending") for col in spec.sort_by])
    if spec.key:
        keys = list(zip(*(table.column(col).to_pylist() for col in spec.key), strict=True))
        if len(set(keys)) != len(keys):
            raise ValueError(f"{spec.name}: duplicate key on {', '.join(spec.key)}")

    sink = pa.BufferOutputStream()
    pq.write_table(
        table,
        sink,
        row_group_size=ROW_GROUP_ROWS,
        compression="zstd",
        compression_level=3,
    )
    payload = memoryview(sink.getvalue())
    digest = hashlib.sha256(payload).hexdigest()
    size = len(payload)

    directory.mkdir(parents=True, exist_ok=True)
    target = spec.path(directory)
    if atomic:
        tmp = target.with_name(f".{target.name}.tmp")
        try:
            tmp.write_bytes(payload)
            tmp.replace(target)
        finally:
            tmp.unlink(missing_ok=True)
    else:
        target.write_bytes(payload)
    return target, size, digest


def read_table(
    directory: Path,
    spec: TableSpec,
    *,
    filters: list[Any] | None = None,
    columns: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Read rows from ``<directory>/<spec.name>.parquet`` with optional PyArrow filters/columns."""
    path = spec.path(directory)
    if not path.is_file():
        return []
    if filters is None:
        return pq.ParquetFile(path).read(columns=columns, use_threads=False).to_pylist()
    if columns is not None:
        return pq.read_table(path, columns=columns, filters=filters, use_threads=False).to_pylist()
    return pq.read_table(path, schema=spec.schema, filters=filters, use_threads=False).to_pylist()


def file_sha256(path: Path) -> str:
    """Return the hex SHA-256 digest of ``path``."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65_536):
            digest.update(chunk)
    return digest.hexdigest()
