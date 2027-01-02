"""Multi-source entry provenance (``paper_sources``) and shared lab curation records."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import tempfile
from collections.abc import Collection, Iterable, Sequence
from pathlib import Path
from typing import Any

from labpaper.keys import is_local_key, new_local_key, paper_key
from labpaper.store.layout import RELEASES, utc_stamp
from labpaper.store.release import (
    NON_GEO_SOURCES,
    build_doi_index,
    is_priority_paper,
    read_gcs_head,
    resolve_paper_key,
    sync_priority_flags,
)
from labpaper.store.schemas import (
    SOURCE_TYPES,
    TableSpec,
    read_table,
)
from labpaper.store.tables import PaperTables
from labpaper.sync.gcs import GcsBackend
from labpaper.sync.inbox import DeltaOp, upload_inbox_batch, write_local_batch

#: Canonical ``note_id`` used in ``curation_notes`` for a paper's promotion flag.
PROMOTION_NOTE_ID = "priority_promoted"


def new_curation_batch_id(prefix: str = "curate") -> str:
    """Generate a unique UTC timestamped inbox batch identifier."""
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}-{stamp}-{os.urandom(3).hex()}"


def read_gcs_release_tables(
    backend: GcsBackend,
    specs: Sequence[TableSpec],
) -> tuple[str | None, dict[str, list[dict[str, Any]]]]:
    """Read a subset of Parquet tables from the active GCS release snapshot.

    Returns ``(None, {spec.name: []})`` when the bucket has no ``current/head.json`` yet.
    """
    rows_by_name: dict[str, list[dict[str, Any]]] = {spec.name: [] for spec in specs}
    head, _ = read_gcs_head(backend)
    if head is None:
        return None, rows_by_name
    with tempfile.TemporaryDirectory(prefix="labpaper-gcs-read-") as tmp:
        tmp_dir = Path(tmp)
        for spec in specs:
            obj_name = f"{RELEASES}/{head.release_id}/{spec.name}.parquet"
            local_path = spec.path(tmp_dir)
            try:
                backend.download_file(obj_name, local_path)
            except FileNotFoundError:
                continue
            rows_by_name[spec.name] = read_table(tmp_dir, spec)
    return head.release_id, rows_by_name


def resolve_key_in_rows(paper: str, paper_rows: Iterable[dict[str, Any]]) -> tuple[str, bool]:
    """Resolve ``paper`` against ``papers`` rows, returning ``(canonical_key, exists)``."""
    rows = list(paper_rows)
    known = {str(row["paper"]) for row in rows}
    resolved = resolve_paper_key(paper, known, build_doi_index(rows))
    if resolved is not None:
        return resolved, True
    return paper_key(paper), False


def emit_curation_batch(
    ops: Sequence[DeltaOp],
    *,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
    role: str = "human",
    created_at: str | None = None,
    prefix: str = "curate",
) -> tuple[str | None, Path | None]:
    """Write and/or upload a metadata-only curation inbox batch if any target is set."""
    if inbox_root is None and gcs_backend is None:
        return None, None
    resolved_id = batch_id or new_curation_batch_id(prefix=prefix)
    ts = created_at or utc_stamp()
    batch_dir: Path | None = None
    if inbox_root is not None:
        root_path = Path(inbox_root)
        inbox_base = root_path if root_path.name == "inbox" else root_path / "inbox"
        batch_dir = write_local_batch(
            inbox_base / site / resolved_id,
            site,
            resolved_id,
            ops,
            role=role,
            created_at=ts,
        )
    if gcs_backend is not None:
        upload_inbox_batch(
            gcs_backend,
            site,
            resolved_id,
            ops,
            role=role,
            created_at=ts,
        )
    return resolved_id, batch_dir


def _resolve_existing_or_canonical(tables: PaperTables, paper: str) -> str:
    return tables.resolve_key(paper) or paper_key(paper)


def is_priority(tables: PaperTables, paper: str) -> bool:
    """Return whether ``paper`` has at least one active non-GEO provenance source."""
    key = _resolve_existing_or_canonical(tables, paper)
    return is_priority_paper(key, tables.sources_for(key))


def _sync_paper_priority(tables: PaperTables, key: str) -> bool:
    sources = tables.sources_for(key)
    if key in tables.papers:
        return key in sync_priority_flags((tables.papers[key],), sources)
    return is_priority_paper(key, sources)


def finalize_demotion(
    tables: PaperTables,
    paper: str,
    *,
    reason: str = "demoted",
) -> tuple[bool, int]:
    """Refresh ``priority`` for ``paper`` and non-destructively close ``lost`` items if demoted.

    Never deletes downloaded physical files. When no active non-GEO source remains in
    ``paper_sources``, clears ``papers[key]["priority"]`` to ``False`` and transitions every
    open ``lost`` row in ``paper_items`` to ``superseded`` with ``note=reason``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper identifier.
    reason : str
        Note recorded on closed ``paper_items`` rows (default ``"demoted"``).

    Returns
    -------
    tuple of (bool, int)
        ``(still_priority, closed_lost_items)``.
    """
    key = _resolve_existing_or_canonical(tables, paper)
    still_priority = _sync_paper_priority(tables, key)
    closed_lost = 0
    if not still_priority:
        for item in tables.items_for(key):
            if item.get("state") == "lost":
                tables.put_item({**item, "state": "superseded", "note": reason})
                closed_lost += 1
    return still_priority, closed_lost


def add_source(
    tables: PaperTables,
    paper: str,
    source_type: str,
    *,
    source_ref: str | None = None,
    active: bool = True,
    actor: str = "system",
    note: str | None = None,
    today: dt.date | None = None,
    now: str | None = None,
) -> dict[str, Any]:
    """Record an entry-provenance row in ``paper_sources`` and refresh the paper's priority flag.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    paper : str
        Paper identifier (PMID, DOI, alias DOI, or ``local:<ulid>``).
    source_type : str
        One of ``geo_link``, ``tier2_author``, ``lab_curated``, or ``promoted_geo``.
    source_ref : str, optional
        Source-specific identifier (e.g. GEO accession, Tier-2 author ID, curator handle).
    active : bool
        Whether this provenance entry is currently active.
    actor : str
        Actor recording the provenance entry.
    note : str, optional
        Optional short provenance note.
    today : datetime.date, optional
        UTC date stored in ``paper_sources.added``; defaults to today in UTC.
    now : str, optional
        Optional UTC timestamp (unused unless auditing; accepted for interface symmetry).

    Returns
    -------
    dict
        Stored ``paper_sources`` row.

    Raises
    ------
    ValueError
        If ``source_type`` is not a recognized provenance source type.
    """
    _ = now
    if source_type not in SOURCE_TYPES:
        raise ValueError(f"unknown source_type {source_type!r}; expected one of {SOURCE_TYPES}")
    key = _resolve_existing_or_canonical(tables, paper)
    source_id = (source_ref or source_type).strip()
    if not source_id:
        raise ValueError("source_ref cannot be blank")
    added_date = today if today is not None else dt.datetime.now(dt.UTC).date()
    row: dict[str, Any] = {
        "paper": key,
        "source_type": source_type,
        "source_id": source_id,
        "active": bool(active),
        "added": added_date,
        "added_by": actor,
        "note": note,
    }
    tables.put_source(row)
    _sync_paper_priority(tables, key)
    return next(
        s
        for s in tables.sources_for(key)
        if s["source_type"] == source_type and s["source_id"] == source_id
    )


def promote_paper(
    tables: PaperTables,
    paper: str,
    *,
    actor: str,
    note: str | None = None,
    today: dt.date | None = None,
    now: str | None = None,
) -> str:
    """Promote an existing paper to priority via ``promoted_geo``, note, and audit entry.

    Raises
    ------
    KeyError
        If ``paper`` is not present in ``tables.papers``.
    """
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    ts = now or utc_stamp()
    added_date = today if today is not None else dt.datetime.now(dt.UTC).date()

    add_source(
        tables,
        key,
        "promoted_geo",
        source_ref=f"promoted:{actor}",
        active=True,
        actor=actor,
        note=note,
        today=added_date,
        now=ts,
    )
    tables.put_curation_note(
        {
            "paper": key,
            "note_id": PROMOTION_NOTE_ID,
            "kind": "promotion",
            "value": note or PROMOTION_NOTE_ID,
            "author": actor,
            "updated_at": ts,
            "deleted": False,
        }
    )
    tables.append_audit(
        {
            "timestamp": ts,
            "actor": actor,
            "role": "curator",
            "site": "local",
            "batch_id": None,
            "target_table": "papers",
            "target_key": key,
            "action": "priority_promoted",
            "detail_json": json.dumps({"note": note}, sort_keys=True),
        }
    )
    return key


def demote_paper(
    tables: PaperTables,
    paper: str,
    *,
    actor: str,
    note: str | None = None,
    source_types: Collection[str] | None = None,
    now: str | None = None,
) -> int:
    """Non-destructively demote a priority paper without deleting any downloaded files.

    Deactivates matching non-GEO ``paper_sources`` rows, recomputes ``priority``, closes
    open ``lost`` rows in ``paper_items`` (marking them ``superseded`` with a demotion note
    to preserve history) when no active non-GEO source remains, and appends an audit entry.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    paper : str
        Paper identifier to demote.
    actor : str
        Curator performing the demotion.
    note : str, optional
        Reason for demotion recorded on closed items and the audit entry.
    source_types : collection of str, optional
        Specific non-GEO source types to deactivate; defaults to all non-GEO source types.
    now : str, optional
        UTC timestamp override for audit and note rows.

    Returns
    -------
    int
        Number of open ``lost`` rows closed in ``paper_items``.

    Raises
    ------
    KeyError
        If ``paper`` is not present in ``tables.papers``.
    """
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    ts = now or utc_stamp()
    target_types = (
        set(NON_GEO_SOURCES) if source_types is None else set(source_types) & set(NON_GEO_SOURCES)
    )

    for src in tables.sources_for(key):
        if src["source_type"] in target_types and src.get("active") is not False:
            tables.put_source({**src, "active": False, "note": note or src.get("note")})

    for existing_note in list(tables.curation_notes):
        if (
            existing_note["paper"] == key
            and existing_note["note_id"] == PROMOTION_NOTE_ID
            and not existing_note.get("deleted")
        ):
            tables.put_curation_note(
                {**existing_note, "deleted": True, "author": actor, "updated_at": ts}
            )

    reason_note = f"demoted: {note}" if note else "demoted"
    still_priority, closed_lost = finalize_demotion(tables, key, reason=reason_note)

    tables.append_audit(
        {
            "timestamp": ts,
            "actor": actor,
            "role": "curator",
            "site": "local",
            "batch_id": None,
            "target_table": "papers",
            "target_key": key,
            "action": "demoted",
            "detail_json": json.dumps(
                {
                    "closed_lost_items": closed_lost,
                    "still_priority": still_priority,
                    "note": note,
                },
                sort_keys=True,
            ),
        }
    )
    return closed_lost


def tag_paper(
    tables: PaperTables,
    paper: str,
    collection_or_tag: str,
    *,
    kind: str = "collection",
    remove: bool = False,
    actor: str = "curator",
    now: str | None = None,
) -> dict[str, Any]:
    """Attach or remove a named ``collection`` or ``tag`` curation record on an existing paper.

    Raises
    ------
    KeyError
        If ``paper`` is not present in ``tables.papers``.
    ValueError
        If ``kind`` is not ``"collection"`` or ``"tag"``, or the label is empty.
    """
    if kind not in ("collection", "tag"):
        raise ValueError(f"kind must be 'collection' or 'tag', got {kind!r}")
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    label = collection_or_tag.strip()
    if not label:
        raise ValueError(f"{kind} name cannot be empty")
    ts = now or utc_stamp()
    note_id = f"{kind}:{label.lower()}"
    tables.put_curation_note(
        {
            "paper": key,
            "note_id": note_id,
            "kind": kind,
            "value": label,
            "author": actor,
            "updated_at": ts,
            "deleted": bool(remove),
        }
    )
    tables.append_audit(
        {
            "timestamp": ts,
            "actor": actor,
            "role": "curator",
            "site": "local",
            "batch_id": None,
            "target_table": "curation_notes",
            "target_key": f"{key}/{note_id}",
            "action": f"{'remove' if remove else 'add'}_{kind}",
            "detail_json": json.dumps({"value": label}, sort_keys=True),
        }
    )
    return next(n for n in tables.curation_notes if n["paper"] == key and n["note_id"] == note_id)


def add_reading_note(
    tables: PaperTables,
    paper: str,
    body: str,
    *,
    actor: str = "curator",
    note_id: str | None = None,
    now: str | None = None,
) -> dict[str, Any]:
    """Attach a short reading note to an existing paper in ``curation_notes``.

    Raises
    ------
    KeyError
        If ``paper`` is not present in ``tables.papers``.
    ValueError
        If ``body`` is empty after stripping whitespace.
    """
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    text = body.strip()
    if not text:
        raise ValueError("reading note body cannot be empty")
    ts = now or utc_stamp()
    digest = hashlib.sha256(f"{actor}:{ts}:{text}".encode()).hexdigest()[:8]
    nid = note_id or f"note:{ts}:{digest}"
    tables.put_curation_note(
        {
            "paper": key,
            "note_id": nid,
            "kind": "note",
            "value": text,
            "author": actor,
            "updated_at": ts,
            "deleted": False,
        }
    )
    tables.append_audit(
        {
            "timestamp": ts,
            "actor": actor,
            "role": "curator",
            "site": "local",
            "batch_id": None,
            "target_table": "curation_notes",
            "target_key": f"{key}/{nid}",
            "action": "add_note",
            "detail_json": json.dumps({"length": len(text)}, sort_keys=True),
        }
    )
    return next(n for n in tables.curation_notes if n["paper"] == key and n["note_id"] == nid)


def add_manual_paper(
    tables: PaperTables,
    identifier: str | None = None,
    *,
    title: str | None = None,
    actor: str = "curator",
    collections: Iterable[str] = (),
    tags: Iterable[str] = (),
    note: str | None = None,
    today: dt.date | None = None,
    now: str | None = None,
) -> str:
    """Manually add a paper by PMID, DOI, ``local:<ulid>``, or freshly generated ``local:`` key.

    Records an active ``lab_curated`` source (making the paper priority), optional title in
    ``paper_info``, collections/tags, reading note, and an audit entry.

    Returns
    -------
    str
        Canonical paper key for the added or matched paper.
    """
    key = (
        new_local_key()
        if identifier is None
        else _resolve_existing_or_canonical(tables, identifier)
    )
    added_date = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()

    is_pmid = key.isdigit()
    is_doi = not is_pmid and not is_local_key(key)
    pmid_val = int(key) if is_pmid else None
    doi_val = key if is_doi else None

    if key not in tables.papers:
        tables.add_paper(
            {
                "paper": key,
                "pmid": pmid_val,
                "doi": doi_val,
                "added": added_date,
                "priority": True,
            }
        )

    if title is not None:
        existing_info = dict(tables.info.get(key) or {})
        tables.put_info(
            {
                **existing_info,
                "paper": key,
                "pmid": existing_info.get("pmid") or pmid_val,
                "doi": existing_info.get("doi") or doi_val,
                "title": title,
            }
        )

    add_source(
        tables,
        key,
        "lab_curated",
        source_ref=f"manual:{actor}",
        active=True,
        actor=actor,
        note=note,
        today=added_date,
        now=ts,
    )
    for col in collections:
        tag_paper(tables, key, col, kind="collection", actor=actor, now=ts)
    for tag in tags:
        tag_paper(tables, key, tag, kind="tag", actor=actor, now=ts)
    if note:
        add_reading_note(tables, key, note, actor=actor, now=ts)

    tables.append_audit(
        {
            "timestamp": ts,
            "actor": actor,
            "role": "curator",
            "site": "local",
            "batch_id": None,
            "target_table": "papers",
            "target_key": key,
            "action": "manual_add",
            "detail_json": json.dumps({"title": title}, sort_keys=True),
        }
    )
    return key
