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
    resolve_rekey_chain,
    sync_priority_flags,
)
from labpaper.store.schemas import (
    CURATION_NOTES,
    PAPER_INFO,
    PAPER_ITEMS,
    PAPER_REKEYS,
    PAPER_SOURCES,
    PAPERS,
    SOURCE_TYPES,
    TableSpec,
    read_table,
)
from labpaper.store.tables import PaperTables
from labpaper.sync.gcs import GcsBackend
from labpaper.sync.inbox import DeltaOp, upload_inbox_batch, write_local_batch

#: Canonical ``note_id`` used in ``curation_notes`` for a paper's promotion flag.
PROMOTION_NOTE_ID = "priority_promoted"

#: Canonical ``note_id`` used in ``curation_notes`` for a paper's shared star state.
STAR_NOTE_ID = "star"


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


def resolve_key_in_rows(
    paper: str,
    paper_rows: Iterable[dict[str, Any]],
    rekey_rows: Iterable[dict[str, Any]] = (),
) -> tuple[str, bool]:
    """Resolve ``paper`` against ``papers`` and ``paper_rekeys`` rows."""
    rows = list(paper_rows)
    known = {str(row["paper"]) for row in rows}
    normalized = paper_key(paper)
    if normalized in known:
        return normalized, True
    rekey_map = {str(row["old_key"]): str(row["new_key"]) for row in rekey_rows}
    rekeyed = resolve_rekey_chain(rekey_map, normalized)
    if rekeyed is not None and rekeyed in known:
        return rekeyed, True
    resolved = resolve_paper_key(normalized, known, build_doi_index(rows))
    if resolved is not None:
        return resolved, True
    return normalized, False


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


def _clean_actor(actor: str) -> str:
    cleaned = actor.strip()
    if not cleaned:
        raise ValueError("actor cannot be empty")
    return cleaned


def _make_note_id(actor: str, ts: str, body: str, explicit_id: str | None = None) -> str:
    if explicit_id:
        return explicit_id
    digest = hashlib.sha256(f"{actor}:{ts}:{body}".encode()).hexdigest()[:8]
    return f"note:{ts}:{digest}"


def _build_tag_note(
    key: str,
    label: str,
    *,
    kind: str,
    remove: bool,
    actor: str,
    ts: str,
) -> tuple[dict[str, Any], str]:
    if kind not in ("collection", "tag"):
        raise ValueError(f"kind must be 'collection' or 'tag', got {kind!r}")
    cleaned = label.strip()
    if not cleaned:
        raise ValueError(f"{kind} name cannot be empty")
    note_id = f"{kind}:{cleaned.lower()}"
    row: dict[str, Any] = {
        "paper": key,
        "note_id": note_id,
        "kind": kind,
        "value": cleaned,
        "author": actor,
        "updated_at": ts,
        "deleted": bool(remove),
    }
    action = f"{'remove' if remove else 'add'}_{kind}"
    return row, action


def _build_star_note(
    key: str,
    *,
    starred: bool,
    actor: str,
    ts: str,
) -> tuple[dict[str, Any], str]:
    row: dict[str, Any] = {
        "paper": key,
        "note_id": STAR_NOTE_ID,
        "kind": "star",
        "value": STAR_NOTE_ID,
        "author": actor,
        "updated_at": ts,
        "deleted": not bool(starred),
    }
    action = "star" if starred else "unstar"
    return row, action


def _build_reading_note(
    key: str,
    body: str,
    *,
    actor: str,
    ts: str,
    note_id: str | None = None,
) -> dict[str, Any]:
    text = body.strip()
    if not text:
        raise ValueError("reading note body cannot be empty")
    nid = _make_note_id(actor, ts, text, explicit_id=note_id)
    return {
        "paper": key,
        "note_id": nid,
        "kind": "note",
        "value": text,
        "author": actor,
        "updated_at": ts,
        "deleted": False,
    }


def _build_audit_row(
    *,
    ts: str,
    actor: str,
    target_table: str,
    target_key: str,
    action: str,
    detail: dict[str, Any],
    site: str = "local",
    batch_id: str | None = None,
    role: str = "human",
) -> dict[str, Any]:
    return {
        "timestamp": ts,
        "actor": actor,
        "role": role,
        "site": site,
        "batch_id": batch_id,
        "target_table": target_table,
        "target_key": target_key,
        "action": action,
        "detail_json": json.dumps(detail, sort_keys=True),
    }


def _upsert_op(
    table: str,
    row: dict[str, Any],
    *,
    ts: str,
    actor: str,
    role: str = "human",
) -> DeltaOp:
    return DeltaOp(op="upsert", table=table, role=role, ts=ts, actor=actor, row=dict(row))


def _audit_delta_op(
    audit_row: dict[str, Any],
    *,
    ts: str,
    actor: str,
    site: str,
    batch_id: str,
    role: str = "human",
) -> DeltaOp:
    return DeltaOp(
        op="append",
        table="curation_audit",
        role=role,
        ts=ts,
        actor=actor,
        row={**audit_row, "role": role, "site": site, "batch_id": batch_id},
    )


def _resolve_existing_gcs_paper(
    paper: str,
    gcs_backend: GcsBackend | None,
    specs: Sequence[TableSpec] = (PAPERS,),
) -> tuple[str, dict[str, list[dict[str, Any]]]]:
    if gcs_backend is None:
        return paper_key(paper), {spec.name: [] for spec in specs}
    read_specs = tuple(specs) if PAPER_REKEYS in specs else (*specs, PAPER_REKEYS)
    _, gcs_tables = read_gcs_release_tables(gcs_backend, read_specs)
    key, exists = resolve_key_in_rows(
        paper,
        gcs_tables[PAPERS.name],
        gcs_tables.get(PAPER_REKEYS.name, ()),
    )
    if not exists:
        raise KeyError(f"paper {key!r} does not exist")
    return key, gcs_tables


def _plan_demotion(
    key: str,
    paper_sources: Iterable[dict[str, Any]],
    paper_items: Iterable[dict[str, Any]],
    curation_notes: Iterable[dict[str, Any]],
    *,
    effective_types: set[str],
    actor: str,
    note: str | None,
    ts: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Compute deactivated sources, soft-deleted promotion notes, closed lost items, and priority."""
    deactivated_sources: list[dict[str, Any]] = []
    updated_sources: list[dict[str, Any]] = []
    for src in paper_sources:
        if str(src["paper"]) != key:
            continue
        if src["source_type"] in effective_types and src.get("active") is not False:
            updated = {**src, "active": False, "note": note or src.get("note")}
            deactivated_sources.append(updated)
            updated_sources.append(updated)
        else:
            updated_sources.append(dict(src))

    deleted_promo_notes: list[dict[str, Any]] = []
    if "promoted_geo" in effective_types:
        for existing_note in curation_notes:
            if (
                str(existing_note["paper"]) == key
                and existing_note["note_id"] == PROMOTION_NOTE_ID
                and not existing_note.get("deleted")
            ):
                deleted_promo_notes.append(
                    {
                        **existing_note,
                        "deleted": True,
                        "author": actor,
                        "updated_at": ts,
                    }
                )

    still_priority = is_priority_paper(key, updated_sources)
    closed_items: list[dict[str, Any]] = []
    if not still_priority:
        reason_note = f"demoted: {note}" if note else "demoted"
        for item in paper_items:
            if str(item["paper"]) == key and item.get("state") == "lost":
                closed_items.append({**item, "state": "superseded", "note": reason_note})

    return deactivated_sources, deleted_promo_notes, closed_items, still_priority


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
        _build_audit_row(
            ts=ts,
            actor=actor,
            target_table="papers",
            target_key=key,
            action="priority_promoted",
            detail={"note": note},
        )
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

    Deactivates matching non-GEO ``paper_sources`` rows, soft-deletes ``priority_promoted``
    when ``promoted_geo`` is included in ``source_types``, recomputes ``priority``, closes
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

    deactivated_sources, deleted_promo_notes, closed_items, still_priority = _plan_demotion(
        key,
        tables.sources_for(key),
        tables.items_for(key),
        tables.curation_notes,
        effective_types=target_types,
        actor=actor,
        note=note,
        ts=ts,
    )
    for updated_src in deactivated_sources:
        tables.put_source(updated_src)
    for deleted_note in deleted_promo_notes:
        tables.put_curation_note(deleted_note)
    _sync_paper_priority(tables, key)
    for closed_item in closed_items:
        tables.put_item(closed_item)

    closed_lost = len(closed_items)
    tables.append_audit(
        _build_audit_row(
            ts=ts,
            actor=actor,
            target_table="papers",
            target_key=key,
            action="demoted",
            detail={
                "closed_lost_items": closed_lost,
                "still_priority": still_priority,
                "note": note,
            },
        )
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
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    ts = now or utc_stamp()
    note_row, action = _build_tag_note(
        key,
        collection_or_tag,
        kind=kind,
        remove=remove,
        actor=actor,
        ts=ts,
    )
    note_id = str(note_row["note_id"])
    tables.put_curation_note(note_row)
    tables.append_audit(
        _build_audit_row(
            ts=ts,
            actor=actor,
            target_table="curation_notes",
            target_key=f"{key}/{note_id}",
            action=action,
            detail={"value": note_row["value"]},
        )
    )
    return next(n for n in tables.curation_notes if n["paper"] == key and n["note_id"] == note_id)


def star_paper(
    tables: PaperTables,
    paper: str,
    *,
    starred: bool = True,
    actor: str = "curator",
    now: str | None = None,
) -> dict[str, Any]:
    """Star or unstar an existing paper via canonical ``curation_notes`` (``kind='star'``).

    Raises
    ------
    KeyError
        If ``paper`` is not present in ``tables.papers``.
    ValueError
        If ``actor`` is empty.
    """
    clean_actor = _clean_actor(actor)
    key = _resolve_existing_or_canonical(tables, paper)
    if key not in tables.papers:
        raise KeyError(f"paper {key!r} does not exist")
    ts = now or utc_stamp()
    note_row, action = _build_star_note(key, starred=starred, actor=clean_actor, ts=ts)
    tables.put_curation_note(note_row)
    tables.append_audit(
        _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="curation_notes",
            target_key=f"{key}/{STAR_NOTE_ID}",
            action=action,
            detail={"starred": bool(starred)},
        )
    )
    return next(
        n for n in tables.curation_notes if n["paper"] == key and n["note_id"] == STAR_NOTE_ID
    )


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
    ts = now or utc_stamp()
    note_row = _build_reading_note(key, body, actor=actor, ts=ts, note_id=note_id)
    nid = str(note_row["note_id"])
    tables.put_curation_note(note_row)
    tables.append_audit(
        _build_audit_row(
            ts=ts,
            actor=actor,
            target_table="curation_notes",
            target_key=f"{key}/{nid}",
            action="add_note",
            detail={"length": len(str(note_row["value"]))},
        )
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
        _build_audit_row(
            ts=ts,
            actor=actor,
            target_table="papers",
            target_key=key,
            action="manual_add",
            detail={"title": title},
        )
    )
    return key


def curate_add(
    tables: PaperTables | None,
    identifier: str | None = None,
    *,
    title: str | None = None,
    actor: str = "curator",
    collections: Iterable[str] = (),
    tags: Iterable[str] = (),
    note: str | None = None,
    today: dt.date | None = None,
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode manual paper addition across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    day = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()
    col_list = list(collections)
    tag_list = list(tags)
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
    ops: list[DeltaOp] = []

    if tables is not None:
        existed = identifier is not None and (tables.resolve_key(identifier) in tables.papers)
        prev_audit_len = len(tables.curation_audit)
        key = add_manual_paper(
            tables,
            identifier,
            title=title,
            actor=clean_actor,
            collections=col_list,
            tags=tag_list,
            note=note,
            today=day,
            now=ts,
        )
        if emit_batch:
            assert resolved_batch_id is not None
            if not existed:
                ops.append(_upsert_op("papers", tables.papers[key], ts=ts, actor=clean_actor))
            if title is not None and key in tables.info:
                ops.append(_upsert_op("paper_info", tables.info[key], ts=ts, actor=clean_actor))
            src_id = f"manual:{clean_actor}"
            for src in tables.sources_for(key):
                if src["source_type"] == "lab_curated" and src["source_id"] == src_id:
                    ops.append(_upsert_op("paper_sources", src, ts=ts, actor=clean_actor))
            for note_row in tables.curation_notes:
                if note_row["paper"] == key and note_row.get("updated_at") == ts:
                    ops.append(_upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor))
            for audit_row in tables.curation_audit[prev_audit_len:]:
                ops.append(
                    _audit_delta_op(
                        audit_row,
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                    )
                )
    else:
        assert resolved_batch_id is not None
        existed = False
        existing_info: dict[str, Any] = {}
        if identifier is None:
            key = new_local_key()
        elif gcs_backend is not None:
            _, gcs_tables = read_gcs_release_tables(gcs_backend, (PAPERS, PAPER_INFO, PAPER_REKEYS))
            key, existed = resolve_key_in_rows(
                identifier,
                gcs_tables[PAPERS.name],
                gcs_tables[PAPER_REKEYS.name],
            )
            for info_row in gcs_tables[PAPER_INFO.name]:
                if str(info_row["paper"]) == key:
                    existing_info = dict(info_row)
                    break
        else:
            key = paper_key(identifier)

        is_pmid = key.isdigit()
        is_doi = not is_pmid and not is_local_key(key)
        pmid_val = int(key) if is_pmid else None
        doi_val = key if is_doi else None

        if not existed:
            ops.append(
                _upsert_op(
                    "papers",
                    {
                        "paper": key,
                        "pmid": pmid_val,
                        "doi": doi_val,
                        "added": day,
                        "priority": True,
                    },
                    ts=ts,
                    actor=clean_actor,
                )
            )
        if title is not None:
            ops.append(
                _upsert_op(
                    "paper_info",
                    {
                        **existing_info,
                        "paper": key,
                        "pmid": existing_info.get("pmid") or pmid_val,
                        "doi": existing_info.get("doi") or doi_val,
                        "title": title,
                    },
                    ts=ts,
                    actor=clean_actor,
                )
            )
        ops.append(
            _upsert_op(
                "paper_sources",
                {
                    "paper": key,
                    "source_type": "lab_curated",
                    "source_id": f"manual:{clean_actor}",
                    "active": True,
                    "added": day,
                    "added_by": clean_actor,
                    "note": note,
                },
                ts=ts,
                actor=clean_actor,
            )
        )
        for kind_name, labels in (("collection", col_list), ("tag", tag_list)):
            for raw_label in labels:
                note_row, action = _build_tag_note(
                    key,
                    raw_label,
                    kind=kind_name,
                    remove=False,
                    actor=clean_actor,
                    ts=ts,
                )
                ops.append(_upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor))
                ops.append(
                    _audit_delta_op(
                        _build_audit_row(
                            ts=ts,
                            actor=clean_actor,
                            target_table="curation_notes",
                            target_key=f"{key}/{note_row['note_id']}",
                            action=action,
                            detail={"value": note_row["value"]},
                        ),
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                    )
                )
        if note:
            reading_row = _build_reading_note(key, note, actor=clean_actor, ts=ts)
            ops.append(_upsert_op("curation_notes", reading_row, ts=ts, actor=clean_actor))
            ops.append(
                _audit_delta_op(
                    _build_audit_row(
                        ts=ts,
                        actor=clean_actor,
                        target_table="curation_notes",
                        target_key=f"{key}/{reading_row['note_id']}",
                        action="add_note",
                        detail={"length": len(str(reading_row["value"]))},
                    ),
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                )
            )
        ops.append(
            _audit_delta_op(
                _build_audit_row(
                    ts=ts,
                    actor=clean_actor,
                    target_table="papers",
                    target_key=key,
                    action="manual_add",
                    detail={"title": title},
                ),
                ts=ts,
                actor=clean_actor,
                site=site,
                batch_id=resolved_batch_id,
            )
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "paper_key": key,
        "priority": True,
    }


def curate_promote(
    tables: PaperTables | None,
    paper: str,
    *,
    actor: str = "curator",
    note: str | None = None,
    today: dt.date | None = None,
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode priority promotion across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    day = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
    ops: list[DeltaOp] = []

    if tables is not None:
        key = promote_paper(tables, paper, actor=clean_actor, note=note, today=day, now=ts)
        if emit_batch:
            assert resolved_batch_id is not None
            src_id = f"promoted:{clean_actor}"
            for src in tables.sources_for(key):
                if src["source_type"] == "promoted_geo" and src["source_id"] == src_id:
                    ops.append(_upsert_op("paper_sources", src, ts=ts, actor=clean_actor))
            for note_row in tables.curation_notes:
                if note_row["paper"] == key and note_row["note_id"] == PROMOTION_NOTE_ID:
                    ops.append(_upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor))
            ops.append(
                _audit_delta_op(
                    tables.curation_audit[-1],
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                )
            )
    else:
        assert resolved_batch_id is not None
        key, _ = _resolve_existing_gcs_paper(paper, gcs_backend)
        ops.extend(
            [
                _upsert_op(
                    "paper_sources",
                    {
                        "paper": key,
                        "source_type": "promoted_geo",
                        "source_id": f"promoted:{clean_actor}",
                        "active": True,
                        "added": day,
                        "added_by": clean_actor,
                        "note": note,
                    },
                    ts=ts,
                    actor=clean_actor,
                ),
                _upsert_op(
                    "curation_notes",
                    {
                        "paper": key,
                        "note_id": PROMOTION_NOTE_ID,
                        "kind": "promotion",
                        "value": note or PROMOTION_NOTE_ID,
                        "author": clean_actor,
                        "updated_at": ts,
                        "deleted": False,
                    },
                    ts=ts,
                    actor=clean_actor,
                ),
                _audit_delta_op(
                    _build_audit_row(
                        ts=ts,
                        actor=clean_actor,
                        target_table="papers",
                        target_key=key,
                        action="priority_promoted",
                        detail={"note": note},
                    ),
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                ),
            ]
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "paper_key": key,
        "priority": True,
    }


def curate_demote(
    tables: PaperTables | None,
    paper: str,
    *,
    actor: str = "curator",
    note: str | None = None,
    source_types: Collection[str] | None = None,
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode non-destructive demotion across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    if source_types is not None:
        unknown = set(source_types) - set(NON_GEO_SOURCES)
        if unknown:
            raise ValueError(
                f"invalid non-GEO source_type {sorted(unknown)}; "
                f"expected subset of {sorted(NON_GEO_SOURCES)}"
            )
        effective_types = set(source_types)
    else:
        effective_types = set(NON_GEO_SOURCES)

    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)

    if tables is not None:
        key = _resolve_existing_or_canonical(tables, paper)
        if key not in tables.papers:
            raise KeyError(f"paper {key!r} does not exist")
        deactivated_sources, deleted_promo_notes, closed_items, still_priority = _plan_demotion(
            key,
            tables.sources_for(key),
            tables.items_for(key),
            tables.curation_notes,
            effective_types=effective_types,
            actor=clean_actor,
            note=note,
            ts=ts,
        )
        for updated_src in deactivated_sources:
            tables.put_source(updated_src)
        for deleted_note in deleted_promo_notes:
            tables.put_curation_note(deleted_note)
        _sync_paper_priority(tables, key)
        for closed_item in closed_items:
            tables.put_item(closed_item)
        audit_row = _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="papers",
            target_key=key,
            action="demoted",
            detail={
                "closed_lost_items": len(closed_items),
                "still_priority": still_priority,
                "note": note,
            },
        )
        tables.append_audit(audit_row)
    else:
        if gcs_backend is None:
            raise ValueError("curate demote requires --root or --bucket")
        key, gcs_tables = _resolve_existing_gcs_paper(
            paper,
            gcs_backend,
            (PAPERS, PAPER_SOURCES, PAPER_ITEMS, CURATION_NOTES),
        )
        deactivated_sources, deleted_promo_notes, closed_items, still_priority = _plan_demotion(
            key,
            gcs_tables[PAPER_SOURCES.name],
            gcs_tables[PAPER_ITEMS.name],
            gcs_tables[CURATION_NOTES.name],
            effective_types=effective_types,
            actor=clean_actor,
            note=note,
            ts=ts,
        )
        audit_row = _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="papers",
            target_key=key,
            action="demoted",
            detail={
                "closed_lost_items": len(closed_items),
                "still_priority": still_priority,
                "note": note,
            },
        )

    ops: list[DeltaOp] = []
    if emit_batch:
        assert resolved_batch_id is not None
        ops.extend(
            _upsert_op("paper_sources", src, ts=ts, actor=clean_actor)
            for src in deactivated_sources
        )
        ops.extend(
            _upsert_op("curation_notes", n, ts=ts, actor=clean_actor) for n in deleted_promo_notes
        )
        ops.extend(
            _upsert_op("paper_items", item, ts=ts, actor=clean_actor) for item in closed_items
        )
        ops.append(
            _audit_delta_op(
                audit_row,
                ts=ts,
                actor=clean_actor,
                site=site,
                batch_id=resolved_batch_id,
            )
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "closed_lost_items": len(closed_items),
        "paper_key": key,
        "priority": still_priority,
    }


def curate_tag(
    tables: PaperTables | None,
    paper: str,
    label: str,
    *,
    kind: str = "collection",
    remove: bool = False,
    actor: str = "curator",
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode collection/tag update across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)

    if tables is not None:
        note_row = tag_paper(
            tables,
            paper,
            label,
            kind=kind,
            remove=remove,
            actor=clean_actor,
            now=ts,
        )
        key = str(note_row["paper"])
        audit_row = tables.curation_audit[-1]
    else:
        key, _ = _resolve_existing_gcs_paper(paper, gcs_backend)
        note_row, action = _build_tag_note(
            key,
            label,
            kind=kind,
            remove=remove,
            actor=clean_actor,
            ts=ts,
        )
        audit_row = _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="curation_notes",
            target_key=f"{key}/{note_row['note_id']}",
            action=action,
            detail={"value": note_row["value"]},
        )

    ops: list[DeltaOp] = []
    if emit_batch:
        assert resolved_batch_id is not None
        ops.extend(
            [
                _upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor),
                _audit_delta_op(
                    audit_row,
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                ),
            ]
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "deleted": bool(remove),
        "kind": kind,
        "note_id": note_row["note_id"],
        "paper_key": key,
        "value": note_row["value"],
    }


def curate_star(
    tables: PaperTables | None,
    paper: str,
    *,
    starred: bool = True,
    actor: str = "curator",
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode shared star/unstar update across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)

    if tables is not None:
        note_row = star_paper(
            tables,
            paper,
            starred=starred,
            actor=clean_actor,
            now=ts,
        )
        key = str(note_row["paper"])
        audit_row = tables.curation_audit[-1]
    else:
        key, _ = _resolve_existing_gcs_paper(paper, gcs_backend)
        note_row, action = _build_star_note(key, starred=starred, actor=clean_actor, ts=ts)
        audit_row = _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="curation_notes",
            target_key=f"{key}/{STAR_NOTE_ID}",
            action=action,
            detail={"starred": bool(starred)},
        )

    ops: list[DeltaOp] = []
    if emit_batch:
        assert resolved_batch_id is not None
        ops.extend(
            [
                _upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor),
                _audit_delta_op(
                    audit_row,
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                ),
            ]
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "deleted": not bool(starred),
        "kind": "star",
        "note_id": STAR_NOTE_ID,
        "paper_key": key,
        "starred": bool(starred),
    }


def curate_note(
    tables: PaperTables | None,
    paper: str,
    body: str,
    *,
    actor: str = "curator",
    note_id: str | None = None,
    now: str | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    site: str = "lims",
    batch_id: str | None = None,
) -> dict[str, Any]:
    """Dual-mode reading note update across local tables and/or GCS/local inbox batches."""
    clean_actor = _clean_actor(actor)
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)

    if tables is not None:
        note_row = add_reading_note(
            tables,
            paper,
            body,
            actor=clean_actor,
            note_id=note_id,
            now=ts,
        )
        key = str(note_row["paper"])
        audit_row = tables.curation_audit[-1]
    else:
        key, _ = _resolve_existing_gcs_paper(paper, gcs_backend)
        note_row = _build_reading_note(key, body, actor=clean_actor, ts=ts, note_id=note_id)
        audit_row = _build_audit_row(
            ts=ts,
            actor=clean_actor,
            target_table="curation_notes",
            target_key=f"{key}/{note_row['note_id']}",
            action="add_note",
            detail={"length": len(str(note_row["value"]))},
        )

    ops: list[DeltaOp] = []
    if emit_batch:
        assert resolved_batch_id is not None
        ops.extend(
            [
                _upsert_op("curation_notes", note_row, ts=ts, actor=clean_actor),
                _audit_delta_op(
                    audit_row,
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                ),
            ]
        )

    emitted_id, batch_dir = emit_curation_batch(
        ops,
        inbox_root=inbox_root,
        gcs_backend=gcs_backend,
        site=site,
        batch_id=resolved_batch_id,
        role="human",
        created_at=ts,
    )
    return {
        "batch_dir": str(batch_dir) if batch_dir is not None else None,
        "batch_id": emitted_id,
        "note_id": note_row["note_id"],
        "paper_key": key,
        "value": note_row["value"],
    }
