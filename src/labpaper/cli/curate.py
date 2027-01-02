"""Manual paper curation CLI sub-application (dual-mode local store and GCS inbox)."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
from typing import Annotated, Any

import typer

from labpaper.cli import common
from labpaper.cli.common import (
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    OptionalGcsBucketOpt,
)
from labpaper.curation.curation import (
    NON_GEO_SOURCES,
    PROMOTION_NOTE_ID,
    add_manual_paper,
    add_reading_note,
    demote_paper,
    emit_curation_batch,
    is_priority,
    new_curation_batch_id,
    promote_paper,
    read_gcs_release_tables,
    resolve_key_in_rows,
    tag_paper,
)
from labpaper.errors import LabPaperError
from labpaper.keys import is_local_key, new_local_key, paper_key
from labpaper.store.layout import resolve_root, utc_stamp
from labpaper.store.lock import store_lock
from labpaper.store.schemas import CURATION_NOTES, PAPER_INFO, PAPER_ITEMS, PAPER_SOURCES, PAPERS
from labpaper.store.tables import PaperTables
from labpaper.sync.gcs import GcsBackend
from labpaper.sync.inbox import DeltaOp

#: Typer sub-application exposing manual curation commands.
curate_app = typer.Typer(
    help="Manually add, promote, demote, tag, and annotate shared lab papers.",
    no_args_is_help=True,
)

_RootOpt = Annotated[
    Path | None,
    typer.Option("--root", help="Optional local paper store root to update."),
]
_InboxRootOpt = Annotated[
    Path | None,
    typer.Option("--inbox-root", help="Optional root directory for emitting an inbox batch."),
]
_SiteOpt = Annotated[
    str,
    typer.Option("--site", help="Producer site name for inbox batches."),
]
_BatchIdOpt = Annotated[
    str | None,
    typer.Option("--batch-id", help="Optional explicit inbox batch ID."),
]
_ActorOpt = Annotated[
    str,
    typer.Option("--actor", help="Curator identifier."),
]


def _resolve_targets(
    root: Path | None,
    bucket: str | None,
    inbox_root: Path | None,
    *,
    prefix: str,
    credentials: Path | None,
    project: str | None,
) -> tuple[Path | None, GcsBackend | None]:
    gcs_backend = (
        common.make_gcs_backend(bucket, prefix=prefix, credentials=credentials, project=project)
        if bucket is not None
        else None
    )
    if root is not None:
        return root, gcs_backend
    if gcs_backend is not None or inbox_root is not None:
        return None, gcs_backend
    return resolve_root(None), None


def _audit_op(
    *,
    ts: str,
    actor: str,
    site: str,
    batch_id: str,
    target_table: str,
    target_key: str,
    action: str,
    detail: dict[str, Any],
) -> DeltaOp:
    return DeltaOp(
        op="append",
        table="curation_audit",
        role="human",
        ts=ts,
        actor=actor,
        row={
            "timestamp": ts,
            "actor": actor,
            "role": "human",
            "site": site,
            "batch_id": batch_id,
            "target_table": target_table,
            "target_key": target_key,
            "action": action,
            "detail_json": json.dumps(detail, sort_keys=True),
        },
    )


def _resolve_gcs_paper_key(paper: str, gcs_backend: GcsBackend | None) -> str:
    """Resolve ``paper`` to canonical key, checking GCS ``papers`` only for possible DOI aliases."""
    normalized = paper_key(paper)
    if gcs_backend is None or normalized.isdigit() or is_local_key(normalized):
        return normalized
    _, gcs_tables = read_gcs_release_tables(gcs_backend, (PAPERS,))
    key, _ = resolve_key_in_rows(normalized, gcs_tables[PAPERS.name])
    return key


def _clean_actor(actor: str) -> str:
    cleaned = actor.strip()
    if not cleaned:
        raise ValueError("actor cannot be empty")
    return cleaned


@curate_app.command("add")
def add_cmd(
    identifier: Annotated[
        str | None,
        typer.Argument(
            help="Optional PMID, DOI, or local:<ulid> key; omit to generate local:<ulid>."
        ),
    ] = None,
    title: Annotated[
        str | None,
        typer.Option("--title", help="Optional paper title recorded in paper_info."),
    ] = None,
    collection: Annotated[
        list[str] | None,
        typer.Option("--collection", help="Named collection to attach (repeatable)."),
    ] = None,
    tag: Annotated[
        list[str] | None,
        typer.Option("--tag", help="Named tag to attach (repeatable)."),
    ] = None,
    note: Annotated[
        str | None,
        typer.Option("--note", help="Optional provenance or reading note."),
    ] = None,
    root: _RootOpt = None,
    inbox_root: _InboxRootOpt = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: _SiteOpt = "lims",
    batch_id: _BatchIdOpt = None,
    actor: _ActorOpt = "curator",
) -> None:
    """Manually add a priority paper (PMID, DOI, or generated ``local:<ulid>``)."""
    try:
        clean_actor = _clean_actor(actor)
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        emit_batch = inbox_root is not None or gcs_backend is not None
        today = dt.datetime.now(dt.UTC).date()
        ts = utc_stamp()
        collections = list(collection or ())
        tags = list(tag or ())
        resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
        ops: list[DeltaOp] = []

        if store_root is not None:
            with store_lock(store_root, "curate-add"):
                tables = PaperTables.load(store_root, today)
                existed = identifier is not None and (
                    tables.resolve_key(identifier) in tables.papers
                )
                prev_audit_len = len(tables.curation_audit)
                key = add_manual_paper(
                    tables,
                    identifier,
                    title=title,
                    actor=clean_actor,
                    collections=collections,
                    tags=tags,
                    note=note,
                    today=today,
                    now=ts,
                )
                tables.save(today)
                if emit_batch:
                    assert resolved_batch_id is not None
                    if not existed:
                        ops.append(
                            DeltaOp(
                                op="upsert",
                                table="papers",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row=dict(tables.papers[key]),
                            )
                        )
                    if title is not None and key in tables.info:
                        ops.append(
                            DeltaOp(
                                op="upsert",
                                table="paper_info",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row=dict(tables.info[key]),
                            )
                        )
                    src_id = f"manual:{clean_actor}"
                    for src in tables.sources_for(key):
                        if src["source_type"] == "lab_curated" and src["source_id"] == src_id:
                            ops.append(
                                DeltaOp(
                                    op="upsert",
                                    table="paper_sources",
                                    role="human",
                                    ts=ts,
                                    actor=clean_actor,
                                    row=dict(src),
                                )
                            )
                    for note_row in tables.curation_notes:
                        if note_row["paper"] == key and note_row.get("updated_at") == ts:
                            ops.append(
                                DeltaOp(
                                    op="upsert",
                                    table="curation_notes",
                                    role="human",
                                    ts=ts,
                                    actor=clean_actor,
                                    row=dict(note_row),
                                )
                            )
                    for audit_row in tables.curation_audit[prev_audit_len:]:
                        ops.append(
                            DeltaOp(
                                op="append",
                                table="curation_audit",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row={
                                    **audit_row,
                                    "role": "human",
                                    "site": site,
                                    "batch_id": resolved_batch_id,
                                },
                            )
                        )
        else:
            assert resolved_batch_id is not None
            existed = False
            existing_info: dict[str, Any] = {}
            if identifier is None:
                key = new_local_key()
            elif gcs_backend is not None:
                _, gcs_tables = read_gcs_release_tables(gcs_backend, (PAPERS, PAPER_INFO))
                key, existed = resolve_key_in_rows(identifier, gcs_tables[PAPERS.name])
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
                    DeltaOp(
                        op="upsert",
                        table="papers",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row={
                            "paper": key,
                            "pmid": pmid_val,
                            "doi": doi_val,
                            "added": today,
                            "priority": True,
                        },
                    )
                )
            if title is not None:
                ops.append(
                    DeltaOp(
                        op="upsert",
                        table="paper_info",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row={
                            **existing_info,
                            "paper": key,
                            "pmid": existing_info.get("pmid") or pmid_val,
                            "doi": existing_info.get("doi") or doi_val,
                            "title": title,
                        },
                    )
                )
            ops.append(
                DeltaOp(
                    op="upsert",
                    table="paper_sources",
                    role="human",
                    ts=ts,
                    actor=clean_actor,
                    row={
                        "paper": key,
                        "source_type": "lab_curated",
                        "source_id": f"manual:{clean_actor}",
                        "active": True,
                        "added": today,
                        "added_by": clean_actor,
                        "note": note,
                    },
                )
            )
            for kind_name, labels in (("collection", collections), ("tag", tags)):
                for raw_label in labels:
                    cleaned = raw_label.strip()
                    if not cleaned:
                        raise ValueError(f"{kind_name} name cannot be empty")
                    nid = f"{kind_name}:{cleaned.lower()}"
                    ops.append(
                        DeltaOp(
                            op="upsert",
                            table="curation_notes",
                            role="human",
                            ts=ts,
                            actor=clean_actor,
                            row={
                                "paper": key,
                                "note_id": nid,
                                "kind": kind_name,
                                "value": cleaned,
                                "author": clean_actor,
                                "updated_at": ts,
                                "deleted": False,
                            },
                        )
                    )
                    ops.append(
                        _audit_op(
                            ts=ts,
                            actor=clean_actor,
                            site=site,
                            batch_id=resolved_batch_id,
                            target_table="curation_notes",
                            target_key=f"{key}/{nid}",
                            action=f"add_{kind_name}",
                            detail={"value": cleaned},
                        )
                    )
            if note:
                body = note.strip()
                if not body:
                    raise ValueError("reading note body cannot be empty")
                digest = hashlib.sha256(f"{clean_actor}:{ts}:{body}".encode()).hexdigest()[:8]
                nid = f"note:{ts}:{digest}"
                ops.append(
                    DeltaOp(
                        op="upsert",
                        table="curation_notes",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row={
                            "paper": key,
                            "note_id": nid,
                            "kind": "note",
                            "value": body,
                            "author": clean_actor,
                            "updated_at": ts,
                            "deleted": False,
                        },
                    )
                )
                ops.append(
                    _audit_op(
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                        target_table="curation_notes",
                        target_key=f"{key}/{nid}",
                        action="add_note",
                        detail={"length": len(body)},
                    )
                )
            ops.append(
                _audit_op(
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
                    target_table="papers",
                    target_key=key,
                    action="manual_add",
                    detail={"title": title},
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
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "batch_dir": str(batch_dir) if batch_dir is not None else None,
                "batch_id": emitted_id,
                "paper_key": key,
                "priority": True,
            },
            sort_keys=True,
        )
    )


@curate_app.command("promote")
def promote_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
    note: Annotated[
        str | None,
        typer.Option("--note", help="Optional reason or note for promotion."),
    ] = None,
    root: _RootOpt = None,
    inbox_root: _InboxRootOpt = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: _SiteOpt = "lims",
    batch_id: _BatchIdOpt = None,
    actor: _ActorOpt = "curator",
) -> None:
    """Promote an existing paper to priority status via ``promoted_geo``."""
    try:
        clean_actor = _clean_actor(actor)
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        emit_batch = inbox_root is not None or gcs_backend is not None
        today = dt.datetime.now(dt.UTC).date()
        ts = utc_stamp()
        resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
        ops: list[DeltaOp] = []

        if store_root is not None:
            with store_lock(store_root, "curate-promote"):
                tables = PaperTables.load(store_root, today)
                key = promote_paper(
                    tables,
                    paper,
                    actor=clean_actor,
                    note=note,
                    today=today,
                    now=ts,
                )
                tables.save(today)
                if emit_batch:
                    assert resolved_batch_id is not None
                    src_id = f"promoted:{clean_actor}"
                    for src in tables.sources_for(key):
                        if src["source_type"] == "promoted_geo" and src["source_id"] == src_id:
                            ops.append(
                                DeltaOp(
                                    op="upsert",
                                    table="paper_sources",
                                    role="human",
                                    ts=ts,
                                    actor=clean_actor,
                                    row=dict(src),
                                )
                            )
                    for note_row in tables.curation_notes:
                        if note_row["paper"] == key and note_row["note_id"] == PROMOTION_NOTE_ID:
                            ops.append(
                                DeltaOp(
                                    op="upsert",
                                    table="curation_notes",
                                    role="human",
                                    ts=ts,
                                    actor=clean_actor,
                                    row=dict(note_row),
                                )
                            )
                    ops.append(
                        _audit_op(
                            ts=ts,
                            actor=clean_actor,
                            site=site,
                            batch_id=resolved_batch_id,
                            target_table="papers",
                            target_key=key,
                            action="priority_promoted",
                            detail={"note": note},
                        )
                    )
        else:
            assert resolved_batch_id is not None
            key = _resolve_gcs_paper_key(paper, gcs_backend)
            ops.extend(
                [
                    DeltaOp(
                        op="upsert",
                        table="paper_sources",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row={
                            "paper": key,
                            "source_type": "promoted_geo",
                            "source_id": f"promoted:{clean_actor}",
                            "active": True,
                            "added": today,
                            "added_by": clean_actor,
                            "note": note,
                        },
                    ),
                    DeltaOp(
                        op="upsert",
                        table="curation_notes",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row={
                            "paper": key,
                            "note_id": PROMOTION_NOTE_ID,
                            "kind": "promotion",
                            "value": note or PROMOTION_NOTE_ID,
                            "author": clean_actor,
                            "updated_at": ts,
                            "deleted": False,
                        },
                    ),
                    _audit_op(
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                        target_table="papers",
                        target_key=key,
                        action="priority_promoted",
                        detail={"note": note},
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
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "batch_dir": str(batch_dir) if batch_dir is not None else None,
                "batch_id": emitted_id,
                "paper_key": key,
                "priority": True,
            },
            sort_keys=True,
        )
    )


@curate_app.command("demote")
def demote_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
    note: Annotated[
        str | None,
        typer.Option("--note", help="Optional reason for demotion."),
    ] = None,
    source_type: Annotated[
        list[str] | None,
        typer.Option(
            "--source-type",
            help="Specific non-GEO source type to deactivate (repeatable; defaults to all).",
        ),
    ] = None,
    root: _RootOpt = None,
    inbox_root: _InboxRootOpt = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: _SiteOpt = "lims",
    batch_id: _BatchIdOpt = None,
    actor: _ActorOpt = "curator",
) -> None:
    """Non-destructively demote a priority paper without deleting stored files."""
    try:
        clean_actor = _clean_actor(actor)
        target_types: set[str] | None = None
        if source_type:
            unknown = set(source_type) - set(NON_GEO_SOURCES)
            if unknown:
                raise ValueError(
                    f"invalid non-GEO source_type {sorted(unknown)}; "
                    f"expected subset of {sorted(NON_GEO_SOURCES)}"
                )
            target_types = set(source_type)
        effective_types = target_types if target_types is not None else set(NON_GEO_SOURCES)

        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        emit_batch = inbox_root is not None or gcs_backend is not None
        today = dt.datetime.now(dt.UTC).date()
        ts = utc_stamp()
        resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
        ops: list[DeltaOp] = []

        if store_root is not None:
            with store_lock(store_root, "curate-demote"):
                tables = PaperTables.load(store_root, today)
                key = tables.resolve_key(paper) or paper_key(paper)
                active_before = {
                    (str(s["source_type"]), str(s["source_id"]))
                    for s in tables.sources_for(key)
                    if s["source_type"] in effective_types and s.get("active") is not False
                }
                lost_before = {
                    str(i["item_id"]) for i in tables.items_for(key) if i.get("state") == "lost"
                }
                promo_active_before = any(
                    n["paper"] == key and n["note_id"] == PROMOTION_NOTE_ID and not n.get("deleted")
                    for n in tables.curation_notes
                )
                closed_lost = demote_paper(
                    tables,
                    key,
                    actor=clean_actor,
                    note=note,
                    source_types=target_types,
                    now=ts,
                )
                still_priority = is_priority(tables, key)
                tables.save(today)
                if emit_batch:
                    assert resolved_batch_id is not None
                    for src in tables.sources_for(key):
                        if (str(src["source_type"]), str(src["source_id"])) in active_before:
                            ops.append(
                                DeltaOp(
                                    op="upsert",
                                    table="paper_sources",
                                    role="human",
                                    ts=ts,
                                    actor=clean_actor,
                                    row=dict(src),
                                )
                            )
                    if promo_active_before:
                        for note_row in tables.curation_notes:
                            if (
                                note_row["paper"] == key
                                and note_row["note_id"] == PROMOTION_NOTE_ID
                            ):
                                ops.append(
                                    DeltaOp(
                                        op="upsert",
                                        table="curation_notes",
                                        role="human",
                                        ts=ts,
                                        actor=clean_actor,
                                        row=dict(note_row),
                                    )
                                )
                    if not still_priority:
                        for item in tables.items_for(key):
                            if str(item["item_id"]) in lost_before:
                                ops.append(
                                    DeltaOp(
                                        op="upsert",
                                        table="paper_items",
                                        role="human",
                                        ts=ts,
                                        actor=clean_actor,
                                        row=dict(item),
                                    )
                                )
                    ops.append(
                        _audit_op(
                            ts=ts,
                            actor=clean_actor,
                            site=site,
                            batch_id=resolved_batch_id,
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
        else:
            if gcs_backend is None:
                raise ValueError("curate demote requires --root or --bucket")
            assert resolved_batch_id is not None
            _, gcs_tables = read_gcs_release_tables(
                gcs_backend,
                (PAPERS, PAPER_SOURCES, PAPER_ITEMS, CURATION_NOTES),
            )
            key, exists = resolve_key_in_rows(paper, gcs_tables[PAPERS.name])
            if not exists:
                raise KeyError(f"paper {key!r} does not exist")

            paper_sources = [
                dict(s) for s in gcs_tables[PAPER_SOURCES.name] if str(s["paper"]) == key
            ]
            updated_sources: list[dict[str, Any]] = []
            for src in paper_sources:
                if src["source_type"] in effective_types and src.get("active") is not False:
                    updated = {**src, "active": False, "note": note or src.get("note")}
                    updated_sources.append(updated)
                    ops.append(
                        DeltaOp(
                            op="upsert",
                            table="paper_sources",
                            role="human",
                            ts=ts,
                            actor=clean_actor,
                            row=updated,
                        )
                    )
                else:
                    updated_sources.append(src)

            if "promoted_geo" in effective_types:
                for existing_note in gcs_tables[CURATION_NOTES.name]:
                    if (
                        str(existing_note["paper"]) == key
                        and existing_note["note_id"] == PROMOTION_NOTE_ID
                        and not existing_note.get("deleted")
                    ):
                        ops.append(
                            DeltaOp(
                                op="upsert",
                                table="curation_notes",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row={
                                    **existing_note,
                                    "deleted": True,
                                    "author": clean_actor,
                                    "updated_at": ts,
                                },
                            )
                        )

            still_priority = any(
                s["source_type"] in NON_GEO_SOURCES and s.get("active") is not False
                for s in updated_sources
            )
            closed_lost = 0
            if not still_priority:
                reason_note = f"demoted: {note}" if note else "demoted"
                for item in gcs_tables[PAPER_ITEMS.name]:
                    if str(item["paper"]) == key and item.get("state") == "lost":
                        ops.append(
                            DeltaOp(
                                op="upsert",
                                table="paper_items",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row={**item, "state": "superseded", "note": reason_note},
                            )
                        )
                        closed_lost += 1

            ops.append(
                _audit_op(
                    ts=ts,
                    actor=clean_actor,
                    site=site,
                    batch_id=resolved_batch_id,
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

        emitted_id, batch_dir = emit_curation_batch(
            ops,
            inbox_root=inbox_root,
            gcs_backend=gcs_backend,
            site=site,
            batch_id=resolved_batch_id,
            role="human",
            created_at=ts,
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "batch_dir": str(batch_dir) if batch_dir is not None else None,
                "batch_id": emitted_id,
                "closed_lost_items": closed_lost,
                "paper_key": key,
                "priority": still_priority,
            },
            sort_keys=True,
        )
    )


@curate_app.command("tag")
def tag_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
    label: Annotated[str, typer.Argument(help="Collection or tag name.")],
    kind: Annotated[
        str,
        typer.Option("--kind", help="Record kind: collection or tag."),
    ] = "collection",
    remove: Annotated[
        bool,
        typer.Option("--remove", help="Mark the collection or tag as deleted instead of adding."),
    ] = False,
    root: _RootOpt = None,
    inbox_root: _InboxRootOpt = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: _SiteOpt = "lims",
    batch_id: _BatchIdOpt = None,
    actor: _ActorOpt = "curator",
) -> None:
    """Attach or remove a named collection or tag on a paper."""
    try:
        clean_actor = _clean_actor(actor)
        if kind not in ("collection", "tag"):
            raise ValueError(f"kind must be 'collection' or 'tag', got {kind!r}")
        clean_label = label.strip()
        if not clean_label:
            raise ValueError(f"{kind} name cannot be empty")

        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        emit_batch = inbox_root is not None or gcs_backend is not None
        today = dt.datetime.now(dt.UTC).date()
        ts = utc_stamp()
        resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
        action = f"{'remove' if remove else 'add'}_{kind}"
        ops: list[DeltaOp] = []

        if store_root is not None:
            with store_lock(store_root, "curate-tag"):
                tables = PaperTables.load(store_root, today)
                note_row = tag_paper(
                    tables,
                    paper,
                    clean_label,
                    kind=kind,
                    remove=remove,
                    actor=clean_actor,
                    now=ts,
                )
                key = str(note_row["paper"])
                tables.save(today)
                if emit_batch:
                    assert resolved_batch_id is not None
                    ops.extend(
                        [
                            DeltaOp(
                                op="upsert",
                                table="curation_notes",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row=dict(note_row),
                            ),
                            _audit_op(
                                ts=ts,
                                actor=clean_actor,
                                site=site,
                                batch_id=resolved_batch_id,
                                target_table="curation_notes",
                                target_key=f"{key}/{note_row['note_id']}",
                                action=action,
                                detail={"value": clean_label},
                            ),
                        ]
                    )
        else:
            assert resolved_batch_id is not None
            key = _resolve_gcs_paper_key(paper, gcs_backend)
            note_id = f"{kind}:{clean_label.lower()}"
            note_row = {
                "paper": key,
                "note_id": note_id,
                "kind": kind,
                "value": clean_label,
                "author": clean_actor,
                "updated_at": ts,
                "deleted": bool(remove),
            }
            ops.extend(
                [
                    DeltaOp(
                        op="upsert",
                        table="curation_notes",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row=note_row,
                    ),
                    _audit_op(
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                        target_table="curation_notes",
                        target_key=f"{key}/{note_id}",
                        action=action,
                        detail={"value": clean_label},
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
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "batch_dir": str(batch_dir) if batch_dir is not None else None,
                "batch_id": emitted_id,
                "deleted": bool(remove),
                "kind": kind,
                "note_id": note_row["note_id"],
                "paper_key": key,
                "value": note_row["value"],
            },
            sort_keys=True,
        )
    )


@curate_app.command("note")
def note_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
    body: Annotated[str, typer.Argument(help="Short reading note or summary text.")],
    note_id: Annotated[
        str | None,
        typer.Option("--note-id", help="Optional explicit note_id to create or update a note."),
    ] = None,
    root: _RootOpt = None,
    inbox_root: _InboxRootOpt = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: _SiteOpt = "lims",
    batch_id: _BatchIdOpt = None,
    actor: _ActorOpt = "curator",
) -> None:
    """Attach or update a short reading note on a paper."""
    try:
        clean_actor = _clean_actor(actor)
        clean_body = body.strip()
        if not clean_body:
            raise ValueError("reading note body cannot be empty")

        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        emit_batch = inbox_root is not None or gcs_backend is not None
        today = dt.datetime.now(dt.UTC).date()
        ts = utc_stamp()
        resolved_batch_id = batch_id or (new_curation_batch_id("curate") if emit_batch else None)
        ops: list[DeltaOp] = []

        if store_root is not None:
            with store_lock(store_root, "curate-note"):
                tables = PaperTables.load(store_root, today)
                note_row = add_reading_note(
                    tables,
                    paper,
                    clean_body,
                    actor=clean_actor,
                    note_id=note_id,
                    now=ts,
                )
                key = str(note_row["paper"])
                tables.save(today)
                if emit_batch:
                    assert resolved_batch_id is not None
                    ops.extend(
                        [
                            DeltaOp(
                                op="upsert",
                                table="curation_notes",
                                role="human",
                                ts=ts,
                                actor=clean_actor,
                                row=dict(note_row),
                            ),
                            _audit_op(
                                ts=ts,
                                actor=clean_actor,
                                site=site,
                                batch_id=resolved_batch_id,
                                target_table="curation_notes",
                                target_key=f"{key}/{note_row['note_id']}",
                                action="add_note",
                                detail={"length": len(clean_body)},
                            ),
                        ]
                    )
        else:
            assert resolved_batch_id is not None
            key = _resolve_gcs_paper_key(paper, gcs_backend)
            digest = hashlib.sha256(f"{clean_actor}:{ts}:{clean_body}".encode()).hexdigest()[:8]
            nid = note_id or f"note:{ts}:{digest}"
            note_row = {
                "paper": key,
                "note_id": nid,
                "kind": "note",
                "value": clean_body,
                "author": clean_actor,
                "updated_at": ts,
                "deleted": False,
            }
            ops.extend(
                [
                    DeltaOp(
                        op="upsert",
                        table="curation_notes",
                        role="human",
                        ts=ts,
                        actor=clean_actor,
                        row=note_row,
                    ),
                    _audit_op(
                        ts=ts,
                        actor=clean_actor,
                        site=site,
                        batch_id=resolved_batch_id,
                        target_table="curation_notes",
                        target_key=f"{key}/{nid}",
                        action="add_note",
                        detail={"length": len(clean_body)},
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
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "batch_dir": str(batch_dir) if batch_dir is not None else None,
                "batch_id": emitted_id,
                "note_id": note_row["note_id"],
                "paper_key": key,
                "value": note_row["value"],
            },
            sort_keys=True,
        )
    )


__all__ = [
    "add_cmd",
    "curate_app",
    "demote_cmd",
    "note_cmd",
    "promote_cmd",
    "tag_cmd",
]
