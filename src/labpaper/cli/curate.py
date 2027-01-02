"""Manual paper curation CLI sub-application (dual-mode local store and GCS inbox)."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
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
    curate_add,
    curate_demote,
    curate_note,
    curate_promote,
    curate_star,
    curate_tag,
)
from labpaper.errors import LabPaperError
from labpaper.store.layout import resolve_root
from labpaper.store.lock import store_lock
from labpaper.store.tables import PaperTables
from labpaper.sync.gcs import GcsBackend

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


def _run_curate_op(
    store_root: Path | None,
    lock_holder: str,
    op: Callable[[PaperTables | None], dict[str, Any]],
) -> dict[str, Any]:
    if store_root is not None:
        today = dt.datetime.now(dt.UTC).date()
        with store_lock(store_root, lock_holder):
            tables = PaperTables.load(store_root, today)
            result = op(tables)
            tables.save(today)
            return result
    return op(None)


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
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            "curate-add",
            lambda tables: curate_add(
                tables,
                identifier,
                title=title,
                actor=actor,
                collections=collection or (),
                tags=tag or (),
                note=note,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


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
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            "curate-promote",
            lambda tables: curate_promote(
                tables,
                paper,
                actor=actor,
                note=note,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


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
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            "curate-demote",
            lambda tables: curate_demote(
                tables,
                paper,
                actor=actor,
                note=note,
                source_types=source_type or None,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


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
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            "curate-tag",
            lambda tables: curate_tag(
                tables,
                paper,
                label,
                kind=kind,
                remove=remove,
                actor=actor,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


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
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            "curate-note",
            lambda tables: curate_note(
                tables,
                paper,
                body,
                actor=actor,
                note_id=note_id,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


def _star_command(
    paper: str,
    *,
    starred: bool,
    root: Path | None,
    inbox_root: Path | None,
    bucket: str | None,
    prefix: str,
    credentials: Path | None,
    project: str | None,
    site: str,
    batch_id: str | None,
    actor: str,
) -> None:
    holder = "curate-star" if starred else "curate-unstar"
    try:
        store_root, gcs_backend = _resolve_targets(
            root,
            bucket,
            inbox_root,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        result = _run_curate_op(
            store_root,
            holder,
            lambda tables: curate_star(
                tables,
                paper,
                starred=starred,
                actor=actor,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
            ),
        )
    except (LabPaperError, KeyError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, sort_keys=True))


@curate_app.command("star")
def star_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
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
    """Mark a paper as lab-starred via shared curation records."""
    _star_command(
        paper,
        starred=True,
        root=root,
        inbox_root=inbox_root,
        bucket=bucket,
        prefix=prefix,
        credentials=credentials,
        project=project,
        site=site,
        batch_id=batch_id,
        actor=actor,
    )


@curate_app.command("unstar")
def unstar_cmd(
    paper: Annotated[
        str,
        typer.Argument(help="Paper key (PMID, DOI, alias DOI, or local:<ulid>)."),
    ],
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
    """Remove the shared lab star mark from a paper."""
    _star_command(
        paper,
        starred=False,
        root=root,
        inbox_root=inbox_root,
        bucket=bucket,
        prefix=prefix,
        credentials=credentials,
        project=project,
        site=site,
        batch_id=batch_id,
        actor=actor,
    )


__all__ = [
    "add_cmd",
    "curate_app",
    "demote_cmd",
    "note_cmd",
    "promote_cmd",
    "star_cmd",
    "tag_cmd",
    "unstar_cmd",
]
