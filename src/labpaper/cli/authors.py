"""Tier-2 author onboarding and approval CLI sub-application."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Annotated

import typer

from labpaper.acquire.http import RateLimiter
from labpaper.acquire.openalex import load_accounts
from labpaper.authors.guard import dump_dossier, load_dossier
from labpaper.authors.onboard import approve_author, propose_author
from labpaper.cli import common
from labpaper.cli.common import (
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    OptionalGcsBucketOpt,
)
from labpaper.errors import LabPaperError
from labpaper.store.lock import store_lock
from labpaper.store.tables import PaperTables

#: Typer sub-application exposing Tier-2 author onboarding commands.
authors_app = typer.Typer(
    help="Manage Tier-2 curated authors and onboarding dossiers.",
    no_args_is_help=True,
)


@authors_app.command("propose-author")
@authors_app.command("propose", hidden=True)
def propose_author_cmd(
    name: Annotated[str, typer.Argument(help="Canonical researcher name.")],
    output: Annotated[Path, typer.Option("--out", "-o", help="Output YAML or JSON dossier path.")],
    orcid: Annotated[
        str | None, typer.Option("--orcid", help="Researcher ORCID identifier.")
    ] = None,
    research_focus: Annotated[
        str, typer.Option("--focus", help="Short research focus summary.")
    ] = "",
    since_year: Annotated[
        int | None, typer.Option("--since-year", help="Earliest publication year to track.")
    ] = None,
    position_filter: Annotated[
        str,
        typer.Option("--position-filter", help="Authorship position filter: any or first_or_last."),
    ] = "any",
) -> None:
    """Draft a verifiable Tier-2 author dossier from ORCID v3 and OpenAlex."""
    try:
        with common.open_http_transport() as transport:
            dossier = propose_author(
                name,
                orcid=orcid,
                transport=transport,
                limiter=RateLimiter(5.0, inflight=2),
                research_focus=research_focus,
                since_year=since_year,
                position_filter=position_filter,
                accounts=load_accounts(),
            )
        dump_dossier(dossier, output)
    except (LabPaperError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(str(output))


@authors_app.command("approve-author")
@authors_app.command("approve", hidden=True)
def approve_author_cmd(
    dossier_path: Annotated[
        Path, typer.Argument(help="Path to a reviewed author dossier YAML or JSON file.")
    ],
    root: Annotated[
        Path | None, typer.Option("--root", help="Optional local paper store root to update.")
    ] = None,
    inbox_root: Annotated[
        Path | None,
        typer.Option("--inbox-root", help="Optional root directory for emitting an inbox batch."),
    ] = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    site: Annotated[
        str, typer.Option("--site", help="Producer site name for inbox batches.")
    ] = "lims",
    batch_id: Annotated[
        str | None, typer.Option("--batch-id", help="Optional explicit inbox batch ID.")
    ] = None,
    actor: Annotated[str, typer.Option("--actor", help="Curator identifier.")] = "curator",
) -> None:
    """Validate an approved author dossier, update Tier-2 tables, and emit an inbox batch."""
    try:
        dossier = load_dossier(dossier_path)
        gcs_backend = (
            common.make_gcs_backend(bucket, prefix=prefix, credentials=credentials, project=project)
            if bucket is not None
            else None
        )
        batch_dir: Path | None = None
        if root is not None:
            today = dt.datetime.now(dt.UTC).date()
            with store_lock(root, "approve-author"):
                tables = PaperTables.load(root, today)
                batch_dir = approve_author(
                    dossier,
                    tables=tables,
                    inbox_root=inbox_root,
                    gcs_backend=gcs_backend,
                    site=site,
                    batch_id=batch_id,
                    actor=actor,
                )
                tables.save(today)
        else:
            batch_dir = approve_author(
                dossier,
                tables=None,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                site=site,
                batch_id=batch_id,
                actor=actor,
            )
    except (LabPaperError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(str(batch_dir) if batch_dir is not None else dossier.author_id)


__all__ = [
    "approve_author_cmd",
    "authors_app",
    "propose_author_cmd",
]
