"""Command-line interface subpackage for ``labpaper``."""

from __future__ import annotations

import typer

from labpaper import __version__ as _package_version
from labpaper.cli.authors import (
    approve_author_cmd,
    authors_app,
    propose_author_cmd,
    retire_author_cmd,
)
from labpaper.cli.common import (
    GcsBackendFactory,
    GcsBucketOpt,
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    HttpTransportFactory,
    OptionalGcsBucketOpt,
    RcloneFactory,
    make_gcs_backend,
    make_http_transport,
    make_rclone_runner,
    open_http_transport,
    read_keys,
    use_cli_factories,
)
from labpaper.cli.curate import curate_app
from labpaper.cli.read import export, subset
from labpaper.cli.schedule import run_daily, run_weekly, sync_links, sync_pmc
from labpaper.cli.sync import (
    apply_cmd,
    compact,
    migrate_from_labdata,
    pull_delta,
    push_batch,
    status,
)
from labpaper.cli.upload import ingest_upload_cmd

#: Root Typer application registered by ``[project.scripts]``.
app = typer.Typer(
    help="Shared paper, supplement, and author store for the Liu Lab.",
    no_args_is_help=True,
)


@app.callback()
def main() -> None:
    """Manage Liu Lab papers, supplements, figures, and authors."""


@app.command()
def version() -> None:
    """Print the installed package version."""
    typer.echo(_package_version)


app.add_typer(authors_app, name="authors")
app.add_typer(curate_app, name="curate")
app.command("export")(export)
app.command("subset")(subset)
app.command("status")(status)
app.command("compact")(compact)
app.command("pull-delta")(pull_delta)
app.command("apply")(apply_cmd)
app.command("push-batch")(push_batch)
app.command("migrate-from-labdata")(migrate_from_labdata)
app.command("ingest-upload")(ingest_upload_cmd)
app.command("run-daily")(run_daily)
app.command("run-weekly")(run_weekly)
app.command("sync-links")(sync_links)
app.command("sync-pmc")(sync_pmc)

__all__ = [
    "GcsBackendFactory",
    "GcsBucketOpt",
    "GcsCredentialsOpt",
    "GcsPrefixOpt",
    "GcsProjectOpt",
    "HttpTransportFactory",
    "OptionalGcsBucketOpt",
    "RcloneFactory",
    "app",
    "apply_cmd",
    "approve_author_cmd",
    "authors_app",
    "compact",
    "curate_app",
    "export",
    "ingest_upload_cmd",
    "main",
    "make_gcs_backend",
    "make_http_transport",
    "make_rclone_runner",
    "migrate_from_labdata",
    "open_http_transport",
    "propose_author_cmd",
    "pull_delta",
    "push_batch",
    "read_keys",
    "retire_author_cmd",
    "run_daily",
    "run_weekly",
    "status",
    "subset",
    "sync_links",
    "sync_pmc",
    "use_cli_factories",
    "version",
]
