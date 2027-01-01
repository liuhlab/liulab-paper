"""Command-line interface for ``labpaper``."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from labpaper import __version__ as _package_version
from labpaper.errors import LabPaperError
from labpaper.subset import export_subset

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


@app.command()
def subset(
    source: Annotated[Path, typer.Option("--from", help="Source paper store root.")],
    target: Annotated[Path, typer.Option("--to", help="Target portable store root.")],
    keys_file: Annotated[
        Path | None,
        typer.Option("--keys", help="File containing one paper key per line."),
    ] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Paper key to include (repeatable)."),
    ] = None,
    release_id: Annotated[
        str | None,
        typer.Option("--release-id", help="Pin a specific source release ID."),
    ] = None,
    build_sqlite: Annotated[
        bool,
        typer.Option("--sqlite/--no-sqlite", help="Build catalog.sqlite in the subset release."),
    ] = True,
) -> None:
    """Export a self-contained portable store cut to a specified list of paper keys."""
    requested: list[str] = []
    if keys_file is not None:
        if not keys_file.is_file():
            typer.echo(f"error: keys file not found: {keys_file}", err=True)
            raise typer.Exit(code=2)
        for line in keys_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                requested.append(stripped)
    if key:
        requested.extend(key)
    if not requested:
        typer.echo("error: provide at least one paper key via --keys or --key", err=True)
        raise typer.Exit(code=2)

    try:
        new_rel = export_subset(
            source,
            target,
            requested,
            release_id=release_id,
            build_sqlite=build_sqlite,
        )
    except LabPaperError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(new_rel)
