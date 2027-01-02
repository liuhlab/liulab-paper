"""Read and portable subset CLI commands."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from labpaper.cli.common import read_keys
from labpaper.errors import LabPaperError
from labpaper.read.subset import export_subset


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
    requested = read_keys(keys_file, key)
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


__all__ = ["subset"]
