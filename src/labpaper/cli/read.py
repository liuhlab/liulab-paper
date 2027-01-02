"""Read, citation export, and portable subset CLI commands."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from labpaper.cli.common import read_keys
from labpaper.errors import LabPaperError
from labpaper.read.export import export_citations, normalize_format
from labpaper.read.reader import PaperReader
from labpaper.read.subset import export_subset


def export(
    fmt: Annotated[
        str,
        typer.Option(
            "--format",
            "-f",
            help="Citation format: bibtex, ris, or csl-json.",
        ),
    ] = "bibtex",
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Paper store root (defaults to LABPAPER_ROOT)."),
    ] = None,
    catalog: Annotated[
        Path | None,
        typer.Option("--catalog", help="Standalone catalog.sqlite path (metadata-only)."),
    ] = None,
    release_id: Annotated[
        str | None,
        typer.Option("--release-id", help="Pin a specific release ID when reading --root."),
    ] = None,
    keys_file: Annotated[
        Path | None,
        typer.Option("--keys", help="File containing one paper key per line."),
    ] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Paper key to export (repeatable)."),
    ] = None,
    collection: Annotated[
        str | None,
        typer.Option("--collection", help="Filter papers by curation collection name."),
    ] = None,
    tag: Annotated[
        str | None,
        typer.Option("--tag", help="Filter papers by curation tag."),
    ] = None,
    starred: Annotated[
        bool,
        typer.Option("--starred", help="Export only starred papers."),
    ] = False,
    output: Annotated[
        Path | None,
        typer.Option("--output", "-o", help="Output file path (writes to stdout when omitted)."),
    ] = None,
) -> None:
    """Export citations from a paper store or catalog in BibTeX, RIS, or CSL-JSON format."""
    if root is not None and catalog is not None:
        typer.echo("error: specify at most one of --root or --catalog", err=True)
        raise typer.Exit(code=2)

    try:
        canonical_fmt = normalize_format(fmt)
    except ValueError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=2) from exc

    requested = read_keys(keys_file, key)
    keys_arg: list[str] | None = requested if (keys_file is not None or key) else None
    starred_arg: bool | None = True if starred else None

    try:
        reader = (
            PaperReader.open_catalog(catalog, release_id=release_id)
            if catalog is not None
            else PaperReader.open(root, release_id=release_id)
        )
        with reader:
            rendered = export_citations(
                reader,
                fmt=canonical_fmt,
                keys=keys_arg,
                collection=collection,
                tag=tag,
                starred=starred_arg,
            )
    except LabPaperError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered, encoding="utf-8")
        return
    typer.echo(rendered, nl=False)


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


__all__ = ["export", "subset"]
