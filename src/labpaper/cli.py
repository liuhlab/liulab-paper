"""Command-line interface for ``labpaper``."""

from __future__ import annotations

import typer

from labpaper import __version__ as _package_version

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
