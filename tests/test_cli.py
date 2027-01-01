"""CLI smoke tests for ``labpaper``."""

from __future__ import annotations

from typer.testing import CliRunner

from labpaper import __version__
from labpaper.cli import app


def test_version_command_prints_installed_version() -> None:
    assert __version__
    result = CliRunner().invoke(app, ["version"])
    assert result.exit_code == 0
    assert result.output.strip() == __version__
