"""Test-session setup: pre-import heavy libraries and cache Typer command conversion."""

from __future__ import annotations

import contextlib
import functools

import pyarrow
import pyarrow.compute
import pyarrow.dataset
import pyarrow.parquet  # noqa: F401
import typer.rich_utils
import typer.testing
import zstandard  # noqa: F401

with contextlib.suppress(ImportError):
    import pymupdf  # noqa: F401

with contextlib.suppress(ImportError):
    from PIL import Image

    Image.init()

_orig_get_command = getattr(typer.testing, "_get_command", None)
if _orig_get_command is not None:
    typer.testing._get_command = functools.cache(_orig_get_command)  # type: ignore[attr-defined]
