"""Temporary compatibility shim re-exporting :mod:`labpaper.read.text`."""

from __future__ import annotations

from labpaper.read.text import (
    PdfDependencyError as PdfDependencyError,
)
from labpaper.read.text import (
    extract_sections as extract_sections,
)
from labpaper.read.text import (
    jats_sections as jats_sections,
)
from labpaper.read.text import (
    pdf_sections as pdf_sections,
)
