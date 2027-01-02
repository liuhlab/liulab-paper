"""Lean read subpackage: release reader, text extraction, and portable subset export."""

from __future__ import annotations

from labpaper.read.reader import (
    AuthorEntry,
    Paper,
    PaperFile,
    PaperInfo,
    PaperItem,
    PaperReader,
    open_paper_store,
)
from labpaper.read.subset import export_subset
from labpaper.read.text import (
    PdfDependencyError,
    extract_sections,
    jats_sections,
    pdf_sections,
)

__all__ = [
    "AuthorEntry",
    "Paper",
    "PaperFile",
    "PaperInfo",
    "PaperItem",
    "PaperReader",
    "PdfDependencyError",
    "export_subset",
    "extract_sections",
    "jats_sections",
    "open_paper_store",
    "pdf_sections",
]
