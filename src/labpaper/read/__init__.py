"""Lean read subpackage: release reader, text extraction, and portable subset export."""

from __future__ import annotations

from labpaper.read.export import (
    CITATION_FORMATS,
    export_bibtex,
    export_citations,
    export_csl_json,
    export_ris,
    to_csl_json,
)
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
    "CITATION_FORMATS",
    "AuthorEntry",
    "Paper",
    "PaperFile",
    "PaperInfo",
    "PaperItem",
    "PaperReader",
    "PdfDependencyError",
    "export_bibtex",
    "export_citations",
    "export_csl_json",
    "export_ris",
    "export_subset",
    "extract_sections",
    "jats_sections",
    "open_paper_store",
    "pdf_sections",
    "to_csl_json",
]
