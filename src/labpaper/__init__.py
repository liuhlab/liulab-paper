"""Shared paper, supplement, figure, and author store for the Liu Lab."""

from __future__ import annotations

from importlib.metadata import version

from labpaper.catalog import build_catalog
from labpaper.errors import (
    InvalidKeyError,
    LabPaperError,
    LockError,
    LockTimeoutError,
    NotAStoreError,
    StoreCorruptError,
    StoreNotConfiguredError,
    UploadRejectedError,
)
from labpaper.keys import (
    article_base,
    is_local_key,
    is_placeholder,
    new_local_key,
    norm_doi,
    paper_dir,
    paper_key,
    safe_name,
    stored_name,
)
from labpaper.lock import Owner, StoreLock, store_lock
from labpaper.paths import init_store, resolve_root
from labpaper.reader import (
    AuthorEntry,
    Paper,
    PaperFile,
    PaperInfo,
    PaperItem,
    PaperReader,
    open_paper_store,
)
from labpaper.subset import export_subset
from labpaper.tables import (
    PaperTables,
    current_head,
    current_release_id,
    filtered_read,
    heal,
    open_plain,
)
from labpaper.text import extract_sections, jats_sections, pdf_sections
from labpaper.tiny import TinyFile, TinyPaper, build_tiny_store

#: Read from installed package metadata filled by hatch-vcs from the newest git tag.
__version__ = version("liulab-paper")

__all__ = [
    "AuthorEntry",
    "InvalidKeyError",
    "LabPaperError",
    "LockError",
    "LockTimeoutError",
    "NotAStoreError",
    "Owner",
    "Paper",
    "PaperFile",
    "PaperInfo",
    "PaperItem",
    "PaperReader",
    "PaperTables",
    "StoreCorruptError",
    "StoreLock",
    "StoreNotConfiguredError",
    "TinyFile",
    "TinyPaper",
    "UploadRejectedError",
    "__version__",
    "article_base",
    "build_catalog",
    "build_tiny_store",
    "current_head",
    "current_release_id",
    "export_subset",
    "extract_sections",
    "filtered_read",
    "heal",
    "init_store",
    "is_local_key",
    "is_placeholder",
    "jats_sections",
    "new_local_key",
    "norm_doi",
    "open_paper_store",
    "open_plain",
    "paper_dir",
    "paper_key",
    "pdf_sections",
    "resolve_root",
    "safe_name",
    "store_lock",
    "stored_name",
]
