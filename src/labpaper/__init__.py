"""Shared paper, supplement, figure, and author store for the Liu Lab."""

from __future__ import annotations

from importlib.metadata import version

from labpaper.authors import (
    AuthorDossier,
    apply_merged_id_rewrites,
    approve_author,
    propose_author,
)
from labpaper.catalog import build_catalog
from labpaper.compactor import CompactionResult, compact
from labpaper.errors import (
    DeleteGuardError,
    GcsError,
    InvalidKeyError,
    LabPaperError,
    LockError,
    LockTimeoutError,
    MigrationError,
    NotAStoreError,
    NotModifiedError,
    PdfDependencyError,
    PreconditionFailedError,
    RcloneError,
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
    normalize_orcid,
    paper_dir,
    paper_key,
    safe_name,
    stored_name,
)
from labpaper.lifecycle import StoreLifecycle
from labpaper.lims import LimsClient
from labpaper.links import AccessionLinkFeed, FakeLinkFeed, LinkFeed
from labpaper.lock import Owner, StoreLock, store_lock
from labpaper.migrate import MigrationReport, migrate_gcs, migrate_local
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
from labpaper.status import StoreStatus, maybe_alert_feishu, read_status, write_status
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
from labpaper.upload import UploadResult, ingest_upload
from labpaper.verify import VerificationResult, verify_asset

#: Read from installed package metadata filled by hatch-vcs from the newest git tag.
__version__ = version("liulab-paper")

__all__ = [
    "AccessionLinkFeed",
    "AuthorDossier",
    "AuthorEntry",
    "CompactionResult",
    "DeleteGuardError",
    "FakeLinkFeed",
    "GcsError",
    "InvalidKeyError",
    "LabPaperError",
    "LimsClient",
    "LinkFeed",
    "LockError",
    "LockTimeoutError",
    "MigrationError",
    "MigrationReport",
    "NotAStoreError",
    "NotModifiedError",
    "Owner",
    "Paper",
    "PaperFile",
    "PaperInfo",
    "PaperItem",
    "PaperReader",
    "PaperTables",
    "PdfDependencyError",
    "PreconditionFailedError",
    "RcloneError",
    "StoreCorruptError",
    "StoreLifecycle",
    "StoreLock",
    "StoreNotConfiguredError",
    "StoreStatus",
    "TinyFile",
    "TinyPaper",
    "UploadRejectedError",
    "UploadResult",
    "VerificationResult",
    "__version__",
    "apply_merged_id_rewrites",
    "approve_author",
    "article_base",
    "build_catalog",
    "build_tiny_store",
    "compact",
    "current_head",
    "current_release_id",
    "export_subset",
    "extract_sections",
    "filtered_read",
    "heal",
    "ingest_upload",
    "init_store",
    "is_local_key",
    "is_placeholder",
    "jats_sections",
    "maybe_alert_feishu",
    "migrate_gcs",
    "migrate_local",
    "new_local_key",
    "norm_doi",
    "normalize_orcid",
    "open_paper_store",
    "open_plain",
    "paper_dir",
    "paper_key",
    "pdf_sections",
    "propose_author",
    "read_status",
    "resolve_root",
    "safe_name",
    "store_lock",
    "stored_name",
    "verify_asset",
    "write_status",
]
