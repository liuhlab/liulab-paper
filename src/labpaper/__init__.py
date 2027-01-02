"""Shared paper, supplement, figure, and author store for the Liu Lab."""

from __future__ import annotations

import importlib
from importlib.metadata import version
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from labpaper.acquire.lifecycle import StoreLifecycle
    from labpaper.authors.guard import AuthorDossier
    from labpaper.authors.onboard import (
        apply_merged_id_rewrites,
        approve_author,
        propose_author,
    )
    from labpaper.curation.curation import STAR_NOTE_ID, curate_star, star_paper
    from labpaper.curation.upload import UploadResult, ingest_upload
    from labpaper.curation.verify import VerificationResult, verify_asset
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
    from labpaper.links import AccessionLinkFeed, FakeLinkFeed, FileLinkFeed, LinkFeed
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
    from labpaper.read.text import extract_sections, jats_sections, pdf_sections
    from labpaper.store.catalog import build_catalog
    from labpaper.store.layout import init_store, open_plain, resolve_root
    from labpaper.store.lock import Owner, StoreLock, store_lock
    from labpaper.store.release import (
        ReleaseHead,
        current_head,
        current_release_id,
        filtered_read,
    )
    from labpaper.store.tables import PaperTables, heal
    from labpaper.store.tiny import TinyFile, TinyPaper, build_tiny_store
    from labpaper.sync.compactor import CompactionResult, compact
    from labpaper.sync.gcs import (
        GcsBackend,
        GcsObject,
        GoogleCloudStorageBackend,
        RcloneRunner,
        SubprocessRclone,
    )
    from labpaper.sync.lims import LimsClient, LocalMirrorSink, MirrorResult, PaperMirrorSink
    from labpaper.sync.migrate import MigrationReport, migrate_gcs, migrate_local
    from labpaper.sync.status import StoreStatus, maybe_alert_feishu, read_status, write_status

#: Read from installed package metadata filled by hatch-vcs from the newest git tag.
__version__ = version("liulab-paper")

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "AccessionLinkFeed": ("labpaper.links", "AccessionLinkFeed"),
    "AuthorDossier": ("labpaper.authors.guard", "AuthorDossier"),
    "AuthorEntry": ("labpaper.read.reader", "AuthorEntry"),
    "CITATION_FORMATS": ("labpaper.read.export", "CITATION_FORMATS"),
    "CompactionResult": ("labpaper.sync.compactor", "CompactionResult"),
    "DeleteGuardError": ("labpaper.errors", "DeleteGuardError"),
    "FakeLinkFeed": ("labpaper.links", "FakeLinkFeed"),
    "FileLinkFeed": ("labpaper.links", "FileLinkFeed"),
    "GcsBackend": ("labpaper.sync.gcs", "GcsBackend"),
    "GcsError": ("labpaper.errors", "GcsError"),
    "GcsObject": ("labpaper.sync.gcs", "GcsObject"),
    "GoogleCloudStorageBackend": ("labpaper.sync.gcs", "GoogleCloudStorageBackend"),
    "InvalidKeyError": ("labpaper.errors", "InvalidKeyError"),
    "LabPaperError": ("labpaper.errors", "LabPaperError"),
    "LimsClient": ("labpaper.sync.lims", "LimsClient"),
    "LinkFeed": ("labpaper.links", "LinkFeed"),
    "LocalMirrorSink": ("labpaper.sync.lims", "LocalMirrorSink"),
    "LockError": ("labpaper.errors", "LockError"),
    "LockTimeoutError": ("labpaper.errors", "LockTimeoutError"),
    "MigrationError": ("labpaper.errors", "MigrationError"),
    "MigrationReport": ("labpaper.sync.migrate", "MigrationReport"),
    "MirrorResult": ("labpaper.sync.lims", "MirrorResult"),
    "NotAStoreError": ("labpaper.errors", "NotAStoreError"),
    "NotModifiedError": ("labpaper.errors", "NotModifiedError"),
    "Owner": ("labpaper.store.lock", "Owner"),
    "Paper": ("labpaper.read.reader", "Paper"),
    "PaperFile": ("labpaper.read.reader", "PaperFile"),
    "PaperInfo": ("labpaper.read.reader", "PaperInfo"),
    "PaperItem": ("labpaper.read.reader", "PaperItem"),
    "PaperMirrorSink": ("labpaper.sync.lims", "PaperMirrorSink"),
    "PaperReader": ("labpaper.read.reader", "PaperReader"),
    "PaperTables": ("labpaper.store.tables", "PaperTables"),
    "PdfDependencyError": ("labpaper.errors", "PdfDependencyError"),
    "PreconditionFailedError": ("labpaper.errors", "PreconditionFailedError"),
    "RcloneError": ("labpaper.errors", "RcloneError"),
    "RcloneRunner": ("labpaper.sync.gcs", "RcloneRunner"),
    "ReleaseHead": ("labpaper.store.release", "ReleaseHead"),
    "STAR_NOTE_ID": ("labpaper.curation.curation", "STAR_NOTE_ID"),
    "StoreCorruptError": ("labpaper.errors", "StoreCorruptError"),
    "StoreLifecycle": ("labpaper.acquire.lifecycle", "StoreLifecycle"),
    "StoreLock": ("labpaper.store.lock", "StoreLock"),
    "StoreNotConfiguredError": ("labpaper.errors", "StoreNotConfiguredError"),
    "StoreStatus": ("labpaper.sync.status", "StoreStatus"),
    "SubprocessRclone": ("labpaper.sync.gcs", "SubprocessRclone"),
    "TinyFile": ("labpaper.store.tiny", "TinyFile"),
    "TinyPaper": ("labpaper.store.tiny", "TinyPaper"),
    "UploadRejectedError": ("labpaper.errors", "UploadRejectedError"),
    "UploadResult": ("labpaper.curation.upload", "UploadResult"),
    "VerificationResult": ("labpaper.curation.verify", "VerificationResult"),
    "apply_merged_id_rewrites": ("labpaper.authors.onboard", "apply_merged_id_rewrites"),
    "approve_author": ("labpaper.authors.onboard", "approve_author"),
    "article_base": ("labpaper.keys", "article_base"),
    "build_catalog": ("labpaper.store.catalog", "build_catalog"),
    "build_tiny_store": ("labpaper.store.tiny", "build_tiny_store"),
    "compact": ("labpaper.sync.compactor", "compact"),
    "curate_star": ("labpaper.curation.curation", "curate_star"),
    "current_head": ("labpaper.store.release", "current_head"),
    "current_release_id": ("labpaper.store.release", "current_release_id"),
    "export_bibtex": ("labpaper.read.export", "export_bibtex"),
    "export_citations": ("labpaper.read.export", "export_citations"),
    "export_csl_json": ("labpaper.read.export", "export_csl_json"),
    "export_ris": ("labpaper.read.export", "export_ris"),
    "export_subset": ("labpaper.read.subset", "export_subset"),
    "extract_sections": ("labpaper.read.text", "extract_sections"),
    "filtered_read": ("labpaper.store.release", "filtered_read"),
    "heal": ("labpaper.store.tables", "heal"),
    "ingest_upload": ("labpaper.curation.upload", "ingest_upload"),
    "init_store": ("labpaper.store.layout", "init_store"),
    "is_local_key": ("labpaper.keys", "is_local_key"),
    "is_placeholder": ("labpaper.keys", "is_placeholder"),
    "jats_sections": ("labpaper.read.text", "jats_sections"),
    "maybe_alert_feishu": ("labpaper.sync.status", "maybe_alert_feishu"),
    "migrate_gcs": ("labpaper.sync.migrate", "migrate_gcs"),
    "migrate_local": ("labpaper.sync.migrate", "migrate_local"),
    "new_local_key": ("labpaper.keys", "new_local_key"),
    "norm_doi": ("labpaper.keys", "norm_doi"),
    "normalize_orcid": ("labpaper.keys", "normalize_orcid"),
    "open_paper_store": ("labpaper.read.reader", "open_paper_store"),
    "open_plain": ("labpaper.store.layout", "open_plain"),
    "paper_dir": ("labpaper.keys", "paper_dir"),
    "paper_key": ("labpaper.keys", "paper_key"),
    "pdf_sections": ("labpaper.read.text", "pdf_sections"),
    "propose_author": ("labpaper.authors.onboard", "propose_author"),
    "read_status": ("labpaper.sync.status", "read_status"),
    "resolve_root": ("labpaper.store.layout", "resolve_root"),
    "safe_name": ("labpaper.keys", "safe_name"),
    "star_paper": ("labpaper.curation.curation", "star_paper"),
    "store_lock": ("labpaper.store.lock", "store_lock"),
    "stored_name": ("labpaper.keys", "stored_name"),
    "to_csl_json": ("labpaper.read.export", "to_csl_json"),
    "verify_asset": ("labpaper.curation.verify", "verify_asset"),
    "write_status": ("labpaper.sync.status", "write_status"),
}

__all__ = [
    "CITATION_FORMATS",
    "STAR_NOTE_ID",
    "AccessionLinkFeed",
    "AuthorDossier",
    "AuthorEntry",
    "CompactionResult",
    "DeleteGuardError",
    "FakeLinkFeed",
    "FileLinkFeed",
    "GcsBackend",
    "GcsError",
    "GcsObject",
    "GoogleCloudStorageBackend",
    "InvalidKeyError",
    "LabPaperError",
    "LimsClient",
    "LinkFeed",
    "LocalMirrorSink",
    "LockError",
    "LockTimeoutError",
    "MigrationError",
    "MigrationReport",
    "MirrorResult",
    "NotAStoreError",
    "NotModifiedError",
    "Owner",
    "Paper",
    "PaperFile",
    "PaperInfo",
    "PaperItem",
    "PaperMirrorSink",
    "PaperReader",
    "PaperTables",
    "PdfDependencyError",
    "PreconditionFailedError",
    "RcloneError",
    "RcloneRunner",
    "ReleaseHead",
    "StoreCorruptError",
    "StoreLifecycle",
    "StoreLock",
    "StoreNotConfiguredError",
    "StoreStatus",
    "SubprocessRclone",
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
    "curate_star",
    "current_head",
    "current_release_id",
    "export_bibtex",
    "export_citations",
    "export_csl_json",
    "export_ris",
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
    "star_paper",
    "store_lock",
    "stored_name",
    "to_csl_json",
    "verify_asset",
    "write_status",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    value = getattr(importlib.import_module(module_name), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
