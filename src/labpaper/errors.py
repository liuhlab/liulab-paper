"""Exception hierarchy for ``labpaper``."""

from __future__ import annotations


class LabPaperError(Exception):
    """Base error for all ``labpaper`` failures."""


class StoreNotConfiguredError(LabPaperError):
    """No paper store root is configured in arguments, environment, or user config."""


class NotAStoreError(LabPaperError):
    """The target path is not an initialized ``labpaper`` store."""


class StoreCorruptError(LabPaperError):
    """Store metadata, release pointers, or tables are unreadable or inconsistent."""


class LockError(LabPaperError):
    """The store lock could not be acquired or read."""


class LockTimeoutError(LockError):
    """The store lock remained held past the requested wait timeout."""


class InvalidKeyError(LabPaperError, ValueError):
    """A string cannot be normalized into a valid PMID, DOI, or ``local:`` paper key."""


class UploadRejectedError(LabPaperError):
    """A human-uploaded file failed verification."""

    def __init__(self, message: str, *, reason: str = "") -> None:
        super().__init__(message)
        self.reason = reason


class GcsError(LabPaperError):
    """Base error for GCS control-plane and ``rclone`` data-plane failures."""


class PreconditionFailedError(GcsError):
    """GCS rejected a conditional write (HTTP 412 ``ifGenerationMatch`` mismatch)."""


class NotModifiedError(GcsError):
    """GCS object matched ``ifGenerationNotMatch`` (HTTP 304 Not Modified)."""


class DeleteGuardError(GcsError):
    """Compaction or sync refused to delete more paper files than the 5% (min 1) guard allows."""


class RcloneError(GcsError):
    """An ``rclone`` invocation failed or attempted a forbidden verb or traversal."""


class PdfDependencyError(LabPaperError, ImportError):
    """Raised when PDF text extraction or verification runs without the optional ``[pdf]`` extra."""


class MigrationError(LabPaperError):
    """Raised when legacy store validation fails or migration refuses to overwrite state."""
