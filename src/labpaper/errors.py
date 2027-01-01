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
