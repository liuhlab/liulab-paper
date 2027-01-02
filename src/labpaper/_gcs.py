"""Temporary compatibility shim re-exporting :mod:`labpaper.sync.gcs`."""

from __future__ import annotations

from labpaper.sync.gcs import (
    ALLOWED_RCLONE_VERBS as ALLOWED_RCLONE_VERBS,
)
from labpaper.sync.gcs import (
    MAX_DELETE_SHARE as MAX_DELETE_SHARE,
)
from labpaper.sync.gcs import (
    MAX_SIGNED_URL_SECONDS as MAX_SIGNED_URL_SECONDS,
)
from labpaper.sync.gcs import (
    TRANSFER_TIMEOUT as TRANSFER_TIMEOUT,
)
from labpaper.sync.gcs import (
    UPLOAD_CHUNK_SIZE as UPLOAD_CHUNK_SIZE,
)
from labpaper.sync.gcs import (
    DeleteGuardError as DeleteGuardError,
)
from labpaper.sync.gcs import (
    GcsBackend as GcsBackend,
)
from labpaper.sync.gcs import (
    GcsError as GcsError,
)
from labpaper.sync.gcs import (
    GcsObject as GcsObject,
)
from labpaper.sync.gcs import (
    GoogleCloudStorageBackend as GoogleCloudStorageBackend,
)
from labpaper.sync.gcs import (
    NotModifiedError as NotModifiedError,
)
from labpaper.sync.gcs import (
    PreconditionFailedError as PreconditionFailedError,
)
from labpaper.sync.gcs import (
    RcloneError as RcloneError,
)
from labpaper.sync.gcs import (
    RcloneRunner as RcloneRunner,
)
from labpaper.sync.gcs import (
    SubprocessRclone as SubprocessRclone,
)
from labpaper.sync.gcs import (
    check_delete_guard as check_delete_guard,
)
from labpaper.sync.gcs import (
    delete_limit as delete_limit,
)
from labpaper.sync.gcs import (
    validate_rclone_command as validate_rclone_command,
)
