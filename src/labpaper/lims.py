"""Temporary compatibility shim re-exporting :mod:`labpaper.sync.lims`."""

from __future__ import annotations

from labpaper.sync.lims import (
    DEFAULT_SIGNED_URL_TTL_SECONDS as DEFAULT_SIGNED_URL_TTL_SECONDS,
)
from labpaper.sync.lims import (
    LimsClient as LimsClient,
)
