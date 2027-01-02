"""Temporary compatibility shim re-exporting :mod:`labpaper.acquire.lifecycle`."""

from __future__ import annotations

from labpaper.acquire.lifecycle import (
    LinkSyncResult as LinkSyncResult,
)
from labpaper.acquire.lifecycle import (
    StoreLifecycle as StoreLifecycle,
)

__all__ = [
    "LinkSyncResult",
    "StoreLifecycle",
]
