"""Temporary compatibility shim re-exporting :mod:`labpaper.sync.hpc`."""

from __future__ import annotations

from labpaper.sync.hpc import (
    STAGE_MANIFEST as STAGE_MANIFEST,
)
from labpaper.sync.hpc import (
    apply_offline as apply_offline,
)
from labpaper.sync.hpc import (
    pull_delta as pull_delta,
)
from labpaper.sync.hpc import (
    push_batch as push_batch,
)
