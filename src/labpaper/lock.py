"""Temporary compatibility shim re-exporting :mod:`labpaper.store.lock`."""

from __future__ import annotations

import sys
import types
from typing import Any

from labpaper.store import lock as _impl
from labpaper.store.lock import (
    ENDED_SLURM_STATES as ENDED_SLURM_STATES,
)
from labpaper.store.lock import (
    LOCK_OWNER_ENV as LOCK_OWNER_ENV,
)
from labpaper.store.lock import (
    Owner as Owner,
)
from labpaper.store.lock import (
    StoreLock as StoreLock,
)
from labpaper.store.lock import (
    owner_alive as owner_alive,
)
from labpaper.store.lock import (
    show_slurm_job as show_slurm_job,
)
from labpaper.store.lock import (
    slurm_job_state as slurm_job_state,
)
from labpaper.store.lock import (
    store_lock as store_lock,
)


class _ProxyModule(types.ModuleType):
    def __getattr__(self, name: str) -> Any:
        return getattr(_impl, name)

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if not (name.startswith("__") and name.endswith("__")):
            setattr(_impl, name, value)


sys.modules[__name__].__class__ = _ProxyModule
