"""Temporary compatibility shim re-exporting :mod:`labpaper.store.catalog`."""

from __future__ import annotations

import sys
import types
from typing import Any

from labpaper.store import catalog as _impl
from labpaper.store.catalog import (
    CATALOG_FILENAME as CATALOG_FILENAME,
)
from labpaper.store.catalog import (
    CATALOG_TABLES as CATALOG_TABLES,
)
from labpaper.store.catalog import (
    build_catalog as build_catalog,
)
from labpaper.store.catalog import (
    open_catalog_connection as open_catalog_connection,
)


class _ProxyModule(types.ModuleType):
    def __getattr__(self, name: str) -> Any:
        return getattr(_impl, name)

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if not (name.startswith("__") and name.endswith("__")):
            setattr(_impl, name, value)


sys.modules[__name__].__class__ = _ProxyModule
