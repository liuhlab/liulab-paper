"""Temporary compatibility shim re-exporting :mod:`labpaper.store.layout`."""

from __future__ import annotations

import sys
import types
from typing import Any

from labpaper.store import layout as _impl
from labpaper.store.layout import (
    COMPRESSED as COMPRESSED,
)
from labpaper.store.layout import (
    CURRENT as CURRENT,
)
from labpaper.store.layout import (
    CURRENT_HEAD as CURRENT_HEAD,
)
from labpaper.store.layout import (
    CURRENT_STATUS as CURRENT_STATUS,
)
from labpaper.store.layout import (
    FORMAT_VERSION as FORMAT_VERSION,
)
from labpaper.store.layout import (
    JOURNAL as JOURNAL,
)
from labpaper.store.layout import (
    LOCK as LOCK,
)
from labpaper.store.layout import (
    MARKER as MARKER,
)
from labpaper.store.layout import (
    PAPERS as PAPERS,
)
from labpaper.store.layout import (
    PENDING as PENDING,
)
from labpaper.store.layout import (
    POINTER_FILENAME as POINTER_FILENAME,
)
from labpaper.store.layout import (
    RELEASES as RELEASES,
)
from labpaper.store.layout import (
    ROOT_ENV as ROOT_ENV,
)
from labpaper.store.layout import (
    SAVING as SAVING,
)
from labpaper.store.layout import (
    TMP as TMP,
)
from labpaper.store.layout import (
    ZSTD_LEVEL as ZSTD_LEVEL,
)
from labpaper.store.layout import (
    ZSTD_SUFFIX as ZSTD_SUFFIX,
)
from labpaper.store.layout import (
    atomic_copy as atomic_copy,
)
from labpaper.store.layout import (
    atomic_create as atomic_create,
)
from labpaper.store.layout import (
    compress_bytes as compress_bytes,
)
from labpaper.store.layout import (
    compressed as compressed,
)
from labpaper.store.layout import (
    config_dir as config_dir,
)
from labpaper.store.layout import (
    decompress_bytes as decompress_bytes,
)
from labpaper.store.layout import (
    default_file_subdir as default_file_subdir,
)
from labpaper.store.layout import (
    init_store as init_store,
)
from labpaper.store.layout import (
    open_plain as open_plain,
)
from labpaper.store.layout import (
    open_stored_writer as open_stored_writer,
)
from labpaper.store.layout import (
    pointer_path as pointer_path,
)
from labpaper.store.layout import (
    read_marker as read_marker,
)
from labpaper.store.layout import (
    resolve_papers_path as resolve_papers_path,
)
from labpaper.store.layout import (
    resolve_root as resolve_root,
)
from labpaper.store.layout import (
    save_pointer as save_pointer,
)
from labpaper.store.layout import (
    stored_rel_path as stored_rel_path,
)
from labpaper.store.layout import (
    temp_beside as temp_beside,
)
from labpaper.store.layout import (
    utc_stamp as utc_stamp,
)
from labpaper.store.layout import (
    validate_papers_relpath as validate_papers_relpath,
)
from labpaper.store.layout import (
    write_atomic as write_atomic,
)


class _ProxyModule(types.ModuleType):
    def __getattr__(self, name: str) -> Any:
        return getattr(_impl, name)

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if not (name.startswith("__") and name.endswith("__")):
            setattr(_impl, name, value)


sys.modules[__name__].__class__ = _ProxyModule
