"""Temporary compatibility shim re-exporting :mod:`labpaper.store.tables`."""

from __future__ import annotations

from labpaper.store.tables import (
    PaperTables as PaperTables,
)
from labpaper.store.tables import (
    current_head as current_head,
)
from labpaper.store.tables import (
    current_release_id as current_release_id,
)
from labpaper.store.tables import (
    filtered_read as filtered_read,
)
from labpaper.store.tables import (
    heal as heal,
)
from labpaper.store.tables import (
    open_plain as open_plain,
)
from labpaper.store.tables import (
    release_dir as release_dir,
)
