"""Temporary compatibility shim re-exporting :mod:`labpaper.sync.status`."""

from __future__ import annotations

from labpaper.sync.status import (
    STALE_HOURS as STALE_HOURS,
)
from labpaper.sync.status import (
    StoreStatus as StoreStatus,
)
from labpaper.sync.status import (
    evaluate_health as evaluate_health,
)
from labpaper.sync.status import (
    maybe_alert_feishu as maybe_alert_feishu,
)
from labpaper.sync.status import (
    read_status as read_status,
)
from labpaper.sync.status import (
    write_status as write_status,
)
