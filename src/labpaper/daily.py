"""Temporary compatibility shim re-exporting :mod:`labpaper.acquire.daily`."""

from __future__ import annotations

from labpaper.acquire.daily import (
    BLOCKED_STATUSES as BLOCKED_STATUSES,
)
from labpaper.acquire.daily import (
    DEFAULT_QUOTA_PER_ACCOUNT as DEFAULT_QUOTA_PER_ACCOUNT,
)
from labpaper.acquire.daily import (
    SPENT_OUTCOMES as SPENT_OUTCOMES,
)
from labpaper.acquire.daily import (
    DailySummary as DailySummary,
)
from labpaper.acquire.daily import (
    build_daily_queue as build_daily_queue,
)
from labpaper.acquire.daily import (
    daily_pass as daily_pass,
)
from labpaper.acquire.daily import (
    quota_spent_today as quota_spent_today,
)

__all__ = [
    "BLOCKED_STATUSES",
    "DEFAULT_QUOTA_PER_ACCOUNT",
    "SPENT_OUTCOMES",
    "DailySummary",
    "build_daily_queue",
    "daily_pass",
    "quota_spent_today",
]
