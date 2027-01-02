"""Temporary compatibility shim re-exporting :mod:`labpaper.acquire.pmc`."""

from __future__ import annotations

from labpaper.acquire.pmc import (
    BUCKET_URL as BUCKET_URL,
)
from labpaper.acquire.pmc import (
    BULK_SUPPLEMENT_MAX_BYTES as BULK_SUPPLEMENT_MAX_BYTES,
)
from labpaper.acquire.pmc import (
    DB_ACCESSION_HOST_HINTS as DB_ACCESSION_HOST_HINTS,
)
from labpaper.acquire.pmc import (
    DB_ACCESSION_RE as DB_ACCESSION_RE,
)
from labpaper.acquire.pmc import (
    IMAGE_FALLBACK_EXTS as IMAGE_FALLBACK_EXTS,
)
from labpaper.acquire.pmc import (
    LAYOUT as LAYOUT,
)
from labpaper.acquire.pmc import (
    PRIORITY_SUPPLEMENT_MAX_BYTES as PRIORITY_SUPPLEMENT_MAX_BYTES,
)
from labpaper.acquire.pmc import (
    VIDEO_EXTS as VIDEO_EXTS,
)
from labpaper.acquire.pmc import (
    XLINK_HREF as XLINK_HREF,
)
from labpaper.acquire.pmc import (
    JatsAsset as JatsAsset,
)
from labpaper.acquire.pmc import (
    PmcSyncResult as PmcSyncResult,
)
from labpaper.acquire.pmc import (
    S3Object as S3Object,
)
from labpaper.acquire.pmc import (
    list_pmc_versions as list_pmc_versions,
)
from labpaper.acquire.pmc import (
    match_s3_object as match_s3_object,
)
from labpaper.acquire.pmc import (
    parse_jats_assets as parse_jats_assets,
)
from labpaper.acquire.pmc import (
    pmc_sync as pmc_sync,
)
from labpaper.acquire.pmc import (
    replace_lower_tier_pdfs as replace_lower_tier_pdfs,
)
from labpaper.acquire.pmc import (
    sync_pmc_paper as sync_pmc_paper,
)

__all__ = [
    "BUCKET_URL",
    "BULK_SUPPLEMENT_MAX_BYTES",
    "DB_ACCESSION_HOST_HINTS",
    "DB_ACCESSION_RE",
    "IMAGE_FALLBACK_EXTS",
    "LAYOUT",
    "PRIORITY_SUPPLEMENT_MAX_BYTES",
    "VIDEO_EXTS",
    "XLINK_HREF",
    "JatsAsset",
    "PmcSyncResult",
    "S3Object",
    "list_pmc_versions",
    "match_s3_object",
    "parse_jats_assets",
    "pmc_sync",
    "replace_lower_tier_pdfs",
    "sync_pmc_paper",
]
