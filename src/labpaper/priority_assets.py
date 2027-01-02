"""Temporary compatibility shim re-exporting curation assets, publishers, and repositories."""

from __future__ import annotations

from labpaper.acquire.publishers import (
    RouteResult as RouteResult,
)
from labpaper.acquire.publishers import (
    fetch_biorxiv_assets as fetch_biorxiv_assets,
)
from labpaper.acquire.publishers import (
    fetch_elife_assets as fetch_elife_assets,
)
from labpaper.acquire.publishers import (
    fetch_plos_assets as fetch_plos_assets,
)
from labpaper.acquire.repositories import (
    DATACITE_REPOSITORY_ALLOWLIST as DATACITE_REPOSITORY_ALLOWLIST,
)
from labpaper.acquire.repositories import (
    DataCiteSupplement as DataCiteSupplement,
)
from labpaper.acquire.repositories import (
    discover_datacite_supplements as discover_datacite_supplements,
)
from labpaper.acquire.repositories import (
    fetch_repository_supplements as fetch_repository_supplements,
)
from labpaper.curation.assets import (
    BULK_SUPPLEMENT_CAP_BYTES as BULK_SUPPLEMENT_CAP_BYTES,
)
from labpaper.curation.assets import (
    MAX_RANGE_EXPANSION as MAX_RANGE_EXPANSION,
)
from labpaper.curation.assets import (
    PRIORITY_SUPPLEMENT_CAP_BYTES as PRIORITY_SUPPLEMENT_CAP_BYTES,
)
from labpaper.curation.assets import (
    PdfInventoryResult as PdfInventoryResult,
)
from labpaper.curation.assets import (
    expand_bundle_items as expand_bundle_items,
)
from labpaper.curation.assets import (
    expand_ranges as expand_ranges,
)
from labpaper.curation.assets import (
    extract_pdf_captions_and_citations as extract_pdf_captions_and_citations,
)
from labpaper.curation.assets import (
    upgrade_degraded_figures as upgrade_degraded_figures,
)

__all__ = [
    "BULK_SUPPLEMENT_CAP_BYTES",
    "DATACITE_REPOSITORY_ALLOWLIST",
    "MAX_RANGE_EXPANSION",
    "PRIORITY_SUPPLEMENT_CAP_BYTES",
    "DataCiteSupplement",
    "PdfInventoryResult",
    "RouteResult",
    "discover_datacite_supplements",
    "expand_bundle_items",
    "expand_ranges",
    "extract_pdf_captions_and_citations",
    "fetch_biorxiv_assets",
    "fetch_elife_assets",
    "fetch_plos_assets",
    "fetch_repository_supplements",
    "upgrade_degraded_figures",
]
