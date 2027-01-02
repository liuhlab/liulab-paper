"""Temporary compatibility shim re-exporting :mod:`labpaper.curation.verify`."""

from __future__ import annotations

from labpaper.curation.verify import (
    IMAGE_EXTS as IMAGE_EXTS,
)
from labpaper.curation.verify import (
    PDF_DEGRADED_EFFECTIVE_DPI as PDF_DEGRADED_EFFECTIVE_DPI,
)
from labpaper.curation.verify import (
    PDF_HELD_EFFECTIVE_DPI as PDF_HELD_EFFECTIVE_DPI,
)
from labpaper.curation.verify import (
    RASTER_HELD_LONG_PX as RASTER_HELD_LONG_PX,
)
from labpaper.curation.verify import (
    RASTER_HELD_SHORT_PX as RASTER_HELD_SHORT_PX,
)
from labpaper.curation.verify import (
    RASTER_MIN_LONG_PX as RASTER_MIN_LONG_PX,
)
from labpaper.curation.verify import (
    TAIL_RANGE_BYTES as TAIL_RANGE_BYTES,
)
from labpaper.curation.verify import (
    TEXT_EXTS as TEXT_EXTS,
)
from labpaper.curation.verify import (
    ZIP_CONTAINER_EXTS as ZIP_CONTAINER_EXTS,
)
from labpaper.curation.verify import (
    PdfDependencyError as PdfDependencyError,
)
from labpaper.curation.verify import (
    PdfPageQuality as PdfPageQuality,
)
from labpaper.curation.verify import (
    PdfQualityReport as PdfQualityReport,
)
from labpaper.curation.verify import (
    VerificationResult as VerificationResult,
)
from labpaper.curation.verify import (
    ZipMember as ZipMember,
)
from labpaper.curation.verify import (
    detect_magic as detect_magic,
)
from labpaper.curation.verify import (
    render_pdf_figure_pages as render_pdf_figure_pages,
)
from labpaper.curation.verify import (
    tail_range_zip_inspect as tail_range_zip_inspect,
)
from labpaper.curation.verify import (
    verify_asset as verify_asset,
)
from labpaper.curation.verify import (
    verify_pdf_quality as verify_pdf_quality,
)
from labpaper.curation.verify import (
    verify_raster as verify_raster,
)
