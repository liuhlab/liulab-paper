"""Temporary compatibility shim re-exporting :mod:`labpaper.acquire.pubmed`."""

from __future__ import annotations

from labpaper.acquire.pubmed import (
    BATCH_SIZE as BATCH_SIZE,
)
from labpaper.acquire.pubmed import (
    EUTILS_EFETCH as EUTILS_EFETCH,
)
from labpaper.acquire.pubmed import (
    IDCONV_URL as IDCONV_URL,
)
from labpaper.acquire.pubmed import (
    TOOL as TOOL,
)
from labpaper.acquire.pubmed import (
    IdConvRecord as IdConvRecord,
)
from labpaper.acquire.pubmed import (
    PubMed as PubMed,
)
from labpaper.acquire.pubmed import (
    PubMedArticle as PubMedArticle,
)
from labpaper.acquire.pubmed import (
    PubMedAuthor as PubMedAuthor,
)
from labpaper.acquire.pubmed import (
    parse_pubmed_xml as parse_pubmed_xml,
)
from labpaper.acquire.pubmed import (
    split_medline_records as split_medline_records,
)
from labpaper.keys import normalize_orcid as normalize_orcid
