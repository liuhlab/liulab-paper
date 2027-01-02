"""Authors subpackage: Tier-1 ingestion, pure homonym guard, Tier-2 monitoring, and onboarding."""

from __future__ import annotations

from labpaper.authors.guard import (
    CAREER_GRACE_YEARS,
    DEFAULT_INCLUDE_TYPES,
    DOSSIER_SCHEMA_VERSION,
    VALID_POSITION_FILTERS,
    AuthorDossier,
    CareerEntry,
    GuardDecision,
    dossier_from_dict,
    dossier_to_dict,
    dump_dossier,
    evaluate_work_for_author,
    load_dossier,
    match_authorship_affiliation,
    validate_dossier,
)
from labpaper.authors.monitor import (
    POLL_AUTHOR_BATCH_SIZE,
    POLL_PER_PAGE,
    DeletedAuthorAlert,
    MergedAuthorAlert,
    PollResult,
    ReclamationCandidate,
    SplinterAlert,
    SweepReport,
    poll_tier2_daily,
    weekly_author_sweep,
)
from labpaper.authors.onboard import (
    ORCID_API,
    apply_merged_id_rewrites,
    approve_author,
    load_curated_dossiers,
    propose_author,
    retire_curated_author,
)
from labpaper.authors.tier1 import (
    ingest_tier1_from_openalex,
    ingest_tier1_from_pubmed,
)

__all__ = [
    "CAREER_GRACE_YEARS",
    "DEFAULT_INCLUDE_TYPES",
    "DOSSIER_SCHEMA_VERSION",
    "ORCID_API",
    "POLL_AUTHOR_BATCH_SIZE",
    "POLL_PER_PAGE",
    "VALID_POSITION_FILTERS",
    "AuthorDossier",
    "CareerEntry",
    "DeletedAuthorAlert",
    "GuardDecision",
    "MergedAuthorAlert",
    "PollResult",
    "ReclamationCandidate",
    "SplinterAlert",
    "SweepReport",
    "apply_merged_id_rewrites",
    "approve_author",
    "dossier_from_dict",
    "dossier_to_dict",
    "dump_dossier",
    "evaluate_work_for_author",
    "ingest_tier1_from_openalex",
    "ingest_tier1_from_pubmed",
    "load_curated_dossiers",
    "load_dossier",
    "match_authorship_affiliation",
    "poll_tier2_daily",
    "propose_author",
    "retire_curated_author",
    "validate_dossier",
    "weekly_author_sweep",
]
