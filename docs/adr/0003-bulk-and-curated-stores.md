---
search:
  exclude: true
status: accepted
---

# Separate Bulk and Curated stores with configurable embargo bypass

Bulk GEO and SRA ingestion tracks tens of thousands of papers where waiting 365 days for free
PubMed Central XML preserves OpenAlex PDF quota and storage. Lab reading lists and LIMS
curation track a much smaller set of papers, often published days ago, where a 365-day wait
blocks immediate retrieval and manual upload.

We run Bulk stores and Curated stores as separate store instances sharing the same `labpaper`
tables, immutable releases, and single-compactor model. Instead of introducing a second schema,
we parameterize the publication embargo window (`embargo_days`, defaulting to `365`) across the
acquisition ladder, daily pass, `StoreLifecycle`, and CLI. A Bulk store keeps `embargo_days=365`.
A Curated store sets `embargo_days=0` so recent papers try `pmc`, `openalex`, and `host` on the
first pass and settle closed-access works directly to `manual`. All Tier-2 followed authors live
in the Curated store so newly published works from tracked researchers enter acquisition,
priority asset curation, and LIMS review immediately.

## Considered options

- **One shared store with per-paper embargo overrides**: rejected because bulk GEO catalogs and
  LIMS curated libraries have different mirror footprints, sync schedules, and operator
  ownership. Mixing them forces LIMS to filter bulk GEO churn on every read and mirror pass.
- **Separate schema or package for curated papers**: rejected because Bulk and Curated stores
  share canonical paper keys, release snapshots, SQLite catalog search, and compactor merge
  rules.

## Consequences

- Bulk store acquisition keeps the 365-day embargo by default with no behavioral change.
- Curated stores bypass the embargo window via `embargo_days=0` (or `LABPAPER_EMBARGO_DAYS=0`),
  moving unavailable recent papers straight to `manual` for human PDF upload.
- Tier-2 author polling runs against the Curated store only, keeping followed-author alerts and
  homonym-guard review notes beside lab-curated papers.
