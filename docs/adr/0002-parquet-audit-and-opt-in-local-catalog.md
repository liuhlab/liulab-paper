---
search:
  exclude: true
status: accepted
---

# Keep `curation_audit` Parquet-only and `catalog.sqlite` opt-in on local saves

Release snapshots contain 12 canonical data tables, including the append-only
`curation_audit` log, while `catalog.sqlite` mirrors 11 tables for fast metadata search.
Local acquisition passes save releases frequently, whereas the cloud compactor, migration,
subset export, and tiny-store builder publish reader-ready snapshots.

We keep `curation_audit` out of `catalog.sqlite` by design and keep `build_catalog=False` as
the default on `PaperTables.save()`. Consumers that publish shared or portable releases
(`compactor`, `migrate`, `subset`, `tiny`) explicitly build `catalog.sqlite` and record its
path in `current/head.json` through the single Release module.

## Considered options

- **Build `catalog.sqlite` on every `PaperTables.save()`**: rejected because rebuilding a
  full SQLite FTS5 index during multi-commit local acquisition passes (such as two-commit
  PMC sync) adds latency that local writers do not need.
- **Mirror `curation_audit` into `catalog.sqlite`**: rejected because `curation_audit` is an
  append-only operational trail that grows without bound and is not queried by LIMS or study
  readers.

## Consequences

- Local readers opening a store after a bare `PaperTables.save()` automatically use the
  Parquet read backend until a catalog is built.
- `CATALOG_TABLES` intentionally omits both job-internal `attempts` and operational
  `curation_audit`.
