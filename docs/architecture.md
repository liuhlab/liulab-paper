# Architecture

`liulab-paper` stores papers, figures, supplements, and author records for the Liu Lab. One
shared store serves local analysis scripts, the LIMS web server, and offline cluster jobs.

Every site reads from immutable snapshots. Sites never overwrite shared tables in place.
This page shows how data moves, how files sit on disk and in the cloud, how daily and weekly
jobs run, and how the Python package is split.

## End-to-end information flow

Papers enter the store from four external sources. A link feed supplies GEO and SRA paper
links as JSONL or TSV files. PubMed and PMC S3 supply metadata, open-access XML, PDFs,
figures, and supplements. OpenAlex and ORCID supply work metadata, PDFs, host URLs, and
author records. Publisher and DataCite routes (eLife, PLOS, bioRxiv, Zenodo, Figshare, and
Dryad) supply extra figures and datasets for priority papers.

A local store runs under one cross-host lock and writes immutable release snapshots. When
sites share data through Google Cloud Storage (GCS), producers write append-only inbox
batches under `inbox/<site>/<batch_id>/`. A batch becomes ready only when its `_READY.json`
marker is written last.

One compactor reads ready batches, merges rows in fixed role order (`human` and `lims` beat
`bot`, with UTC last-write-wins inside a role), checks the 5% delete guard, writes a new
release under `releases/<release_id>/`, and flips `current/head.json` with
`ifGenerationMatch`.

<figure class="diagram">
--8<-- "docs/diagrams/information-flow.svg"
<figcaption>End-to-end information flow from external databases through local storage and the GCS single-compactor split-plane to LIMS, offline HPC clusters, and local readers.</figcaption>
</figure>

Downstream sites read from the active release without blocking writers:

- **LIMS VM (metadata-only).** `LimsClient` polls `current/head.json` with
  `ifGenerationNotMatch` and swaps a local `catalog.sqlite` file atomically. It never
  mirrors `papers/`. Instead, it mints short-lived V4 signed URLs or streams small `.zst`
  files on demand, and writes curation edits back as inbox batches.
- **Offline HPC cluster.** Compute nodes have no internet access, so sync runs in three
  steps. A login node runs `pull-delta` into a shared staging folder. An offline compute
  node checks digests, checks the 5% delete guard, and runs `apply` to activate the release.
  A login node then runs `push-batch` to send compute outputs back to the cloud inbox.
- **Local readers and portable subsets.** `PaperReader` pins one release snapshot and reads
  from `catalog.sqlite` when present or directly from Parquet tables. `export_subset` builds
  a small self-contained store for a single study or downstream tool.

## File and directory organization

Local stores and GCS buckets share the same layout for `papers/`, `releases/<release_id>/`,
and `current/`. Keeping the two layouts aligned lets files copy between local disks, HPC
staging directories, and cloud storage without rewriting paths.

<figure class="diagram">
--8<-- "docs/diagrams/file-layout.svg"
<figcaption>Side-by-side directory layout for a local store root and a GCS bucket.</figcaption>
</figure>

### Paper files and compression

Every stored file stays inside `papers/` and follows one naming rule:

- PMID papers live under `papers/<pmid[:-3]>nnn/<pmid>/`.
- DOI papers without a PMID live under `papers/doi/<url-encoded-doi>/`.
- Unpublished manuscripts live under `papers/local/<ulid>/`.

Figures sit in `fig/` and supplements sit in `suppl/` under each paper folder. Filenames cap
at 200 UTF-8 bytes with a short hash tag when needed. Text, XML, TSV, CSV, SVG, and TIFF
files are stored with zstd compression (`.zst`). Already compressed formats like PDF, PNG,
JPEG, and ZIP stay uncompressed.

### Releases, catalog, and recovery files

Each folder under `releases/<release_id>/` is immutable. It holds 12 sorted Parquet data
tables plus `manifest.parquet` with SHA-256 checksums and row counts. Local saves also keep
`attempts.parquet` for job-internal retry history.

`catalog.sqlite` is a read-only SQLite full-text search index built from 11 of the 12 data
tables. Both `attempts` and the append-only `curation_audit` table stay Parquet-only so the
search catalog stays small. Local `PaperTables.save()` skips building `catalog.sqlite` by
default to keep multi-step passes fast. The cloud compactor, migration, subset export, and
tiny-store builders always build `catalog.sqlite` and record it in `current/head.json`.

Local stores keep four runtime files at the root: `.lock` for cross-host locking,
`.daily-journal.jsonl` for crash replay during long passes, `.pending-files.json` and
`.saving-tables.json` for two-phase commit recovery, and `.tmp/` for scratch work. None of
these local runtime files are uploaded to GCS.

## Daily and weekly routines

Routine maintenance runs through two scheduled commands: `labpaper run-daily` and
`labpaper run-weekly`.

<figure class="diagram">
--8<-- "docs/diagrams/daily-routine.svg"
<figcaption>Five-step daily acquisition and curation pipeline plus the weekly Tier-2 author maintenance sweep.</figcaption>
</figure>

### Daily pipeline (`labpaper run-daily`)

`StoreLifecycle.run_daily_pipeline()` holds `.lock`, loads `.daily-journal.jsonl`, and runs
five steps in order:

1. **Enrich metadata (`enrich_metadata`).** Looks up pending papers in PubMed and OpenAlex,
   processing priority papers first. Rekeys papers forward (`local:` to DOI to PMID) when new
   IDs appear and writes Tier-1 author bylines at zero extra API cost.
2. **Poll Tier-2 authors (`poll_tier2_daily`).** Fetches recent works for followed lab
   authors from OpenAlex. Each work passes through the homonym guard, which checks raw
   paper-level ORCID assertions and dated career institution lineages. Clear matches enter
   the store as priority papers, clear mismatches are skipped, and ambiguous works go to
   human review.
3. **Run daily PDF pass (`daily_pass`).** Walks the acquisition ladder (`pmc`, then
   `openalex`, then `host`, then `paperpile`). A 365-day embargo holds paid quota and manual
   tiers on recent papers so free PMC S3 routes try first. Every download and attempt appends
   to `.daily-journal.jsonl` before the release commits, so an interrupted run resumes
   cleanly. Downloaded PDFs go through shared verification, falling back gracefully when the
   optional `[pdf]` extra is not installed.
4. **Fetch priority assets (`run_priority_assets`).** Runs publisher routes (eLife, PLOS,
   bioRxiv) and DataCite routes (Zenodo, Figshare, Dryad) for priority papers with open
   items. It expands ZIP and PDF bundles, upgrades degraded figures at 300 DPI, and verifies
   every file into one of six states (`held`, `degraded`, `cataloged_deferred`,
   `declared_unavailable`, `lost`, or `superseded`). Videos and oversized supplements (above
   10 MiB for bulk papers, or above 100 MiB for priority papers) are indexed as
   `cataloged_deferred`. For oversized `.zip` files on priority papers only, a 64 KiB tail
   `Range` request lists archive members without downloading the full file.
5. **Save, status, and optional compaction.** Settles paper states, saves a new local
   release, optionally runs cloud compaction when `--compact-bucket` is passed, and writes
   `current/status.json`. If any step raises an error, the pipeline records the error in
   `status.json` and sends a Feishu webhook alert when configured.

### Weekly author sweep (`labpaper run-weekly`)

`StoreLifecycle.run_weekly_author_sweep()` checks every active Tier-2 author dossier against
OpenAlex through `OpenAlexClient`. It reports merged author IDs, deleted IDs, untracked
ORCID splinters, and reclamation candidates (papers possibly taken by an excluded homonym
ID). Passing `--apply-merges` rewrites merged IDs in `curated_author_links` under lock and
commits a new release.

## Codebase subpackage map

`src/labpaper/` is organized into seven domain subpackages plus three small root modules.

<figure class="diagram">
--8<-- "docs/diagrams/subpackage-map.svg"
<figcaption>Package layout showing the lazy root exports, seven domain subpackages, three root modules, lean read-only path, and strict CLI isolation.</figcaption>
</figure>

Four boundaries keep the package lean and safe for downstream tools:

- **Lazy top-level imports.** `labpaper/__init__.py` resolves public names on demand via
  `__getattr__`. Importing `labpaper` does not load `typer`, `google-cloud-storage`, or
  `pymupdf`.
- **Lean read-only path.** `read/` depends only on `store/`, `keys`, and `errors`. Tools
  such as `seqforge` and `liulab-lims` can read releases, extract JATS text, and export
  subsets without installing CLI or cloud packages.
- **Optional `[pdf]` extra.** `pymupdf` and `pillow` stay inside lazy function imports in
  `read/text.py`, `curation/verify.py`, and `curation/assets.py`. Lean installs never pull
  them.
- **Strict CLI isolation and zero `labdata` import.** All Typer commands live under `cli/`
  and share one GCS option factory. `links.py` defines `LinkFeed` and `FileLinkFeed` so
  `labpaper` never imports `labdata`.

See the [API reference](api.md) for the public functions and classes in each subpackage.
