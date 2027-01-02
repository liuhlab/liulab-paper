# API reference

Built from the docstrings in `src/labpaper/`, so this page and the code cannot drift apart.
Write the docstring and this page follows. See [Architecture](architecture.md) for how these
subpackages fit together.

## The examples are tests

`pixi run check` runs the `Examples` blocks in `src/labpaper/`. An example that no longer
matches its code fails the tests.

Write an example where it makes an object easier to use. Leave it out where it does not.

Keep each example cheap, offline, and fixed in its output. It must return the same answer on
any machine with no network. A line that cannot do that needs `# doctest: +SKIP` at the end.

Two rules about that marker are easy to miss:

- It covers only the line it sits on. It does not carry to the line below. Each line that
  cannot run offline needs its own marker.
- Plain prose comments are ignored. Only `# doctest:` is read as a marker.

## Root modules

Top-level `labpaper` exports public symbols lazily via `__getattr__`. Three small modules
sit at the package root with no heavy dependencies: `errors`, `keys`, and `links`.

::: labpaper.errors.LabPaperError

::: labpaper.keys.paper_key

::: labpaper.keys.normalize_orcid

::: labpaper.keys.paper_dir

::: labpaper.keys.new_local_key

::: labpaper.links.LinkFeed

::: labpaper.links.FileLinkFeed

::: labpaper.links.FakeLinkFeed

## store

Core storage layout, cross-host locking, release snapshots, Parquet tables, SQLite FTS5
catalog, and tiny test fixtures.

::: labpaper.store.layout.init_store

::: labpaper.store.layout.resolve_root

::: labpaper.store.layout.open_plain

::: labpaper.store.lock.store_lock

::: labpaper.store.release.ReleaseHead

::: labpaper.store.release.current_head

::: labpaper.store.release.stage_release

::: labpaper.store.release.filtered_read

::: labpaper.store.tables.PaperTables

::: labpaper.store.tables.heal

::: labpaper.store.catalog.build_catalog

::: labpaper.store.tiny.build_tiny_store

## read

Lean read-only access to pinned releases, section text, and portable study subsets.

::: labpaper.read.reader.PaperReader

::: labpaper.read.reader.open_paper_store

::: labpaper.read.reader.Paper

::: labpaper.read.text.extract_sections

::: labpaper.read.text.jats_sections

::: labpaper.read.text.pdf_sections

::: labpaper.read.subset.export_subset

## acquire

Paced HTTP transport, external metadata and PDF clients, PMC sync, daily acquisition,
priority asset orchestration, and the mutating store lifecycle.

::: labpaper.acquire.http.PacedClient

::: labpaper.acquire.http.RateLimiter

::: labpaper.acquire.http.Traffic

::: labpaper.acquire.pubmed.PubMed

::: labpaper.acquire.openalex.OpenAlexClient

::: labpaper.acquire.pmc.pmc_sync

::: labpaper.acquire.daily.daily_pass

::: labpaper.acquire.orchestrate.enrich_metadata

::: labpaper.acquire.orchestrate.run_priority_assets

::: labpaper.acquire.lifecycle.StoreLifecycle

::: labpaper.acquire.lifecycle.DailyPipelineResult

## curation

Paper provenance and priority changes, asset verification, deferred cataloging, bundle
expansion, figure upgrades, and human uploads.

::: labpaper.curation.curation.add_manual_paper

::: labpaper.curation.curation.promote_paper

::: labpaper.curation.curation.demote_paper

::: labpaper.curation.curation.tag_paper

::: labpaper.curation.curation.add_reading_note

::: labpaper.curation.verify.verify_asset

::: labpaper.curation.assets.record_deferred_asset

::: labpaper.curation.assets.expand_bundle_items

::: labpaper.curation.assets.upgrade_degraded_figures

::: labpaper.curation.upload.ingest_upload

## authors

Tier-1 byline ingestion, pure author dossiers and homonym guard, daily and weekly Tier-2
monitoring, and author onboarding or retirement.

::: labpaper.authors.guard.AuthorDossier

::: labpaper.authors.guard.CareerEntry

::: labpaper.authors.guard.evaluate_work_for_author

::: labpaper.authors.tier1.ingest_tier1_from_openalex

::: labpaper.authors.tier1.ingest_tier1_from_pubmed

::: labpaper.authors.monitor.poll_tier2_daily

::: labpaper.authors.monitor.weekly_author_sweep

::: labpaper.authors.onboard.propose_author

::: labpaper.authors.onboard.approve_author

::: labpaper.authors.onboard.retire_curated_author

## sync

Streaming GCS backend, append-only inbox batches, single compactor, offline HPC split-plane
sync, metadata-only LIMS client, store health status, and legacy migration.

::: labpaper.sync.gcs.GcsBackend

::: labpaper.sync.gcs.GoogleCloudStorageBackend

::: labpaper.sync.gcs.check_delete_guard

::: labpaper.sync.inbox.DeltaOp

::: labpaper.sync.inbox.commit_local_batch

::: labpaper.sync.inbox.upload_inbox_batch

::: labpaper.sync.compactor.compact

::: labpaper.sync.hpc.pull_delta

::: labpaper.sync.hpc.apply_offline

::: labpaper.sync.hpc.push_batch

::: labpaper.sync.lims.LimsClient

::: labpaper.sync.status.StoreStatus

::: labpaper.sync.status.write_status

::: labpaper.sync.status.maybe_alert_feishu

::: labpaper.sync.migrate.migrate_local

::: labpaper.sync.migrate.migrate_gcs

## cli

All Typer commands live inside `labpaper.cli`. `labpaper.cli:app` is the console entry point
registered in `pyproject.toml`.

::: labpaper.cli.schedule.run_daily

::: labpaper.cli.schedule.run_weekly

::: labpaper.cli.schedule.sync_pmc

::: labpaper.cli.schedule.sync_links

::: labpaper.cli.curate.curate_app

::: labpaper.cli.authors.authors_app

::: labpaper.cli.sync.compact

::: labpaper.cli.sync.pull_delta

::: labpaper.cli.sync.apply_cmd

::: labpaper.cli.sync.push_batch

::: labpaper.cli.sync.status

::: labpaper.cli.sync.migrate_from_labdata

::: labpaper.cli.upload.ingest_upload_cmd

::: labpaper.cli.read.subset
