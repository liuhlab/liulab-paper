"""Scheduled acquisition, author sweep, PMC sync, and link-sync CLI commands."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Annotated

import typer

from labpaper.acquire.daily import DEFAULT_QUOTA_PER_ACCOUNT
from labpaper.acquire.http import GaveUp
from labpaper.acquire.ladder import EMBARGO_DAYS
from labpaper.acquire.lifecycle import StoreLifecycle
from labpaper.cli import common
from labpaper.cli.common import (
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    read_keys,
)
from labpaper.errors import LabPaperError
from labpaper.links import FileLinkFeed
from labpaper.store.layout import resolve_root


def run_daily(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root."),
    ] = None,
    no_enrich: Annotated[
        bool,
        typer.Option("--no-enrich", help="Skip metadata enrichment via PubMed and OpenAlex."),
    ] = False,
    no_authors: Annotated[
        bool,
        typer.Option("--no-authors", help="Skip daily Tier-2 author polling."),
    ] = False,
    no_priority_assets: Annotated[
        bool,
        typer.Option("--no-priority-assets", help="Skip priority-paper asset curation."),
    ] = False,
    quota_per_account: Annotated[
        int,
        typer.Option("--quota-per-account", help="Daily OpenAlex PDF quota per account."),
    ] = DEFAULT_QUOTA_PER_ACCOUNT,
    lookback_days: Annotated[
        int,
        typer.Option(
            "--lookback-days", help="Lookback days for Tier-2 author publication polling."
        ),
    ] = 60,
    embargo_days: Annotated[
        int,
        typer.Option(
            "--embargo-days",
            envvar="LABPAPER_EMBARGO_DAYS",
            help="Publication embargo window in days (365 for Bulk stores, 0 for Curated stores).",
        ),
    ] = EMBARGO_DAYS,
    feishu_webhook: Annotated[
        str | None,
        typer.Option(
            "--feishu-webhook",
            envvar="LABPAPER_FEISHU_WEBHOOK",
            help="Optional Feishu bot webhook URL alerted if the daily run fails.",
        ),
    ] = None,
    compact_bucket: Annotated[
        str | None,
        typer.Option(
            "--compact-bucket",
            help="Optional GCS bucket name to compact ready inbox batches after the daily pass.",
        ),
    ] = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Print daily summary as canonical JSON."),
    ] = False,
) -> None:
    """Run the scheduled five-step daily acquisition, curation, and status pipeline."""
    compact_backend = (
        common.make_gcs_backend(
            compact_bucket,
            prefix=prefix,
            credentials=credentials,
            project=project,
        )
        if compact_bucket is not None
        else None
    )
    try:
        store_root = resolve_root(root)
        with (
            common.open_http_transport() as transport,
            StoreLifecycle(
                store_root,
                transport=transport,
                sleep=common.cli_sleep(),
                embargo_days=embargo_days,
            ) as lifecycle,
        ):
            res = lifecycle.run_daily_pipeline(
                enrich=not no_enrich,
                authors=not no_authors,
                priority_assets=not no_priority_assets,
                quota_per_account=quota_per_account,
                author_lookback_days=lookback_days,
                feishu_webhook=feishu_webhook,
                compact_backend=compact_backend,
            )
    except (LabPaperError, GaveUp, FileNotFoundError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if as_json:
        typer.echo(
            json.dumps(
                {
                    "outcome": res.status.outcome,
                    "release_id": res.release_id,
                    "batches_merged": res.status.batches_merged,
                    "enrich": (
                        {
                            "processed": res.enrich.processed,
                            "pubmed_enriched": res.enrich.pubmed_enriched,
                            "openalex_enriched": res.enrich.openalex_enriched,
                            "rekeyed": res.enrich.rekeyed,
                            "authors_ingested": res.enrich.authors_ingested,
                            "skipped_local": res.enrich.skipped_local,
                        }
                        if res.enrich is not None
                        else None
                    ),
                    "authors": (
                        {
                            "works_fetched": res.authors.works_fetched,
                            "passed": res.authors.passed,
                            "excluded": res.authors.excluded,
                            "needs_review": res.authors.needs_review,
                            "added_papers": list(res.authors.added_papers),
                        }
                        if res.authors is not None
                        else None
                    ),
                    "daily": {
                        "openalex_fetched": res.daily.openalex_fetched,
                        "host_fetched": res.daily.host_fetched,
                        "errors": res.daily.errors,
                        "blocked": res.daily.blocked,
                        "failed": res.daily.failed,
                        "queue_remaining": res.daily.queue_remaining,
                    },
                    "priority_assets": (
                        {
                            "processed_papers": list(res.priority_assets.processed_papers),
                            "skipped_non_priority": res.priority_assets.skipped_non_priority,
                            "skipped_complete": res.priority_assets.skipped_complete,
                            "bundles_expanded": res.priority_assets.bundles_expanded,
                            "figures_upgraded": res.priority_assets.figures_upgraded,
                        }
                        if res.priority_assets is not None
                        else None
                    ),
                    "compaction": (
                        {
                            "release_id": res.compaction.release_id,
                            "batches_merged": res.compaction.batches_merged,
                            "ops_applied": res.compaction.ops_applied,
                        }
                        if res.compaction is not None
                        else None
                    ),
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        enriched = res.enrich.processed if res.enrich is not None else 0
        t2_passed = res.authors.passed if res.authors is not None else 0
        prio_n = len(res.priority_assets.processed_papers) if res.priority_assets is not None else 0
        typer.echo(
            f"release={res.release_id} enriched={enriched} authors_passed={t2_passed} "
            f"openalex_fetched={res.daily.openalex_fetched} host_fetched={res.daily.host_fetched} "
            f"priority_papers={prio_n} batches_merged={res.status.batches_merged}"
        )


def run_weekly(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root."),
    ] = None,
    from_date: Annotated[
        str | None,
        typer.Option(
            "--from-date",
            help="Optional ISO-8601 publication-date lower bound for reclamation checks.",
        ),
    ] = None,
    apply_merges: Annotated[
        bool,
        typer.Option(
            "--apply-merges",
            help="Rewrite merged OpenAlex author IDs in curated_author_links and commit.",
        ),
    ] = False,
    actor: Annotated[
        str,
        typer.Option("--actor", help="Actor recorded on merged-ID rewrites and audit rows."),
    ] = "bot",
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Print sweep report as canonical JSON."),
    ] = False,
) -> None:
    """Run the weekly Tier-2 author OpenAlex maintenance sweep."""
    parsed_from: dt.date | None = None
    if from_date is not None:
        try:
            parsed_from = dt.date.fromisoformat(from_date)
        except ValueError as exc:
            typer.echo(f"error: invalid --from-date {from_date!r}: {exc}", err=True)
            raise typer.Exit(code=2) from exc

    try:
        store_root = resolve_root(root)
        with (
            common.open_http_transport() as transport,
            StoreLifecycle(store_root, transport=transport, sleep=common.cli_sleep()) as lifecycle,
        ):
            report, applied, release_id = lifecycle.run_weekly_author_sweep(
                from_publication_date=parsed_from,
                apply_merges=apply_merges,
                actor=actor,
            )
    except (LabPaperError, GaveUp, FileNotFoundError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if as_json:
        typer.echo(
            json.dumps(
                {
                    "merged_ids": [
                        {
                            "author_id": m.author_id,
                            "old_openalex_id": m.old_openalex_id,
                            "new_openalex_id": m.new_openalex_id,
                        }
                        for m in report.merged_ids
                    ],
                    "deleted_ids": [
                        {"author_id": d.author_id, "openalex_id": d.openalex_id}
                        for d in report.deleted_ids
                    ],
                    "untracked_splinters": [
                        {
                            "author_id": s.author_id,
                            "orcid": s.orcid,
                            "openalex_id": s.openalex_id,
                            "display_name": s.display_name,
                            "works_count": s.works_count,
                        }
                        for s in report.untracked_splinters
                    ],
                    "reclamation_candidates": [
                        {
                            "author_id": r.author_id,
                            "work_id": r.work_id,
                            "doi": r.doi,
                            "title": r.title,
                            "stolen_by": r.stolen_by,
                            "match_reason": r.match_reason,
                        }
                        for r in report.reclamation_candidates
                    ],
                    "merges_applied": applied,
                    "release_id": release_id,
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        typer.echo(
            f"merged={len(report.merged_ids)} deleted={len(report.deleted_ids)} "
            f"splinters={len(report.untracked_splinters)} "
            f"reclamation={len(report.reclamation_candidates)} "
            f"applied={applied} release={release_id or 'none'}"
        )


def sync_pmc(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root."),
    ] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Paper key to sync selectively (repeatable)."),
    ] = None,
    keys_file: Annotated[
        Path | None,
        typer.Option("--keys", help="Optional newline-delimited file of paper keys to sync."),
    ] = None,
    embargo_days: Annotated[
        int,
        typer.Option(
            "--embargo-days",
            envvar="LABPAPER_EMBARGO_DAYS",
            help="Publication embargo window in days (365 for Bulk stores, 0 for Curated stores).",
        ),
    ] = EMBARGO_DAYS,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Print result summary as canonical JSON."),
    ] = False,
) -> None:
    """Sync versioned PMC S3 XML, figures, and supplements into a local store."""
    selected = read_keys(keys_file, key) if (keys_file is not None or key) else None
    try:
        store_root = resolve_root(root)
        with (
            common.open_http_transport() as transport,
            StoreLifecycle(
                store_root,
                transport=transport,
                sleep=common.cli_sleep(),
                embargo_days=embargo_days,
            ) as lifecycle,
        ):
            results, release_id = lifecycle.run_pmc_sync(paper_keys=selected)
    except (LabPaperError, GaveUp, FileNotFoundError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    xml_fetched = sum(1 for r in results if r.xml_fetched)
    replaced_pdfs = sum(r.replaced_pdfs for r in results)
    if as_json:
        typer.echo(
            json.dumps(
                {
                    "release_id": release_id,
                    "papers_synced": len(results),
                    "xml_fetched": xml_fetched,
                    "replaced_pdfs": replaced_pdfs,
                    "papers": [
                        {
                            "paper_key": r.paper_key,
                            "pmcid": r.pmcid,
                            "version_prefix": r.version_prefix,
                            "xml_fetched": r.xml_fetched,
                            "pdf_fetched": r.pdf_fetched,
                            "held_items": r.held_items,
                            "deferred_items": r.deferred_items,
                            "unavailable_items": r.unavailable_items,
                            "replaced_pdfs": r.replaced_pdfs,
                            "outcome": r.outcome,
                        }
                        for r in results
                    ],
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        typer.echo(
            f"release={release_id} papers={len(results)} xml={xml_fetched} "
            f"replaced_pdfs={replaced_pdfs}"
        )


def sync_links(
    input_path: Annotated[
        Path,
        typer.Option("--input", "-i", help="JSONL or TSV file of (paper_key, source) link pairs."),
    ],
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root."),
    ] = None,
    version: Annotated[
        str | None,
        typer.Option("--version", help="Optional snapshot/build identifier for this link feed."),
    ] = None,
    fmt: Annotated[
        str | None,
        typer.Option(
            "--format", help="Explicit input format: jsonl or tsv (auto-detected if omitted)."
        ),
    ] = None,
    embargo_days: Annotated[
        int,
        typer.Option(
            "--embargo-days",
            envvar="LABPAPER_EMBARGO_DAYS",
            help="Publication embargo window in days (365 for Bulk stores, 0 for Curated stores).",
        ),
    ] = EMBARGO_DAYS,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Print result summary as canonical JSON."),
    ] = False,
) -> None:
    """Ingest external ``(paper_key, source)`` links from a JSONL or TSV file into the store."""
    try:
        store_root = resolve_root(root)
        feed = FileLinkFeed(input_path, version=version, fmt=fmt)
        with StoreLifecycle(store_root, embargo_days=embargo_days) as lifecycle:
            result = lifecycle.sync_links(feed)
    except (LabPaperError, FileNotFoundError, ValueError, OSError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if as_json:
        typer.echo(
            json.dumps(
                {
                    "feed_version": result.feed_version,
                    "added": result.added,
                    "updated": result.updated,
                    "placeholders_skipped": result.placeholders_skipped,
                    "invalid_skipped": result.invalid_skipped,
                    "release_id": result.release_id,
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        typer.echo(
            f"release={result.release_id} added={result.added} updated={result.updated} "
            f"placeholders_skipped={result.placeholders_skipped} "
            f"invalid_skipped={result.invalid_skipped}"
        )


__all__ = [
    "run_daily",
    "run_weekly",
    "sync_links",
    "sync_pmc",
]
