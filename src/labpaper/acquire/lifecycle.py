"""Unified mutating store lifecycle owning cross-host locking and one shared HTTP transport."""

from __future__ import annotations

import contextlib
import datetime as dt
import os
import tempfile
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from types import TracebackType
from typing import Self

from labpaper.acquire.daily import DEFAULT_QUOTA_PER_ACCOUNT, DailySummary, daily_pass
from labpaper.acquire.http import HttpTransport, RateLimiter, Traffic, Transport
from labpaper.acquire.ladder import EMBARGO_DAYS, settle, standing, validate_embargo_days
from labpaper.acquire.openalex import Account, OpenAlexClient, load_accounts
from labpaper.acquire.orchestrate import (
    EnrichResult,
    PriorityAssetsResult,
    enrich_metadata,
    run_priority_assets,
)
from labpaper.acquire.pmc import (
    BUCKET_URL,
    PmcSyncResult,
    pmc_sync,
    replace_lower_tier_pdfs,
)
from labpaper.acquire.pubmed import PubMed
from labpaper.authors.monitor import (
    PollResult,
    SweepReport,
    poll_tier2_daily,
    weekly_author_sweep,
)
from labpaper.authors.onboard import apply_merged_id_rewrites, load_curated_dossiers
from labpaper.curation.curation import add_source
from labpaper.errors import InvalidKeyError, LabPaperError
from labpaper.keys import is_local_key, is_placeholder, paper_key
from labpaper.links import LinkFeed
from labpaper.store.layout import read_marker, resolve_root, utc_stamp
from labpaper.store.lock import store_lock
from labpaper.store.release import current_release_id
from labpaper.store.tables import PaperTables
from labpaper.sync.compactor import CompactionResult
from labpaper.sync.compactor import compact as run_compact
from labpaper.sync.gcs import GcsBackend
from labpaper.sync.status import StoreStatus, maybe_alert_feishu, write_status


@dataclass(frozen=True, slots=True)
class LinkSyncResult:
    """Summary of one :meth:`StoreLifecycle.sync_links` run."""

    feed_version: str | None
    added: int
    updated: int
    placeholders_skipped: int
    invalid_skipped: int
    release_id: str


@dataclass(frozen=True, slots=True)
class DailyPipelineResult:
    """Summary of one full five-step :meth:`StoreLifecycle.run_daily_pipeline` execution."""

    release_id: str
    status: StoreStatus
    enrich: EnrichResult | None
    authors: PollResult | None
    daily: DailySummary
    priority_assets: PriorityAssetsResult | None
    compaction: CompactionResult | None = None
    pmc: tuple[PmcSyncResult, ...] = ()


def _today_utc(today: dt.date | None) -> dt.date:
    return today if today is not None else dt.datetime.now(dt.UTC).date()


class StoreLifecycle:
    """Single-writer lifecycle coordinator owning ``store_lock`` and one shared ``HttpTransport``.

    Every mutating operation (``sync_links``, ``run_pmc_sync``, ``run_daily``, ``curate``,
    and ``mutate``) acquires the cross-host store lock, mutates tables, settles status, and
    commits a new immutable release via :meth:`PaperTables.save`.

    Parameters
    ----------
    root : str or os.PathLike, optional
        Store root path; resolved via :func:`labpaper.store.layout.resolve_root` when omitted.
    transport : Transport, optional
        Injected HTTP transport (used by tests); when omitted, one shared
        :class:`labpaper.acquire.http.HttpTransport` is created and closed with this lifecycle.
    traffic : Traffic, optional
        Shared HTTP request/byte counter passed to PMC and daily runs; created lazily if
        omitted.
    timeout : float
        Default per-request socket timeout in seconds for acquisition runs.
    sleep : callable
        Default backoff/pacing sleep function for acquisition runs.
    lock_timeout : float or None
        Maximum seconds to wait for ``store_lock`` (``0.0`` fails fast, ``None`` waits).
    lock_poll : float
        Poll interval in seconds while waiting for a contended lock.
    owner_gone : bool
        When True, reclaim a lock whose remote owner cannot be verified.
    embargo_days : int
        Publication embargo window in days; defaults to ``365`` (Bulk store). Set to ``0``
        for a Curated store to bypass the embargo wait.
    """

    def __init__(
        self,
        root: str | os.PathLike[str] | None = None,
        *,
        transport: Transport | None = None,
        traffic: Traffic | None = None,
        timeout: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
        lock_timeout: float | None = 30.0,
        lock_poll: float = 0.2,
        owner_gone: bool = False,
        embargo_days: int = EMBARGO_DAYS,
    ) -> None:
        days = validate_embargo_days(embargo_days)
        resolved = resolve_root(root)
        read_marker(resolved)
        self._root = resolved
        self._transport = transport
        self._owns_transport = transport is None
        self._traffic = traffic if traffic is not None else Traffic()
        self._timeout = timeout
        self._sleep = sleep
        self._lock_timeout = lock_timeout
        self._lock_poll = lock_poll
        self._owner_gone = owner_gone
        self._embargo_days = days

    @property
    def root(self) -> Path:
        """Absolute path to the validated paper store root."""
        return self._root

    @property
    def embargo_days(self) -> int:
        """Publication embargo window in days configured for this lifecycle."""
        return self._embargo_days

    @property
    def transport(self) -> Transport:
        """Shared HTTP transport managed by this lifecycle."""
        if self._transport is None:
            self._transport = HttpTransport()
            self._owns_transport = True
        return self._transport

    @property
    def traffic(self) -> Traffic:
        """Shared HTTP traffic counter for this lifecycle."""
        return self._traffic

    def close(self) -> None:
        """Close the owned :class:`HttpTransport`, if created by this lifecycle."""
        if self._owns_transport and isinstance(self._transport, HttpTransport):
            self._transport.close()
            self._transport = None

    def __enter__(self) -> Self:
        """Enter the lifecycle context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close any owned transport connections on exit."""
        self.close()

    @contextmanager
    def _locked_tables(
        self,
        holder: str,
        today: dt.date,
        *,
        journal: bool = False,
    ) -> Iterator[PaperTables]:
        with store_lock(
            self._root,
            holder,
            timeout=self._lock_timeout,
            poll=self._lock_poll,
            owner_gone=self._owner_gone,
        ):
            yield PaperTables.load(self._root, today, journal=journal)

    def mutate[T](
        self,
        holder: str,
        fn: Callable[[PaperTables], T],
        *,
        today: dt.date | None = None,
        journal: bool = False,
        settle_before_save: bool = True,
    ) -> tuple[T, str]:
        """Run ``fn(tables)`` under ``store_lock`` and commit a new immutable release.

        Returns
        -------
        tuple of (T, str)
            ``(fn_result, release_id)``.
        """
        day = _today_utc(today)
        with self._locked_tables(holder, day, journal=journal) as tables:
            result = fn(tables)
            if settle_before_save:
                settle(tables, day, embargo_days=self._embargo_days)
            release_id = tables.save(day)
            return result, release_id

    def curate[T](
        self,
        fn: Callable[[PaperTables], T],
        *,
        today: dt.date | None = None,
    ) -> tuple[T, str]:
        """Run a shared curation mutation ``fn(tables)`` under ``store_lock`` and commit."""
        return self.mutate("curate", fn, today=today)

    def sync_links(
        self,
        feed: LinkFeed,
        today: dt.date | None = None,
    ) -> LinkSyncResult:
        """Ingest GEO/SRA paper links from ``feed``, filter placeholders, and record provenance.

        Parameters
        ----------
        feed : LinkFeed
            Read-only link feed supplying linked paper keys and source names.
        today : datetime.date, optional
            UTC date for added/provenance timestamps.

        Returns
        -------
        LinkSyncResult
            Counts of added, updated, placeholder-skipped, and invalid keys plus release ID.
        """
        day = _today_utc(today)
        feed_version = feed.version()
        linked = feed.linked_papers()

        def _apply(tables: PaperTables) -> tuple[int, int, int, int]:
            added = 0
            updated = 0
            placeholders_skipped = 0
            invalid_skipped = 0

            for raw_key, raw_sources in sorted(linked.items()):
                try:
                    norm_key = paper_key(raw_key)
                except InvalidKeyError:
                    invalid_skipped += 1
                    continue
                if is_placeholder(norm_key, raw_sources):
                    placeholders_skipped += 1
                    continue

                canonical = tables.resolve_key(norm_key) or norm_key
                if canonical not in tables.papers:
                    is_pmid = canonical.isdigit()
                    is_doi = not is_pmid and not is_local_key(canonical)
                    tables.add_paper(
                        {
                            "paper": canonical,
                            "pmid": int(canonical) if is_pmid else None,
                            "doi": canonical if is_doi else None,
                            "added": day,
                            "priority": False,
                        }
                    )
                    added += 1
                else:
                    updated += 1

                source_refs = sorted(raw_sources) or ["geo"]
                for ref in source_refs:
                    add_source(
                        tables,
                        canonical,
                        "geo_link",
                        source_ref=ref,
                        active=True,
                        actor="sync-links",
                        note=feed_version,
                        today=day,
                    )

            return added, updated, placeholders_skipped, invalid_skipped

        (added, updated, placeholders_skipped, invalid_skipped), release_id = self.mutate(
            "sync-links", _apply, today=day
        )
        return LinkSyncResult(
            feed_version=feed_version,
            added=added,
            updated=updated,
            placeholders_skipped=placeholders_skipped,
            invalid_skipped=invalid_skipped,
            release_id=release_id,
        )

    def run_pmc_sync(
        self,
        *,
        today: dt.date | None = None,
        paper_keys: Iterable[str] | None = None,
        limiter: RateLimiter | None = None,
        supplement_max_bytes: int | None = None,
        bucket_url: str = BUCKET_URL,
    ) -> tuple[list[PmcSyncResult], str]:
        """Run versioned PMC S3 sync under ``store_lock`` and commit via ``tables.save()``.

        Commits PMC XML and assets before dropping automated lower-tier PDFs in a second
        commit when any XML arrives, returning the sync results and latest active release ID.
        """
        day = _today_utc(today)
        effective_limiter = (
            limiter if limiter is not None else RateLimiter(20.0, 4, sleep=self._sleep)
        )
        with self._locked_tables("pmc-sync", day) as tables:
            results = pmc_sync(
                tables,
                self.transport,
                effective_limiter,
                day,
                paper_keys=paper_keys,
                supplement_max_bytes=supplement_max_bytes,
                bucket_url=bucket_url,
                traffic=self._traffic,
                timeout=self._timeout,
                sleep=self._sleep,
                commit=False,
            )
            settle(tables, day, embargo_days=self._embargo_days)
            release_id = tables.save(day)

            xml_keys = [r.paper_key for r in results if r.xml_fetched]
            replaced_by_key = replace_lower_tier_pdfs(tables, xml_keys)
            if replaced_by_key:
                settle(tables, day, embargo_days=self._embargo_days)
                release_id = tables.save(day)
                results = [
                    replace(r, replaced_pdfs=replaced_by_key.get(r.paper_key, 0)) for r in results
                ]
            return results, release_id

    def run_daily(
        self,
        openalex: OpenAlexClient | None = None,
        *,
        today: dt.date | None = None,
        accounts: Sequence[Account] | None = None,
        quota_per_account: int = DEFAULT_QUOTA_PER_ACCOUNT,
        embargo_days: int | None = None,
        openalex_limiter: RateLimiter | None = None,
        host_limiter: RateLimiter | None = None,
    ) -> tuple[DailySummary, str]:
        """Run the priority-ordered daily pass under ``store_lock`` with journaling and commit."""
        day = _today_utc(today)
        effective_embargo = validate_embargo_days(
            self._embargo_days if embargo_days is None else embargo_days
        )
        with self._locked_tables("daily", day, journal=True) as tables:
            client = self._make_openalex(
                openalex,
                accounts=accounts,
                limiter=openalex_limiter,
            )
            h_lim = (
                host_limiter if host_limiter is not None else RateLimiter(1.0, 1, sleep=self._sleep)
            )
            summary = daily_pass(
                tables,
                client,
                self.transport,
                h_lim,
                day,
                quota_per_account=quota_per_account,
                embargo_days=effective_embargo,
                sleep=self._sleep,
                traffic=self._traffic,
                timeout=self._timeout,
            )
            release_id = tables.save(day)
            return summary, release_id

    def _make_openalex(
        self,
        openalex: OpenAlexClient | None,
        *,
        accounts: Sequence[Account] | None = None,
        limiter: RateLimiter | None = None,
    ) -> OpenAlexClient:
        if openalex is not None:
            return openalex
        resolved_accounts = load_accounts() if accounts is None else accounts
        oa_lim = limiter if limiter is not None else RateLimiter(5.0, 1, sleep=self._sleep)
        return OpenAlexClient(
            self.transport,
            oa_lim,
            accounts=resolved_accounts,
            traffic=self._traffic,
            timeout=self._timeout,
            sleep=self._sleep,
        )

    def _make_pubmed(
        self,
        pubmed: PubMed | None,
        *,
        limiter: RateLimiter | None = None,
        email: str | None = None,
        api_key: str | None = None,
    ) -> PubMed:
        if pubmed is not None:
            return pubmed
        pm_lim = limiter if limiter is not None else RateLimiter(3.0, 1, sleep=self._sleep)
        return PubMed(
            self.transport,
            pm_lim,
            email=email,
            api_key=api_key,
            traffic=self._traffic,
            timeout=self._timeout,
            sleep=self._sleep,
        )

    def enrich_metadata(
        self,
        *,
        today: dt.date | None = None,
        pubmed: PubMed | None = None,
        openalex: OpenAlexClient | None = None,
        accounts: Sequence[Account] | None = None,
        paper_keys: Iterable[str] | None = None,
        force: bool = False,
        pubmed_limiter: RateLimiter | None = None,
        openalex_limiter: RateLimiter | None = None,
    ) -> tuple[EnrichResult, str]:
        """Run :func:`labpaper.acquire.orchestrate.enrich_metadata` under ``store_lock`` and save."""
        day = _today_utc(today)
        pm_client = self._make_pubmed(pubmed, limiter=pubmed_limiter)
        oa_client = self._make_openalex(openalex, accounts=accounts, limiter=openalex_limiter)
        with self._locked_tables("enrich", day) as tables:
            result = enrich_metadata(
                tables,
                day,
                pubmed=pm_client,
                openalex=oa_client,
                paper_keys=paper_keys,
                force=force,
                embargo_days=self._embargo_days,
            )
            release_id = tables.save(day)
            return result, release_id

    def run_priority_assets(
        self,
        *,
        today: dt.date | None = None,
        paper_keys: Iterable[str] | None = None,
        limiter: RateLimiter | None = None,
        supplement_max_bytes: int | None = None,
        dpi: int = 300,
    ) -> tuple[PriorityAssetsResult, str]:
        """Run :func:`labpaper.acquire.orchestrate.run_priority_assets` under ``store_lock`` and save."""
        day = _today_utc(today)
        eff_limiter = limiter if limiter is not None else RateLimiter(2.0, 2, sleep=self._sleep)
        with self._locked_tables("priority-assets", day) as tables:
            result = run_priority_assets(
                tables,
                self.transport,
                eff_limiter,
                day,
                paper_keys=paper_keys,
                supplement_max_bytes=supplement_max_bytes,
                dpi=dpi,
                traffic=self._traffic,
                timeout=self._timeout,
                sleep=self._sleep,
            )
            settle(tables, day, embargo_days=self._embargo_days)
            release_id = tables.save(day)
            return result, release_id

    def run_weekly_author_sweep(
        self,
        *,
        openalex: OpenAlexClient | None = None,
        accounts: Sequence[Account] | None = None,
        from_publication_date: dt.date | None = None,
        apply_merges: bool = False,
        actor: str = "bot",
        today: dt.date | None = None,
        openalex_limiter: RateLimiter | None = None,
    ) -> tuple[SweepReport, int, str | None]:
        """Run :func:`weekly_author_sweep` and optionally apply merged-ID rewrites under lock.

        Returns
        -------
        tuple of (SweepReport, int, str or None)
            ``(report, merges_applied, release_id)``. ``release_id`` is ``None`` when no
            release was written.
        """
        day = _today_utc(today)
        oa_client = self._make_openalex(openalex, accounts=accounts, limiter=openalex_limiter)
        snapshot = PaperTables(self._root)
        dossiers = load_curated_dossiers(snapshot, active_only=True)
        report = weekly_author_sweep(
            dossiers,
            oa_client,
            from_publication_date=from_publication_date,
        )
        if not apply_merges or not report.merged_ids:
            return report, 0, None

        with self._locked_tables("weekly-sweep", day) as tables:
            rewritten = apply_merged_id_rewrites(tables, report, actor=actor)
            if rewritten == 0:
                return report, 0, None
            release_id = tables.save(day)
            return report, rewritten, release_id

    def run_daily_pipeline(
        self,
        *,
        today: dt.date | None = None,
        enrich: bool = True,
        authors: bool = True,
        priority_assets: bool = True,
        sync_pmc: bool | None = None,
        accounts: Sequence[Account] | None = None,
        quota_per_account: int = DEFAULT_QUOTA_PER_ACCOUNT,
        embargo_days: int | None = None,
        author_lookback_days: int = 60,
        supplement_max_bytes: int | None = None,
        dpi: int = 300,
        feishu_webhook: str | None = None,
        compact_backend: GcsBackend | None = None,
        pubmed: PubMed | None = None,
        openalex: OpenAlexClient | None = None,
        pubmed_limiter: RateLimiter | None = None,
        openalex_limiter: RateLimiter | None = None,
        host_limiter: RateLimiter | None = None,
    ) -> DailyPipelineResult:
        """Execute the five-step scheduled daily pipeline in order under ``store_lock``.

        Runs (1) :func:`enrich_metadata`, (2) :func:`poll_tier2_daily`, optional
        :func:`pmc_sync` for ``pmc-sync`` papers when ``sync_pmc`` is enabled (defaulting to
        ``True`` when ``embargo_days == 0``), (3) :func:`daily_pass` with
        :term:`daily journal`, (4) :func:`run_priority_assets`, optional GCS compaction, and
        (5) :func:`write_status` (writing an error status and alerting ``feishu_webhook`` if
        any step raises).
        """
        day = _today_utc(today)
        effective_embargo = validate_embargo_days(
            self._embargo_days if embargo_days is None else embargo_days
        )
        run_pmc = (effective_embargo == 0) if sync_pmc is None else sync_pmc
        pm_client = self._make_pubmed(pubmed, limiter=pubmed_limiter)
        oa_client = self._make_openalex(openalex, accounts=accounts, limiter=openalex_limiter)
        h_lim = host_limiter if host_limiter is not None else RateLimiter(1.0, 1, sleep=self._sleep)

        try:
            with self._locked_tables("daily", day, journal=True) as tables:
                enrich_res = (
                    enrich_metadata(
                        tables,
                        day,
                        pubmed=pm_client,
                        openalex=oa_client,
                        embargo_days=effective_embargo,
                    )
                    if enrich
                    else None
                )
                author_res: PollResult | None = None
                if authors:
                    dossiers = load_curated_dossiers(tables, active_only=True)
                    author_res = poll_tier2_daily(
                        tables,
                        dossiers,
                        oa_client,
                        from_publication_date=day - dt.timedelta(days=author_lookback_days),
                        pubmed=pm_client,
                        today=day,
                    )
                pmc_res: list[PmcSyncResult] = []
                if run_pmc:
                    pmc_targets = [
                        key
                        for key, row in sorted(tables.papers.items())
                        if standing(
                            row,
                            tables.files_for(key),
                            tables.attempts_for(key),
                            day,
                            embargo_days=effective_embargo,
                        )[2]
                        == "pmc"
                    ]
                    if pmc_targets:
                        pmc_lim = RateLimiter(20.0, 4, sleep=self._sleep)
                        pmc_res = pmc_sync(
                            tables,
                            self.transport,
                            pmc_lim,
                            day,
                            paper_keys=pmc_targets,
                            supplement_max_bytes=supplement_max_bytes,
                            traffic=self._traffic,
                            timeout=self._timeout,
                            sleep=self._sleep,
                            commit=False,
                            embargo_days=effective_embargo,
                        )
                daily_summary = daily_pass(
                    tables,
                    oa_client,
                    self.transport,
                    h_lim,
                    day,
                    quota_per_account=quota_per_account,
                    embargo_days=effective_embargo,
                    sleep=self._sleep,
                    traffic=self._traffic,
                    timeout=self._timeout,
                )
                priority_res = (
                    run_priority_assets(
                        tables,
                        self.transport,
                        h_lim,
                        day,
                        supplement_max_bytes=supplement_max_bytes,
                        dpi=dpi,
                        traffic=self._traffic,
                        timeout=self._timeout,
                        sleep=self._sleep,
                    )
                    if priority_assets
                    else None
                )
                settle(tables, day, embargo_days=effective_embargo)
                release_id = tables.save(day)
                tallies = tables.status_tallies()

            compaction: CompactionResult | None = None
            if compact_backend is not None:
                with tempfile.TemporaryDirectory(prefix="labpaper-compact-") as tmp:
                    compaction = run_compact(compact_backend, Path(tmp))

            status = StoreStatus(
                last_run_at=utc_stamp(),
                outcome="ok",
                release_id=release_id,
                counts=tallies,
                batches_merged=compaction.batches_merged if compaction is not None else 0,
            )
            write_status(self._root, status)
            return DailyPipelineResult(
                release_id=release_id,
                status=status,
                enrich=enrich_res,
                authors=author_res,
                daily=daily_summary,
                priority_assets=priority_res,
                compaction=compaction,
                pmc=tuple(pmc_res),
            )
        except Exception as exc:
            err_status = StoreStatus(
                last_run_at=utc_stamp(),
                outcome="error",
                release_id=current_release_id(self._root),
                error=f"{type(exc).__name__}: {exc}",
            )
            write_status(self._root, err_status)
            if feishu_webhook:
                with contextlib.suppress(LabPaperError, OSError):
                    maybe_alert_feishu(err_status, feishu_webhook, self.transport)
            raise
