"""Unified mutating store lifecycle owning cross-host locking and one shared HTTP transport."""

from __future__ import annotations

import datetime as dt
import os
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Self

from labpaper._http import HttpTransport, RateLimiter, Traffic, Transport
from labpaper.curation import add_source
from labpaper.daily import DEFAULT_QUOTA_PER_ACCOUNT, DailySummary, daily_pass
from labpaper.errors import InvalidKeyError
from labpaper.keys import is_local_key, is_placeholder, paper_key
from labpaper.ladder import settle
from labpaper.links import LinkFeed
from labpaper.lock import store_lock
from labpaper.openalex import Account, OpenAlexClient, load_accounts
from labpaper.paths import read_marker, resolve_root
from labpaper.pmc import BUCKET_URL, PmcSyncResult, pmc_sync
from labpaper.tables import PaperTables, heal


@dataclass(frozen=True, slots=True)
class LinkSyncResult:
    """Summary of one :meth:`StoreLifecycle.sync_links` run."""

    feed_version: str | None
    added: int
    updated: int
    placeholders_skipped: int
    invalid_skipped: int
    release_id: str


def _today_utc(today: dt.date | None) -> dt.date:
    return today if today is not None else dt.datetime.now(dt.UTC).date()


class StoreLifecycle:
    """Single-writer lifecycle coordinator owning ``store_lock`` and one shared ``HttpTransport``.

    Every mutating operation (``sync_links``, ``run_pmc_sync``, ``run_daily``, ``curate``,
    ``mutate``, and ``restore``) acquires the cross-host store lock before reading or writing
    store state.

    Parameters
    ----------
    root : str or os.PathLike, optional
        Store root path; resolved via :func:`labpaper.paths.resolve_root` when omitted.
    transport : Transport, optional
        Injected HTTP transport (used by tests); when omitted, one shared
        :class:`labpaper._http.HttpTransport` is created and closed with this lifecycle.
    lock_timeout : float or None
        Maximum seconds to wait for ``store_lock`` (``0.0`` fails fast, ``None`` waits).
    lock_poll : float
        Poll interval in seconds while waiting for a contended lock.
    owner_gone : bool
        When True, reclaim a lock whose remote owner cannot be verified.
    """

    def __init__(
        self,
        root: str | os.PathLike[str] | None = None,
        *,
        transport: Transport | None = None,
        lock_timeout: float | None = 30.0,
        lock_poll: float = 0.2,
        owner_gone: bool = False,
    ) -> None:
        resolved = resolve_root(root)
        read_marker(resolved)
        self._root = resolved
        self._transport = transport
        self._owns_transport = transport is None
        self._lock_timeout = lock_timeout
        self._lock_poll = lock_poll
        self._owner_gone = owner_gone

    @property
    def root(self) -> Path:
        """Absolute path to the validated paper store root."""
        return self._root

    @property
    def transport(self) -> Transport:
        """Shared HTTP transport managed by this lifecycle."""
        if self._transport is None:
            self._transport = HttpTransport()
            self._owns_transport = True
        return self._transport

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
                settle(tables, day)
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
        limiter: RateLimiter | None = None,
        paper_keys: Iterable[str] | None = None,
        supplement_max_bytes: int | None = None,
        bucket_url: str = BUCKET_URL,
        traffic: Traffic | None = None,
        timeout: float = 30.0,
        tries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> list[PmcSyncResult]:
        """Run versioned PMC S3 sync under ``store_lock`` using the shared transport."""
        day = _today_utc(today)
        effective_limiter = limiter if limiter is not None else RateLimiter(20.0, 4, sleep=sleep)
        with self._locked_tables("pmc-sync", day) as tables:
            return pmc_sync(
                tables,
                self.transport,
                effective_limiter,
                day,
                paper_keys=paper_keys,
                supplement_max_bytes=supplement_max_bytes,
                bucket_url=bucket_url,
                traffic=traffic,
                timeout=timeout,
                tries=tries,
                sleep=sleep,
            )

    def run_daily(
        self,
        openalex: OpenAlexClient | None = None,
        *,
        today: dt.date | None = None,
        accounts: Sequence[Account] | None = None,
        openalex_limiter: RateLimiter | None = None,
        host_limiter: RateLimiter | None = None,
        quota_per_account: int = DEFAULT_QUOTA_PER_ACCOUNT,
        traffic: Traffic | None = None,
        timeout: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> tuple[DailySummary, str]:
        """Run the priority-ordered daily pass under ``store_lock`` with journaling and commit."""
        day = _today_utc(today)
        with self._locked_tables("daily", day, journal=True) as tables:
            client = openalex
            if client is None:
                resolved_accounts = load_accounts() if accounts is None else accounts
                oa_lim = (
                    openalex_limiter
                    if openalex_limiter is not None
                    else RateLimiter(5.0, 1, sleep=sleep)
                )
                client = OpenAlexClient(
                    self.transport,
                    oa_lim,
                    accounts=resolved_accounts,
                    traffic=traffic,
                    timeout=timeout,
                    sleep=sleep,
                )
            h_lim = host_limiter if host_limiter is not None else RateLimiter(1.0, 1, sleep=sleep)
            summary = daily_pass(
                tables,
                client,
                self.transport,
                h_lim,
                day,
                quota_per_account=quota_per_account,
                sleep=sleep,
                traffic=traffic,
                timeout=timeout,
            )
            release_id = tables.save(day)
            return summary, release_id

    def restore[T](
        self,
        restore_fn: Callable[[Path], T],
        today: dt.date | None = None,
    ) -> T:
        """Run ``restore_fn(root)`` under ``store_lock`` and heal any restored state."""
        day = _today_utc(today)
        with store_lock(
            self._root,
            "restore",
            timeout=self._lock_timeout,
            poll=self._lock_poll,
            owner_gone=self._owner_gone,
        ):
            result = restore_fn(self._root)
            heal(self._root, day)
            return result
