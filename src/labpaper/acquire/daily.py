"""Single priority-ordered daily OpenAlex PDF queue and publisher host fallback."""

from __future__ import annotations

import datetime as dt
import http.client
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from labpaper.acquire.http import (
    PacedClient,
    RateLimiter,
    TooManyRedirects,
    Traffic,
    Transport,
)
from labpaper.acquire.ladder import (
    EMBARGO_DAYS,
    ERROR_TRIES,
    NOT_PAPERS,
    settle,
    standing,
    validate_embargo_days,
)
from labpaper.acquire.openalex import CONTENT, Account, OpenAlexClient
from labpaper.curation.verify import VerificationResult, detect_magic, verify_asset
from labpaper.errors import PdfDependencyError
from labpaper.keys import article_base
from labpaper.store.release import priority_paper_keys
from labpaper.store.tables import PaperTables

#: Default daily OpenAlex PDF downloads allowed per configured account.
DEFAULT_QUOTA_PER_ACCOUNT = 100

#: OpenAlex attempt outcomes that consume one unit of daily account quota.
SPENT_OUTCOMES: frozenset[str] = frozenset({"fetched", "error", "failed"})

#: HTTP statuses on publisher host PDF links treated as bot/paywall blocks.
BLOCKED_STATUSES: frozenset[int] = frozenset({401, 403, 429, 503})


@dataclass(frozen=True, slots=True)
class DailySummary:
    """Counts and per-account quota usage returned by :func:`daily_pass`."""

    date: dt.date
    openalex_fetched: int
    host_fetched: int
    errors: int
    blocked: int
    failed: int
    quota_spent: dict[str, int]
    queue_remaining: int


def _active_priority_keys(tables: PaperTables) -> set[str]:
    from_sources = priority_paper_keys(tables.sources)
    from_papers = {
        key
        for key, row in tables.papers.items()
        if row.get("priority") and not tables.sources_for(key)
    }
    return from_sources | from_papers


def _priority_sort_key(
    key: str,
    row: Mapping[str, Any],
    priority_keys: set[str],
) -> tuple[int, dt.date, dt.date, str]:
    published = row.get("published")
    added = row.get("added")
    return (
        1 if key in priority_keys else 0,
        published if isinstance(published, dt.date) else dt.date.min,
        added if isinstance(added, dt.date) else dt.date.min,
        key,
    )


def _eligible_openalex_without_date(
    row: Mapping[str, Any],
    pfiles: list[dict[str, Any]],
    pattempts: list[dict[str, Any]],
    *,
    embargo_days: int = EMBARGO_DAYS,
) -> bool:
    if row.get("status") == "skipped" and row.get("reason") in NOT_PAPERS:
        return False
    if row.get("retracted"):
        return False
    if embargo_days > 0 and row.get("status") == "waiting" and row.get("reason") == "pmc-embargo":
        return False
    if any(f.get("kind") in ("xml", "pdf") and f.get("path") for f in pfiles):
        return False
    if not row.get("openalex_pdf"):
        return False
    oa_outcomes = [str(a["outcome"]) for a in pattempts if a.get("tier") == "openalex"]
    if "failed" in oa_outcomes or "absent" in oa_outcomes:
        return False
    return oa_outcomes.count("error") < ERROR_TRIES


def build_daily_queue(
    tables: PaperTables,
    *,
    today: dt.date | None = None,
    embargo_days: int = EMBARGO_DAYS,
) -> list[str]:
    """Build the single priority-ordered OpenAlex download queue.

    Orders all active priority papers strictly before bulk GEO backlog papers, and newest
    first (``published`` descending, ``added`` descending, ``paper`` key descending) within
    each tier.

    Parameters
    ----------
    tables : PaperTables
        Loaded store tables.
    today : datetime.date, optional
        When supplied, evaluates exact ladder standing (including embargo cutoff) for each
        paper; when omitted, uses current eligibility and any already-settled embargo status.
    embargo_days : int
        Publication embargo window in days; ``0`` disables the embargo wait.

    Returns
    -------
    list of str
        Ordered canonical paper keys ready for OpenAlex PDF retrieval.
    """
    days = validate_embargo_days(embargo_days)
    priority_keys = _active_priority_keys(tables)

    eligible: list[str] = []
    for key, row in tables.papers.items():
        pfiles = tables.files_for(key)
        pattempts = tables.attempts_for(key)
        if today is not None:
            _, _, next_tier = standing(
                row,
                pfiles,
                pattempts,
                today,
                embargo_days=days,
            )
            if next_tier == "openalex":
                eligible.append(key)
        elif _eligible_openalex_without_date(row, pfiles, pattempts, embargo_days=days):
            eligible.append(key)

    eligible.sort(
        key=lambda k: _priority_sort_key(k, tables.papers[k], priority_keys),
        reverse=True,
    )
    return eligible


def quota_spent_today(tables: PaperTables, today: dt.date) -> dict[str, int]:
    """Count OpenAlex PDF attempts spent on ``today`` per account email (never keys)."""
    counts: dict[str, int] = {}
    for row in tables.attempts:
        if (
            row.get("tier") == "openalex"
            and row.get("date") == today
            and row.get("outcome") in SPENT_OUTCOMES
            and row.get("account")
        ):
            email = str(row["account"])
            counts[email] = counts.get(email, 0) + 1
    return counts


def _verify_pdf_payload(data: bytes, filename: str) -> VerificationResult:
    try:
        return verify_asset(data, filename, "pdf")
    except PdfDependencyError:
        magic = detect_magic(data)
        if magic == "application/pdf":
            return VerificationResult("held", "application/pdf", reason="pdf_extra_missing")
        reason = "html_bot_block" if magic == "text/html_bot_block" else "magic_mismatch"
        return VerificationResult("lost", magic, reason=reason)


def _pick_account(
    accounts: tuple[Account, ...],
    remaining: Mapping[str, int],
    rate_limited: set[str],
    start_idx: int,
) -> tuple[Account | None, int]:
    if not accounts:
        return None, start_idx
    total = len(accounts)
    for offset in range(total):
        idx = (start_idx + offset) % total
        acc = accounts[idx]
        if acc.email not in rate_limited and remaining.get(acc.email, 0) > 0:
            return acc, (idx + 1) % total
    return None, start_idx


def _host_queue(
    tables: PaperTables,
    today: dt.date,
    *,
    embargo_days: int = EMBARGO_DAYS,
) -> list[str]:
    priority_keys = _active_priority_keys(tables)

    eligible: list[str] = []
    for key, row in tables.papers.items():
        _, _, next_tier = standing(
            row,
            tables.files_for(key),
            tables.attempts_for(key),
            today,
            embargo_days=embargo_days,
        )
        if next_tier == "host":
            eligible.append(key)

    eligible.sort(
        key=lambda k: _priority_sort_key(k, tables.papers[k], priority_keys),
        reverse=True,
    )
    return eligible


def daily_pass(
    tables: PaperTables,
    openalex: OpenAlexClient,
    transport: Transport,
    host_limiter: RateLimiter,
    today: dt.date,
    *,
    quota_per_account: int = DEFAULT_QUOTA_PER_ACCOUNT,
    embargo_days: int = EMBARGO_DAYS,
    sleep: Callable[[float], None] = time.sleep,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
) -> DailySummary:
    """Drain the single priority-ordered daily OpenAlex queue and publisher host fallback.

    Accounts for attempts already recorded on ``today`` (including entries replayed from
    ``.daily-journal.jsonl``) so crashes resume with exact remaining quota without
    double-spending. Only account emails — never API keys — are recorded in tables or logs.
    Downloaded PDFs are verified through :func:`labpaper.curation.verify.verify_asset` with
    graceful fallback when the optional ``[pdf]`` extra is absent.

    Parameters
    ----------
    tables : PaperTables
        Loaded store tables (recommended ``journal=True`` for crash-safe daily runs).
    openalex : OpenAlexClient
        Configured OpenAlex client with accounts.
    transport : Transport
        HTTP transport used for publisher host PDF fallback requests.
    host_limiter : RateLimiter
        Rate limiter pacing publisher host requests.
    today : datetime.date
        UTC date for quota accounting and embargo checks.
    quota_per_account : int
        Maximum OpenAlex PDF attempts per account on ``today``.
    embargo_days : int
        Publication embargo window in days; ``0`` disables the embargo wait.
    sleep : callable
        Sleep function forwarded to the host :class:`PacedClient`.
    traffic : Traffic, optional
        Optional counter for host fallback HTTP traffic.
    timeout : float
        Socket timeout in seconds for host fallback requests.

    Returns
    -------
    DailySummary
        Fetch counts, failure counts, per-account spent quota, and remaining queue size.
    """
    settle(tables, today, embargo_days=embargo_days)
    spent = quota_spent_today(tables, today)
    accounts = openalex.accounts
    remaining = {acc.email: max(0, quota_per_account - spent.get(acc.email, 0)) for acc in accounts}
    rate_limited: set[str] = set()

    oa_fetched = 0
    host_fetched = 0
    errors = 0
    blocked = 0
    failed = 0

    queue = build_daily_queue(tables, today=today, embargo_days=embargo_days)
    cursor = 0
    for key in queue:
        work_id = tables.papers[key].get("openalex")
        if not work_id:
            tables.attempt(
                {
                    "paper": key,
                    "tier": "openalex",
                    "date": today,
                    "account": None,
                    "outcome": "failed",
                    "detail": "missing-openalex-id",
                }
            )
            failed += 1
            continue

        pdf_name = f"{article_base(key)}.pdf"
        while True:
            acc, cursor = _pick_account(accounts, remaining, rate_limited, cursor)
            if acc is None:
                break
            try:
                status, body, _ = openalex.download_pdf(str(work_id), acc)
            except (OSError, http.client.HTTPException, TooManyRedirects) as err:
                tables.attempt(
                    {
                        "paper": key,
                        "tier": "openalex",
                        "date": today,
                        "account": acc.email,
                        "outcome": "error",
                        "detail": type(err).__name__,
                    }
                )
                remaining[acc.email] -= 1
                spent[acc.email] = spent.get(acc.email, 0) + 1
                errors += 1
                break

            if status == 429:
                tables.attempt(
                    {
                        "paper": key,
                        "tier": "openalex",
                        "date": today,
                        "account": acc.email,
                        "outcome": "rate-limited",
                        "detail": "HTTP 429",
                    }
                )
                rate_limited.add(acc.email)
                continue

            remaining[acc.email] -= 1
            spent[acc.email] = spent.get(acc.email, 0) + 1

            ver = _verify_pdf_payload(body, pdf_name) if status == 200 else None
            if status == 200 and ver is not None and ver.state == "held":
                tables.write_file(
                    key,
                    "pdf",
                    pdf_name,
                    body,
                    tier="openalex",
                    state="held",
                    source="openalex",
                    url=f"{CONTENT}/works/{work_id}.pdf",
                    fetched=today,
                    mime="application/pdf",
                )
                tables.attempt(
                    {
                        "paper": key,
                        "tier": "openalex",
                        "date": today,
                        "account": acc.email,
                        "outcome": "fetched",
                        "detail": str(work_id),
                    }
                )
                oa_fetched += 1
                break

            if status in {404, 410} or status == 200:
                detail = (ver.reason or "not-pdf") if (status == 200 and ver) else f"HTTP {status}"
                tables.attempt(
                    {
                        "paper": key,
                        "tier": "openalex",
                        "date": today,
                        "account": acc.email,
                        "outcome": "failed",
                        "detail": detail,
                    }
                )
                failed += 1
                break

            tables.attempt(
                {
                    "paper": key,
                    "tier": "openalex",
                    "date": today,
                    "account": acc.email,
                    "outcome": "error",
                    "detail": f"HTTP {status}",
                }
            )
            errors += 1
            break
        else:
            continue

        if _pick_account(accounts, remaining, rate_limited, cursor)[0] is None:
            break

    settle(tables, today, embargo_days=embargo_days)

    host_client = PacedClient(
        transport,
        host_limiter,
        traffic=traffic,
        timeout=timeout,
        tries=1,
        sleep=sleep,
    )

    for key in _host_queue(tables, today, embargo_days=embargo_days):
        urls = [str(u) for u in (tables.papers[key].get("host_pdf_urls") or ()) if u]
        if not urls:
            continue
        pdf_name = f"{article_base(key)}.pdf"
        last_outcome = "failed"
        last_detail = "no-url"
        got_pdf = False
        for url in urls:
            try:
                result = host_client.fetch(
                    "GET",
                    url,
                    headers={"Accept": "application/pdf"},
                    follow_redirects=True,
                )
            except (OSError, http.client.HTTPException, TooManyRedirects) as err:
                last_outcome = "failed"
                last_detail = type(err).__name__
                continue

            ver = _verify_pdf_payload(result.body, pdf_name) if result.status == 200 else None
            if result.status == 200 and ver is not None and ver.state == "held":
                tables.write_file(
                    key,
                    "pdf",
                    pdf_name,
                    result.body,
                    tier="host",
                    state="held",
                    source="host",
                    url=result.url,
                    fetched=today,
                    mime="application/pdf",
                )
                tables.attempt(
                    {
                        "paper": key,
                        "tier": "host",
                        "date": today,
                        "account": None,
                        "outcome": "fetched",
                        "detail": result.url,
                    }
                )
                host_fetched += 1
                got_pdf = True
                break

            if result.status in BLOCKED_STATUSES:
                last_outcome = "blocked"
                last_detail = f"HTTP {result.status}"
            elif result.status == 200 and ver is not None:
                last_outcome = "failed"
                last_detail = ver.reason or "not-pdf"
            else:
                last_outcome = "failed"
                last_detail = f"HTTP {result.status}"

        if not got_pdf:
            tables.attempt(
                {
                    "paper": key,
                    "tier": "host",
                    "date": today,
                    "account": None,
                    "outcome": last_outcome,
                    "detail": last_detail,
                }
            )
            if last_outcome == "blocked":
                blocked += 1
            else:
                failed += 1

    settle(tables, today, embargo_days=embargo_days)
    return DailySummary(
        date=today,
        openalex_fetched=oa_fetched,
        host_fetched=host_fetched,
        errors=errors,
        blocked=blocked,
        failed=failed,
        quota_spent=dict(sorted(spent.items())),
        queue_remaining=len(build_daily_queue(tables, today=today, embargo_days=embargo_days)),
    )
