"""Pure paper download tier ladder, standing calculation, and safe PDF replacement rules."""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from typing import Any

from labpaper.tables import PaperTables

#: Ordered acquisition tiers from preferred automated sources to manual fallback.
TIERS: tuple[str, ...] = ("pmc", "openalex", "host", "paperpile")

#: Tiers eligible during the PMC embargo window without spending paid quota.
FREE: tuple[str, ...] = ("pmc", "host")

#: Days after publication during which paid/manual tiers wait for PMC availability.
EMBARGO_DAYS = 365

#: Maximum transient error attempts before a tier is considered exhausted.
ERROR_TRIES = 3

#: Skip reasons preserved unconditionally as non-article records.
NOT_PAPERS: tuple[str, ...] = ("placeholder", "not-article")

#: File source value protecting human-uploaded files from automated deletion.
HUMAN_UPLOAD_SOURCE = "human_upload"

_WAITING_REASONS: Mapping[str, str] = {
    "pmc": "pmc-sync",
    "openalex": "openalex-backlog",
    "host": "host-link",
}


def _tier_outcomes(attempts: Iterable[Mapping[str, Any]]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {}
    for row in attempts:
        tier = row.get("tier")
        outcome = row.get("outcome")
        if isinstance(tier, str) and isinstance(outcome, str):
            grouped.setdefault(tier, []).append(outcome)
    return grouped


def _serves(
    tier: str,
    paper_row: Mapping[str, Any],
    outcomes_by_tier: Mapping[str, list[str]],
) -> bool:
    outcomes = outcomes_by_tier.get(tier, [])
    if tier == "pmc":
        if not paper_row.get("pmcid"):
            return False
        return set(outcomes) <= {"error"} and outcomes.count("error") < ERROR_TRIES
    if tier == "openalex":
        if not paper_row.get("openalex_pdf"):
            return False
        if "failed" in outcomes or "absent" in outcomes:
            return False
        return outcomes.count("error") < ERROR_TRIES
    if tier == "host":
        return bool(paper_row.get("host_pdf_urls")) and not outcomes
    return tier == "paperpile"


def _manual_reason(outcomes_by_tier: Mapping[str, list[str]]) -> str:
    host_outcomes = outcomes_by_tier.get("host", [])
    if "blocked" in host_outcomes:
        return "host-blocked"
    if host_outcomes:
        return "host-failed"
    oa_outcomes = outcomes_by_tier.get("openalex", [])
    if "failed" in oa_outcomes or oa_outcomes.count("error") >= ERROR_TRIES:
        return "openalex-failed"
    return "no-route"


def standing(
    paper_row: Mapping[str, Any],
    files_for_paper: Iterable[Mapping[str, Any]],
    attempts_for_paper: Iterable[Mapping[str, Any]],
    today: dt.date,
) -> tuple[str, str | None, str | None]:
    """Compute ``(status, reason, next_tier)`` for one paper from its metadata, files, and attempts.

    Parameters
    ----------
    paper_row : mapping
        Row from ``papers`` for a single paper.
    files_for_paper : iterable of mapping
        Rows from ``files`` belonging to this paper.
    attempts_for_paper : iterable of mapping
        Rows from ``attempts`` belonging to this paper.
    today : datetime.date
        UTC reference date used for PMC embargo evaluation.

    Returns
    -------
    tuple of (str, str or None, str or None)
        ``(status, reason, next_tier)`` where ``status`` is one of ``fetched``, ``waiting``,
        ``manual``, or ``skipped``.
    """
    if paper_row.get("status") == "skipped" and paper_row.get("reason") in NOT_PAPERS:
        return ("skipped", str(paper_row["reason"]), None)

    if paper_row.get("retracted"):
        return ("skipped", "retracted", None)

    for file_row in files_for_paper:
        if file_row.get("kind") in ("xml", "pdf") and file_row.get("path"):
            return ("fetched", None, None)

    outcomes_by_tier = _tier_outcomes(attempts_for_paper)
    nearest = next(
        (tier for tier in TIERS if _serves(tier, paper_row, outcomes_by_tier)),
        "paperpile",
    )

    published = paper_row.get("published")
    embargo_cutoff = today - dt.timedelta(days=EMBARGO_DAYS)
    if isinstance(published, dt.date) and published > embargo_cutoff:
        return ("waiting", "pmc-embargo", nearest if nearest in FREE else None)

    if nearest in _WAITING_REASONS:
        return ("waiting", _WAITING_REASONS[nearest], nearest)

    return ("manual", _manual_reason(outcomes_by_tier), "paperpile")


def replaced_pdfs(files_for_paper: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return automated lower-tier PDF rows replaceable once PMC XML is held.

    Human-uploaded files (``source == "human_upload"``) are never returned, so automated
    PMC XML arrivals never delete human uploads.

    Parameters
    ----------
    files_for_paper : iterable of mapping
        Rows from ``files`` belonging to one paper.

    Returns
    -------
    list of dict
        Copies of automated non-PMC PDF rows eligible for deletion.
    """
    rows = [dict(row) for row in files_for_paper]
    has_pmc_xml = any(
        row.get("kind") == "xml" and row.get("tier") == "pmc" and bool(row.get("path"))
        for row in rows
    )
    if not has_pmc_xml:
        return []
    return [
        row
        for row in rows
        if row.get("kind") == "pdf"
        and row.get("tier") != "pmc"
        and row.get("source") != HUMAN_UPLOAD_SOURCE
    ]


def _held_tier(files_for_paper: list[dict[str, Any]], kind: str) -> str | None:
    held = [row for row in files_for_paper if row.get("kind") == kind and row.get("path")]
    if not held:
        return None
    for preferred in ("pmc",):
        for row in held:
            if row.get("tier") == preferred:
                return preferred
    tier = held[0].get("tier")
    return str(tier) if tier is not None else None


def settle(tables: PaperTables, today: dt.date) -> None:
    """Recompute ``status``, ``reason``, ``xml_tier``, ``pdf_tier``, and ``priority`` on all papers.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    today : datetime.date
        UTC reference date for embargo calculations.
    """
    files_by_paper: dict[str, list[dict[str, Any]]] = {}
    for file_row in tables.files:
        files_by_paper.setdefault(str(file_row["paper"]), []).append(file_row)

    attempts_by_paper: dict[str, list[dict[str, Any]]] = {}
    for attempt_row in tables.attempts:
        attempts_by_paper.setdefault(str(attempt_row["paper"]), []).append(attempt_row)

    priority_papers = {
        str(src["paper"])
        for src in tables.sources
        if src["source_type"] != "geo_link" and src.get("active") is not False
    }

    for key, paper_row in tables.papers.items():
        pfiles = files_by_paper.get(key, [])
        pattempts = attempts_by_paper.get(key, [])
        status, reason, _ = standing(paper_row, pfiles, pattempts, today)
        paper_row["status"] = status
        paper_row["reason"] = reason
        paper_row["xml_tier"] = _held_tier(pfiles, "xml")
        paper_row["pdf_tier"] = _held_tier(pfiles, "pdf")
        paper_row["priority"] = key in priority_papers
