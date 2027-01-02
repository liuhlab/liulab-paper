"""Store health status (``current/status.json``) and failure/staleness Feishu webhook alerts."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from labpaper.errors import LabPaperError, StoreCorruptError
from labpaper.store.layout import CURRENT_STATUS, write_atomic
from labpaper.sync.gcs import GcsBackend

if TYPE_CHECKING:
    from labpaper.acquire.http import Transport

#: Default age threshold in hours before a healthy run is flagged as stale.
STALE_HOURS = 36


@dataclass(frozen=True, slots=True)
class StoreStatus:
    """Structured health snapshot stored at ``current/status.json``."""

    last_run_at: str
    outcome: str
    release_id: str | None = None
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    error: str | None = None
    batches_merged: int = 0
    stale_after_hours: float = STALE_HOURS

    def to_dict(self) -> dict[str, Any]:
        """Serialize this status record to a JSON-compatible dictionary."""
        return {
            "last_run_at": self.last_run_at,
            "outcome": self.outcome,
            "release_id": self.release_id,
            "counts": {s: dict(r) for s, r in self.counts.items()},
            "error": self.error,
            "batches_merged": self.batches_merged,
            "stale_after_hours": self.stale_after_hours,
        }

    def to_json(self) -> str:
        """Serialize this status record to pretty-printed canonical JSON."""
        return json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StoreStatus:
        """Parse a :class:`StoreStatus` from a decoded JSON mapping."""
        raw_counts = data.get("counts") or {}
        counts: dict[str, dict[str, int]] = {}
        if isinstance(raw_counts, Mapping):
            for status_key, reasons in raw_counts.items():
                if isinstance(reasons, Mapping):
                    counts[str(status_key)] = {str(k): int(v) for k, v in reasons.items()}
        last_run_at = data.get("last_run_at")
        outcome = data.get("outcome")
        if not isinstance(last_run_at, str) or not last_run_at:
            raise ValueError("status missing non-empty 'last_run_at'")
        if not isinstance(outcome, str) or not outcome:
            raise ValueError("status missing non-empty 'outcome'")
        raw_release = data.get("release_id")
        raw_error = data.get("error")
        return cls(
            last_run_at=last_run_at,
            outcome=outcome,
            release_id=str(raw_release) if raw_release is not None else None,
            counts=counts,
            error=str(raw_error) if raw_error is not None else None,
            batches_merged=int(data.get("batches_merged", 0)),
            stale_after_hours=float(data.get("stale_after_hours", STALE_HOURS)),
        )


def _status_path(path: Path) -> Path:
    if path.suffix == ".json" and not path.is_dir():
        return path
    return path / CURRENT_STATUS


def write_status(target: Path | GcsBackend, status: StoreStatus) -> None:
    """Persist ``status`` to a local store root / JSON path or a GCS backend's ``current/status.json``."""
    payload = status.to_json()
    if isinstance(target, Path):
        write_atomic(_status_path(target), payload)
        return
    target.put_bytes(
        CURRENT_STATUS,
        payload.encode("utf-8"),
        content_type="application/json",
    )


def read_status(source: Path | GcsBackend) -> StoreStatus:
    """Read and parse ``current/status.json`` from a local store root / path or a GCS backend.

    Raises
    ------
    FileNotFoundError
        If ``current/status.json`` does not exist.
    StoreCorruptError
        If the file contains malformed JSON or is missing required fields.
    """
    if isinstance(source, Path):
        path = _status_path(source)
        if not path.is_file():
            raise FileNotFoundError(f"status file not found: {path}")
        raw_text = path.read_text(encoding="utf-8")
    else:
        raw_bytes, _ = source.get_bytes(CURRENT_STATUS)
        raw_text = raw_bytes.decode("utf-8")
    try:
        parsed = json.loads(raw_text)
        if not isinstance(parsed, Mapping):
            raise ValueError("status payload must be a JSON object")
        return StoreStatus.from_dict(parsed)
    except ValueError as exc:
        raise StoreCorruptError(f"invalid status payload: {exc}") from exc


def _parse_utc(raw: str) -> dt.datetime:
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed.astimezone(dt.UTC)


def evaluate_health(
    status: StoreStatus,
    *,
    now: dt.datetime | None = None,
) -> tuple[bool, str | None]:
    """Evaluate whether ``status`` is healthy or requires an alert.

    Returns
    -------
    tuple of (bool, str or None)
        ``(True, None)`` when ``outcome == "ok"`` and age is at most
        ``status.stale_after_hours`` (default 36 hours); otherwise ``(False, reason)``.
    """
    if status.outcome != "ok":
        detail = status.error or "unknown error"
        return (False, f"last run failed ({status.outcome}): {detail}")

    current = now if now is not None else dt.datetime.now(dt.UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.UTC)
    try:
        last_run = _parse_utc(status.last_run_at)
    except ValueError:
        return (False, f"invalid last_run_at timestamp: {status.last_run_at!r}")

    age_hours = (current.astimezone(dt.UTC) - last_run).total_seconds() / 3600.0
    if age_hours > status.stale_after_hours:
        return (
            False,
            f"store status is stale ({age_hours:.1f}h > {status.stale_after_hours:g}h)",
        )
    return (True, None)


def maybe_alert_feishu(
    status: StoreStatus,
    webhook_url: str | None,
    transport: Transport,
    *,
    now: dt.datetime | None = None,
) -> bool:
    """Send one concise Feishu webhook alert on failure or >36h staleness; silent when healthy.

    Never includes ``webhook_url`` in any returned value or raised exception message.

    Parameters
    ----------
    status : StoreStatus
        Current store health snapshot.
    webhook_url : str or None
        Feishu custom-bot webhook URL; returns ``False`` with zero requests when empty/None.
    transport : Transport
        HTTP transport seam used to issue the POST request.
    now : datetime.datetime, optional
        Reference UTC clock for staleness evaluation.

    Returns
    -------
    bool
        ``True`` if an alert was posted, ``False`` if healthy or no webhook configured.

    Raises
    ------
    LabPaperError
        If the webhook responds with an HTTP error status (>= 400).
    """
    healthy, reason = evaluate_health(status, now=now)
    if healthy or not webhook_url:
        return False

    from labpaper.acquire.http import USER_AGENT

    release_label = status.release_id or "none"
    text = f"[labpaper] alert: {reason} | release={release_label} | last_run={status.last_run_at}"
    body = json.dumps(
        {"msg_type": "text", "content": {"text": text}},
        separators=(",", ":"),
    ).encode("utf-8")

    with transport.open(
        "POST",
        webhook_url,
        body=body,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        timeout=15.0,
    ) as response:
        response.read()
        if response.status >= 400:
            raise LabPaperError(f"Feishu webhook returned HTTP {response.status}")
    return True
