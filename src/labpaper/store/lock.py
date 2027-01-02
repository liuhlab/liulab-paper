"""Cross-host atomic hard-link store lock with blocking wait and stale recovery."""

from __future__ import annotations

import json
import logging
import os
import re
import socket
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from types import TracebackType
from typing import Any

from labpaper.errors import LockError, LockTimeoutError
from labpaper.store.layout import LOCK, atomic_create, utc_stamp

logger = logging.getLogger(__name__)

#: Environment variable naming the current lock owner ``host:pid`` for child re-entrancy.
LOCK_OWNER_ENV = "LABPAPER_LOCK_OWNER"

#: Slurm job states indicating a job has ended and can no longer hold the lock.
ENDED_SLURM_STATES: frozenset[str] = frozenset(
    {
        "BOOT_FAIL",
        "CANCELLED",
        "COMPLETED",
        "DEADLINE",
        "FAILED",
        "NODE_FAIL",
        "OUT_OF_MEMORY",
        "PREEMPTED",
        "TIMEOUT",
    }
)


def show_slurm_job(job_id: str) -> str | None:
    """Return ``scontrol show job <job_id>`` output; ``""`` if unknown, ``None`` if unavailable."""
    try:
        done = subprocess.run(
            ["scontrol", "show", "job", job_id], capture_output=True, text=True, check=False
        )
    except OSError:
        return None
    if done.returncode == 0:
        return done.stdout
    return "" if "Invalid job id" in done.stderr else None


def slurm_job_state(job_id: str) -> str | None:
    """Return a Slurm job's state string, ``""`` when unknown, or ``None`` when unavailable."""
    shown = show_slurm_job(job_id)
    if not shown:
        return shown
    match = re.search(r"\bJobState=(\S+)", shown)
    return match.group(1) if match else None


@dataclass(frozen=True, slots=True)
class Owner:
    """Metadata identifying the process holding a store lock."""

    holder: str
    job: str | None
    host: str
    pid: int
    started: str

    @classmethod
    def me(cls, holder: str) -> Owner:
        """Build an owner record for the current process."""
        return cls(
            holder=holder,
            job=os.environ.get("SLURM_JOB_ID") or None,
            host=socket.gethostname(),
            pid=os.getpid(),
            started=utc_stamp(),
        )

    def record(self) -> dict[str, Any]:
        """Serialize this owner to a JSON-compatible dict."""
        return asdict(self)

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> Owner | None:
        """Parse an owner from a JSON mapping, returning ``None`` if malformed."""
        try:
            job_val = record.get("job")
            return cls(
                holder=str(record["holder"]),
                job=str(job_val) if job_val else None,
                host=str(record["host"]),
                pid=int(record["pid"]),
                started=str(record["started"]),
            )
        except (KeyError, TypeError, ValueError):
            return None

    def token(self) -> str:
        """Return the ``host:pid`` re-entrancy token."""
        return f"{self.host}:{self.pid}"

    def __str__(self) -> str:
        """Format a readable description of this lock owner."""
        job = f"Slurm job {self.job}, " if self.job else ""
        return f"{self.holder} ({job}pid {self.pid} on {self.host}, started {self.started})"


def owner_alive(owner: Owner) -> bool | None:
    """Return whether ``owner`` still runs, or ``None`` when this host cannot determine it."""
    if owner.host == socket.gethostname():
        return _pid_running(owner.pid)
    if not owner.job:
        return None
    if owner.job == os.environ.get("SLURM_JOB_ID"):
        return False
    state = slurm_job_state(owner.job)
    if state is None:
        return None
    return bool(state) and state not in ENDED_SLURM_STATES


def _pid_running(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _read_lock(path: Path) -> dict[str, Any] | None:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    try:
        parsed = json.loads(text)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _busy_message(
    lock_path: Path,
    owner: Owner | None,
    alive: bool | None,
) -> str:
    if owner is None:
        return f"lock {lock_path} cannot be parsed; re-run with owner_gone=True if no writer runs"
    if alive:
        return f"lock {lock_path} is held by {owner}"
    return (
        f"lock {lock_path} is held by {owner}, and this host cannot verify liveness; "
        "re-run with owner_gone=True if it has ended"
    )


class StoreLock:
    """Cross-host atomic hard-link lock supporting blocking wait, re-entrancy, and stale recovery.

    Parameters
    ----------
    lock_path : pathlib.Path
        Lock file path.
    holder : str
        Short label describing the operation acquiring the lock.
    timeout : float or None
        Maximum seconds to wait when held; ``0.0`` fails immediately, ``None`` waits indefinitely.
    poll : float
        Seconds to sleep between lock polls while waiting.
    owner_gone : bool
        When True, reclaim a lock whose remote owner cannot be verified.
    clock : callable, optional
        Monotonic clock used for timeout tracking.
    sleep : callable, optional
        Sleep function used between polls.
    """

    def __init__(
        self,
        lock_path: Path,
        holder: str,
        *,
        timeout: float | None = None,
        poll: float = 0.2,
        owner_gone: bool = False,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.lock_path = lock_path
        self.holder = holder
        self.timeout = timeout
        self.poll = poll
        self.owner_gone = owner_gone
        self._clock = clock
        self._sleep = sleep
        self._mine: Owner | None = None
        self._reentrant = False
        self._prev_env: str | None = None

    def acquire(self) -> Owner:
        """Acquire the lock, blocking up to ``timeout`` seconds, and return the active owner.

        Raises
        ------
        LockTimeoutError
            If the lock remains held past ``timeout`` seconds.
        LockError
            If ``timeout == 0`` and the lock is held or cannot be verified.
        """
        held = _read_lock(self.lock_path)
        if held is not None:
            existing = Owner.from_record(held)
            if existing is not None and os.environ.get(LOCK_OWNER_ENV) == existing.token():
                self._reentrant = True
                self._mine = existing
                return existing

        mine = Owner.me(self.holder)
        payload = json.dumps(mine.record(), indent=2, sort_keys=True) + "\n"
        deadline = None if self.timeout is None else self._clock() + max(0.0, self.timeout)

        while True:
            if atomic_create(self.lock_path, payload):
                self._mine = mine
                self._reentrant = False
                self._prev_env = os.environ.get(LOCK_OWNER_ENV)
                os.environ[LOCK_OWNER_ENV] = mine.token()
                return mine

            held = _read_lock(self.lock_path)
            if held is None:
                continue

            owner = Owner.from_record(held)
            alive = None if owner is None else owner_alive(owner)

            if alive is False or (alive is None and self.owner_gone):
                logger.warning("reclaiming stale lock %s from %s", self.lock_path, owner)
                if _read_lock(self.lock_path) == held:
                    self.lock_path.unlink(missing_ok=True)
                continue

            now = self._clock()
            if deadline is not None and now >= deadline:
                msg = _busy_message(self.lock_path, owner, alive)
                if self.timeout == 0:
                    raise LockError(msg)
                raise LockTimeoutError(msg)

            wait = self.poll if deadline is None else min(self.poll, max(0.0, deadline - now))
            self._sleep(wait)

    def release(self) -> None:
        """Release the lock if held by this instance (no-op for re-entrant acquisitions)."""
        if self._reentrant or self._mine is None:
            self._reentrant = False
            self._mine = None
            return
        if self._prev_env is None:
            os.environ.pop(LOCK_OWNER_ENV, None)
        else:
            os.environ[LOCK_OWNER_ENV] = self._prev_env
        if _read_lock(self.lock_path) == self._mine.record():
            self.lock_path.unlink(missing_ok=True)
        self._mine = None

    def __enter__(self) -> Owner:
        """Acquire the lock and return the active owner."""
        return self.acquire()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Release the lock on context exit."""
        self.release()


@contextmanager
def store_lock(
    root: Path,
    holder: str,
    *,
    timeout: float | None = None,
    poll: float = 0.2,
    owner_gone: bool = False,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[Owner]:
    """Hold the store's cross-host lock at ``<root>/.lock`` for the duration of a ``with`` block."""
    lock = StoreLock(
        root / LOCK,
        holder,
        timeout=timeout,
        poll=poll,
        owner_gone=owner_gone,
        clock=clock,
        sleep=sleep,
    )
    with lock as owner:
        yield owner
