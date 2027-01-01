"""Shared HTTP transport, rate limiting, retries, and traffic accounting."""

from __future__ import annotations

import datetime as dt
import email.utils
import errno
import http.client
import math
import random
import threading
import time
import urllib.parse
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from typing import Protocol, Self, overload, runtime_checkable

#: Default User-Agent header sent on outbound HTTP requests.
USER_AGENT = "liulab-paper"

#: HTTP statuses that merit another attempt.
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})

#: HTTP statuses that redirect to the URI in ``Location``.
MOVED = frozenset({301, 302, 303, 307, 308})


class TooManyRedirects(Exception):  # noqa: N818 - names the condition
    """A request followed more redirects than allowed."""


class TryAgain(Exception):  # noqa: N818 - names the retry instruction
    """One attempt failed in a way another attempt may resolve."""

    def __init__(self, message: str = "", *, wait: float | None = None) -> None:
        super().__init__(message)
        self.wait = wait


class GaveUp(Exception):  # noqa: N818 - names the terminal outcome
    """An attempt failed in a way no retry will resolve."""


class RanOut(GaveUp):
    """Every retry attempt failed; ``last`` holds the final failure."""

    def __init__(self, message: str, last: BaseException | None = None) -> None:
        super().__init__(message)
        self.last = last


def parse_retry_after(header: str | None, now: float | None = None) -> float | None:
    """Parse an HTTP ``Retry-After`` header into a non-negative delay in seconds.

    Parameters
    ----------
    header : str or None
        Raw ``Retry-After`` header value (delta-seconds or HTTP-date).
    now : float or None
        Current Unix timestamp in seconds; defaults to :func:`time.time`.

    Returns
    -------
    float or None
        Delay in seconds (clamped to ``>= 0.0``), or ``None`` if absent or unparseable.
    """
    if header is None:
        return None
    text = header.strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        return max(0.0, seconds) if math.isfinite(seconds) else None
    try:
        when = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=dt.UTC)
    current = time.time() if now is None else now
    return max(0.0, when.timestamp() - current)


def retry[T](
    call: Callable[[], T],
    *,
    tries: int = 5,
    cap: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
    errors: tuple[type[BaseException], ...] = (OSError, http.client.HTTPException),
    retried: Callable[[str], None] | None = None,
) -> T:
    """Invoke ``call()`` with jittered exponential backoff on transient failures.

    Honors ``TryAgain.wait`` (bounded by ``cap``) when set, fails immediately on
    :class:`GaveUp` or ``OSError(errno.ENAMETOOLONG)``, and raises :class:`RanOut`
    when all attempts are exhausted.

    Parameters
    ----------
    call : callable
        Zero-argument callable to invoke.
    tries : int
        Total attempts including the initial call (must be at least 1).
    cap : float
        Maximum sleep duration in seconds between retries.
    sleep : callable
        Sleep function accepting seconds; defaults to :func:`time.sleep`.
    errors : tuple of exception types
        Additional exception classes treated as retryable.
    retried : callable or None
        Optional callback invoked with each retried failure's description.

    Returns
    -------
    T
        Return value of the first successful ``call()``.

    Raises
    ------
    ValueError
        If ``tries`` is less than 1.
    GaveUp
        On a non-retryable failure.
    RanOut
        When all ``tries`` attempts fail transiently.
    """
    if tries < 1:
        raise ValueError("tries must be at least 1")
    last = ""
    failure: BaseException | None = None
    for attempt in range(tries):
        wait: float | None = None
        try:
            return call()
        except TryAgain as err:
            last, failure, wait = str(err), err, err.wait
        except errors as err:
            if isinstance(err, OSError) and err.errno == errno.ENAMETOOLONG:
                raise GaveUp(f"{type(err).__name__}: {err.strerror}") from err
            last, failure = type(err).__name__, err
        if attempt + 1 < tries:
            if retried is not None:
                retried(last)
            if wait is not None:
                delay = min(cap, max(0.0, wait))
            else:
                delay = min(cap, 2.0**attempt) * random.uniform(0.5, 1.0)
            sleep(delay)
    raise RanOut(last, failure)


@runtime_checkable
class Response(Protocol):
    """Minimal subset of :class:`http.client.HTTPResponse` read by clients."""

    status: int

    @overload
    def getheader(self, name: str) -> str | None: ...

    @overload
    def getheader(self, name: str, default: str | None) -> str | None: ...

    def read(self, amt: int | None = None) -> bytes:
        """Read up to ``amt`` bytes of the response body, or all remaining bytes."""
        ...


@runtime_checkable
class Transport(Protocol):
    """Sends one HTTP request and yields its response; the seam tests replace."""

    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> AbstractContextManager[Response]:
        """Send an HTTP request and yield its response for reading."""
        ...


def quoted(url: str) -> str:
    """Percent-encode a URL's path and query, preserving ``%XX`` escapes and dropping fragments."""
    parts = urllib.parse.urlsplit(url)
    path = urllib.parse.quote(parts.path, safe="/%:@!$&'()*+,;=~")
    query = urllib.parse.quote(parts.query, safe="/%:@!$&'()*+,;=~?")
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, path, query, ""))


@contextmanager
def get_following(
    transport: Transport,
    url: str,
    *,
    method: str = "GET",
    headers: Mapping[str, str] | None = None,
    timeout: float = 30.0,
    hops: int = 10,
) -> Iterator[tuple[str, Response]]:
    """Send ``method`` to ``url``, following redirects, and yield the final URL and response.

    Each URL is percent-encoded before opening. Redirects without a ``Location`` header
    return as-is. Any ``Authorization`` header (matched case-insensitively) is stripped
    whenever a redirect crosses hosts or downgrades from HTTPS.

    Parameters
    ----------
    transport : Transport
        HTTP transport to issue requests through.
    url : str
        Initial request URL.
    method : str
        HTTP method (default ``"GET"``).
    headers : mapping of str to str or None
        Request headers.
    timeout : float
        Per-request socket timeout in seconds.
    hops : int
        Maximum number of redirects to follow.

    Yields
    ------
    tuple of (str, Response)
        Final percent-encoded URL and its open response.

    Raises
    ------
    TooManyRedirects
        If more than ``hops`` redirects are encountered.
    """
    sent = dict(headers) if headers is not None else {}
    current_method = method
    for _ in range(hops + 1):
        url = quoted(url)
        with transport.open(
            current_method, url, body=None, headers=sent, timeout=timeout
        ) as response:
            location = response.getheader("Location") if response.status in MOVED else None
            if not location:
                yield url, response
                return
            status = response.status
            response.read()
        moved = urllib.parse.urljoin(url, location)
        old_parts = urllib.parse.urlsplit(url)
        new_parts = urllib.parse.urlsplit(moved)
        if new_parts.netloc.lower() != old_parts.netloc.lower() or (
            old_parts.scheme.lower() == "https" and new_parts.scheme.lower() != "https"
        ):
            sent = {k: v for k, v in sent.items() if k.lower() != "authorization"}
        if status == 303 and current_method.upper() not in {"GET", "HEAD"}:
            current_method = "GET"
        url = moved
    raise TooManyRedirects(f"more than {hops} redirects")


class _Conns(dict[tuple[str, str], http.client.HTTPConnection]):
    """One thread's keep-alive connection pool, closed when discarded."""

    def __del__(self) -> None:
        for conn in self.values():
            conn.close()


class HttpTransport:
    """Thread-local keep-alive HTTP/HTTPS transport built on :mod:`http.client`."""

    def __init__(self) -> None:
        self._local = threading.local()

    def __enter__(self) -> Self:
        """Enter the transport context manager."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the calling thread's pooled connections on context exit."""
        self.close()

    def close(self) -> None:
        """Close all keep-alive connections held by the calling thread."""
        for conn in self._local.__dict__.pop("conns", {}).values():
            conn.close()

    @contextmanager
    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> Iterator[Response]:
        """Send an HTTP request over a pooled connection and yield its response.

        Parameters
        ----------
        method : str
            HTTP method (e.g. ``"GET"``, ``"POST"``, ``"HEAD"``).
        url : str
            Target URL.
        body : bytes or None
            Optional request payload.
        headers : mapping of str to str or None
            Optional request headers.
        timeout : float
            Socket timeout in seconds.

        Yields
        ------
        Response
            The open :class:`http.client.HTTPResponse`.
        """
        parts = urllib.parse.urlsplit(url)
        conns: _Conns = self._local.__dict__.setdefault("conns", _Conns())
        key = (parts.scheme, parts.netloc)
        conn = conns.pop(key, None)
        if conn is None:
            cls = (
                http.client.HTTPSConnection
                if parts.scheme == "https"
                else http.client.HTTPConnection
            )
            conn = cls(parts.netloc, timeout=timeout)
        conn.timeout = timeout
        if conn.sock is not None:
            conn.sock.settimeout(timeout)
        path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        response: http.client.HTTPResponse | None = None
        try:
            conn.request(method, path, body=body, headers=dict(headers or {}))
            response = conn.getresponse()
            yield response
        finally:
            if response is None or response.will_close or not response.isclosed():
                conn.close()
            else:
                conns[key] = conn


class Traffic:
    """Thread-safe counter of HTTP requests per ``<host> <outcome>`` and body bytes read."""

    def __init__(self) -> None:
        self.requests: Counter[str] = Counter()
        self.bytes = 0
        self._lock = threading.Lock()

    def count(self, host: str, outcome: object) -> None:
        """Record one request to ``host`` ending in ``outcome``."""
        with self._lock:
            self.requests[f"{host} {outcome}"] += 1

    def add_bytes(self, n: int) -> None:
        """Add ``n`` response body bytes to the total."""
        with self._lock:
            self.bytes += n

    def __str__(self) -> str:
        """Format a single-line summary of request counts and total bytes read."""
        each = ", ".join(f"{k}: {v}" for k, v in sorted(self.requests.items()))
        return f"{self.requests.total()} requests, {self.bytes} bytes read: {each}"


class RateLimiter:
    """Pace requests to at most ``rate`` per second with bounded concurrency.

    Calling :meth:`halve` halves the active rate down to ``floor`` (never above
    ``cap``). After ``quiet`` seconds without a halving, subsequent turns step the
    rate back up by ``step`` until it reaches ``cap``.

    Parameters
    ----------
    rate : float
        Initial requests per second and recovery ceiling.
    inflight : int
        Maximum concurrent requests in flight.
    floor : float
        Lowest rate :meth:`halve` drops to.
    quiet : float
        Calm interval in seconds before taking a recovery step.
    step : float
        Multiplicative recovery factor applied after each quiet interval.
    clock : callable
        Monotonic clock returning seconds.
    sleep : callable
        Sleep function accepting seconds.
    """

    def __init__(
        self,
        rate: float,
        inflight: int = 1,
        *,
        floor: float = 0.5,
        quiet: float = 60.0,
        step: float = 1.25,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        if inflight < 1:
            raise ValueError("inflight must be at least 1")
        if floor <= 0:
            raise ValueError("floor must be positive")
        self.rate = rate
        self.cap = rate
        self.floor = floor
        self._quiet = quiet
        self._step = step
        self._clock = clock
        self._sleep = sleep
        self._calm_since = clock()
        self._next = 0.0
        self._lock = threading.Lock()
        self._gate = threading.Lock()
        self._slots = threading.BoundedSemaphore(inflight)

    def lower_to(self, rate: float) -> None:
        """Lower the ceiling and active rate to at most ``rate``; never raises either."""
        if rate <= 0:
            raise ValueError("rate must be positive")
        with self._lock:
            self.cap = min(self.cap, rate)
            self.rate = min(self.rate, rate)

    def halve(self) -> float:
        """Halve the active rate down to ``min(floor, cap)`` and return the new rate."""
        with self._lock:
            lower = min(self.floor, self.cap)
            self.rate = max(lower, self.rate / 2)
            self._calm_since = self._clock()
            return self.rate

    @contextmanager
    def turn(self) -> Iterator[None]:
        """Acquire an in-flight slot, wait until the next allowed start time, then yield."""
        with self._slots:
            with self._gate:
                with self._lock:
                    now = self._clock()
                    if self.rate < self.cap and now - self._calm_since >= self._quiet:
                        self.rate = min(self.cap, self.rate * self._step)
                        self._calm_since = now
                    start = max(now, self._next)
                if start > now:
                    self._sleep(start - now)
                with self._lock:
                    self._next = max(start, self._clock()) + 1.0 / self.rate
            yield
