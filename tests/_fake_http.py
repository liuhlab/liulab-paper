"""Reusable in-memory fake HTTP transport and response adapter for tests."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from labpaper.acquire.http import RateLimiter


class FakeResponse:
    """In-memory HTTP response implementing :class:`labpaper.acquire.http.Response`."""

    def __init__(
        self,
        body: bytes | str = b"",
        *,
        status: int = 200,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        self.status = status
        self._body = body.encode("utf-8") if isinstance(body, str) else body
        self._headers = {k.lower(): v for k, v in (headers or {}).items()}
        self._pos = 0

    def getheader(self, name: str, default: str | None = None) -> str | None:
        return self._headers.get(name.lower(), default)

    def read(self, amt: int | None = None) -> bytes:
        if amt is None:
            chunk = self._body[self._pos :]
            self._pos = len(self._body)
            return chunk
        chunk = self._body[self._pos : self._pos + amt]
        self._pos += len(chunk)
        return chunk


class FakeTransport:
    """Programmable in-memory :class:`labpaper.acquire.http.Transport` recording all calls."""

    def __init__(
        self,
        handler: Callable[[str, str, bytes | None, dict[str, str]], FakeResponse],
    ) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    @contextmanager
    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float = 30.0,
    ) -> Iterator[FakeResponse]:
        call = {
            "method": method,
            "url": url,
            "body": body,
            "headers": dict(headers or {}),
            "timeout": timeout,
        }
        self.calls.append(call)
        yield self._handler(method, url, body, call["headers"])


def json_response(
    payload: Any,
    *,
    status: int = 200,
    headers: Mapping[str, str] | None = None,
) -> FakeResponse:
    """Build a JSON :class:`FakeResponse` from ``payload``."""
    merged = {"Content-Type": "application/json", **dict(headers or {})}
    return FakeResponse(json.dumps(payload), status=status, headers=merged)


def fast_limiter(*, rate: float = 1_000_000.0, inflight: int = 8) -> RateLimiter:
    """Return a non-sleeping high-throughput :class:`RateLimiter` for unit tests."""
    return RateLimiter(rate, inflight=inflight, sleep=lambda _: None)
