"""Shared CLI options, injectable backend/transport factories, and argument helpers."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Annotated

import typer

from labpaper.acquire.http import HttpTransport, Transport
from labpaper.sync.gcs import (
    GcsBackend,
    GoogleCloudStorageBackend,
    RcloneRunner,
    SubprocessRclone,
)

#: Required GCS bucket option shared across cloud-only commands.
GcsBucketOpt = Annotated[
    str,
    typer.Option("--bucket", help="GCS bucket name."),
]

#: Optional GCS bucket option shared across local-or-cloud commands.
OptionalGcsBucketOpt = Annotated[
    str | None,
    typer.Option("--bucket", help="GCS bucket name."),
]

#: Optional object prefix within the GCS bucket.
GcsPrefixOpt = Annotated[
    str,
    typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
]

#: Optional service-account JSON key file for GCS authentication.
GcsCredentialsOpt = Annotated[
    Path | None,
    typer.Option("--credentials", help="Service-account JSON key file for GCS."),
]

#: Optional GCP project ID for GCS (falls back to ``GOOGLE_CLOUD_PROJECT``).
GcsProjectOpt = Annotated[
    str | None,
    typer.Option(
        "--project",
        envvar="GOOGLE_CLOUD_PROJECT",
        help="Optional GCP project ID for GCS.",
    ),
]

#: Factory signature producing a :class:`labpaper.sync.gcs.GcsBackend` from CLI options.
GcsBackendFactory = Callable[[str, str, Path | None, str | None], GcsBackend]

#: Factory signature producing an HTTP :class:`labpaper.acquire.http.Transport`.
HttpTransportFactory = Callable[[], Transport]

#: Factory signature producing an :class:`labpaper.sync.gcs.RcloneRunner`.
RcloneFactory = Callable[[], RcloneRunner]

#: Sleep callable signature used by paced HTTP/acquisition CLI commands.
SleepFn = Callable[[float], None]


def default_gcs_backend(
    bucket: str,
    prefix: str = "",
    credentials: Path | None = None,
    project: str | None = None,
) -> GcsBackend:
    """Build the production :class:`GoogleCloudStorageBackend` from shared CLI options."""
    return GoogleCloudStorageBackend(
        bucket,
        prefix=prefix,
        credentials_path=credentials,
        project=project,
    )


def default_http_transport() -> Transport:
    """Build the production :class:`HttpTransport` for CLI network commands."""
    return HttpTransport()


def default_rclone_runner() -> RcloneRunner:
    """Build the production :class:`SubprocessRclone` for CLI data-plane commands."""
    return SubprocessRclone()


_gcs_backend_factory: GcsBackendFactory = default_gcs_backend
_http_transport_factory: HttpTransportFactory = default_http_transport
_rclone_factory: RcloneFactory = default_rclone_runner
_sleep_fn: SleepFn = time.sleep


def cli_sleep() -> SleepFn:
    """Return the active sleep function used by scheduled CLI runners."""
    return _sleep_fn


def make_gcs_backend(
    bucket: str,
    *,
    prefix: str = "",
    credentials: Path | None = None,
    project: str | None = None,
) -> GcsBackend:
    """Instantiate a :class:`GcsBackend` through the active CLI factory."""
    return _gcs_backend_factory(bucket, prefix, credentials, project)


def make_http_transport() -> Transport:
    """Instantiate an HTTP :class:`Transport` through the active CLI factory."""
    return _http_transport_factory()


def make_rclone_runner() -> RcloneRunner:
    """Instantiate an :class:`RcloneRunner` through the active CLI factory."""
    return _rclone_factory()


@contextmanager
def open_http_transport() -> Iterator[Transport]:
    """Yield an active HTTP transport from the CLI factory and close it on exit."""
    transport = make_http_transport()
    if isinstance(transport, AbstractContextManager):
        with transport as active:
            yield active
        return
    try:
        yield transport
    finally:
        close = getattr(transport, "close", None)
        if callable(close):
            close()


@contextmanager
def use_cli_factories(
    *,
    gcs_backend: GcsBackendFactory | None = None,
    http_transport: HttpTransportFactory | None = None,
    rclone: RcloneFactory | None = None,
    sleep: SleepFn | None = None,
) -> Iterator[None]:
    """Temporarily override CLI backend/transport factories for offline testing."""
    global _gcs_backend_factory, _http_transport_factory, _rclone_factory, _sleep_fn
    prev_gcs = _gcs_backend_factory
    prev_http = _http_transport_factory
    prev_rclone = _rclone_factory
    prev_sleep = _sleep_fn
    if gcs_backend is not None:
        _gcs_backend_factory = gcs_backend
    if http_transport is not None:
        _http_transport_factory = http_transport
    if rclone is not None:
        _rclone_factory = rclone
    if sleep is not None:
        _sleep_fn = sleep
    try:
        yield
    finally:
        _gcs_backend_factory = prev_gcs
        _http_transport_factory = prev_http
        _rclone_factory = prev_rclone
        _sleep_fn = prev_sleep


def read_keys(keys_file: Path | None, key: list[str] | None) -> list[str]:
    """Collect paper keys from an optional newline-delimited file and repeatable CLI flags."""
    requested: list[str] = []
    if keys_file is not None:
        if not keys_file.is_file():
            typer.echo(f"error: keys file not found: {keys_file}", err=True)
            raise typer.Exit(code=2)
        for line in keys_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                requested.append(stripped)
    if key:
        requested.extend(key)
    return requested


__all__ = [
    "GcsBackendFactory",
    "GcsBucketOpt",
    "GcsCredentialsOpt",
    "GcsPrefixOpt",
    "GcsProjectOpt",
    "HttpTransportFactory",
    "OptionalGcsBucketOpt",
    "RcloneFactory",
    "SleepFn",
    "cli_sleep",
    "default_gcs_backend",
    "default_http_transport",
    "default_rclone_runner",
    "make_gcs_backend",
    "make_http_transport",
    "make_rclone_runner",
    "open_http_transport",
    "read_keys",
    "use_cli_factories",
]
