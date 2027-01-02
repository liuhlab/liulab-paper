"""Cloud sync, compactor, HPC split-plane, status, and legacy migration CLI commands."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Annotated

import typer

from labpaper.cli import common
from labpaper.cli.common import (
    GcsBucketOpt,
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    OptionalGcsBucketOpt,
    read_keys,
)
from labpaper.errors import LabPaperError
from labpaper.store.layout import resolve_root
from labpaper.sync.compactor import compact as run_compact
from labpaper.sync.hpc import apply_offline
from labpaper.sync.hpc import pull_delta as run_pull_delta
from labpaper.sync.hpc import push_batch as run_push_batch
from labpaper.sync.migrate import migrate_gcs, migrate_local
from labpaper.sync.status import evaluate_health, maybe_alert_feishu, read_status


def status(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root (or path to status.json)."),
    ] = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    as_json: Annotated[
        bool,
        typer.Option("--json", help="Print status as canonical JSON."),
    ] = False,
    check_health: Annotated[
        bool,
        typer.Option("--check-health", help="Exit 1 when the store is failed or stale (>36h)."),
    ] = False,
    feishu_webhook: Annotated[
        str | None,
        typer.Option(
            "--feishu-webhook",
            envvar="LABPAPER_FEISHU_WEBHOOK",
            help="Optional Feishu bot webhook URL for failure or staleness alerts.",
        ),
    ] = None,
) -> None:
    """Inspect ``current/status.json`` from a local store or GCS bucket."""
    try:
        if bucket is not None:
            backend = common.make_gcs_backend(
                bucket, prefix=prefix, credentials=credentials, project=project
            )
            current = read_status(backend)
        else:
            store_root = resolve_root(root)
            current = read_status(store_root)
    except (LabPaperError, FileNotFoundError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    healthy, reason = evaluate_health(current)
    if as_json:
        payload = {**current.to_dict(), "healthy": healthy, "alert_reason": reason}
        typer.echo(json.dumps(payload, indent=2, sort_keys=True))
    else:
        state = "healthy" if healthy else f"unhealthy ({reason})"
        typer.echo(
            f"status={state} outcome={current.outcome} "
            f"release={current.release_id or 'none'} "
            f"last_run={current.last_run_at} batches={current.batches_merged}"
        )
    if check_health and not healthy:
        if feishu_webhook:
            try:
                with common.open_http_transport() as transport:
                    maybe_alert_feishu(current, feishu_webhook, transport)
            except (LabPaperError, OSError) as exc:
                typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1)


def compact(
    bucket: GcsBucketOpt,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    work_dir: Annotated[
        Path | None,
        typer.Option("--work-dir", help="Local scratch directory for release staging."),
    ] = None,
    release_id: Annotated[
        str | None,
        typer.Option("--release-id", help="Explicit immutable release ID."),
    ] = None,
    accept_deletes: Annotated[
        int,
        typer.Option("--accept-deletes", help="Explicit delete count approved past the 5% guard."),
    ] = 0,
    remote_prefix: Annotated[
        str,
        typer.Option("--remote-prefix", help="Optional rclone remote root for payload copy."),
    ] = "",
) -> None:
    """Fold ready inbox batches into one immutable GCS release and CAS-flip ``current/head.json``."""
    backend = common.make_gcs_backend(
        bucket, prefix=prefix, credentials=credentials, project=project
    )
    rclone = common.make_rclone_runner() if remote_prefix else None
    try:
        if work_dir is not None:
            result = run_compact(
                backend,
                work_dir,
                release_id=release_id,
                accepted_deletes=accept_deletes,
                rclone=rclone,
                remote_prefix=remote_prefix,
            )
        else:
            with tempfile.TemporaryDirectory(prefix="labpaper-compact-") as tmp:
                result = run_compact(
                    backend,
                    Path(tmp),
                    release_id=release_id,
                    accepted_deletes=accept_deletes,
                    rclone=rclone,
                    remote_prefix=remote_prefix,
                )
    except (LabPaperError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(
        f"release={result.release_id} batches={result.batches_merged} "
        f"ops={result.ops_applied} head_gen={result.head_generation}"
    )


def pull_delta(
    bucket: GcsBucketOpt,
    remote_root: Annotated[
        str,
        typer.Option("--remote-root", help="rclone remote root (e.g. gcs:bucket)."),
    ],
    staging_dir: Annotated[
        Path,
        typer.Option("--staging-dir", help="Shared-storage staging directory."),
    ],
    store: Annotated[Path, typer.Option("--store", help="Local paper store root.")],
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    keys_file: Annotated[
        Path | None,
        typer.Option("--keys", help="Optional file of paper keys for selective pull."),
    ] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Paper key to pull selectively (repeatable)."),
    ] = None,
) -> None:
    """Phase 1 (login node): pull release metadata and bounded ``papers/`` delta into staging."""
    selected = read_keys(keys_file, key) if (keys_file is not None or key) else None
    backend = common.make_gcs_backend(
        bucket, prefix=prefix, credentials=credentials, project=project
    )
    rclone = common.make_rclone_runner()
    try:
        summary = run_pull_delta(
            backend,
            rclone,
            remote_root,
            staging_dir,
            store,
            paper_keys=selected,
        )
    except (LabPaperError, ValueError, FileNotFoundError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"release={summary['release_id']} pulled_files={len(summary['pulled_files'])}")


def apply_cmd(
    staging_dir: Annotated[
        Path,
        typer.Option("--staging-dir", help="Staging directory produced by pull-delta."),
    ],
    store: Annotated[Path, typer.Option("--store", help="Target local paper store root.")],
    accept_deletes: Annotated[
        int,
        typer.Option("--accept-deletes", help="Explicit delete count approved past the 5% guard."),
    ] = 0,
) -> None:
    """Phase 2 (offline compute node): verify checksums and activate a staged release locally."""
    try:
        rel_id = apply_offline(staging_dir, store, accepted_deletes=accept_deletes)
    except (LabPaperError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(rel_id)


def push_batch(
    bucket: GcsBucketOpt,
    remote_root: Annotated[
        str,
        typer.Option("--remote-root", help="rclone remote root (e.g. gcs:bucket)."),
    ],
    batch_dir: Annotated[
        Path,
        typer.Option("--batch-dir", help="Local batch directory prepared offline."),
    ],
    site: Annotated[str, typer.Option("--site", help="Producer site identifier.")],
    batch_id: Annotated[str, typer.Option("--batch-id", help="Immutable batch identifier.")],
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
) -> None:
    """Phase 3 (login node): upload a compute-produced batch and commit ``_READY.json``."""
    backend = common.make_gcs_backend(
        bucket, prefix=prefix, credentials=credentials, project=project
    )
    rclone = common.make_rclone_runner()
    try:
        marker = run_push_batch(backend, rclone, remote_root, batch_dir, site, batch_id)
    except (LabPaperError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(marker.batch_id)


def migrate_from_labdata(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local legacy liulab-data paper store root."),
    ] = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    release_id: Annotated[
        str | None,
        typer.Option("--release-id", help="Explicit immutable release ID for the initial release."),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run",
            help="Verify legacy metadata and counts without writing any files or GCS objects.",
        ),
    ] = False,
) -> None:
    """Upgrade a legacy ``liulab-data`` store in place without touching ``papers/``."""
    if root is not None and bucket is not None:
        typer.echo("error: pass either --root or --bucket, not both", err=True)
        raise typer.Exit(code=2)
    if root is None and bucket is None:
        typer.echo("error: pass --root for local migration or --bucket for GCS migration", err=True)
        raise typer.Exit(code=2)

    try:
        if bucket is not None:
            backend = common.make_gcs_backend(
                bucket, prefix=prefix, credentials=credentials, project=project
            )
            with tempfile.TemporaryDirectory(prefix="labpaper-migrate-") as tmp:
                report = migrate_gcs(
                    backend,
                    Path(tmp),
                    release_id=release_id,
                    dry_run=dry_run,
                )
        else:
            assert root is not None
            report = migrate_local(root, release_id=release_id, dry_run=dry_run)
    except (LabPaperError, FileNotFoundError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"release={report.release_id} mode={report.mode} papers={report.papers_migrated} "
        f"files={report.files_verified} copied_checked={report.copied_files_checked}"
    )


__all__ = [
    "apply_cmd",
    "compact",
    "migrate_from_labdata",
    "pull_delta",
    "push_batch",
    "status",
]
