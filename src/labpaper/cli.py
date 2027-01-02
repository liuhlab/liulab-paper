"""Command-line interface for ``labpaper``."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Annotated

import typer

from labpaper import __version__ as _package_version
from labpaper._authors_cli import authors_app
from labpaper._gcs import GoogleCloudStorageBackend, SubprocessRclone
from labpaper._http import HttpTransport
from labpaper.compactor import compact as run_compact
from labpaper.errors import LabPaperError
from labpaper.hpc import apply_offline
from labpaper.hpc import pull_delta as run_pull_delta
from labpaper.hpc import push_batch as run_push_batch
from labpaper.migrate import migrate_gcs, migrate_local
from labpaper.paths import resolve_root
from labpaper.status import evaluate_health, maybe_alert_feishu, read_status
from labpaper.subset import export_subset
from labpaper.upload import ingest_upload_cmd

#: Root Typer application registered by ``[project.scripts]``.
app = typer.Typer(
    help="Shared paper, supplement, and author store for the Liu Lab.",
    no_args_is_help=True,
)
app.add_typer(authors_app, name="authors")
app.command("ingest-upload")(ingest_upload_cmd)


def _read_keys(keys_file: Path | None, key: list[str] | None) -> list[str]:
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


@app.callback()
def main() -> None:
    """Manage Liu Lab papers, supplements, figures, and authors."""


@app.command()
def version() -> None:
    """Print the installed package version."""
    typer.echo(_package_version)


@app.command()
def subset(
    source: Annotated[Path, typer.Option("--from", help="Source paper store root.")],
    target: Annotated[Path, typer.Option("--to", help="Target portable store root.")],
    keys_file: Annotated[
        Path | None,
        typer.Option("--keys", help="File containing one paper key per line."),
    ] = None,
    key: Annotated[
        list[str] | None,
        typer.Option("--key", help="Paper key to include (repeatable)."),
    ] = None,
    release_id: Annotated[
        str | None,
        typer.Option("--release-id", help="Pin a specific source release ID."),
    ] = None,
    build_sqlite: Annotated[
        bool,
        typer.Option("--sqlite/--no-sqlite", help="Build catalog.sqlite in the subset release."),
    ] = True,
) -> None:
    """Export a self-contained portable store cut to a specified list of paper keys."""
    requested = _read_keys(keys_file, key)
    if not requested:
        typer.echo("error: provide at least one paper key via --keys or --key", err=True)
        raise typer.Exit(code=2)

    try:
        new_rel = export_subset(
            source,
            target,
            requested,
            release_id=release_id,
            build_sqlite=build_sqlite,
        )
    except LabPaperError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(new_rel)


@app.command()
def status(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local paper store root (or path to status.json)."),
    ] = None,
    bucket: Annotated[
        str | None,
        typer.Option("--bucket", help="GCS bucket name to read current/status.json from."),
    ] = None,
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(
            "--project",
            envvar="GOOGLE_CLOUD_PROJECT",
            help="Optional GCP project ID for GCS.",
        ),
    ] = None,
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
            backend = GoogleCloudStorageBackend(
                bucket, prefix=prefix, credentials_path=credentials, project=project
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
                with HttpTransport() as transport:
                    maybe_alert_feishu(current, feishu_webhook, transport)
            except (LabPaperError, OSError) as exc:
                typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1)


@app.command()
def compact(
    bucket: Annotated[str, typer.Option("--bucket", help="Target GCS bucket name.")],
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(
            "--project",
            envvar="GOOGLE_CLOUD_PROJECT",
            help="Optional GCP project ID for GCS.",
        ),
    ] = None,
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
    backend = GoogleCloudStorageBackend(
        bucket, prefix=prefix, credentials_path=credentials, project=project
    )
    rclone = SubprocessRclone() if remote_prefix else None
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


@app.command(name="pull-delta")
def pull_delta(
    bucket: Annotated[str, typer.Option("--bucket", help="Source GCS bucket name.")],
    remote_root: Annotated[
        str,
        typer.Option("--remote-root", help="rclone remote root (e.g. gcs:bucket)."),
    ],
    staging_dir: Annotated[
        Path,
        typer.Option("--staging-dir", help="Shared-storage staging directory."),
    ],
    store: Annotated[Path, typer.Option("--store", help="Local paper store root.")],
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(
            "--project",
            envvar="GOOGLE_CLOUD_PROJECT",
            help="Optional GCP project ID for GCS.",
        ),
    ] = None,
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
    selected = _read_keys(keys_file, key) if (keys_file is not None or key) else None
    backend = GoogleCloudStorageBackend(
        bucket, prefix=prefix, credentials_path=credentials, project=project
    )
    rclone = SubprocessRclone()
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


@app.command(name="apply")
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


@app.command(name="push-batch")
def push_batch(
    bucket: Annotated[str, typer.Option("--bucket", help="Target GCS bucket name.")],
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
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(
            "--project",
            envvar="GOOGLE_CLOUD_PROJECT",
            help="Optional GCP project ID for GCS.",
        ),
    ] = None,
) -> None:
    """Phase 3 (login node): upload a compute-produced batch and commit ``_READY.json``."""
    backend = GoogleCloudStorageBackend(
        bucket, prefix=prefix, credentials_path=credentials, project=project
    )
    rclone = SubprocessRclone()
    try:
        marker = run_push_batch(backend, rclone, remote_root, batch_dir, site, batch_id)
    except (LabPaperError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(marker.batch_id)


@app.command(name="migrate-from-labdata")
def migrate_from_labdata(
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Local legacy liulab-data paper store root."),
    ] = None,
    bucket: Annotated[
        str | None,
        typer.Option("--bucket", help="GCS bucket containing a legacy liulab-data paper store."),
    ] = None,
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
    project: Annotated[
        str | None,
        typer.Option(
            "--project",
            envvar="GOOGLE_CLOUD_PROJECT",
            help="Optional GCP project ID for GCS.",
        ),
    ] = None,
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
            backend = GoogleCloudStorageBackend(
                bucket, prefix=prefix, credentials_path=credentials, project=project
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
