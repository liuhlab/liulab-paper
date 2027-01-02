"""Human upload ingestion CLI command."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Annotated

import typer

from labpaper.cli import common
from labpaper.cli.common import (
    GcsCredentialsOpt,
    GcsPrefixOpt,
    GcsProjectOpt,
    OptionalGcsBucketOpt,
)
from labpaper.curation.upload import ingest_upload
from labpaper.errors import LabPaperError, UploadRejectedError
from labpaper.store.layout import resolve_root
from labpaper.store.lock import store_lock
from labpaper.store.tables import PaperTables


def ingest_upload_cmd(
    paper: Annotated[str, typer.Option("--paper", help="Canonical or raw paper key.")],
    file: Annotated[Path, typer.Option("--file", help="Path to the uploaded file.")],
    kind: Annotated[
        str, typer.Option("--kind", help="Asset kind: figure, supplement, pdf, or xml.")
    ],
    item: Annotated[
        list[str],
        typer.Option("--item", help="Logical item_id satisfied by this upload (repeatable)."),
    ],
    uploader: Annotated[str, typer.Option("--uploader", help="Human uploader identifier.")],
    note: Annotated[str, typer.Option("--note", help="Provenance note for the upload.")],
    root: Annotated[
        Path | None,
        typer.Option("--root", help="Paper store root directory (defaults to LABPAPER_ROOT)."),
    ] = None,
    bucket: OptionalGcsBucketOpt = None,
    prefix: GcsPrefixOpt = "",
    credentials: GcsCredentialsOpt = None,
    project: GcsProjectOpt = None,
    force_degraded: Annotated[
        bool,
        typer.Option("--force-degraded", help="Allow accepting a degraded figure."),
    ] = False,
    inbox_root: Annotated[
        Path | None,
        typer.Option(
            "--inbox-root", help="Directory under which inbox/lims/<batch_id>/ is written."
        ),
    ] = None,
    batch_id: Annotated[
        str | None,
        typer.Option("--batch-id", help="Explicit inbox batch ID."),
    ] = None,
) -> None:
    """Verify and ingest a human-uploaded file into the paper store."""
    try:
        today = dt.datetime.now(dt.UTC).date()
        gcs_backend = (
            common.make_gcs_backend(bucket, prefix=prefix, credentials=credentials, project=project)
            if bucket is not None
            else None
        )
        if gcs_backend is not None and root is None:
            result = ingest_upload(
                None,
                paper,
                file,
                kind,
                item,
                uploader,
                note,
                force_degraded=force_degraded,
                today=today,
                inbox_root=inbox_root,
                gcs_backend=gcs_backend,
                batch_id=batch_id,
            )
        else:
            store_root = resolve_root(root)
            with store_lock(store_root, "ingest-upload"):
                tables = PaperTables.load(store_root, today)
                result = ingest_upload(
                    tables,
                    paper,
                    file,
                    kind,
                    item,
                    uploader,
                    note,
                    force_degraded=force_degraded,
                    today=today,
                    inbox_root=inbox_root,
                    gcs_backend=gcs_backend,
                    batch_id=batch_id,
                )
                tables.save(today)
    except UploadRejectedError as exc:
        typer.echo(f"rejected ({exc.reason}): {exc}", err=True)
        raise typer.Exit(code=2) from exc
    except (LabPaperError, ValueError) as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        json.dumps(
            {
                "paper_key": result.paper_key,
                "rel_path": result.rel_path,
                "state": result.state,
                "md5": result.md5,
                "size": result.size,
                "satisfied_items": list(result.satisfied_items),
                "superseded_files": list(result.superseded_files),
                "batch_dir": str(result.batch_dir) if result.batch_dir else None,
            },
            sort_keys=True,
        )
    )


__all__ = ["ingest_upload_cmd"]
