"""Human-upload ingestion contract (``ingest_upload``) and LIMS inbox batch emission."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import typer
import zstandard

from labpaper._gcs import GcsBackend, GoogleCloudStorageBackend
from labpaper.errors import LabPaperError, UploadRejectedError
from labpaper.inbox import DeltaOp, upload_inbox_batch, write_local_batch
from labpaper.keys import paper_dir, safe_name, stored_name
from labpaper.keys import paper_key as normalize_paper_key
from labpaper.lock import store_lock
from labpaper.paths import (
    ZSTD_LEVEL,
    ZSTD_SUFFIX,
    compressed,
    resolve_root,
    utc_stamp,
)
from labpaper.schemas import FILE_KINDS, FILES, whole_row
from labpaper.tables import PaperTables
from labpaper.verify import verify_asset

#: Physical file source value stamped on verified human uploads.
HUMAN_UPLOAD_SOURCE = "human_upload"

#: Site and role name stamped on LIMS human-upload inbox batches.
LIMS_SITE = "lims"

_DEFAULT_ITEM_TYPE_BY_KIND: Mapping[str, str] = {
    "figure": "main_fig",
    "supplement": "supp_file",
    "pdf": "supp_file",
    "xml": "supp_file",
}


@dataclass(frozen=True, slots=True)
class UploadResult:
    """Outcome of a verified human upload written to local tables and optional LIMS inbox."""

    paper_key: str
    rel_path: str
    file_name: str
    kind: str
    state: str
    md5: str
    size: int
    satisfied_items: tuple[str, ...]
    superseded_files: tuple[str, ...]
    batch_dir: Path | None


def _new_batch_id() -> str:
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"lims-{stamp}-{os.urandom(4).hex()}"


def _canonical_rel_path(key: str, kind: str, file_name: str) -> str:
    capped = stored_name(file_name)
    stored_fname = f"{capped}{ZSTD_SUFFIX}" if compressed(file_name) else capped
    sub = "fig" if kind == "figure" else ("suppl" if kind == "supplement" else "")
    base_dir = paper_dir(key) / sub if sub else paper_dir(key)
    return (base_dir / stored_fname).as_posix()


def ingest_upload(
    tables: PaperTables | None,
    paper_key: str,
    file_path: Path,
    kind: str,
    logical_item_ids: Sequence[str],
    uploader: str,
    source_note: str,
    *,
    force_degraded: bool = False,
    today: dt.date | None = None,
    inbox_root: Path | None = None,
    gcs_backend: GcsBackend | None = None,
    batch_id: str | None = None,
    now: str | None = None,
) -> UploadResult:
    """Verify and ingest a human-uploaded figure, supplement, XML, or PDF asset.

    Runs :func:`labpaper.verify.verify_asset` before touching store state. Corrupt files,
    disguised HTML bot blocks, XML error payloads, empty files, and ``< 500 px`` thumbnails
    raise :class:`labpaper.errors.UploadRejectedError` unconditionally. Degraded figures raise
    ``UploadRejectedError(..., reason="degraded_figure")`` unless ``force_degraded=True``.

    When ``tables`` is ``None`` (metadata-only LIMS VM mode), skips local store writes and
    emits validated inbox batches directly via ``gcs_backend`` and/or ``inbox_root``.

    Parameters
    ----------
    tables : PaperTables or None
        Loaded mutable store tables updated in place, or ``None`` for metadata-only inbox mode.
    paper_key : str
        Canonical or raw paper identifier.
    file_path : pathlib.Path
        Local path to the uploaded file.
    kind : str
        One of ``"figure"``, ``"supplement"``, ``"pdf"``, or ``"xml"``.
    logical_item_ids : sequence of str
        Logical ``paper_items.item_id`` values satisfied by this physical file.
    uploader : str
        Human uploader identifier recorded in ``files.uploader`` and ``curation_audit``.
    source_note : str
        Provenance note explaining where the uploaded file came from.
    force_degraded : bool
        When True, allow a ``degraded`` figure to be accepted with ``state="degraded"``.
    today : datetime.date, optional
        UTC date stamped on ``files.fetched``; defaults to today in UTC.
    inbox_root : pathlib.Path, optional
        When set, emit a complete ``inbox/lims/<batch_id>/`` batch directory.
    gcs_backend : GcsBackend, optional
        When set, upload the verified inbox batch directly to GCS with ``ifGenerationMatch=0``.
    batch_id : str, optional
        Explicit inbox batch ID; auto-generated when an inbox target is set and omitted.
    now : str, optional
        Explicit ISO-8601 UTC timestamp string; defaults to :func:`labpaper.paths.utc_stamp`.

    Returns
    -------
    UploadResult
        Summary of the stored file, satisfied logical items, superseded files, and batch path.

    Raises
    ------
    UploadRejectedError
        If the uploaded file fails verification or is degraded without ``force_degraded=True``.
    ValueError
        If ``kind`` is invalid, ``uploader`` is blank, or the filename is unsafe.
    """
    if kind not in FILE_KINDS:
        raise ValueError(f"invalid file kind {kind!r}; expected one of {FILE_KINDS}")
    actor = uploader.strip()
    if not actor:
        raise ValueError("uploader cannot be empty")
    if not file_path.is_file():
        raise UploadRejectedError(f"upload file does not exist: {file_path}", reason="missing_file")

    file_name = file_path.name
    if not safe_name(file_name):
        raise ValueError(f"unsafe upload filename: {file_name!r}")

    raw_bytes = file_path.read_bytes()
    ver = verify_asset(raw_bytes, file_name, kind)
    if ver.state == "lost":
        reason = ver.reason or "verification_failed"
        raise UploadRejectedError(
            f"upload rejected ({reason}): {file_name}",
            reason=reason,
        )
    if ver.state == "degraded" and not force_degraded:
        raise UploadRejectedError(
            f"degraded figure rejected without force_degraded=True: {file_name}",
            reason="degraded_figure",
        )

    key = (
        tables.resolve_key(paper_key) or normalize_paper_key(paper_key)
        if tables is not None
        else normalize_paper_key(paper_key)
    )
    accepted_state = ver.state
    upload_date = today if today is not None else dt.datetime.now(dt.UTC).date()
    ts = now or utc_stamp()
    emit_batch = inbox_root is not None or gcs_backend is not None
    resolved_batch_id = batch_id or (_new_batch_id() if emit_batch else None)
    clean_note = source_note.strip() or "human upload"

    if tables is not None:
        new_file_row = tables.write_file(
            key,
            kind,
            file_name,
            raw_bytes,
            tier="manual",
            state=accepted_state,
            source=HUMAN_UPLOAD_SOURCE,
            fetched=upload_date,
            width=ver.width,
            height=ver.height,
            effective_dpi=ver.effective_dpi,
            mime=ver.mime,
            note=clean_note,
            uploader=actor,
        )
    else:
        rel_path_calc = _canonical_rel_path(key, kind, file_name)
        new_file_row = whole_row(
            FILES,
            {
                "paper": key,
                "kind": kind,
                "name": file_name,
                "path": rel_path_calc,
                "size": len(raw_bytes),
                "md5": hashlib.md5(raw_bytes, usedforsecurity=False).hexdigest(),
                "tier": "manual",
                "state": accepted_state,
                "source": HUMAN_UPLOAD_SOURCE,
                "fetched": upload_date,
                "width": ver.width,
                "height": ver.height,
                "effective_dpi": ver.effective_dpi,
                "mime": ver.mime,
                "note": clean_note,
                "uploader": actor,
            },
        )
    rel_path = str(new_file_row["path"])
    md5_hex = str(new_file_row["md5"])
    byte_size = int(new_file_row["size"])

    delta_ops: list[DeltaOp] = [
        DeltaOp(
            op="upsert",
            table="files",
            role=LIMS_SITE,
            ts=ts,
            actor=actor,
            row=dict(new_file_row),
        )
    ]

    item_ids = list(dict.fromkeys(iid.strip() for iid in logical_item_ids if iid.strip()))
    existing_items = (
        {str(row["item_id"]): row for row in tables.items if row["paper"] == key}
        if tables is not None
        else {}
    )
    superseded: list[str] = []
    if tables is not None:
        prior_file_pairs = {
            (str(lnk["file_kind"]), str(lnk["file_name"]))
            for lnk in tables.item_files
            if lnk["paper"] == key and str(lnk["item_id"]) in set(item_ids)
        }
        for row in list(tables.files):
            if row["paper"] != key:
                continue
            pair = (str(row["kind"]), str(row["name"]))
            if pair in prior_file_pairs and pair != (kind, file_name):
                updated_old = {
                    **row,
                    "state": "superseded",
                    "superseded_by": file_name,
                }
                tables.put_file(updated_old)
                superseded.append(str(row["name"]))
                delta_ops.append(
                    DeltaOp(
                        op="upsert",
                        table="files",
                        role=LIMS_SITE,
                        ts=ts,
                        actor=actor,
                        row=dict(updated_old),
                    )
                )

    default_item_type = _DEFAULT_ITEM_TYPE_BY_KIND.get(kind, "supp_file")
    for item_id in item_ids:
        existing = existing_items.get(item_id)
        if existing is not None:
            item_row: dict[str, Any] = {
                **existing,
                "state": accepted_state,
                "href": existing.get("href") or file_name,
                "note": clean_note,
            }
        else:
            item_row = {
                "paper": key,
                "item_id": item_id,
                "item_type": default_item_type,
                "label": item_id,
                "caption": None,
                "state": accepted_state,
                "href": file_name,
                "discovered_from": HUMAN_UPLOAD_SOURCE,
                "note": clean_note,
            }
        if tables is not None:
            tables.put_item(item_row)
        delta_ops.append(
            DeltaOp(
                op="upsert",
                table="paper_items",
                role=LIMS_SITE,
                ts=ts,
                actor=actor,
                row=item_row,
            )
        )

        link_row: dict[str, Any] = {
            "paper": key,
            "item_id": item_id,
            "file_kind": kind,
            "file_name": file_name,
            "role": HUMAN_UPLOAD_SOURCE,
        }
        if tables is not None:
            tables.put_item_file(link_row)
        delta_ops.append(
            DeltaOp(
                op="upsert",
                table="paper_item_files",
                role=LIMS_SITE,
                ts=ts,
                actor=actor,
                row=link_row,
            )
        )

    audit_row: dict[str, Any] = {
        "timestamp": ts,
        "actor": actor,
        "role": LIMS_SITE,
        "site": LIMS_SITE,
        "batch_id": resolved_batch_id,
        "target_table": "files",
        "target_key": f"{key}:{kind}:{file_name}",
        "action": "ingest_upload",
        "detail_json": json.dumps(
            {
                "items": item_ids,
                "superseded": superseded,
                "state": accepted_state,
                "force_degraded": force_degraded,
                "note": clean_note,
            },
            sort_keys=True,
        ),
    }
    if tables is not None:
        tables.append_audit(audit_row)
    delta_ops.append(
        DeltaOp(
            op="append",
            table="curation_audit",
            role=LIMS_SITE,
            ts=ts,
            actor=actor,
            row=audit_row,
        )
    )

    batch_dir: Path | None = None
    if emit_batch:
        assert resolved_batch_id is not None
        payload_bytes = (
            zstandard.ZstdCompressor(level=ZSTD_LEVEL).compress(raw_bytes)
            if compressed(file_name)
            else raw_bytes
        )
        payloads = {rel_path: payload_bytes}
        if inbox_root is not None:
            base = inbox_root if inbox_root.name == "inbox" else inbox_root / "inbox"
            batch_dir = write_local_batch(
                base / LIMS_SITE / resolved_batch_id,
                LIMS_SITE,
                resolved_batch_id,
                delta_ops,
                payloads=payloads,
                role=LIMS_SITE,
                created_at=ts,
            )
        if gcs_backend is not None:
            upload_inbox_batch(
                gcs_backend,
                LIMS_SITE,
                resolved_batch_id,
                delta_ops,
                payloads=payloads,
                role=LIMS_SITE,
                created_at=ts,
            )

    return UploadResult(
        paper_key=key,
        rel_path=rel_path,
        file_name=file_name,
        kind=kind,
        state=accepted_state,
        md5=md5_hex,
        size=byte_size,
        satisfied_items=tuple(item_ids),
        superseded_files=tuple(superseded),
        batch_dir=batch_dir,
    )


#: Standalone Typer app exposing ``ingest-upload`` for mounting into ``labpaper.cli``.
upload_app = typer.Typer(
    help="Human upload ingestion commands.",
    no_args_is_help=True,
)


@upload_app.command("ingest-upload")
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
    bucket: Annotated[
        str | None,
        typer.Option("--bucket", help="GCS bucket for metadata-only inbox upload."),
    ] = None,
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional object prefix within the GCS bucket."),
    ] = "",
    credentials: Annotated[
        Path | None,
        typer.Option("--credentials", help="Service-account JSON key file for GCS."),
    ] = None,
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
            GoogleCloudStorageBackend(bucket, prefix=prefix, credentials_path=credentials)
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
