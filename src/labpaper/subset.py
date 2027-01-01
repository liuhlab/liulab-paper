"""Portable selective subset export cut to a caller-supplied list of paper keys."""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from labpaper.catalog import build_catalog
from labpaper.errors import StoreCorruptError
from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.paths import (
    CURRENT_HEAD,
    MARKER,
    RELEASES,
    init_store,
    read_marker,
    temp_beside,
    utc_stamp,
    write_atomic,
)
from labpaper.paths import PAPERS as PAPERS_DIR
from labpaper.schemas import (
    ATTEMPTS,
    AUTHORS_T1,
    CURATED_AUTHOR_LINKS,
    CURATED_AUTHORS,
    CURATION_AUDIT,
    CURATION_NOTES,
    FILES,
    MANIFEST,
    PAPER_AUTHORS,
    PAPER_INFO,
    PAPER_ITEM_FILES,
    PAPER_ITEMS,
    PAPER_SOURCES,
    PAPERS,
    RELEASE_DATA_TABLES,
    TableSpec,
    read_table,
    write_table,
    write_table_with_digest,
)
from labpaper.tables import current_release_id, release_dir


def _new_subset_release_id() -> str:
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"subset-{stamp}-{os.urandom(3).hex()}"


def _validate_and_resolve_file(
    source_root: Path, papers_root: Path, raw_path: str
) -> tuple[Path, Path]:
    if not raw_path or "\\" in raw_path or "\x00" in raw_path:
        raise StoreCorruptError(f"invalid file path in store: {raw_path!r}")
    rel = Path(raw_path)
    if rel.is_absolute() or ".." in rel.parts or len(rel.parts) < 2 or rel.parts[0] != PAPERS_DIR:
        raise StoreCorruptError(f"file path escapes {PAPERS_DIR}/: {raw_path!r}")
    src_file = source_root / rel
    resolved = src_file.resolve()
    if not resolved.is_relative_to(papers_root):
        raise StoreCorruptError(f"file path escapes {PAPERS_DIR}/: {raw_path!r}")
    if not src_file.is_file():
        raise StoreCorruptError(f"referenced paper file is missing: {raw_path!r}")
    return rel, src_file


def _copy_atomic(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(dst, "copy")
    try:
        shutil.copy2(src, tmp)
        tmp.replace(dst)
    finally:
        tmp.unlink(missing_ok=True)


def _status_tallies(papers_rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {}
    for row in papers_rows:
        status = str(row.get("status") or "")
        reason = str(row.get("reason") or "")
        bucket = counts.setdefault(status, {})
        bucket[reason] = bucket.get(reason, 0) + 1
    return {s: dict(sorted(r.items())) for s, r in sorted(counts.items())}


def export_subset(
    source_root: Path,
    target_root: Path,
    keys: Iterable[str],
    *,
    release_id: str | None = None,
    build_sqlite: bool = True,
) -> str:
    """Export a self-contained portable store cut to a caller-supplied list of paper keys.

    Resolves PMIDs, DOIs, alias DOIs (``other_dois``), and ``local:<ulid>`` keys against an
    immutable release of ``source_root``, verifies every referenced file stays strictly inside
    ``papers/``, strips account/remote secrets from ``labpaper.toml`` and ``attempts``, and
    commits a new immutable release under ``target_root``.

    Parameters
    ----------
    source_root : pathlib.Path
        Existing source ``labpaper`` store root.
    target_root : pathlib.Path
        Destination portable store root (initialized if absent).
    keys : iterable of str
        Paper keys (PMIDs, DOIs, alias DOIs, or ``local:<ulid>``) to include.
    release_id : str, optional
        Specific immutable source release ID to read (defaults to active ``current/head.json``).
    build_sqlite : bool
        When True (default), also build ``catalog.sqlite`` inside the exported release.

    Returns
    -------
    str
        Newly created immutable ``release_id`` in ``target_root``.

    Raises
    ------
    NotAStoreError
        If ``source_root`` is not an initialized ``labpaper`` store.
    StoreCorruptError
        If the source release is missing/unreadable or any file path escapes ``papers/``.
    InvalidKeyError
        If any entry in ``keys`` cannot be normalized as a valid paper key.
    """
    src_root = Path(source_root).expanduser().absolute()
    dst_root = Path(target_root).expanduser().absolute()
    read_marker(src_root)

    src_release_id = release_id if release_id is not None else current_release_id(src_root)
    if src_release_id is None:
        raise StoreCorruptError(f"{src_root} has no active release in {CURRENT_HEAD}")
    src_rdir = release_dir(src_root, src_release_id)
    if not src_rdir.is_dir() or not MANIFEST.path(src_rdir).is_file():
        raise StoreCorruptError(
            f"release {src_release_id!r} at {src_rdir} is incomplete or missing manifest"
        )

    def _read(spec: TableSpec) -> list[dict[str, Any]]:
        try:
            return read_table(src_rdir, spec)
        except (pa.ArrowInvalid, OSError) as exc:
            raise StoreCorruptError(
                f"failed reading {spec.name}.parquet from {src_rdir}: {exc}"
            ) from exc

    all_papers = _read(PAPERS)
    papers_by_key = {str(r["paper"]): r for r in all_papers}
    doi_index: dict[str, str] = {}
    for pkey, row in papers_by_key.items():
        primary = row.get("doi")
        if primary:
            doi_index.setdefault(norm_doi(str(primary)), pkey)
        for alias in row.get("other_dois") or ():
            if alias:
                doi_index.setdefault(norm_doi(str(alias)), pkey)

    selected: set[str] = set()
    for raw in keys:
        norm = paper_key(raw)
        if norm in papers_by_key:
            selected.add(norm)
        elif not norm.isdigit() and not is_local_key(norm):
            resolved = doi_index.get(norm)
            if resolved is not None:
                selected.add(resolved)

    sub_papers = [r for r in all_papers if str(r["paper"]) in selected]
    sub_info = [r for r in _read(PAPER_INFO) if str(r["paper"]) in selected]
    sub_files = [r for r in _read(FILES) if str(r["paper"]) in selected]
    sub_items = [r for r in _read(PAPER_ITEMS) if str(r["paper"]) in selected]
    sub_item_files = [r for r in _read(PAPER_ITEM_FILES) if str(r["paper"]) in selected]
    sub_sources = [r for r in _read(PAPER_SOURCES) if str(r["paper"]) in selected]
    sub_paper_authors = [r for r in _read(PAPER_AUTHORS) if str(r["paper"]) in selected]
    sub_notes = [r for r in _read(CURATION_NOTES) if str(r["paper"]) in selected]

    t1_keys = {str(r["author_key"]) for r in sub_paper_authors if r.get("author_key")}
    sub_authors_t1 = [r for r in _read(AUTHORS_T1) if str(r["author_key"]) in t1_keys]

    selected_oa = {str(r["openalex"]) for r in sub_papers if r.get("openalex")}
    source_t2_ids = {
        str(r["source_id"]) for r in sub_sources if r.get("source_type") == "tier2_author"
    }
    all_t2_links = _read(CURATED_AUTHOR_LINKS)
    sub_t2_links = [
        r
        for r in all_t2_links
        if str(r["author_id"]) in source_t2_ids
        or str(r["target_id"]) in selected
        or str(r["target_id"]) in selected_oa
    ]
    t2_author_ids = source_t2_ids | {str(r["author_id"]) for r in sub_t2_links}
    sub_curated_authors = [
        r for r in _read(CURATED_AUTHORS) if str(r["author_id"]) in t2_author_ids
    ]

    sub_audit = [
        r
        for r in _read(CURATION_AUDIT)
        if str(r["target_key"]) in selected
        or any(str(r["target_key"]).startswith((f"{k}:", f"{k}/")) for k in selected)
    ]

    sub_attempts = [{**r, "account": None} for r in _read(ATTEMPTS) if str(r["paper"]) in selected]

    # Validate every referenced file path BEFORE creating or modifying target_root.
    papers_root = (src_root / PAPERS_DIR).resolve()
    files_to_copy: list[tuple[Path, Path]] = []
    for row in sub_files:
        raw_path = row.get("path")
        if raw_path:
            files_to_copy.append(_validate_and_resolve_file(src_root, papers_root, str(raw_path)))

    if not (dst_root / MARKER).is_file():
        init_store(dst_root, write_pointer=False)

    for rel, src_file in files_to_copy:
        _copy_atomic(src_file, dst_root / rel)

    new_rel = _new_subset_release_id()
    prev_rel = current_release_id(dst_root)
    stage_dir = dst_root / RELEASES / f".{new_rel}.{os.getpid()}.stage"
    target_rdir = release_dir(dst_root, new_rel)
    shutil.rmtree(stage_dir, ignore_errors=True)
    stage_dir.mkdir(parents=True, exist_ok=True)

    table_payloads: list[tuple[TableSpec, list[dict[str, Any]]]] = [
        (PAPERS, sub_papers),
        (PAPER_INFO, sub_info),
        (FILES, sub_files),
        (PAPER_ITEMS, sub_items),
        (PAPER_ITEM_FILES, sub_item_files),
        (PAPER_SOURCES, sub_sources),
        (AUTHORS_T1, sub_authors_t1),
        (PAPER_AUTHORS, sub_paper_authors),
        (CURATED_AUTHORS, sub_curated_authors),
        (CURATED_AUTHOR_LINKS, sub_t2_links),
        (CURATION_NOTES, sub_notes),
        (CURATION_AUDIT, sub_audit),
        (ATTEMPTS, sub_attempts),
    ]
    data_names = {spec.name for spec in RELEASE_DATA_TABLES}

    try:
        manifest_rows: list[dict[str, Any]] = []
        for spec, rows in table_payloads:
            written, byte_size, digest = write_table_with_digest(
                stage_dir, spec, rows, atomic=False
            )
            if spec.name in data_names:
                manifest_rows.append(
                    {
                        "table": spec.name,
                        "filename": written.name,
                        "rows": len(rows),
                        "bytes": byte_size,
                        "sha256": digest,
                    }
                )
        write_table(stage_dir, MANIFEST, manifest_rows, atomic=False)
        stage_dir.replace(target_rdir)
        if build_sqlite:
            build_catalog(target_rdir)
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)

    head_payload = {
        "release_id": new_rel,
        "previous_release_id": prev_rel,
        "created_at": utc_stamp(),
        "counts": _status_tallies(sub_papers),
        "manifest": f"{RELEASES}/{new_rel}/{MANIFEST.name}.parquet",
    }
    write_atomic(dst_root / CURRENT_HEAD, json.dumps(head_payload, indent=2, sort_keys=True) + "\n")
    return new_rel
