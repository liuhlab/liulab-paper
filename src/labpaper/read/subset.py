"""Portable selective subset export cut to a caller-supplied list of paper keys."""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa

from labpaper.errors import StoreCorruptError
from labpaper.store.layout import (
    CURRENT_HEAD,
    MARKER,
    RELEASES,
    atomic_copy,
    init_store,
    read_marker,
    resolve_papers_path,
    validate_papers_relpath,
)
from labpaper.store.release import (
    current_release_id,
    new_release_id,
    release_dir,
    resolve_paper_keys,
    stage_release,
    write_head,
)
from labpaper.store.schemas import (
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
    PAPER_REKEYS,
    PAPER_SOURCES,
    PAPERS,
    TableSpec,
    read_table,
)


def _validate_and_resolve_file(source_root: Path, raw_path: str) -> tuple[Path, Path]:
    try:
        rel = Path(validate_papers_relpath(raw_path))
        src_file = resolve_papers_path(source_root, raw_path)
    except ValueError as exc:
        raise StoreCorruptError(str(exc)) from exc
    if not src_file.is_file():
        raise StoreCorruptError(f"referenced paper file is missing: {raw_path!r}")
    return rel, src_file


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
        When True (default), also build ``catalog.sqlite`` inside the exported release and
        record its path in ``current/head.json``.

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
    all_rekeys = _read(PAPER_REKEYS)
    rekey_map = {str(r["old_key"]): str(r["new_key"]) for r in all_rekeys}
    selected = resolve_paper_keys(keys, all_papers)

    def _rekey_final(old_key: str) -> str:
        cur = old_key
        visited = {cur}
        while cur in rekey_map:
            nxt = rekey_map[cur]
            if nxt in visited:
                break
            visited.add(nxt)
            cur = nxt
        return cur

    sub_rekeys = [
        r
        for r in all_rekeys
        if str(r["old_key"]) in selected
        or str(r["new_key"]) in selected
        or _rekey_final(str(r["old_key"])) in selected
    ]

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
    files_to_copy: list[tuple[Path, Path]] = []
    for row in sub_files:
        raw_path = row.get("path")
        if raw_path:
            files_to_copy.append(_validate_and_resolve_file(src_root, str(raw_path)))

    if not (dst_root / MARKER).is_file():
        init_store(dst_root, write_pointer=False)

    for rel, src_file in files_to_copy:
        atomic_copy(src_file, dst_root / rel)

    table_rows: dict[str, list[dict[str, Any]]] = {
        PAPERS.name: sub_papers,
        PAPER_INFO.name: sub_info,
        FILES.name: sub_files,
        PAPER_ITEMS.name: sub_items,
        PAPER_ITEM_FILES.name: sub_item_files,
        PAPER_SOURCES.name: sub_sources,
        AUTHORS_T1.name: sub_authors_t1,
        PAPER_AUTHORS.name: sub_paper_authors,
        CURATED_AUTHORS.name: sub_curated_authors,
        CURATED_AUTHOR_LINKS.name: sub_t2_links,
        CURATION_NOTES.name: sub_notes,
        CURATION_AUDIT.name: sub_audit,
        PAPER_REKEYS.name: sub_rekeys,
        ATTEMPTS.name: sub_attempts,
    }

    new_rel = new_release_id(prefix="subset")
    prev_rel = current_release_id(dst_root)
    stage_dir = dst_root / RELEASES / f".{new_rel}.{os.getpid()}.stage"
    target_rdir = release_dir(dst_root, new_rel)
    shutil.rmtree(stage_dir, ignore_errors=True)
    try:
        staged = stage_release(
            stage_dir,
            new_rel,
            table_rows,
            previous_release_id=prev_rel,
            include_attempts=True,
            build_catalog=build_sqlite,
        )
        stage_dir.replace(target_rdir)
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)

    write_head(dst_root, staged.head)
    return new_rel
