"""Public zero-network test store builder for ``labpaper``, ``seqforge``, and ``liulab-lims``."""

from __future__ import annotations

import datetime as dt
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper.keys import is_local_key, norm_doi, paper_key
from labpaper.store.layout import MARKER, init_store
from labpaper.store.release import NON_GEO_SOURCES
from labpaper.store.tables import PaperTables


@dataclass(frozen=True, slots=True)
class TinyFile:
    """One paper file to write into a test store built by :func:`build_tiny_store`."""

    kind: str
    name: str
    content: bytes
    tier: str = "pmc"
    state: str = "held"
    label: str | None = None
    caption: str | None = None
    source: str | None = None


@dataclass(frozen=True, slots=True)
class TinyPaper:
    """One paper record and its optional files for :func:`build_tiny_store`."""

    key: str
    title: str = ""
    journal: str = ""
    published: dt.date | None = None
    doi: str | None = None
    other_dois: tuple[str, ...] = ()
    pmcid: str | None = None
    openalex: str | None = None
    abstract: str = ""
    authors: tuple[dict[str, Any], ...] = ()
    publication_type: tuple[str, ...] = ("Journal Article",)
    status: str = "fetched"
    reason: str | None = None
    priority: bool = False
    files: tuple[TinyFile, ...] = ()
    sources: tuple[tuple[str, str], ...] = ()


def build_tiny_store(
    root: str | os.PathLike[str],
    papers: Iterable[TinyPaper] = (),
    *,
    today: dt.date | None = None,
    release_id: str = "tiny-0001",
    curated_authors: Iterable[Mapping[str, Any]] = (),
    curation_notes: Iterable[Mapping[str, Any]] = (),
    build_sqlite: bool = True,
) -> Path:
    """Build a self-contained temporary store with real immutable releases and paper files.

    Writes directly through :class:`labpaper.store.tables.PaperTables` without touching any
    per-user configuration or XDG pointer file.

    Parameters
    ----------
    root : str or os.PathLike
        Target store root directory; initialized if missing.
    papers : iterable of TinyPaper
        Papers and attached files to populate into the store.
    today : datetime.date, optional
        Commit date used for ``added`` and ``fetched`` timestamps (defaults to UTC today).
    release_id : str
        Immutable release identifier to commit.
    curated_authors : iterable of mapping, optional
        Optional rows for ``curated_authors``.
    curation_notes : iterable of mapping, optional
        Optional rows for ``curation_notes``.
    build_sqlite : bool
        When True (default), also build ``catalog.sqlite`` inside the release directory and
        record its path in ``current/head.json``.

    Returns
    -------
    pathlib.Path
        Absolute path to the populated store root.
    """
    store_root = Path(root).expanduser().absolute()
    if not (store_root / MARKER).is_file():
        init_store(store_root, write_pointer=False)

    day = today or dt.datetime.now(dt.UTC).date()
    tables = PaperTables.load(store_root, day)

    for item in papers:
        key = paper_key(item.key)
        pmid = int(key) if key.isdigit() else None
        is_doi = not key.isdigit() and not is_local_key(key)
        primary_doi = norm_doi(item.doi) if item.doi else (key if is_doi else None)
        other_dois = sorted({norm_doi(d) for d in item.other_dois} - {primary_doi}) or None

        xml_tier = next((f.tier for f in item.files if f.kind == "xml"), None)
        pdf_tier = next((f.tier for f in item.files if f.kind == "pdf"), None)

        tables.put_paper(
            {
                "paper": key,
                "pmid": pmid,
                "pmcid": item.pmcid,
                "doi": primary_doi,
                "other_dois": other_dois,
                "openalex": item.openalex,
                "published": item.published,
                "status": item.status,
                "reason": item.reason,
                "xml_tier": xml_tier,
                "pdf_tier": pdf_tier,
                "added": day,
                "looked_up": day,
                "priority": item.priority,
            }
        )
        tables.put_info(
            {
                "paper": key,
                "pmid": pmid,
                "pmcid": item.pmcid,
                "doi": primary_doi,
                "title": item.title or None,
                "journal": item.journal or None,
                "published": item.published,
                "authors": list(item.authors) if item.authors else None,
                "abstract": item.abstract or None,
                "publication_type": list(item.publication_type) if item.publication_type else None,
            }
        )
        has_non_geo = False
        for src_type, src_id in item.sources:
            if src_type in NON_GEO_SOURCES:
                has_non_geo = True
            tables.put_source(
                {
                    "paper": key,
                    "source_type": src_type,
                    "source_id": src_id,
                    "active": True,
                    "added": day,
                }
            )
        if item.priority and not has_non_geo:
            tables.put_source(
                {
                    "paper": key,
                    "source_type": "lab_curated",
                    "source_id": "tiny",
                    "active": True,
                    "added": day,
                }
            )
        for file_spec in item.files:
            tables.write_file(
                key,
                file_spec.kind,
                file_spec.name,
                file_spec.content,
                tier=file_spec.tier,
                state=file_spec.state,
                source=file_spec.source or file_spec.tier,
                label=file_spec.label,
                caption=file_spec.caption,
                fetched=day,
            )

    for author_row in curated_authors:
        tables.put_curated_author(author_row)
    for note_row in curation_notes:
        tables.put_curation_note(note_row)

    tables.save(day, release_id=release_id, build_catalog=build_sqlite)
    return store_root
