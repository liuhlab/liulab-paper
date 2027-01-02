"""Narrow link-feed protocols decoupling ``labpaper`` from external record stores."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Protocol, runtime_checkable


@runtime_checkable
class LinkFeed(Protocol):
    """Source of paper keys linked from an external record store (e.g. GEO/SRA)."""

    def version(self) -> str | None:
        """Return an identifier for the feed's current snapshot/build, or ``None``."""
        ...

    def linked_papers(self) -> dict[str, set[str]]:
        """Return ``{paper_key: {source, ...}}`` for all currently linked papers."""
        ...


@runtime_checkable
class AccessionLinkFeed(LinkFeed, Protocol):
    """Extended :class:`LinkFeed` supporting accession-to-paper joins."""

    def papers_for_accessions(
        self,
        accessions: Iterable[str],
    ) -> dict[str, dict[str, set[str]]]:
        """Map each matched accession to ``{paper_key: {source, ...}}``."""
        ...


class FakeLinkFeed:
    """In-memory adapter implementing :class:`LinkFeed` and :class:`AccessionLinkFeed`.

    Parameters
    ----------
    papers : mapping of str to iterable of str or None
        Direct mapping of paper key to provenance/link source strings.
    accessions : mapping of str to mapping of str to iterable of str or None
        Per-accession mapping ``{accession: {paper_key: [source, ...]}}``.
        Papers listed here are also unioned into :meth:`linked_papers`.
    version : str or None
        Snapshot/build version string returned by :meth:`version`.
    """

    def __init__(
        self,
        papers: Mapping[str, Iterable[str]] | None = None,
        *,
        accessions: Mapping[str, Mapping[str, Iterable[str]]] | None = None,
        version: str | None = "test-v1",
    ) -> None:
        self._version = version
        self._papers: dict[str, set[str]] = {
            key: set(sources) for key, sources in (papers or {}).items()
        }
        self._accessions: dict[str, dict[str, set[str]]] = {
            acc: {paper: set(sources) for paper, sources in mapping.items()}
            for acc, mapping in (accessions or {}).items()
        }

    def version(self) -> str | None:
        """Return the configured snapshot/build identifier."""
        return self._version

    def linked_papers(self) -> dict[str, set[str]]:
        """Return a fresh ``{paper_key: {source, ...}}`` merging direct and accession links."""
        merged: dict[str, set[str]] = {key: set(sources) for key, sources in self._papers.items()}
        for mapping in self._accessions.values():
            for paper, sources in mapping.items():
                merged.setdefault(paper, set()).update(sources)
        return merged

    def papers_for_accessions(
        self,
        accessions: Iterable[str],
    ) -> dict[str, dict[str, set[str]]]:
        """Return fresh ``{accession: {paper_key: {source, ...}}}`` for known accessions."""
        out: dict[str, dict[str, set[str]]] = {}
        for acc in accessions:
            mapping = self._accessions.get(acc)
            if mapping is not None:
                out[acc] = {paper: set(sources) for paper, sources in mapping.items()}
        return out


def _clean_values(raw: object) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        stripped = raw.strip()
        return [stripped] if stripped else []
    if isinstance(raw, Iterable):
        return [text for item in raw if (text := str(item).strip())]
    text = str(raw).strip()
    return [text] if text else []


def _split_multi_cell(cell: str, *, plural: bool) -> list[str]:
    stripped = cell.strip()
    if not stripped:
        return []
    if plural:
        return [part.strip() for part in stripped.replace(";", ",").split(",") if part.strip()]
    return [stripped]


def _detect_format(path: Path, text: str) -> str:
    suffix = path.suffix.lower()
    if suffix in {".jsonl", ".ndjson"}:
        return "jsonl"
    if suffix in {".tsv", ".tab", ".txt"}:
        return "tsv"
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        return "jsonl" if stripped.startswith("{") else "tsv"
    return "tsv"


class FileLinkFeed:
    """File-backed adapter implementing :class:`LinkFeed` and :class:`AccessionLinkFeed`.

    Reads ``(paper_key, source)`` pairs and optional accession links from a JSONL or TSV file
    with zero dependency on ``labdata``.

    Parameters
    ----------
    path : str or os.PathLike
        Path to a JSONL or TSV link file.
    version : str or None, optional
        Snapshot/build identifier returned by :meth:`version`; defaults to ``path.name``.
    fmt : str or None, optional
        Explicit format (``"jsonl"`` or ``"tsv"``); auto-detected from extension or content
        when omitted.

    Raises
    ------
    FileNotFoundError
        If ``path`` does not exist.
    ValueError
        If ``fmt`` is unsupported or a record is malformed.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        version: str | None = None,
        fmt: str | None = None,
    ) -> None:
        resolved = Path(path)
        if not resolved.is_file():
            raise FileNotFoundError(f"link feed file not found: {resolved}")
        self._path = resolved
        self._version = version if version is not None else resolved.name
        self._papers: dict[str, set[str]] = {}
        self._accessions: dict[str, dict[str, set[str]]] = {}

        text = resolved.read_text(encoding="utf-8")
        chosen = fmt.strip().lower() if fmt is not None else _detect_format(resolved, text)
        if chosen == "jsonl":
            self._load_jsonl(text)
        elif chosen == "tsv":
            self._load_tsv(text)
        else:
            raise ValueError(f"unsupported link feed format {fmt!r}; expected 'jsonl' or 'tsv'")

    def _record(
        self,
        paper: str,
        sources: list[str],
        accessions: list[str],
    ) -> None:
        effective_sources = set(sources) if sources else {"geo"}
        self._papers.setdefault(paper, set()).update(effective_sources)
        for acc in accessions:
            self._accessions.setdefault(acc, {}).setdefault(paper, set()).update(effective_sources)

    def _load_jsonl(self, text: str) -> None:
        for line_no, raw_line in enumerate(text.splitlines(), start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped)
            except ValueError as exc:
                raise ValueError(f"{self._path}:{line_no}: invalid JSON: {exc}") from exc
            if not isinstance(obj, Mapping):
                raise ValueError(f"{self._path}:{line_no}: expected JSON object")
            raw_key = obj.get("paper_key") or obj.get("paper") or obj.get("key")
            if not isinstance(raw_key, str) or not raw_key.strip():
                raise ValueError(f"{self._path}:{line_no}: missing non-empty 'paper_key'")
            sources = [*_clean_values(obj.get("source")), *_clean_values(obj.get("sources"))]
            accessions = [
                *_clean_values(obj.get("accession")),
                *_clean_values(obj.get("accessions")),
            ]
            self._record(raw_key.strip(), sources, accessions)

    def _load_tsv(self, text: str) -> None:
        header_cols: list[str] | None = None
        for line_no, raw_line in enumerate(text.splitlines(), start=1):
            stripped = raw_line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            parts = raw_line.rstrip("\r\n").split("\t")
            if header_cols is None:
                lowered = [col.strip().lower() for col in parts]
                if lowered and lowered[0] in {"paper_key", "paper", "key"}:
                    header_cols = lowered
                    continue
                header_cols = []

            if header_cols:
                row = {
                    col: (parts[idx].strip() if idx < len(parts) else "")
                    for idx, col in enumerate(header_cols)
                }
                paper = row.get("paper_key") or row.get("paper") or row.get("key") or ""
                if not paper:
                    raise ValueError(f"{self._path}:{line_no}: missing paper_key column value")
                sources = [
                    *_split_multi_cell(row.get("source", ""), plural=False),
                    *_split_multi_cell(row.get("sources", ""), plural=True),
                ]
                accessions = [
                    *_split_multi_cell(row.get("accession", ""), plural=False),
                    *_split_multi_cell(row.get("accessions", ""), plural=True),
                ]
                self._record(paper, sources, accessions)
            else:
                paper = parts[0].strip()
                if not paper:
                    raise ValueError(f"{self._path}:{line_no}: missing paper key in column 1")
                sources = _split_multi_cell(parts[1], plural=False) if len(parts) > 1 else []
                accessions = _split_multi_cell(parts[2], plural=False) if len(parts) > 2 else []
                self._record(paper, sources, accessions)

    def version(self) -> str | None:
        """Return the configured or file-derived snapshot identifier."""
        return self._version

    def linked_papers(self) -> dict[str, set[str]]:
        """Return a fresh ``{paper_key: {source, ...}}`` mapping loaded from the file."""
        return {key: set(sources) for key, sources in self._papers.items()}

    def papers_for_accessions(
        self,
        accessions: Iterable[str],
    ) -> dict[str, dict[str, set[str]]]:
        """Return fresh ``{accession: {paper_key: {source, ...}}}`` for matched accessions."""
        out: dict[str, dict[str, set[str]]] = {}
        for acc in accessions:
            mapping = self._accessions.get(acc)
            if mapping is not None:
                out[acc] = {paper: set(sources) for paper, sources in mapping.items()}
        return out
