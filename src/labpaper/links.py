"""Narrow link-feed protocols decoupling ``labpaper`` from external record stores."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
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
