"""Dependency-free citation exporter (BibTeX, RIS, CSL-JSON) over :class:`Paper` records."""

from __future__ import annotations

import datetime as dt
import json
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from labpaper.keys import is_local_key, paper_key
from labpaper.read.reader import Paper, PaperReader

#: Supported canonical citation export format identifiers.
CITATION_FORMATS: tuple[str, ...] = ("bibtex", "ris", "csl-json")

_MONTH_MACROS: tuple[str, ...] = (
    "",
    "jan",
    "feb",
    "mar",
    "apr",
    "may",
    "jun",
    "jul",
    "aug",
    "sep",
    "oct",
    "nov",
    "dec",
)

_TITLE_STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "as",
        "at",
        "by",
        "for",
        "from",
        "in",
        "into",
        "of",
        "on",
        "or",
        "the",
        "to",
        "with",
    }
)

_NAME_PARTICLES: frozenset[str] = frozenset(
    {
        "da",
        "das",
        "de",
        "del",
        "della",
        "den",
        "der",
        "di",
        "dos",
        "du",
        "la",
        "le",
        "st",
        "st.",
        "ten",
        "ter",
        "van",
        "von",
    }
)

_COLLECTIVE_WORDS: frozenset[str] = frozenset(
    {
        "academy",
        "association",
        "atlas",
        "biobank",
        "board",
        "center",
        "centre",
        "collaboration",
        "commission",
        "committee",
        "consortium",
        "council",
        "federation",
        "foundation",
        "group",
        "initiative",
        "institute",
        "lab",
        "laboratory",
        "network",
        "organisation",
        "organization",
        "panel",
        "program",
        "programme",
        "project",
        "registry",
        "society",
        "study",
        "team",
        "university",
    }
)

_BIBTEX_ESCAPE_MAP: dict[str, str] = {
    "\\": r"\textbackslash{}",
    "{": r"\{",
    "}": r"\}",
    "&": r"\&",
    "%": r"\%",
    "$": r"\$",
    "#": r"\#",
    "_": r"\_",
    "^": r"\textasciicircum{}",
    "~": r"\textasciitilde{}",
}

_BIBTEX_ESCAPE_RE = re.compile(r"[\\{}&%$#_^~]")
_WHITESPACE_RE = re.compile(r"\s+")
_WORD_RE = re.compile(r"[a-z0-9]+")


@dataclass(frozen=True, slots=True)
class _ParsedAuthor:
    family: str | None
    given: str | None
    literal: str | None


@dataclass(frozen=True, slots=True)
class _ResolvedFields:
    key: str
    title: str | None
    journal: str | None
    published: dt.date | None
    doi: str | None
    pmid: int | None
    pmcid: str | None
    url: str | None
    abstract: str | None
    authors: tuple[_ParsedAuthor, ...]
    publication_types: tuple[str, ...]
    tags: tuple[str, ...]
    is_local: bool


def _clean_line(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = _WHITESPACE_RE.sub(" ", value).strip()
    return cleaned or None


def _ascii_fold(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower()


def _parse_author_name(raw: str) -> _ParsedAuthor | None:
    cleaned = _clean_line(raw)
    if not cleaned:
        return None
    if "," in cleaned:
        family_part, given_part = cleaned.split(",", 1)
        family = family_part.strip()
        given = given_part.strip()
        if family and given:
            return _ParsedAuthor(family=family, given=given, literal=None)
        return _ParsedAuthor(family=None, given=None, literal=family or given)

    tokens = cleaned.split(" ")
    if len(tokens) == 1:
        return _ParsedAuthor(family=None, given=None, literal=cleaned)

    lower_words = {re.sub(r"[^a-z]", "", tok.lower()) for tok in tokens}
    if lower_words & _COLLECTIVE_WORDS:
        return _ParsedAuthor(family=None, given=None, literal=cleaned)

    if (
        tokens[-1].isalpha()
        and tokens[-1].isupper()
        and 1 <= len(tokens[-1]) <= 4
        and not tokens[0].isupper()
    ):
        return _ParsedAuthor(family=tokens[0], given=" ".join(tokens[1:]), literal=None)

    split_idx = len(tokens) - 1
    while split_idx > 1 and tokens[split_idx - 1].lower() in _NAME_PARTICLES:
        split_idx -= 1
    given = " ".join(tokens[:split_idx])
    family = " ".join(tokens[split_idx:])
    return _ParsedAuthor(family=family, given=given, literal=None)


def _resolve_fields(paper: Paper) -> _ResolvedFields:
    info = paper.info
    doi = _clean_line(paper.doi or (info.doi if info else None))
    pmid = paper.pmid if paper.pmid is not None else (info.pmid if info else None)
    pmcid = _clean_line(paper.pmcid or (info.pmcid if info else None))
    published = paper.published or (info.published if info else None)
    title = _clean_line(info.title) if info else None
    journal = _clean_line(info.journal) if info else None
    abstract = _clean_line(info.abstract) if info else None
    pub_types = tuple(pt.strip() for pt in (info.publication_types if info else ()) if pt.strip())
    authors = tuple(
        parsed
        for entry in (info.authors if info else ())
        if (parsed := _parse_author_name(entry.name)) is not None
    )
    if doi:
        url = f"https://doi.org/{doi}"
    elif pmid is not None:
        url = f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/"
    else:
        url = None
    return _ResolvedFields(
        key=paper.key,
        title=title,
        journal=journal,
        published=published,
        doi=doi,
        pmid=pmid,
        pmcid=pmcid,
        url=url,
        abstract=abstract,
        authors=authors,
        publication_types=pub_types,
        tags=tuple(t.strip() for t in paper.tags if t.strip()),
        is_local=is_local_key(paper.key),
    )


def _escape_bibtex_text(value: str) -> str:
    cleaned = _WHITESPACE_RE.sub(" ", value).strip()
    return _BIBTEX_ESCAPE_RE.sub(lambda m: _BIBTEX_ESCAPE_MAP[m.group(0)], cleaned)


def _escape_bibtex_verbatim(value: str) -> str:
    cleaned = _WHITESPACE_RE.sub(" ", value).strip()
    return cleaned.replace("{", r"\{").replace("}", r"\}")


def _bibtex_author(author: _ParsedAuthor) -> str:
    if author.literal is not None:
        return "{" + _escape_bibtex_text(author.literal) + "}"
    family = _escape_bibtex_text(author.family or "")
    given = _escape_bibtex_text(author.given or "")
    return f"{family}, {given}" if given else family


def _bibtex_entry_type(fields: _ResolvedFields) -> str:
    lower_types = {pt.lower() for pt in fields.publication_types}
    if lower_types & {"book-chapter", "book chapter", "chapter"}:
        return "incollection"
    if "book" in lower_types:
        return "book"
    if lower_types & {"conference-paper", "conference paper", "proceedings", "inproceedings"}:
        return "inproceedings"
    if "preprint" in lower_types or (fields.is_local and not fields.journal):
        return "unpublished"
    if fields.journal:
        return "article"
    return "misc"


def _index_to_alpha_suffix(index: int) -> str:
    """Convert 0 -> 'a', 1 -> 'b', ..., 25 -> 'z', 26 -> 'aa', ..."""
    chars: list[str] = []
    n = index
    while True:
        n, rem = divmod(n, 26)
        chars.append(chr(ord("a") + rem))
        if n == 0:
            break
        n -= 1
    return "".join(reversed(chars))


def _first_title_word(title: str | None) -> str:
    if not title:
        return ""
    words = _WORD_RE.findall(_ascii_fold(title))
    for word in words:
        if word not in _TITLE_STOPWORDS and len(word) >= 2:
            return word
    return words[0] if words else ""


def _base_citation_key(fields: _ResolvedFields) -> str:
    author_part = ""
    if fields.authors:
        first = fields.authors[0]
        raw_part = first.family or first.literal or ""
        author_part = "".join(_WORD_RE.findall(_ascii_fold(raw_part)))
    year_part = str(fields.published.year) if fields.published is not None else ""
    title_part = _first_title_word(fields.title)
    if author_part:
        base = f"{author_part}{year_part}{title_part}"
    elif title_part:
        base = f"{title_part}{year_part}"
    else:
        base = "".join(_WORD_RE.findall(_ascii_fold(fields.key)))
    return base or "paper"


def _allocate_citation_key(fields: _ResolvedFields, used: set[str]) -> str:
    base = _base_citation_key(fields)
    if base not in used:
        used.add(base)
        return base
    suffix_idx = 0
    while True:
        candidate = f"{base}{_index_to_alpha_suffix(suffix_idx)}"
        if candidate not in used:
            used.add(candidate)
            return candidate
        suffix_idx += 1


def _coerce_papers(papers: Paper | Iterable[Paper]) -> list[Paper]:
    if isinstance(papers, Paper):
        return [papers]
    return list(papers)


def _format_bibtex_entry(fields: _ResolvedFields, cite_key: str) -> str:
    entry_type = _bibtex_entry_type(fields)
    lines: list[str] = []
    if fields.authors:
        author_str = " and ".join(_bibtex_author(a) for a in fields.authors)
        lines.append(f"  author = {{{author_str}}}")
    if fields.title:
        lines.append(f"  title = {{{_escape_bibtex_text(fields.title)}}}")
    if fields.journal:
        venue_field = "booktitle" if entry_type in {"inproceedings", "incollection"} else "journal"
        lines.append(f"  {venue_field} = {{{_escape_bibtex_text(fields.journal)}}}")
    if fields.published is not None:
        lines.append(f"  year = {{{fields.published.year}}}")
        month_macro = _MONTH_MACROS[fields.published.month]
        if month_macro:
            lines.append(f"  month = {month_macro}")
    if fields.doi:
        lines.append(f"  doi = {{{_escape_bibtex_verbatim(fields.doi)}}}")
    if fields.pmid is not None:
        lines.append(f"  pmid = {{{fields.pmid}}}")
    if fields.pmcid:
        lines.append(f"  pmcid = {{{_escape_bibtex_verbatim(fields.pmcid)}}}")
    if fields.url:
        lines.append(f"  url = {{{_escape_bibtex_verbatim(fields.url)}}}")
    if fields.abstract:
        lines.append(f"  abstract = {{{_escape_bibtex_text(fields.abstract)}}}")
    if fields.tags:
        kw = ", ".join(_escape_bibtex_text(t) for t in fields.tags)
        lines.append(f"  keywords = {{{kw}}}")
    if fields.is_local and not fields.doi and fields.pmid is None:
        lines.append(f"  note = {{Unpublished manuscript ({_escape_bibtex_text(fields.key)})}}")

    if not lines:
        return f"@{entry_type}{{{cite_key},\n}}"
    body = ",\n".join(lines)
    return f"@{entry_type}{{{cite_key},\n{body}\n}}"


def export_bibtex(papers: Paper | Iterable[Paper]) -> str:
    """Export one or more :class:`Paper` records as deterministic BibTeX (``.bib``).

    Parameters
    ----------
    papers : Paper or iterable of Paper
        Paper record(s) to format.

    Returns
    -------
    str
        Formatted BibTeX text ending with a newline, or ``""`` when ``papers`` is empty.
    """
    items = _coerce_papers(papers)
    if not items:
        return ""
    used_keys: set[str] = set()
    entries = [
        _format_bibtex_entry(fields, _allocate_citation_key(fields, used_keys))
        for fields in (_resolve_fields(p) for p in items)
    ]
    return "\n\n".join(entries) + "\n"


def _ris_type(fields: _ResolvedFields) -> str:
    lower_types = {pt.lower() for pt in fields.publication_types}
    if lower_types & {"book-chapter", "book chapter", "chapter"}:
        return "CHAP"
    if "book" in lower_types:
        return "BOOK"
    if lower_types & {"conference-paper", "conference paper", "proceedings", "inproceedings"}:
        return "CONF"
    if "preprint" in lower_types or (fields.is_local and not fields.journal):
        return "UNPB"
    if fields.journal:
        return "JOUR"
    return "GEN"


def _ris_author(author: _ParsedAuthor) -> str:
    if author.literal is not None:
        return author.literal
    if author.given:
        return f"{author.family}, {author.given}"
    return author.family or ""


def _format_ris_entry(fields: _ResolvedFields) -> str:
    ris_type = _ris_type(fields)
    lines: list[str] = [f"TY  - {ris_type}", f"ID  - {fields.key}"]
    if fields.title:
        lines.append(f"TI  - {fields.title}")
    for author in fields.authors:
        formatted = _ris_author(author)
        if formatted:
            lines.append(f"AU  - {formatted}")
    if fields.journal:
        tag = "JO" if ris_type == "JOUR" else "T2"
        lines.append(f"{tag}  - {fields.journal}")
    if fields.published is not None:
        lines.append(f"PY  - {fields.published.year}")
        lines.append(
            f"DA  - {fields.published.year:04d}/{fields.published.month:02d}/{fields.published.day:02d}/"
        )
    if fields.doi:
        lines.append(f"DO  - {fields.doi}")
    if fields.pmid is not None:
        lines.append(f"AN  - {fields.pmid}")
    if fields.pmcid:
        lines.append(f"C2  - {fields.pmcid}")
    if fields.url:
        lines.append(f"UR  - {fields.url}")
    if fields.abstract:
        lines.append(f"AB  - {fields.abstract}")
    for keyword in fields.tags:
        lines.append(f"KW  - {keyword}")
    if fields.is_local and not fields.doi and fields.pmid is None:
        lines.append(f"N1  - Unpublished manuscript ({fields.key})")
    lines.append("ER  - ")
    return "\n".join(lines)


def export_ris(papers: Paper | Iterable[Paper]) -> str:
    """Export one or more :class:`Paper` records in RIS (``.ris``) format.

    Parameters
    ----------
    papers : Paper or iterable of Paper
        Paper record(s) to format.

    Returns
    -------
    str
        Formatted RIS text ending with a newline, or ``""`` when ``papers`` is empty.
    """
    items = _coerce_papers(papers)
    if not items:
        return ""
    entries = [_format_ris_entry(_resolve_fields(p)) for p in items]
    return "\n\n".join(entries) + "\n"


def _csl_type(fields: _ResolvedFields) -> str:
    lower_types = {pt.lower() for pt in fields.publication_types}
    if lower_types & {"book-chapter", "book chapter", "chapter"}:
        return "chapter"
    if "book" in lower_types:
        return "book"
    if lower_types & {"conference-paper", "conference paper", "proceedings", "inproceedings"}:
        return "paper-conference"
    if "preprint" in lower_types or (fields.is_local and not fields.journal):
        return "manuscript"
    if fields.journal or (lower_types & {"journal article", "article", "review"}):
        return "article-journal"
    return "article"


def _csl_author(author: _ParsedAuthor) -> dict[str, str]:
    if author.literal is not None:
        return {"literal": author.literal}
    entry: dict[str, str] = {}
    if author.family:
        entry["family"] = author.family
    if author.given:
        entry["given"] = author.given
    return entry


def _format_csl_item(fields: _ResolvedFields) -> dict[str, Any]:
    item: dict[str, Any] = {
        "id": fields.key,
        "type": _csl_type(fields),
    }
    if fields.title:
        item["title"] = fields.title
    if fields.authors:
        item["author"] = [_csl_author(a) for a in fields.authors]
    if fields.journal:
        item["container-title"] = fields.journal
    if fields.published is not None:
        item["issued"] = {
            "date-parts": [[fields.published.year, fields.published.month, fields.published.day]]
        }
    if fields.doi:
        item["DOI"] = fields.doi
    if fields.pmid is not None:
        item["PMID"] = str(fields.pmid)
    if fields.pmcid:
        item["PMCID"] = fields.pmcid
    if fields.url:
        item["URL"] = fields.url
    if fields.abstract:
        item["abstract"] = fields.abstract
    if fields.tags:
        item["keyword"] = ", ".join(fields.tags)
    return item


def to_csl_json(papers: Paper | Iterable[Paper]) -> list[dict[str, Any]]:
    """Convert one or more :class:`Paper` records to CSL-JSON item dictionaries.

    Parameters
    ----------
    papers : Paper or iterable of Paper
        Paper record(s) to convert.

    Returns
    -------
    list of dict
        CSL-JSON item objects ready for serialization or programmatic use.
    """
    return [_format_csl_item(_resolve_fields(p)) for p in _coerce_papers(papers)]


def export_csl_json(papers: Paper | Iterable[Paper], *, indent: int | None = 2) -> str:
    """Export one or more :class:`Paper` records as a CSL-JSON document string.

    Parameters
    ----------
    papers : Paper or iterable of Paper
        Paper record(s) to format.
    indent : int or None
        JSON indentation level (default ``2``; pass ``None`` for compact JSON).

    Returns
    -------
    str
        UTF-8 JSON array string ending with a newline.
    """
    items = to_csl_json(papers)
    return json.dumps(items, indent=indent, ensure_ascii=False) + "\n"


def normalize_format(fmt: str) -> str:
    """Normalize and validate a citation export format name.

    Parameters
    ----------
    fmt : str
        Format identifier (``"bibtex"``, ``"ris"``, or ``"csl-json"``).

    Returns
    -------
    str
        Canonical lowercase format string.

    Raises
    ------
    ValueError
        If ``fmt`` is not a supported citation format.
    """
    cleaned = fmt.strip().lower()
    if cleaned not in CITATION_FORMATS:
        allowed = ", ".join(CITATION_FORMATS)
        raise ValueError(f"unsupported citation format {fmt!r}; expected one of: {allowed}")
    return cleaned


def _matches_filters(
    paper: Paper,
    *,
    collection: str | None = None,
    tag: str | None = None,
    starred: bool | None = None,
) -> bool:
    if starred is not None and paper.starred is not starred:
        return False
    if collection is not None:
        col_norm = collection.strip().lower()
        if not col_norm or not any(c.lower() == col_norm for c in paper.collections):
            return False
    if tag is not None:
        tag_norm = tag.strip().lower()
        if not tag_norm or not any(t.lower() == tag_norm for t in paper.tags):
            return False
    return True


def select_papers(
    reader: PaperReader,
    *,
    keys: Iterable[str] | None = None,
    collection: str | None = None,
    tag: str | None = None,
    starred: bool | None = None,
) -> list[Paper]:
    """Select papers from ``reader`` by explicit keys and/or curation filters.

    When ``keys`` is given, each key is resolved through :meth:`PaperReader.paper` (supporting
    PMIDs, DOIs, alias DOIs, rekeyed keys, and ``local:`` keys), deduplicated by canonical key
    in caller order, and narrowed by any supplied ``collection``, ``tag``, or ``starred`` filter.
    When ``keys`` is ``None``, delegates directly to :meth:`PaperReader.list_papers`.
    """
    if keys is None:
        return reader.list_papers(collection=collection, tag=tag, starred=starred)
    selected: list[Paper] = []
    seen: set[str] = set()
    for raw_key in keys:
        found = reader.paper(raw_key)
        if found is None or found.key in seen:
            continue
        seen.add(found.key)
        if _matches_filters(found, collection=collection, tag=tag, starred=starred):
            selected.append(found)
    return selected


def export_citations(
    papers: Paper | Iterable[Paper] | PaperReader,
    *,
    fmt: str = "bibtex",
    keys: Iterable[str] | None = None,
    collection: str | None = None,
    tag: str | None = None,
    starred: bool | None = None,
) -> str:
    """Export papers in the requested citation format.

    Parameters
    ----------
    papers : Paper, iterable of Paper, or PaperReader
        Papers or reader to export.
    fmt : str
        One of ``"bibtex"``, ``"ris"``, or ``"csl-json"``.
    keys : iterable of str, optional
        Optional explicit paper keys to select (resolved via ``PaperReader`` or matched against
        canonical key / DOI / alias DOIs for in-memory ``Paper`` iterables).
    collection : str, optional
        Optional case-insensitive curation collection filter.
    tag : str, optional
        Optional case-insensitive curation tag filter.
    starred : bool, optional
        Optional shared-star filter (``True`` for starred only, ``False`` for unstarred only).

    Returns
    -------
    str
        Formatted citation document.
    """
    canonical_fmt = normalize_format(fmt)
    if isinstance(papers, PaperReader):
        resolved = select_papers(
            papers,
            keys=keys,
            collection=collection,
            tag=tag,
            starred=starred,
        )
    else:
        items = _coerce_papers(papers)
        if keys is not None:
            wanted = {paper_key(k) for k in keys}
            items = [
                p
                for p in items
                if p.key in wanted
                or (p.doi is not None and p.doi in wanted)
                or any(alias in wanted for alias in p.other_dois)
            ]
        resolved = [
            p for p in items if _matches_filters(p, collection=collection, tag=tag, starred=starred)
        ]

    if canonical_fmt == "bibtex":
        return export_bibtex(resolved)
    if canonical_fmt == "ris":
        return export_ris(resolved)
    return export_csl_json(resolved)


__all__ = [
    "CITATION_FORMATS",
    "export_bibtex",
    "export_citations",
    "export_csl_json",
    "export_ris",
    "normalize_format",
    "select_papers",
    "to_csl_json",
]
