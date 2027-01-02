"""Structured full-text section extraction from JATS XML and optional PDF fallback."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET

from labpaper.errors import PdfDependencyError as PdfDependencyError

#: JATS elements stripped from extracted full-text sections.
_STRIP_TAGS: frozenset[str] = frozenset({"back", "ref-list", "ack", "fn-group"})

#: Matches a JATS/XML DOCTYPE declaration, including optional ``[...]`` internal DTD subsets.
_DOCTYPE_RE = re.compile(r"<!DOCTYPE\b(?:\[[^\]]*\]|[^>])*>", re.IGNORECASE)

#: Reference-section headings stripped when encountered in the second half of a PDF.
_PDF_REF_HEADING_RE = re.compile(
    r"(?:^|\n)[ \t]*(?:References|REFERENCES|Literature[ \t]+Cited|Bibliography)[ \t]*(?:\n|$)",
    re.IGNORECASE,
)


def _local_tag(tag: object) -> str:
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _norm_ws(text: str) -> str:
    return " ".join(text.split())


def _collect_text(element: ET.Element, *, skip_first_title: bool = False) -> str:
    parts: list[str] = []
    skipped_title = False

    def _walk(node: ET.Element) -> None:
        nonlocal skipped_title
        tag = _local_tag(node.tag)
        if tag in _STRIP_TAGS:
            return
        if skip_first_title and not skipped_title and tag == "title" and node in list(element):
            skipped_title = True
            if node.tail:
                parts.append(node.tail)
            return
        if node.text:
            parts.append(node.text)
        for child in node:
            _walk(child)
        if node.tail and node is not element:
            parts.append(node.tail)

    _walk(element)
    return _norm_ws(" ".join(parts))


def _section_title(element: ET.Element, default: str) -> str:
    for child in element:
        if _local_tag(child.tag) == "title":
            title = _norm_ws("".join(child.itertext()))
            if title:
                return title
            break
    return default


def _parse_jats_root(raw: str) -> ET.Element | None:
    try:
        return ET.fromstring(raw)
    except ET.ParseError:
        cleaned = _DOCTYPE_RE.sub("", raw, count=1)
        if cleaned == raw:
            return None
        try:
            return ET.fromstring(cleaned)
        except ET.ParseError:
            return None


def jats_sections(xml_bytes: bytes | str) -> list[tuple[str, str]]:
    """Parse JATS XML into ordered ``(section, text)`` pairs, stripping references and back matter.

    Parameters
    ----------
    xml_bytes : bytes or str
        Raw JATS XML article document.

    Returns
    -------
    list of tuple[str, str]
        Ordered ``(section_name, normalized_text)`` pairs covering the abstract and body
        sections with ``<back>``, ``<ref-list>``, ``<ack>``, and ``<fn-group>`` omitted.
    """
    raw = xml_bytes.decode("utf-8", errors="replace") if isinstance(xml_bytes, bytes) else xml_bytes
    if not raw.strip():
        return []
    root = _parse_jats_root(raw)
    if root is None:
        return []

    sections: list[tuple[str, str]] = []

    # 1. Abstract(s) from front matter (skipping <back> or stripped descendants).
    for elem in root.iter():
        if _local_tag(elem.tag) == "abstract":
            title = _section_title(elem, "Abstract")
            text = _collect_text(elem, skip_first_title=True)
            if text:
                sections.append((title, text))

    # 2. Body sections in document order.
    body = next((elem for elem in root.iter() if _local_tag(elem.tag) == "body"), None)
    if body is not None:
        direct_chunks: list[str] = []
        body_sections: list[tuple[str, str]] = []
        for child in body:
            tag = _local_tag(child.tag)
            if tag in _STRIP_TAGS:
                continue
            if tag == "sec":
                if direct_chunks:
                    lead = _norm_ws(" ".join(direct_chunks))
                    if lead:
                        body_sections.append(("Body", lead))
                    direct_chunks.clear()
                title = _section_title(child, "Body")
                text = _collect_text(child, skip_first_title=True)
                if text:
                    body_sections.append((title, text))
            else:
                chunk = _collect_text(child)
                if chunk:
                    direct_chunks.append(chunk)
        if direct_chunks:
            tail_text = _norm_ws(" ".join(direct_chunks))
            if tail_text:
                body_sections.append(("Body", tail_text))
        sections.extend(body_sections)
    elif not sections:
        fallback = _collect_text(root)
        if fallback:
            sections.append(("Body", fallback))

    return sections


def _norm_pdf_page(text: str) -> str:
    lines = [_norm_ws(line) for line in text.splitlines()]
    non_empty = [line for line in lines if line]
    return "\n".join(non_empty)


def pdf_sections(pdf_bytes: bytes) -> list[tuple[str, str]]:
    """Extract ordered ``(section, text)`` pairs from a PDF, stripping trailing references.

    Lazy-imports ``pymupdf`` on demand so core consumers do not depend on native PDF bindings.

    Parameters
    ----------
    pdf_bytes : bytes
        Raw PDF document bytes.

    Returns
    -------
    list of tuple[str, str]
        Ordered ``("Page N", text)`` pairs with trailing reference headings stripped when found
        in the second half of the document.

    Raises
    ------
    PdfDependencyError
        If the optional ``liulab-paper[pdf]`` dependency (``pymupdf``) is not installed.
    """
    if not pdf_bytes:
        return []
    try:
        import pymupdf
    except ImportError as exc:
        raise PdfDependencyError(
            "PDF text extraction requires the optional PDF extra: install 'liulab-paper[pdf]'"
        ) from exc

    try:
        doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
    except Exception:
        return []

    raw_pages: list[str] = []
    try:
        for page in doc:
            raw_pages.append(str(page.get_text("text")))
    finally:
        doc.close()

    if not raw_pages:
        return []

    total_chars = sum(len(p) for p in raw_pages)
    half_chars = total_chars // 2
    half_page = len(raw_pages) // 2

    trimmed_pages: list[str] = []
    offset = 0
    for idx, page_text in enumerate(raw_pages):
        cut_at: int | None = None
        for match in _PDF_REF_HEADING_RE.finditer(page_text):
            global_pos = offset + match.start()
            in_second_half = (len(raw_pages) >= 2 and idx >= half_page) or global_pos >= half_chars
            if in_second_half:
                cut_at = match.start()
                break
        if cut_at is not None:
            trimmed_pages.append(page_text[:cut_at])
            break
        trimmed_pages.append(page_text)
        offset += len(page_text)

    sections: list[tuple[str, str]] = []
    for idx, page_text in enumerate(trimmed_pages, start=1):
        cleaned = _norm_pdf_page(page_text)
        if cleaned:
            sections.append((f"Page {idx}", cleaned))
    return sections


def extract_sections(
    xml_bytes: bytes | None = None,
    pdf_bytes: bytes | None = None,
) -> list[tuple[str, str]]:
    """Extract structured ``(section, text)`` pairs, preferring JATS XML over PDF fallback.

    Parameters
    ----------
    xml_bytes : bytes, optional
        Raw JATS XML content when available.
    pdf_bytes : bytes, optional
        Raw PDF content used only when JATS XML is absent or yields no sections.

    Returns
    -------
    list of tuple[str, str]
        Ordered ``(section, text)`` pairs with reference lists stripped.
    """
    if xml_bytes is not None:
        sections = jats_sections(xml_bytes)
        if sections:
            return sections
    if pdf_bytes is not None:
        return pdf_sections(pdf_bytes)
    return []
