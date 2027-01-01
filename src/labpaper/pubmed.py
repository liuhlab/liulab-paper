"""Standalone PubMed E-utilities and PMC IDConv client with injected transport and pacing."""

from __future__ import annotations

import datetime as dt
import gzip
import json
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass

from labpaper._http import (
    RETRY_STATUSES,
    USER_AGENT,
    GaveUp,
    RateLimiter,
    Traffic,
    Transport,
    TryAgain,
    parse_retry_after,
    retry,
)

#: NCBI E-utilities EFetch endpoint.
EUTILS_EFETCH = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"

#: PMC ID Converter API endpoint.
IDCONV_URL = "https://pmc.ncbi.nlm.nih.gov/tools/idconv/api/v1/articles/"

#: Default number of identifiers per batched request.
BATCH_SIZE = 200

#: Tool identifier reported to NCBI E-utilities and PMC IDConv.
TOOL = "liulab-paper"

_MONTH_NAMES = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec")
_MONTHS = {name: number for number, name in enumerate(_MONTH_NAMES, 1)}
_ORCID_HYPHENATED = re.compile(r"\d{4}-\d{4}-\d{4}-\d{3}[\dX]")
_ORCID_COMPACT = re.compile(r"(?<!\d)(\d{4})(\d{4})(\d{4})(\d{3}[\dX])(?!\d)")
_MEDLINE_SEP = re.compile(r"\n[ \t]*\n")


@dataclass(frozen=True, slots=True)
class PubMedAuthor:
    """One author entry parsed from a PubMed XML record."""

    name: str
    affiliations: tuple[str, ...] = ()
    orcid: str | None = None
    equal_contrib: bool = False


@dataclass(frozen=True, slots=True)
class PubMedArticle:
    """Structured metadata parsed from one PubMed XML ``PubmedArticle``."""

    pmid: str
    pmcid: str | None
    doi: str | None
    title: str | None
    journal: str | None
    published: dt.date | None
    authors: tuple[PubMedAuthor, ...]
    abstract: str | None
    publication_types: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class IdConvRecord:
    """One identifier conversion record returned by the PMC ID Converter API."""

    pmid: str | None
    pmcid: str | None
    doi: str | None
    errmsg: str | None = None


def normalize_orcid(value: str | None) -> str | None:
    """Extract and normalize an ORCID to ``XXXX-XXXX-XXXX-XXXX`` (uppercase check digit).

    Parameters
    ----------
    value : str or None
        Raw ORCID string or URI (e.g. ``"https://orcid.org/0000-0001-5799-5895"``).

    Returns
    -------
    str or None
        Normalized 19-character ORCID, or ``None`` if no valid ORCID is present.
    """
    if not value:
        return None
    upper = value.upper()
    if match := _ORCID_HYPHENATED.search(upper):
        return match.group(0)
    if match := _ORCID_COMPACT.search(upper):
        return "-".join(match.groups())
    return None


def parse_pubmed_xml(xml_text: str) -> dict[str, PubMedArticle]:
    """Parse a PubMed ``efetch`` XML document into :class:`PubMedArticle` records keyed by PMID.

    Parameters
    ----------
    xml_text : str
        XML text returned by PubMed EFetch.

    Returns
    -------
    dict of str to PubMedArticle
        Parsed articles keyed by stripped PMID string.
    """
    if not xml_text.strip():
        return {}
    root = ET.fromstring(xml_text)
    out: dict[str, PubMedArticle] = {}
    for article in root.iter("PubmedArticle"):
        pmid_text = article.findtext("MedlineCitation/PMID")
        if not pmid_text or not pmid_text.strip():
            continue
        pmid = pmid_text.strip()
        out[pmid] = _parse_article(pmid, article)
    return out


def split_medline_records(text: str) -> dict[str, str]:
    """Split multi-record MEDLINE text into ``{pmid: record_text}``.

    Records are delimited by blank lines and keyed by the value on each block's
    leading ``PMID-`` line.

    Parameters
    ----------
    text : str
        Raw MEDLINE text returned by PubMed EFetch.

    Returns
    -------
    dict of str to str
        Mapping from PMID string to normalized LF-delimited MEDLINE record text.
    """
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    out: dict[str, str] = {}
    for raw_block in _MEDLINE_SEP.split(normalized):
        block = raw_block.strip("\n")
        if not block.startswith("PMID-"):
            continue
        pmid = block.split("\n", 1)[0].removeprefix("PMID-").strip()
        if pmid:
            out[pmid] = block
    return out


def _element_text(element: ET.Element | None) -> str | None:
    if element is None:
        return None
    text = "".join(element.itertext()).strip()
    return text or None


def _parse_date(element: ET.Element | None) -> dt.date | None:
    if element is None:
        return None
    year = element.findtext("Year")
    month = element.findtext("Month")
    day = element.findtext("Day")
    if year is None:
        words = (element.findtext("MedlineDate") or "").split()
        if not words or not words[0][:4].isdigit():
            return None
        year = words[0][:4]
        month = words[1][:3] if len(words) > 1 else None
    try:
        month_num = (
            int(month)
            if month and month.isdigit()
            else _MONTHS.get((month or "jan")[:3].lower(), 1)
        )
        day_num = int(day) if day and day.isdigit() else 1
        return dt.date(int(year), month_num, day_num)
    except ValueError:
        return None


def _parse_author(author: ET.Element) -> PubMedAuthor | None:
    collective = _element_text(author.find("CollectiveName"))
    if collective:
        name = collective
    else:
        last = _element_text(author.find("LastName"))
        fore = _element_text(author.find("ForeName")) or _element_text(author.find("Initials"))
        name = " ".join(part for part in (last, fore) if part)
    if not name:
        return None
    affiliations = tuple(
        aff
        for aff in (_element_text(a) for a in author.iterfind("AffiliationInfo/Affiliation"))
        if aff
    )
    orcid: str | None = None
    for ident in author.iterfind("Identifier"):
        if (ident.get("Source") or "").strip().upper() == "ORCID":
            orcid = normalize_orcid(_element_text(ident))
            if orcid is not None:
                break
    equal_contrib = (author.get("EqualContrib") or "").strip().upper() == "Y"
    return PubMedAuthor(
        name=name,
        affiliations=affiliations,
        orcid=orcid,
        equal_contrib=equal_contrib,
    )


def _parse_article(pmid: str, article: ET.Element) -> PubMedArticle:
    body = article.find("MedlineCitation/Article")
    if body is None:
        body = ET.Element("Article")

    authors = tuple(
        parsed
        for raw in body.iterfind("AuthorList/Author")
        if (parsed := _parse_author(raw)) is not None
    )

    abstract_parts: list[str] = []
    for part in body.iterfind("Abstract/AbstractText"):
        words = _element_text(part)
        if words:
            label = (part.get("Label") or "").strip()
            abstract_parts.append(f"{label}: {words}" if label else words)

    ids = {
        (aid.get("IdType") or "").strip().lower(): (aid.text or "").strip()
        for aid in article.iterfind("PubmedData/ArticleIdList/ArticleId")
    }
    raw_doi = ids.get("doi") or None
    doi = raw_doi.lower() if raw_doi else None
    pmcid = ids.get("pmc") or None

    online_dates = [d for d in (_parse_date(e) for e in body.iterfind("ArticleDate")) if d]
    issue_date = _parse_date(body.find("Journal/JournalIssue/PubDate"))

    pub_types = tuple(
        pt
        for pt in (_element_text(p) for p in body.iterfind("PublicationTypeList/PublicationType"))
        if pt
    )

    return PubMedArticle(
        pmid=pmid,
        pmcid=pmcid,
        doi=doi,
        title=_element_text(body.find("ArticleTitle")),
        journal=_element_text(body.find("Journal/Title")),
        published=min(online_dates) if online_dates else issue_date,
        authors=authors,
        abstract="\n".join(abstract_parts) or None,
        publication_types=pub_types,
    )


def _decode_body(data: bytes) -> str:
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return data.decode("utf-8", errors="replace")


def _unique_ids(ids: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(cleaned for item in ids if (cleaned := str(item).strip())))


class PubMed:
    """Standalone client for PubMed EFetch XML, PMC IDConv, and MEDLINE text.

    Every network call uses the caller-injected ``transport`` and ``limiter``; no
    module-global rate limiter or shared client state exists.

    Parameters
    ----------
    transport : Transport
        HTTP transport to execute requests.
    limiter : RateLimiter
        Rate limiter pacing requests made by this client instance.
    email : str or None
        Contact email sent to NCBI / PMC APIs when provided.
    api_key : str or None
        Optional NCBI API key sent in EFetch POST bodies (never logged).
    traffic : Traffic or None
        Optional request/byte counter; a fresh :class:`Traffic` is created if omitted.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Maximum retry attempts per HTTP request.
    retry_cap : float
        Maximum backoff delay in seconds between retries.
    sleep : callable
        Sleep function used by retry backoff; defaults to :func:`time.sleep`.
    tool : str
        Tool name parameter sent to NCBI / PMC endpoints.
    """

    def __init__(
        self,
        transport: Transport,
        limiter: RateLimiter,
        *,
        email: str | None = None,
        api_key: str | None = None,
        traffic: Traffic | None = None,
        timeout: float = 30.0,
        tries: int = 5,
        retry_cap: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
        tool: str = TOOL,
    ) -> None:
        self._transport = transport
        self._limiter = limiter
        self._email = email
        self._api_key = api_key
        self.traffic = traffic if traffic is not None else Traffic()
        self._timeout = timeout
        self._tries = tries
        self._retry_cap = retry_cap
        self._sleep = sleep
        self._tool = tool

    def efetch(
        self,
        pmids: Iterable[str],
        *,
        batch_size: int = BATCH_SIZE,
    ) -> dict[str, PubMedArticle]:
        """Fetch and parse PubMed XML articles for ``pmids`` in batches.

        Parameters
        ----------
        pmids : iterable of str
            PubMed IDs to retrieve (deduplicated preserving order).
        batch_size : int
            Maximum PMIDs per POST request (default 200).

        Returns
        -------
        dict of str to PubMedArticle
            Parsed articles keyed by PMID.
        """
        wanted = _unique_ids(pmids)
        out: dict[str, PubMedArticle] = {}
        for start in range(0, len(wanted), batch_size):
            chunk = wanted[start : start + batch_size]
            text = self._efetch_text(chunk, rettype="abstract", retmode="xml")
            out.update(parse_pubmed_xml(text))
        return out

    def idconv(
        self,
        ids: Iterable[str],
        *,
        idtype: str | None = None,
        batch_size: int = BATCH_SIZE,
    ) -> dict[str, IdConvRecord]:
        """Convert PMIDs, PMCIDs, or DOIs through the PMC ID Converter API in batches.

        Parameters
        ----------
        ids : iterable of str
            Identifiers to convert (deduplicated preserving order).
        idtype : str or None
            Optional ID type hint (e.g. ``"pmid"``, ``"pmcid"``, ``"doi"``).
        batch_size : int
            Maximum identifiers per GET request (default 200).

        Returns
        -------
        dict of str to IdConvRecord
            Conversion records keyed by requested identifier.
        """
        wanted = _unique_ids(ids)
        out: dict[str, IdConvRecord] = {}
        for start in range(0, len(wanted), batch_size):
            chunk = wanted[start : start + batch_size]
            query: dict[str, str] = {
                "ids": ",".join(chunk),
                "format": "json",
                "tool": self._tool,
            }
            if idtype:
                query["idtype"] = idtype
            if self._email:
                query["email"] = self._email
            url = f"{IDCONV_URL}?{urllib.parse.urlencode(query)}"
            payload = json.loads(_decode_body(self._request("GET", url)))
            for raw in payload.get("records", []):
                pmid = str(raw["pmid"]).strip() if raw.get("pmid") else None
                pmcid = str(raw["pmcid"]).strip() if raw.get("pmcid") else None
                raw_doi = str(raw["doi"]).strip() if raw.get("doi") else None
                doi = raw_doi.lower() if raw_doi else None
                errmsg = str(raw["errmsg"]).strip() if raw.get("errmsg") else None
                key = str(raw.get("requested-id") or pmid or pmcid or doi or "").strip()
                if key:
                    out[key] = IdConvRecord(
                        pmid=pmid,
                        pmcid=pmcid,
                        doi=doi,
                        errmsg=errmsg,
                    )
        return out

    def fetch_medline(
        self,
        pmids: Iterable[str],
        *,
        batch_size: int = BATCH_SIZE,
    ) -> dict[str, str]:
        """Fetch and split MEDLINE-format records for ``pmids`` in batches.

        Parameters
        ----------
        pmids : iterable of str
            PubMed IDs to fetch (deduplicated preserving order).
        batch_size : int
            Maximum PMIDs per POST request (default 200).

        Returns
        -------
        dict of str to str
            Mapping from PMID to its MEDLINE record block.
        """
        wanted = _unique_ids(pmids)
        out: dict[str, str] = {}
        for start in range(0, len(wanted), batch_size):
            chunk = wanted[start : start + batch_size]
            text = self._efetch_text(chunk, rettype="medline", retmode="text")
            out.update(split_medline_records(text))
        return out

    def _efetch_text(self, chunk: list[str], *, rettype: str, retmode: str) -> str:
        params: dict[str, str] = {
            "db": "pubmed",
            "id": ",".join(chunk),
            "rettype": rettype,
            "retmode": retmode,
            "tool": self._tool,
        }
        if self._email:
            params["email"] = self._email
        if self._api_key:
            params["api_key"] = self._api_key
        body = urllib.parse.urlencode(params).encode()
        headers = {
            "User-Agent": USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        raw = self._request("POST", EUTILS_EFETCH, body=body, headers=headers)
        return _decode_body(raw)

    def _request(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        host = urllib.parse.urlsplit(url).netloc
        req_headers = {"User-Agent": USER_AGENT, **(dict(headers) if headers else {})}

        def attempt() -> bytes:
            try:
                with (
                    self._limiter.turn(),
                    self._transport.open(
                        method,
                        url,
                        body=body,
                        headers=req_headers,
                        timeout=self._timeout,
                    ) as response,
                ):
                    data = response.read()
                    self.traffic.count(host, response.status)
                    self.traffic.add_bytes(len(data))
                    if response.status == 200:
                        return data
                    if response.status in RETRY_STATUSES:
                        if response.status in {429, 503}:
                            self._limiter.halve()
                        wait = parse_retry_after(response.getheader("Retry-After"))
                        raise TryAgain(f"HTTP {response.status}", wait=wait)
                    raise GaveUp(f"HTTP {response.status} from {host}")
            except (TryAgain, GaveUp):
                raise
            except Exception as err:
                self.traffic.count(host, type(err).__name__)
                raise

        return retry(attempt, tries=self._tries, cap=self._retry_cap, sleep=self._sleep)
