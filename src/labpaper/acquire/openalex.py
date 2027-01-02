"""OpenAlex API client, credential loading, author queries, and PDF retrieval."""

from __future__ import annotations

import datetime as dt
import math
import os
import threading
import time
import tomllib
import urllib.parse
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from labpaper.acquire.http import (
    HttpResult,
    PacedClient,
    RateLimiter,
    Traffic,
    Transport,
    parse_retry_after,
)
from labpaper.keys import norm_doi, normalize_orcid
from labpaper.store.layout import config_dir, temp_beside

#: OpenAlex REST API base URL.
API = "https://api.openalex.org"

#: OpenAlex content delivery base URL for PDF downloads.
CONTENT = "https://content.openalex.org"

#: Maximum identifiers per batched OpenAlex ``/works`` filter query.
BATCH_SIZE = 100

#: Maximum OpenAlex author IDs joined per batched author-works query.
AUTHOR_WORKS_BATCH_SIZE = 50

#: Default page size for cursor-paginated author-works queries.
AUTHOR_WORKS_PER_PAGE = 100

#: Environment variable supplying comma-separated ``key:email`` OpenAlex accounts.
OPENALEX_KEYS_ENV = "OPENALEX_API_KEYS"

#: Default per-user config filename under the XDG config directory.
DEFAULT_ACCOUNTS_FILENAME = "openalex.toml"

#: OpenAlex work types treated as articles/publications.
ARTICLE_TYPES: tuple[str, ...] = (
    "article",
    "preprint",
    "review",
    "letter",
    "data-paper",
    "conference-paper",
    "book-chapter",
    "report",
)

_SELECT = (
    "id,doi,ids,type,title,publication_date,is_retracted,has_content,"
    "locations,primary_location,abstract_inverted_index,is_authors_truncated,authorships"
)

_CONTENT_HOST = urllib.parse.urlsplit(CONTENT).netloc.lower()
_TOML_ESCAPES = {'"': '\\"', "\\": "\\\\", "\n": "\\n", "\t": "\\t", "\r": "\\r"}
_PDF_RESP_HEADERS = ("content-type", "retry-after", "x-ratelimit-reset", "etag")


@dataclass(frozen=True, slots=True)
class Account:
    """OpenAlex API credentials; ``key`` is omitted from ``repr`` and ``str``."""

    key: str = field(repr=False)
    email: str


@dataclass(frozen=True, slots=True)
class OpenAlexInstitution:
    """One institution record attached to an OpenAlex authorship or author profile."""

    id: str | None
    display_name: str | None
    ror: str | None = None
    lineage: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class OpenAlexAuthorship:
    """One author byline entry parsed from OpenAlex ``authorships[]``."""

    author_id: str | None
    display_name: str | None
    orcid: str | None = None
    raw_orcid: str | None = None
    author_position: str | None = None
    is_corresponding: bool = False
    institutions: tuple[OpenAlexInstitution, ...] = ()
    raw_affiliation_strings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class OpenAlexWork:
    """Typed OpenAlex work metadata (never stores or filters by license fields)."""

    id: str
    doi: str | None
    pmid: str | None
    pmcid: str | None
    work_type: str | None
    title: str | None
    published: dt.date | None
    is_retracted: bool
    has_pdf: bool
    host_pdf_urls: tuple[str, ...]
    abstract: str | None
    is_authors_truncated: bool
    authorships: tuple[OpenAlexAuthorship, ...]
    merged_from: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class OpenAlexAuthorProfile:
    """Typed OpenAlex author profile returned by ``/authors`` endpoints."""

    id: str
    display_name: str | None = None
    display_name_alternatives: tuple[str, ...] = ()
    orcid: str | None = None
    works_count: int | None = None
    last_known_institutions: tuple[OpenAlexInstitution, ...] = ()
    affiliations: tuple[OpenAlexInstitution, ...] = ()
    merged_into: str | None = None
    merged_ids: dict[str, str] = field(default_factory=dict)

    @property
    def all_institutions(self) -> tuple[OpenAlexInstitution, ...]:
        """Combined ``last_known_institutions`` and ``affiliations`` in declaration order."""
        return (*self.last_known_institutions, *self.affiliations)


def short_openalex_id(value: str | None) -> str | None:
    """Strip the ``https://openalex.org/`` prefix and return the short entity ID."""
    if not value:
        return None
    cleaned = value.strip().rstrip("/")
    if not cleaned:
        return None
    return cleaned.rsplit("/", 1)[-1]


def reconstruct_abstract(inverted_index: Mapping[str, Sequence[int]] | None) -> str | None:
    """Reconstruct plain abstract text from an OpenAlex ``abstract_inverted_index``."""
    if not inverted_index:
        return None
    positioned: list[tuple[int, str]] = []
    for word, positions in inverted_index.items():
        for pos in positions:
            positioned.append((int(pos), str(word)))
    if not positioned:
        return None
    positioned.sort(key=lambda item: item[0])
    return " ".join(word for _, word in positioned)


def extract_merged_ids(meta: Mapping[str, Any] | None) -> dict[str, str]:
    """Extract ``{old_short_id: new_short_id}`` from an OpenAlex ``meta`` payload.

    Handles both dictionary and ``[{"old_id": ..., "new_id": ...}]`` list forms and
    omits identity mappings where ``old_id == new_id``.
    """
    if not isinstance(meta, Mapping):
        return {}
    raw = meta.get("merged_ids")
    merged: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for old_id, new_id in raw.items():
            o = short_openalex_id(str(old_id))
            n = short_openalex_id(str(new_id))
            if o and n and o != n:
                merged[o] = n
    elif isinstance(raw, list):
        for entry in raw:
            if not isinstance(entry, Mapping):
                continue
            o = short_openalex_id(str(entry.get("old_id") or ""))
            n = short_openalex_id(str(entry.get("new_id") or ""))
            if o and n and o != n:
                merged[o] = n
    return merged


def _escape_toml(value: str) -> str:
    return "".join(
        _TOML_ESCAPES.get(ch) or (f"\\u{ord(ch):04x}" if ord(ch) < 0x20 or ord(ch) == 0x7F else ch)
        for ch in value
    )


def load_accounts(
    config_path: Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> list[Account]:
    """Load OpenAlex accounts from ``OPENALEX_API_KEYS`` env or ``0o600`` TOML config file.

    Environment entries formatted as comma-separated ``key:email`` pairs take precedence over
    the TOML file when non-empty.

    Parameters
    ----------
    config_path : pathlib.Path, optional
        Explicit path to ``openalex.toml``; defaults to the per-user XDG config path.
    env : mapping of str to str, optional
        Environment mapping to inspect; defaults to :data:`os.environ`.

    Returns
    -------
    list of Account
        Loaded accounts in declaration order.
    """
    source_env = os.environ if env is None else env
    raw_env = (source_env.get(OPENALEX_KEYS_ENV) or "").strip()
    if raw_env:
        accounts: list[Account] = []
        for idx, item in enumerate(raw_env.split(","), 1):
            piece = item.strip()
            if not piece:
                continue
            if ":" not in piece:
                raise ValueError(f"{OPENALEX_KEYS_ENV} entry #{idx} must be formatted as key:email")
            key_part, email_part = piece.split(":", 1)
            key_clean = key_part.strip()
            email_clean = email_part.strip()
            if not key_clean or not email_clean:
                raise ValueError(f"{OPENALEX_KEYS_ENV} entry #{idx} requires non-empty key:email")
            accounts.append(Account(key=key_clean, email=email_clean))
        return accounts

    path = config_path if config_path is not None else (config_dir() / DEFAULT_ACCOUNTS_FILENAME)
    if not path.is_file():
        return []
    with path.open("rb") as fh:
        parsed = tomllib.load(fh)
    out: list[Account] = []
    for idx, entry in enumerate(parsed.get("accounts") or (), 1):
        if not isinstance(entry, Mapping):
            raise ValueError(f"{path}: accounts[{idx}] must be a table")
        key_val = str(entry.get("key") or "").strip()
        email_val = str(entry.get("email") or "").strip()
        if not key_val or not email_val:
            raise ValueError(f"{path}: accounts[{idx}] requires non-empty key and email")
        out.append(Account(key=key_val, email=email_val))
    return out


def save_accounts(config_path: Path, accounts: Iterable[Account]) -> Path:
    """Write ``accounts`` atomically to ``config_path`` with ``0o600`` permissions.

    Parameters
    ----------
    config_path : pathlib.Path
        Destination TOML file path.
    accounts : iterable of Account
        Accounts to serialize as ``[[accounts]]`` tables.

    Returns
    -------
    pathlib.Path
        The written ``config_path``.
    """
    blocks: list[str] = []
    for acc in accounts:
        blocks.append(
            f'[[accounts]]\nkey = "{_escape_toml(acc.key)}"\nemail = "{_escape_toml(acc.email)}"\n'
        )
    content = "\n".join(blocks)
    config_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = temp_beside(config_path, "oa")
    tmp.unlink(missing_ok=True)
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, content.encode("utf-8"))
            os.fsync(fd)
        finally:
            os.close(fd)
        tmp.chmod(0o600)
        tmp.replace(config_path)
        config_path.chmod(0o600)
    finally:
        tmp.unlink(missing_ok=True)
    return config_path


def _parse_ratelimit_reset(header: str | None, now: float) -> float | None:
    if not header:
        return None
    try:
        value = float(header.strip())
    except ValueError:
        return None
    if not math.isfinite(value):
        return None
    if value > 1_000_000_000.0:
        return max(0.0, value - now)
    return max(0.0, value)


def _wait_from_headers(
    retry_after: str | None,
    ratelimit_reset: str | None,
    now: float,
) -> float | None:
    waits = [
        w
        for w in (
            parse_retry_after(retry_after, now=now),
            _parse_ratelimit_reset(ratelimit_reset, now),
        )
        if w is not None
    ]
    return max(waits) if waits else None


def _parse_date(value: Any) -> dt.date | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return dt.date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def _extract_pmid(ids: Mapping[str, Any]) -> str | None:
    raw = ids.get("pmid")
    if not isinstance(raw, str) or not raw.strip():
        return None
    tail = raw.strip().rstrip("/").rsplit("/", 1)[-1]
    return tail if tail.isdigit() else None


def _extract_pmcid(ids: Mapping[str, Any]) -> str | None:
    raw = ids.get("pmcid")
    if not isinstance(raw, str) or not raw.strip():
        return None
    tail = raw.strip().rstrip("/").rsplit("/", 1)[-1].upper()
    return tail if tail.startswith("PMC") else None


def _parse_institution(raw: Mapping[str, Any]) -> OpenAlexInstitution:
    lineage_raw = raw.get("lineage") or ()
    lineage = tuple(
        short for item in lineage_raw if (short := short_openalex_id(str(item))) is not None
    )
    ror_raw = raw.get("ror")
    ror = str(ror_raw).strip().rstrip("/").lower() if isinstance(ror_raw, str) and ror_raw else None
    return OpenAlexInstitution(
        id=short_openalex_id(raw.get("id")),
        display_name=str(raw["display_name"]).strip() if raw.get("display_name") else None,
        ror=ror,
        lineage=lineage,
    )


def _parse_authorship(raw: Mapping[str, Any]) -> OpenAlexAuthorship:
    raw_author = raw.get("author")
    author: Mapping[str, Any] = raw_author if isinstance(raw_author, Mapping) else {}
    insts = tuple(
        _parse_institution(inst)
        for inst in (raw.get("institutions") or ())
        if isinstance(inst, Mapping)
    )
    raw_affs = tuple(
        str(s).strip() for s in (raw.get("raw_affiliation_strings") or ()) if str(s).strip()
    )
    return OpenAlexAuthorship(
        author_id=short_openalex_id(author.get("id")),
        display_name=str(author["display_name"]).strip() if author.get("display_name") else None,
        orcid=normalize_orcid(author.get("orcid")),
        raw_orcid=normalize_orcid(raw.get("raw_orcid")),
        author_position=str(raw["author_position"]).strip() if raw.get("author_position") else None,
        is_corresponding=bool(raw.get("is_corresponding")),
        institutions=insts,
        raw_affiliation_strings=raw_affs,
    )


def _parse_work(
    raw: Mapping[str, Any],
    *,
    merged_from: tuple[str, ...] = (),
) -> OpenAlexWork:
    work_id = short_openalex_id(raw.get("id")) or ""
    raw_ids = raw.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    raw_doi = raw.get("doi") or ids.get("doi")
    doi = norm_doi(str(raw_doi)) if isinstance(raw_doi, str) and raw_doi.strip() else None

    raw_has_content = raw.get("has_content")
    has_content: Mapping[str, Any] = raw_has_content if isinstance(raw_has_content, Mapping) else {}
    has_pdf = bool(has_content.get("pdf"))

    urls: list[str] = []
    seen_urls: set[str] = set()
    locations: list[Any] = []
    if isinstance(raw.get("primary_location"), Mapping):
        locations.append(raw["primary_location"])
    if isinstance(raw.get("locations"), list):
        locations.extend(raw["locations"])
    for loc in locations:
        if not isinstance(loc, Mapping):
            continue
        pdf_url = loc.get("pdf_url")
        if not isinstance(pdf_url, str) or not pdf_url.strip():
            continue
        cleaned = pdf_url.strip()
        if urllib.parse.urlsplit(cleaned).netloc.lower() == _CONTENT_HOST:
            continue
        if cleaned not in seen_urls:
            seen_urls.add(cleaned)
            urls.append(cleaned)

    authorships = tuple(
        _parse_authorship(a) for a in (raw.get("authorships") or ()) if isinstance(a, Mapping)
    )
    abstract_idx = raw.get("abstract_inverted_index")
    abstract = reconstruct_abstract(abstract_idx) if isinstance(abstract_idx, Mapping) else None

    return OpenAlexWork(
        id=work_id,
        doi=doi,
        pmid=_extract_pmid(ids),
        pmcid=_extract_pmcid(ids),
        work_type=str(raw["type"]).strip() if raw.get("type") else None,
        title=str(raw["title"]).strip() if raw.get("title") else None,
        published=_parse_date(raw.get("publication_date")),
        is_retracted=bool(raw.get("is_retracted")),
        has_pdf=has_pdf,
        host_pdf_urls=tuple(urls),
        abstract=abstract,
        is_authors_truncated=bool(raw.get("is_authors_truncated")),
        authorships=authorships,
        merged_from=merged_from,
    )


def _parse_author_profile(
    raw: Mapping[str, Any],
    *,
    requested_id: str | None = None,
    meta: Mapping[str, Any] | None = None,
) -> OpenAlexAuthorProfile:
    canonical = short_openalex_id(raw.get("id")) or requested_id or ""
    raw_meta = raw.get("meta")
    effective_meta = (
        meta if meta is not None else (raw_meta if isinstance(raw_meta, Mapping) else None)
    )
    merged_map = extract_merged_ids(effective_meta)
    merged_into: str | None = None
    if requested_id:
        if requested_id in merged_map:
            merged_into = merged_map[requested_id]
        elif canonical and canonical != requested_id:
            merged_into = canonical

    alternatives = tuple(
        text
        for item in (raw.get("display_name_alternatives") or ())
        if (text := str(item or "").strip())
    )
    last_known = tuple(
        _parse_institution(inst)
        for inst in (raw.get("last_known_institutions") or ())
        if isinstance(inst, Mapping)
    )
    affiliations = tuple(
        _parse_institution(aff["institution"])
        for aff in (raw.get("affiliations") or ())
        if isinstance(aff, Mapping) and isinstance(aff.get("institution"), Mapping)
    )
    works_count_raw = raw.get("works_count")
    works_count = int(works_count_raw) if works_count_raw is not None else None

    return OpenAlexAuthorProfile(
        id=canonical,
        display_name=str(raw["display_name"]).strip() if raw.get("display_name") else None,
        display_name_alternatives=alternatives,
        orcid=normalize_orcid(raw.get("orcid")),
        works_count=works_count,
        last_known_institutions=last_known,
        affiliations=affiliations,
        merged_into=merged_into,
        merged_ids=merged_map,
    )


def _needs_single_lookup(ident: str, id_type: str) -> bool:
    if "|" in ident or "," in ident:
        return True
    return id_type != "doi" and "/" in ident


def _work_keys_for_type(work: OpenAlexWork, id_type: str) -> list[str]:
    if id_type == "pmid":
        return [work.pmid] if work.pmid else []
    if id_type == "pmcid":
        return [work.pmcid.upper()] if work.pmcid else []
    if id_type == "doi":
        return [norm_doi(work.doi)] if work.doi else []
    return [work.id] if work.id else []


def _norm_lookup_id(ident: str, id_type: str) -> str:
    if id_type == "doi":
        return norm_doi(ident)
    if id_type == "pmcid":
        up = ident.strip().upper()
        return up if up.startswith("PMC") else f"PMC{up}"
    if id_type == "openalex":
        return short_openalex_id(ident) or ident.strip()
    return ident.strip()


class OpenAlexClient:
    """OpenAlex REST and PDF content client backed by :class:`PacedClient`.

    API keys travel exclusively in the ``Authorization: Bearer`` header and are never placed
    in URLs, logs, or traffic summaries.

    Parameters
    ----------
    transport : Transport
        HTTP transport executing requests.
    limiter : RateLimiter
        Rate limiter pacing outbound OpenAlex calls.
    accounts : sequence of Account
        Optional credentials rotated across metadata queries.
    traffic : Traffic, optional
        Optional request/byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Maximum retry attempts per metadata request.
    retry_cap : float
        Maximum backoff delay in seconds.
    sleep : callable
        Backoff sleep function.
    clock : callable
        Wall-clock Unix timestamp supplier for ``X-RateLimit-Reset`` parsing.
    """

    def __init__(
        self,
        transport: Transport,
        limiter: RateLimiter,
        *,
        accounts: Sequence[Account] = (),
        traffic: Traffic | None = None,
        timeout: float = 30.0,
        tries: int = 5,
        retry_cap: float = 30.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._client = PacedClient(
            transport,
            limiter,
            traffic=traffic,
            timeout=timeout,
            tries=tries,
            retry_cap=retry_cap,
            sleep=sleep,
            clock=clock,
        )
        self._accounts: tuple[Account, ...] = tuple(accounts)
        self.traffic = self._client.traffic
        self._clock = clock
        self._cursor = 0
        self._lock = threading.Lock()

    @property
    def accounts(self) -> tuple[Account, ...]:
        """Configured OpenAlex accounts."""
        return self._accounts

    def _next_account(self) -> Account | None:
        if not self._accounts:
            return None
        with self._lock:
            acc = self._accounts[self._cursor % len(self._accounts)]
            self._cursor += 1
            return acc

    def _wait_for_retry(self, result: HttpResult) -> float | None:
        return _wait_from_headers(
            result.headers.get("retry-after"),
            result.headers.get("x-ratelimit-reset"),
            self._clock(),
        )

    def _get_json(
        self,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        account: Account | None = None,
        allow_404: bool = False,
    ) -> dict[str, Any] | None:
        chosen = account if account is not None else self._next_account()
        query = dict(params or {})
        headers: dict[str, str] = {}
        if chosen is not None:
            headers["Authorization"] = f"Bearer {chosen.key}"
            query["mailto"] = chosen.email
        qs = urllib.parse.urlencode(query)
        url = f"{API}{path}?{qs}" if qs else f"{API}{path}"
        return self._client.get_json(
            url,
            headers=headers,
            allow_404=allow_404,
            wait_for_retry=self._wait_for_retry,
        )

    def lookup_works(
        self,
        ids: Iterable[str],
        *,
        id_type: str = "pmid",
        batch_size: int = BATCH_SIZE,
    ) -> dict[str, OpenAlexWork | None]:
        """Look up OpenAlex works by ``pmid``, ``doi``, ``pmcid``, or ``openalex`` ID.

        Batches safe identifiers at ``batch_size`` (default 100), routes identifiers with
        ``|``, ``,``, or non-DOI ``/`` directly to single lookups, falls back to single
        lookups for batch misses, returns ``None`` on ``404``, and tracks ``meta.merged_ids``.

        Parameters
        ----------
        ids : iterable of str
            Identifiers to look up (deduplicated preserving order).
        id_type : str
            One of ``"pmid"``, ``"doi"``, ``"pmcid"``, or ``"openalex"``.
        batch_size : int
            Maximum identifiers per batch request.

        Returns
        -------
        dict of str to OpenAlexWork or None
            Resolved work per requested identifier, or ``None`` when not found.
        """
        filter_keys = {
            "pmid": "ids.pmid",
            "doi": "doi",
            "pmcid": "ids.pmcid",
            "openalex": "openalex",
        }
        if id_type not in filter_keys:
            raise ValueError(f"unsupported OpenAlex id_type: {id_type!r}")

        wanted = list(dict.fromkeys(cleaned for raw in ids if (cleaned := str(raw).strip())))
        results: dict[str, OpenAlexWork | None] = {}
        batchable: list[str] = []
        singles: list[str] = []

        for ident in wanted:
            if _needs_single_lookup(ident, id_type):
                singles.append(ident)
            else:
                batchable.append(ident)

        filter_key = filter_keys[id_type]
        for start in range(0, len(batchable), batch_size):
            chunk = batchable[start : start + batch_size]
            filter_val = "|".join(chunk)
            payload = self._get_json(
                "/works",
                params={
                    "filter": f"{filter_key}:{filter_val}",
                    "select": _SELECT,
                    "per-page": str(len(chunk)),
                },
            )
            merged_map = extract_merged_ids(payload.get("meta") if payload else None)
            reverse_merged: dict[str, list[str]] = {}
            for old_id, new_id in merged_map.items():
                reverse_merged.setdefault(new_id, []).append(old_id)

            by_norm: dict[str, OpenAlexWork] = {}
            for raw_work in (payload or {}).get("results") or ():
                if not isinstance(raw_work, Mapping):
                    continue
                canonical = short_openalex_id(raw_work.get("id")) or ""
                merged_from = tuple(sorted(reverse_merged.get(canonical, ())))
                work = _parse_work(raw_work, merged_from=merged_from)
                for key in _work_keys_for_type(work, id_type):
                    by_norm[key] = work
                if id_type == "openalex":
                    for old_id in merged_from:
                        by_norm[old_id] = work

            for ident in chunk:
                normed = _norm_lookup_id(ident, id_type)
                matched = by_norm.get(normed)
                if matched is not None:
                    results[ident] = matched
                else:
                    singles.append(ident)

        for ident in singles:
            results[ident] = self._lookup_single(ident, id_type=id_type)

        return results

    def _lookup_single(self, ident: str, *, id_type: str) -> OpenAlexWork | None:
        if id_type == "openalex":
            short = short_openalex_id(ident) or ident
            path = f"/works/{urllib.parse.quote(short, safe='')}"
        else:
            prefix = f"{id_type}:"
            encoded = urllib.parse.quote(ident, safe="/:")
            path = f"/works/{prefix}{encoded}"
        payload = self._get_json(path, params={"select": _SELECT}, allow_404=True)
        if payload is None:
            return None
        merged_from: tuple[str, ...] = ()
        if id_type == "openalex":
            req_short = short_openalex_id(ident)
            got_short = short_openalex_id(payload.get("id"))
            if req_short and got_short and req_short != got_short:
                merged_from = (req_short,)
        return _parse_work(payload, merged_from=merged_from)

    def fetch_work_authorships(self, work_id: str) -> tuple[OpenAlexAuthorship, ...]:
        """Fetch full authorships for one work via singleton ``GET /works/{id}?select=authorships``.

        Used to recover full author lists when batch payloads report ``is_authors_truncated``.
        """
        short = short_openalex_id(work_id)
        if not short:
            return ()
        payload = self._get_json(
            f"/works/{urllib.parse.quote(short, safe='')}",
            params={"select": "authorships"},
            allow_404=True,
        )
        if payload is None:
            return ()
        return tuple(
            _parse_authorship(a)
            for a in (payload.get("authorships") or ())
            if isinstance(a, Mapping)
        )

    def get_author(self, author_id: str) -> OpenAlexAuthorProfile | None:
        """Look up one OpenAlex author profile via ``GET /authors/{id}``.

        Returns ``None`` on HTTP 404. Populates :attr:`OpenAlexAuthorProfile.merged_into`
        and :attr:`OpenAlexAuthorProfile.merged_ids` when OpenAlex redirects or reports
        merged IDs.
        """
        short = short_openalex_id(author_id)
        if not short:
            return None
        payload = self._get_json(
            f"/authors/{urllib.parse.quote(short, safe='')}",
            allow_404=True,
        )
        if payload is None:
            return None
        return _parse_author_profile(payload, requested_id=short)

    def search_authors_by_orcid(
        self,
        orcid: str,
        *,
        per_page: int = 25,
    ) -> tuple[OpenAlexAuthorProfile, ...]:
        """Search OpenAlex author profiles matching an ORCID via ``filter=orcid:{orcid}``.

        Raises
        ------
        ValueError
            If ``orcid`` cannot be normalized to a valid ``XXXX-XXXX-XXXX-XXXX`` identifier.
        """
        norm_orc = normalize_orcid(orcid)
        if norm_orc is None:
            raise ValueError(f"invalid ORCID: {orcid!r}")
        payload = self._get_json(
            "/authors",
            params={"filter": f"orcid:{norm_orc}", "per-page": str(per_page)},
        )
        raw_meta = (payload or {}).get("meta")
        meta = raw_meta if isinstance(raw_meta, Mapping) else None
        return tuple(
            _parse_author_profile(item, meta=meta)
            for item in ((payload or {}).get("results") or ())
            if isinstance(item, Mapping)
        )

    def search_authors(
        self,
        query: str,
        *,
        per_page: int = 15,
    ) -> tuple[OpenAlexAuthorProfile, ...]:
        """Search OpenAlex author profiles by free-text display name."""
        cleaned = query.strip()
        if not cleaned:
            return ()
        payload = self._get_json(
            "/authors",
            params={"search": cleaned, "per-page": str(per_page)},
        )
        raw_meta = (payload or {}).get("meta")
        meta = raw_meta if isinstance(raw_meta, Mapping) else None
        return tuple(
            _parse_author_profile(item, meta=meta)
            for item in ((payload or {}).get("results") or ())
            if isinstance(item, Mapping)
        )

    def fetch_author_works(
        self,
        author_ids: Iterable[str],
        *,
        from_publication_date: dt.date | None = None,
        batch_size: int = AUTHOR_WORKS_BATCH_SIZE,
        per_page: int = AUTHOR_WORKS_PER_PAGE,
        recover_truncated: bool = True,
    ) -> list[OpenAlexWork]:
        """Fetch works authored by ``author_ids`` with cursor pagination and truncation recovery.

        Batches short OpenAlex author IDs at ``batch_size``, paginates each chunk via
        ``meta.next_cursor``, rotates configured accounts across every page and singleton
        recovery call, tracks ``meta.merged_ids``, and recovers ``is_authors_truncated``
        works via :meth:`fetch_work_authorships` when ``recover_truncated`` is true.
        """
        unique_ids = sorted({short for raw in author_ids if (short := short_openalex_id(raw))})
        if not unique_ids:
            return []

        by_id: dict[str, OpenAlexWork] = {}
        for start in range(0, len(unique_ids), batch_size):
            chunk = unique_ids[start : start + batch_size]
            filter_parts = [f"authorships.author.id:{'|'.join(chunk)}"]
            if from_publication_date is not None:
                filter_parts.append(f"from_publication_date:{from_publication_date.isoformat()}")
            filter_expr = ",".join(filter_parts)

            cursor: str | None = None
            while True:
                params = {
                    "filter": filter_expr,
                    "select": _SELECT,
                    "per-page": str(per_page),
                }
                if cursor is not None:
                    params["cursor"] = cursor
                payload = self._get_json("/works", params=params)
                merged_map = extract_merged_ids(payload.get("meta") if payload else None)
                reverse_merged: dict[str, list[str]] = {}
                for old_id, new_id in merged_map.items():
                    reverse_merged.setdefault(new_id, []).append(old_id)

                results = (payload or {}).get("results") or ()
                for raw_work in results:
                    if not isinstance(raw_work, Mapping):
                        continue
                    canonical = short_openalex_id(raw_work.get("id")) or ""
                    merged_from = tuple(sorted(reverse_merged.get(canonical, ())))
                    work = _parse_work(raw_work, merged_from=merged_from)
                    if work.id:
                        by_id[work.id] = work

                meta = (payload or {}).get("meta")
                next_cursor = meta.get("next_cursor") if isinstance(meta, Mapping) else None
                if not next_cursor or len(results) < per_page:
                    break
                cursor = str(next_cursor)

        works = list(by_id.values())
        if not recover_truncated:
            return works

        resolved: list[OpenAlexWork] = []
        for work in works:
            if work.is_authors_truncated and work.id:
                full = self.fetch_work_authorships(work.id)
                if full:
                    work = replace(work, authorships=full, is_authors_truncated=False)
            resolved.append(work)
        return resolved

    def download_pdf(
        self,
        work_id: str,
        account: Account,
    ) -> tuple[int, bytes, dict[str, str]]:
        """Download ``https://content.openalex.org/works/<W>.pdf`` with bearer authentication.

        Returns
        -------
        tuple of (int, bytes, dict of str to str)
            ``(status_code, body_bytes, lowercased_headers)``.
        """
        short = short_openalex_id(work_id)
        if not short:
            raise ValueError(f"invalid OpenAlex work_id: {work_id!r}")
        url = f"{CONTENT}/works/{short}.pdf"
        headers = {
            "Authorization": f"Bearer {account.key}",
            "Accept": "application/pdf",
        }
        result = self._client.fetch("GET", url, headers=headers, follow_redirects=True)
        resp_headers = {
            name: val for name in _PDF_RESP_HEADERS if (val := result.headers.get(name)) is not None
        }
        return result.status, result.body, resp_headers
