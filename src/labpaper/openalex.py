"""OpenAlex API client, credential loading, authorship parsing, and PDF retrieval."""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import threading
import time
import tomllib
import urllib.parse
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from labpaper._http import (
    RETRY_STATUSES,
    USER_AGENT,
    GaveUp,
    RateLimiter,
    Traffic,
    Transport,
    TryAgain,
    get_following,
    parse_retry_after,
    retry,
)
from labpaper.keys import norm_doi
from labpaper.paths import config_dir, temp_beside
from labpaper.pubmed import normalize_orcid

#: OpenAlex REST API base URL.
API = "https://api.openalex.org"

#: OpenAlex content delivery base URL for PDF downloads.
CONTENT = "https://content.openalex.org"

#: Maximum identifiers per batched OpenAlex ``/works`` filter query.
BATCH_SIZE = 100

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


@dataclass(frozen=True, slots=True)
class Account:
    """OpenAlex API credentials; ``key`` is omitted from ``repr`` and ``str``."""

    key: str = field(repr=False)
    email: str


@dataclass(frozen=True, slots=True)
class OpenAlexInstitution:
    """One institution record attached to an OpenAlex authorship."""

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


def _needs_single_lookup(ident: str, id_type: str) -> bool:
    if "|" in ident or "," in ident:
        return True
    return id_type != "doi" and "/" in ident


def _extract_merged_map(meta: Mapping[str, Any] | None) -> dict[str, str]:
    if not isinstance(meta, Mapping):
        return {}
    raw = meta.get("merged_ids")
    merged: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for old_id, new_id in raw.items():
            o = short_openalex_id(str(old_id))
            n = short_openalex_id(str(new_id))
            if o and n:
                merged[o] = n
    elif isinstance(raw, list):
        for entry in raw:
            if not isinstance(entry, Mapping):
                continue
            o = short_openalex_id(str(entry.get("old_id") or ""))
            n = short_openalex_id(str(entry.get("new_id") or ""))
            if o and n:
                merged[o] = n
    return merged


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
    """OpenAlex REST and PDF content client with injected transport and rate limiter.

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
        self._transport = transport
        self._limiter = limiter
        self._accounts: tuple[Account, ...] = tuple(accounts)
        self.traffic = traffic if traffic is not None else Traffic()
        self._timeout = timeout
        self._tries = tries
        self._retry_cap = retry_cap
        self._sleep = sleep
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
        headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
        if chosen is not None:
            headers["Authorization"] = f"Bearer {chosen.key}"
            query["mailto"] = chosen.email
        qs = urllib.parse.urlencode(query)
        url = f"{API}{path}?{qs}" if qs else f"{API}{path}"
        host = urllib.parse.urlsplit(url).netloc

        def attempt() -> dict[str, Any] | None:
            try:
                with (
                    self._limiter.turn(),
                    self._transport.open(
                        "GET", url, headers=headers, timeout=self._timeout
                    ) as resp,
                ):
                    data = resp.read()
                    self.traffic.count(host, resp.status)
                    self.traffic.add_bytes(len(data))
                    if resp.status == 200:
                        parsed = json.loads(data.decode("utf-8", errors="replace"))
                        return parsed if isinstance(parsed, dict) else {}
                    if resp.status == 404 and allow_404:
                        return None
                    if resp.status in RETRY_STATUSES:
                        if resp.status in {429, 503}:
                            self._limiter.halve()
                        wait = _wait_from_headers(
                            resp.getheader("Retry-After"),
                            resp.getheader("X-RateLimit-Reset"),
                            self._clock(),
                        )
                        raise TryAgain(f"HTTP {resp.status}", wait=wait)
                    raise GaveUp(f"HTTP {resp.status} from {host}")
            except (TryAgain, GaveUp):
                raise
            except Exception as err:
                self.traffic.count(host, type(err).__name__)
                raise

        return retry(attempt, tries=self._tries, cap=self._retry_cap, sleep=self._sleep)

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
            merged_map = _extract_merged_map(payload.get("meta") if payload else None)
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
            "User-Agent": USER_AGENT,
            "Authorization": f"Bearer {account.key}",
            "Accept": "application/pdf",
        }
        host = urllib.parse.urlsplit(url).netloc
        with (
            self._limiter.turn(),
            get_following(
                self._transport,
                url,
                headers=headers,
                timeout=self._timeout,
            ) as (_, resp),
        ):
            data = resp.read()
            self.traffic.count(host, resp.status)
            self.traffic.add_bytes(len(data))
            if resp.status in {429, 503}:
                self._limiter.halve()
            resp_headers = {
                name: val
                for name in ("content-type", "retry-after", "x-ratelimit-reset", "etag")
                if (val := resp.getheader(name)) is not None
            }
            return resp.status, data, resp_headers
