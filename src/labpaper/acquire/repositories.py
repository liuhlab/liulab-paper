"""DataCite discovery and Zenodo/Figshare/Dryad supplement adapters backed by :class:`PacedClient`."""

from __future__ import annotations

import datetime as dt
import json
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper.acquire.http import PacedClient, RateLimiter, Traffic, Transport, paced_request
from labpaper.acquire.pmc import DB_ACCESSION_HOST_HINTS
from labpaper.acquire.publishers import RouteResult
from labpaper.curation.assets import (
    classify_supplement_name,
    expand_bundle_items,
    maybe_record_deferred_asset,
)
from labpaper.curation.verify import verify_asset
from labpaper.keys import norm_doi, paper_key, safe_name
from labpaper.store.tables import PaperTables

#: Curated DataCite repository allowlist for supplementary files (excludes PDB/GEO/SRA).
DATACITE_REPOSITORY_ALLOWLIST: frozenset[str] = frozenset(
    {
        "figshare",
        "zenodo",
        "dryad",
        "osf",
        "open science framework",
        "mendeley",
        "mendeley data",
        "dataverse",
        "harvard dataverse",
    }
)

_DATACITE_DB_EXCLUSIONS: tuple[str, ...] = (
    "rcsb",
    "worldwide protein data bank",
    "wwpdb",
    "pdb",
    "ncbi",
    "arrayexpress",
    "uniprot",
    "proteomexchange",
    "genbank",
    "ena",
)


@dataclass(frozen=True, slots=True)
class DataCiteSupplement:
    """One allowlisted ``IsSupplementTo`` repository link discovered via DataCite."""

    doi: str
    publisher: str
    repository: str
    relations: tuple[str, ...]
    resource_type: str | None
    url: str | None


def _as_dict(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _match_datacite_repository(publisher: str, url: str | None) -> str | None:
    combined = f"{publisher} {url or ''}".lower()
    if any(excl in combined for excl in _DATACITE_DB_EXCLUSIONS):
        return None
    if any(hint in combined for hint in DB_ACCESSION_HOST_HINTS):
        return None
    for repo in sorted(DATACITE_REPOSITORY_ALLOWLIST, key=len, reverse=True):
        if repo in combined:
            if "figshare" in repo:
                return "figshare"
            if "zenodo" in repo:
                return "zenodo"
            if "dryad" in repo:
                return "dryad"
            if "osf" in repo or "open science framework" in repo:
                return "osf"
            if "mendeley" in repo:
                return "mendeley"
            if "dataverse" in repo:
                return "dataverse"
            return repo
    return None


def discover_datacite_supplements(
    doi: str,
    transport: Transport,
    limiter: RateLimiter,
    *,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> list[DataCiteSupplement]:
    """Discover allowlisted ``IsSupplementTo`` repository records for ``doi`` via DataCite.

    Filters strictly to ``relationType == "IsSupplementTo"`` records hosted on
    :data:`DATACITE_REPOSITORY_ALLOWLIST`, excluding database accessions such as Worldwide PDB
    (``rcsb.org``), GEO, and SRA.

    Parameters
    ----------
    doi : str
        Article DOI to query.
    transport : Transport
        HTTP transport for DataCite API requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Maximum retry attempts per request.
    sleep : callable
        Backoff sleep function.

    Returns
    -------
    list of DataCiteSupplement
        Allowlisted supplementary repository records in API order.
    """
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    norm = norm_doi(doi)
    query = urllib.parse.urlencode(
        {"query": f"relatedIdentifiers.relatedIdentifier:{norm}", "page[size]": "25"}
    )
    url = f"https://api.datacite.org/dois?{query}"
    res = paced_request(client, "GET", url)
    if res is None or res.status != 200:
        return []
    try:
        data = json.loads(res.body.decode("utf-8")).get("data") or []
    except ValueError:
        return []

    hits: list[DataCiteSupplement] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        attrs = _as_dict(entry.get("attributes"))
        related = attrs.get("relatedIdentifiers") or []
        matching_rels = [
            str(ri.get("relationType"))
            for ri in related
            if isinstance(ri, dict)
            and norm in str(ri.get("relatedIdentifier") or "").lower()
            and ri.get("relationType")
        ]
        if "IsSupplementTo" not in matching_rels:
            continue
        publisher = str(attrs.get("publisher") or "")
        target_url = str(attrs.get("url")) if attrs.get("url") else None
        repo = _match_datacite_repository(publisher, target_url)
        if repo is None:
            continue
        types_obj = _as_dict(attrs.get("types"))
        res_type = (
            str(types_obj["resourceTypeGeneral"]) if types_obj.get("resourceTypeGeneral") else None
        )
        hits.append(
            DataCiteSupplement(
                doi=str(entry.get("id") or ""),
                publisher=publisher,
                repository=repo,
                relations=tuple(matching_rels),
                resource_type=res_type,
                url=target_url,
            )
        )
    return hits


def _list_repository_files(
    repository: str,
    record_id: str,
    client: PacedClient,
) -> list[tuple[str, int, str]]:
    repo = repository.strip().lower()
    entries: list[tuple[str, int, str]] = []
    if repo == "zenodo":
        url = f"https://zenodo.org/api/records/{record_id}"
        res = paced_request(client, "GET", url)
        if res is None or res.status != 200:
            return []
        payload: dict[str, Any] = json.loads(res.body.decode("utf-8"))
        for fobj in payload.get("files") or []:
            if not isinstance(fobj, dict):
                continue
            links = _as_dict(fobj.get("links"))
            dl = str(links.get("self") or links.get("download") or "")
            name = str(fobj.get("key") or fobj.get("filename") or "")
            size = int(fobj.get("size") or 0)
            if name and dl:
                entries.append((name, size, dl))
    elif repo == "figshare":
        url = f"https://api.figshare.com/v2/articles/{record_id}"
        res = paced_request(client, "GET", url)
        if res is None or res.status != 200:
            return []
        payload = json.loads(res.body.decode("utf-8"))
        for fobj in payload.get("files") or []:
            if not isinstance(fobj, dict):
                continue
            dl = str(fobj.get("download_url") or "")
            name = str(fobj.get("name") or "")
            size = int(fobj.get("size") or 0)
            if name and dl:
                entries.append((name, size, dl))
    elif repo == "dryad":
        encoded = urllib.parse.quote(record_id, safe="")
        url = f"https://datadryad.org/api/v2/datasets/{encoded}/files"
        res = paced_request(client, "GET", url)
        if res is None or res.status != 200:
            return []
        payload = json.loads(res.body.decode("utf-8"))
        embedded = _as_dict(payload.get("_embedded"))
        for fobj in embedded.get("stash:files") or []:
            if not isinstance(fobj, dict):
                continue
            links = _as_dict(fobj.get("_links"))
            dl_obj = _as_dict(links.get("stash:download"))
            href = str(dl_obj.get("href") or "")
            if href.startswith("/"):
                href = f"https://datadryad.org{href}"
            name = str(fobj.get("path") or "")
            size = int(fobj.get("size") or 0)
            if name and href:
                entries.append((name, size, href))
    else:
        raise ValueError(
            f"unsupported repository {repository!r}; expected figshare, zenodo, or dryad"
        )
    return entries


def fetch_repository_supplements(
    tables: PaperTables,
    paper: str,
    repository: str,
    record_id: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> RouteResult:
    """Fetch or catalog supplements from Figshare, Zenodo, or Dryad under priority/bulk caps.

    Files within the paper's cap (100 MiB for priority papers, 10 MiB for bulk GEO papers)
    are downloaded, verified via :func:`labpaper.curation.verify.verify_asset`, and expanded
    if they are PDF/ZIP bundles. Oversized supplements are recorded as ``cataloged_deferred``
    through :func:`labpaper.curation.assets.maybe_record_deferred_asset` (running ~65 KB tail
    HTTP ``Range`` ZIP inspection for priority papers only).

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    repository : str
        One of ``"figshare"``, ``"zenodo"``, or ``"dryad"``.
    record_id : str
        Repository article/record ID (or Dryad dataset DOI).
    transport : Transport
        HTTP transport for repository API, file downloads, and ``Range`` inspection.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    supplement_max_bytes : int, optional
        Override non-video supplement download size cap in bytes.
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Maximum retry attempts per request.
    sleep : callable
        Backoff sleep function.

    Returns
    -------
    RouteResult
        Counts of held, deferred, and lost items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    repo = repository.strip().lower()
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )

    try:
        file_entries = _list_repository_files(repo, record_id, client)
    except ValueError:
        raise
    except Exception:
        return RouteResult(paper_key=key, route=repo, lost_items=1)

    held = deferred = lost = 0
    for idx, (raw_name, size, dl_url) in enumerate(file_entries, start=1):
        fname = Path(raw_name).name
        if not safe_name(fname):
            fname = f"{repo}_{idx}.bin"
        item_id = f"{repo}:{record_id}:{fname}"

        if (
            maybe_record_deferred_asset(
                tables,
                key,
                item_id=item_id,
                file_name=fname,
                url=dl_url,
                size=size,
                label=fname,
                tier="host",
                source=repo,
                discovered_from=f"{repo}_api",
                supplement_max_bytes=supplement_max_bytes,
                client=client,
            )
            is not None
        ):
            deferred += 1
            continue

        file_res = paced_request(client, "GET", dl_url)
        data = file_res.body if (file_res is not None and file_res.status == 200) else b""
        ver = verify_asset(data, fname, "supplement")
        if ver.state == "lost":
            lost += 1
            tables.put_item(
                {
                    "paper": key,
                    "item_id": item_id,
                    "item_type": classify_supplement_name(fname),
                    "label": fname,
                    "state": "lost",
                    "href": dl_url,
                    "discovered_from": f"{repo}_api",
                    "note": ver.reason,
                }
            )
            continue

        tables.write_file(
            key,
            "supplement",
            fname,
            data,
            tier="host",
            state=ver.state,
            source=repo,
            url=dl_url,
            label=fname,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": item_id,
                "item_type": classify_supplement_name(fname),
                "label": fname,
                "state": ver.state,
                "href": dl_url,
                "discovered_from": f"{repo}_api",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, data, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route=repo,
        held_items=held,
        deferred_items=deferred,
        lost_items=lost,
    )
