"""Publisher retrieval adapters for eLife, PLOS, and bioRxiv backed by :class:`PacedClient`."""

from __future__ import annotations

import datetime as dt
import json
import re
import time
import urllib.parse
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from labpaper.acquire.http import (
    RETRY_STATUSES,
    GaveUp,
    HttpResult,
    PacedClient,
    RateLimiter,
    TooManyRedirects,
    Traffic,
    Transport,
    TryAgain,
    parse_retry_after,
    retry,
)
from labpaper.acquire.pmc import parse_jats_assets
from labpaper.curation.assets import (
    _classify_bundle_label,
    canonical_label_key,
    classify_supplement_name,
    expand_bundle_items,
    extract_pdf_captions_and_citations,
    maybe_record_deferred_asset,
    supersede_item_files,
)
from labpaper.curation.verify import detect_magic, verify_asset
from labpaper.keys import article_base, norm_doi, paper_key, safe_name
from labpaper.store.tables import PaperTables

_MIME_TO_EXT: Mapping[str, str] = {
    "image/tiff": ".tif",
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "application/pdf": ".pdf",
}

_CONTENT_DISPOSITION_RE = re.compile(r'filename="?([^";\r\n]+)"?', re.IGNORECASE)
_SERVER_RETRY_STATUSES: frozenset[int] = frozenset({500, 502, 503, 504})


@dataclass(frozen=True, slots=True)
class RouteResult:
    """Summary of one non-PMC discovery and fetch route execution."""

    paper_key: str
    route: str
    held_items: int = 0
    degraded_items: int = 0
    deferred_items: int = 0
    unavailable_items: int = 0
    lost_items: int = 0
    upgraded_items: int = 0


def _as_dict(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _paced_request(
    client: PacedClient,
    method: str,
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    retry_statuses: Collection[int] = RETRY_STATUSES,
) -> HttpResult | None:
    """Send a paced request retrying transient statuses, returning the final :class:`HttpResult`."""
    last: HttpResult | None = None

    def _attempt() -> HttpResult:
        nonlocal last
        res = client.fetch(method, url, headers=headers, follow_redirects=True)
        last = res
        if res.status in retry_statuses:
            wait = parse_retry_after(res.headers.get("retry-after"), now=client.clock())
            raise TryAgain(f"HTTP {res.status}", wait=wait)
        return res

    try:
        return retry(
            _attempt,
            tries=client.tries,
            cap=client.retry_cap,
            sleep=client.sleep,
        )
    except (GaveUp, TooManyRedirects):
        return last


def _parse_content_range_total(header: str | None) -> int | None:
    if not header or "/" not in header:
        return None
    tail = header.rsplit("/", 1)[-1].strip()
    return int(tail) if tail.isdigit() else None


def _parse_content_disposition_filename(header: str | None) -> str | None:
    if not header:
        return None
    match = _CONTENT_DISPOSITION_RE.search(header)
    if not match:
        return None
    name = Path(match.group(1).strip()).name
    return name if safe_name(name) else None


def _find_matching_item(
    tables: PaperTables,
    key: str,
    item_id: str,
    label: str | None,
) -> dict[str, Any] | None:
    canon = canonical_label_key(label) if label else ""
    for row in tables.items_for(key):
        if row["item_id"] == item_id:
            return row
        existing_lbl = row.get("label")
        if canon and isinstance(existing_lbl, str) and canonical_label_key(existing_lbl) == canon:
            return row
    return None


def _walk_elife_assets(
    node: Any,
    figures: list[dict[str, Any]],
    supplements: list[dict[str, Any]],
) -> None:
    if isinstance(node, dict):
        node_type = node.get("type")
        if node_type == "figure" and isinstance(node.get("assets"), list):
            for asset in node["assets"]:
                if isinstance(asset, dict):
                    figures.append(asset)
        elif node_type in ("table", "file") and isinstance(node.get("uri"), str):
            supplements.append(node)
        for val in node.values():
            _walk_elife_assets(val, figures, supplements)
    elif isinstance(node, list):
        for elem in node:
            _walk_elife_assets(elem, figures, supplements)


def fetch_elife_assets(
    tables: PaperTables,
    paper: str,
    elife_id: str,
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
    """Fetch full-resolution IIIF figures and CDN supplements from the eLife REST API.

    Upgrades any degraded standalone PMC S3 figures matching an eLife figure item and marks
    replaced copies ``superseded``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    elife_id : str
        Numeric eLife article ID (e.g. ``"90001"``).
    transport : Transport
        HTTP transport for eLife REST, IIIF, and CDN calls.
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
        Counts of held, degraded, deferred, lost, and upgraded items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    article_url = f"https://api.elifesciences.org/articles/{elife_id}"
    article_res = _paced_request(client, "GET", article_url)
    if article_res is None or article_res.status != 200:
        return RouteResult(paper_key=key, route="elife", lost_items=1)
    try:
        payload = json.loads(article_res.body.decode("utf-8"))
    except ValueError:
        return RouteResult(paper_key=key, route="elife", lost_items=1)

    figures: list[dict[str, Any]] = []
    supplements: list[dict[str, Any]] = []
    _walk_elife_assets(payload, figures, supplements)

    held = degraded = deferred = lost = upgraded = 0

    for idx, asset in enumerate(figures, start=1):
        aid = str(asset.get("id") or f"elife_fig_{idx}")
        label = str(asset.get("label") or aid).strip().rstrip(".")
        image = _as_dict(asset.get("image"))
        iiif_uri = str(image.get("uri") or "")
        if not iiif_uri:
            continue
        full_url = f"{iiif_uri.rstrip('/')}/full/full/0/default.jpg"
        fig_res = _paced_request(client, "GET", full_url)
        if fig_res is None or fig_res.status != 200:
            lost += 1
            continue
        safe_slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", aid).strip("_") or f"fig_{idx}"
        fname = f"elife_{elife_id}_{safe_slug}_iiif.jpg"
        ver = verify_asset(fig_res.body, fname, "figure")
        if ver.state == "lost":
            lost += 1
            continue

        item_type = "supp_fig" if "supplement" in label.lower() else "main_fig"
        existing = _find_matching_item(tables, key, aid, label)
        target_item_id = str(existing["item_id"]) if existing is not None else aid
        was_degraded = existing is not None and existing.get("state") == "degraded"

        tables.write_file(
            key,
            "figure",
            fname,
            fig_res.body,
            tier="host",
            state=ver.state,
            source="elife_iiif",
            url=full_url,
            label=label,
            fetched=today,
            width=ver.width,
            height=ver.height,
            mime=ver.mime,
        )
        superseded = supersede_item_files(tables, key, (target_item_id,), "figure", fname)
        tables.put_item(
            {
                "paper": key,
                "item_id": target_item_id,
                "item_type": existing["item_type"] if existing is not None else item_type,
                "label": label,
                "caption": existing.get("caption") if existing is not None else None,
                "state": ver.state,
                "href": full_url,
                "discovered_from": "elife_api",
                "note": "upgraded_from_elife_iiif" if (was_degraded or superseded) else None,
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": target_item_id,
                "file_kind": "figure",
                "file_name": fname,
                "role": "upgrade" if (was_degraded or superseded) else "primary",
            }
        )
        if ver.state == "held":
            held += 1
            if was_degraded or superseded:
                upgraded += 1
        else:
            degraded += 1

    for idx, supp in enumerate(supplements, start=1):
        sid = str(supp.get("id") or f"elife_supp_{idx}")
        label = str(supp.get("label") or supp.get("title") or sid)
        uri = str(supp["uri"])
        fname = Path(urllib.parse.urlsplit(uri).path).name or f"{sid}.bin"
        if not safe_name(fname):
            fname = f"elife_{elife_id}_{idx}.bin"

        head_res = _paced_request(client, "HEAD", uri)
        h_status = head_res.status if head_res is not None else 500
        raw_len = (head_res.headers.get("content-length") if head_res is not None else None) or "0"
        declared_size = int(raw_len) if raw_len.isdigit() else 0

        if (
            maybe_record_deferred_asset(
                tables,
                key,
                item_id=sid,
                file_name=fname,
                url=uri,
                size=declared_size,
                label=label,
                tier="host",
                source="elife_cdn",
                discovered_from="elife_api",
                supplement_max_bytes=supplement_max_bytes,
                client=client,
            )
            is not None
        ):
            deferred += 1
            continue

        if h_status >= 400 and h_status != 405:
            lost += 1
            continue
        get_res = _paced_request(client, "GET", uri)
        if get_res is None or get_res.status != 200:
            lost += 1
            continue
        ver = verify_asset(get_res.body, fname, "supplement")
        if ver.state == "lost":
            lost += 1
            continue
        tables.write_file(
            key,
            "supplement",
            fname,
            get_res.body,
            tier="host",
            state=ver.state,
            source="elife_cdn",
            url=uri,
            label=label,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": sid,
                "item_type": classify_supplement_name(fname),
                "label": label,
                "state": ver.state,
                "href": uri,
                "discovered_from": "elife_api",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": sid,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, get_res.body, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route="elife",
        held_items=held,
        degraded_items=degraded,
        deferred_items=deferred,
        lost_items=lost,
        upgraded_items=upgraded,
    )


def fetch_plos_assets(
    tables: PaperTables,
    paper: str,
    doi: str,
    journal_slug: str,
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
    """Fetch PLOS JATS XML, ``size=original`` figures, and supplements via 1 KB ``Range`` probes.

    PLOS rejects ``HTTP HEAD`` with 403, so every asset probe uses ``GET`` with
    ``Range: bytes=0-1023`` instead of ``HEAD``.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    doi : str
        PLOS article DOI (e.g. ``"10.1371/journal.pbio.2006001"``).
    journal_slug : str
        PLOS journal path slug (e.g. ``"plosbiology"``, ``"plosone"``).
    transport : Transport
        HTTP transport for PLOS requests.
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
        Counts of held, degraded, deferred, unavailable, and lost items.
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    norm = norm_doi(doi)
    jats_url = f"https://journals.plos.org/{journal_slug}/article/file?id={norm}&type=manuscript"
    jats_res = _paced_request(client, "GET", jats_url)
    if (
        jats_res is None
        or jats_res.status != 200
        or detect_magic(jats_res.body) != "application/xml"
    ):
        return RouteResult(paper_key=key, route="plos", lost_items=1)

    xml_bytes = jats_res.body
    tables.write_file(
        key,
        "xml",
        f"{article_base(key)}.xml",
        xml_bytes,
        tier="host",
        state="held",
        source="plos",
        url=jats_url,
        fetched=today,
        mime="application/xml",
    )

    held = degraded = deferred = unavailable = lost = 0
    for asset in parse_jats_assets(xml_bytes):
        href = asset.href or ""
        if not href.startswith("info:doi/"):
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "declared_unavailable",
                    "href": asset.href,
                    "discovered_from": "plos_jats",
                }
            )
            unavailable += 1
            continue

        asset_doi = href.removeprefix("info:doi/")
        if asset.kind == "figure":
            fig_url = (
                f"https://journals.plos.org/{journal_slug}/article/figure/image"
                f"?size=original&id={asset_doi}"
            )
            probe_res = _paced_request(
                client,
                "GET",
                fig_url,
                headers={"Range": "bytes=0-1023"},
            )
            p_status = probe_res.status if probe_res is not None else 500
            p_head = probe_res.body if probe_res is not None else b""
            p_magic = detect_magic(p_head)
            if p_status not in (200, 206) or not p_magic.startswith("image/"):
                lost += 1
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "lost",
                        "href": fig_url,
                        "discovered_from": "plos_jats",
                        "note": f"probe_failed:{p_status}:{p_magic}",
                    }
                )
                continue

            img_res = _paced_request(client, "GET", fig_url)
            base_stem = asset_doi.rsplit("/", 1)[-1]
            ext = _MIME_TO_EXT.get(p_magic, ".tif")
            probe_fname = (
                base_stem if Path(base_stem).suffix.lower() == ext else f"{base_stem}{ext}"
            )
            img_bytes = img_res.body if (img_res is not None and img_res.status == 200) else b""
            ver = verify_asset(img_bytes, probe_fname, "figure")
            if ver.state == "lost":
                lost += 1
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "lost",
                        "href": fig_url,
                        "discovered_from": "plos_jats",
                        "note": ver.reason,
                    }
                )
                continue

            final_ext = _MIME_TO_EXT.get(ver.mime or p_magic, ".tif")
            fname = (
                base_stem
                if Path(base_stem).suffix.lower() == final_ext
                else f"{base_stem}{final_ext}"
            )
            tables.write_file(
                key,
                "figure",
                fname,
                img_bytes,
                tier="host",
                state=ver.state,
                source="plos_original",
                url=fig_url,
                label=asset.label,
                caption=asset.caption,
                fetched=today,
                width=ver.width,
                height=ver.height,
                mime=ver.mime,
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": ver.state,
                    "href": fig_url,
                    "discovered_from": "plos_jats",
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "file_kind": "figure",
                    "file_name": fname,
                    "role": "primary",
                }
            )
            if ver.state == "held":
                held += 1
            else:
                degraded += 1
            continue

        supp_url = (
            f"https://journals.plos.org/{journal_slug}/article/file"
            f"?type=supplementary&id={asset_doi}"
        )
        probe_res = _paced_request(
            client,
            "GET",
            supp_url,
            headers={"Range": "bytes=0-1023"},
        )
        p_status = probe_res.status if probe_res is not None else 500
        p_head = probe_res.body if probe_res is not None else b""
        p_headers = probe_res.headers if probe_res is not None else {}
        if p_status not in (200, 206) or detect_magic(p_head) == "text/html_bot_block":
            lost += 1
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": "lost",
                    "href": supp_url,
                    "discovered_from": "plos_jats",
                    "note": f"probe_failed:{p_status}",
                }
            )
            continue

        fname = (
            _parse_content_disposition_filename(p_headers.get("content-disposition"))
            or asset_doi.rsplit("/", 1)[-1]
        )
        total_size = _parse_content_range_total(p_headers.get("content-range")) or len(p_head)
        if (
            maybe_record_deferred_asset(
                tables,
                key,
                item_id=asset.item_id,
                file_name=fname,
                url=supp_url,
                size=total_size,
                item_type=asset.item_type,
                label=asset.label,
                caption=asset.caption,
                tier="host",
                source="plos_supp",
                discovered_from="plos_jats",
                supplement_max_bytes=supplement_max_bytes,
                client=client,
            )
            is not None
        ):
            deferred += 1
            continue

        supp_res = _paced_request(client, "GET", supp_url)
        data = supp_res.body if (supp_res is not None and supp_res.status == 200) else b""
        ver = verify_asset(data, fname, "supplement")
        if ver.state == "lost":
            lost += 1
            continue
        tables.write_file(
            key,
            "supplement",
            fname,
            data,
            tier="host",
            state=ver.state,
            source="plos_supp",
            url=supp_url,
            label=asset.label,
            caption=asset.caption,
            fetched=today,
            mime=ver.mime,
        )
        tables.put_item(
            {
                "paper": key,
                "item_id": asset.item_id,
                "item_type": asset.item_type,
                "label": asset.label,
                "caption": asset.caption,
                "state": ver.state,
                "href": supp_url,
                "discovered_from": "plos_jats",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": asset.item_id,
                "file_kind": "supplement",
                "file_name": fname,
                "role": "primary",
            }
        )
        expand_bundle_items(tables, key, fname, data, file_kind="supplement")
        held += 1

    return RouteResult(
        paper_key=key,
        route="plos",
        held_items=held,
        degraded_items=degraded,
        deferred_items=deferred,
        unavailable_items=unavailable,
        lost_items=lost,
    )


def fetch_biorxiv_assets(
    tables: PaperTables,
    paper: str,
    doi: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    pmcid: str | None = None,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> RouteResult:
    """Fetch bioRxiv preprint full text via PMC/EuropePMC first, falling back to paced ``.full.pdf``.

    Supports ``10.1101/`` and ``10.64898/`` DOIs. Checks EuropePMC for a mirrored ``pmcid`` and
    full-text JATS XML before touching ``biorxiv.org``, and rejects HTTP 429 HTML bot blocks.

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables updated in place.
    paper : str
        Canonical or raw paper key.
    doi : str
        bioRxiv preprint DOI.
    transport : Transport
        HTTP transport for EuropePMC and bioRxiv requests.
    limiter : RateLimiter
        Rate limiter pacing outbound requests.
    today : datetime.date
        UTC date stamped on fetched files.
    pmcid : str, optional
        Known PMCID for the preprint if already resolved.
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
        Result recording the winning route (``"europepmc"``, ``"biorxiv_pdf"``, or
        ``"biorxiv_blocked"`` / ``"biorxiv_failed"``).
    """
    key = tables.resolve_key(paper) or paper_key(paper)
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    norm = norm_doi(doi)

    resolved_pmcid = pmcid
    if not resolved_pmcid:
        query = urllib.parse.urlencode(
            {"query": f'DOI:"{norm}"', "format": "json", "resultType": "core"}
        )
        epmc_search = f"https://www.ebi.ac.uk/europepmc/webservices/rest/search?{query}"
        search_res = _paced_request(client, "GET", epmc_search)
        if search_res is not None and search_res.status == 200:
            try:
                s_json = json.loads(search_res.body.decode("utf-8"))
                results = (s_json.get("resultList") or {}).get("result") or []
                for entry in results:
                    if isinstance(entry, dict) and entry.get("pmcid"):
                        resolved_pmcid = str(entry["pmcid"])
                        break
            except ValueError:
                pass

    if resolved_pmcid:
        epmc_xml_url = (
            f"https://www.ebi.ac.uk/europepmc/webservices/rest/{resolved_pmcid}/fullTextXML"
        )
        xml_res = _paced_request(client, "GET", epmc_xml_url)
        if (
            xml_res is not None
            and xml_res.status == 200
            and verify_asset(xml_res.body, f"{article_base(key)}.xml", "xml").state == "held"
        ):
            tables.write_file(
                key,
                "xml",
                f"{article_base(key)}.xml",
                xml_res.body,
                tier="pmc",
                state="held",
                source="europepmc",
                url=epmc_xml_url,
                fetched=today,
                mime="application/xml",
            )
            unavailable = 0
            for asset in parse_jats_assets(xml_res.body):
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "declared_unavailable",
                        "href": asset.href,
                        "discovered_from": "europepmc_jats",
                    }
                )
                unavailable += 1
            return RouteResult(
                paper_key=key,
                route="europepmc",
                held_items=1,
                unavailable_items=unavailable,
            )

    # Fallback: paced bioRxiv metadata API + .full.pdf.
    version = "1"
    meta_url = f"https://api.biorxiv.org/details/biorxiv/{norm}"
    meta_res = _paced_request(client, "GET", meta_url)
    if meta_res is not None and meta_res.status == 200:
        try:
            coll = json.loads(meta_res.body.decode("utf-8")).get("collection") or []
            if coll and isinstance(coll[-1], dict) and coll[-1].get("version"):
                version = str(coll[-1]["version"])
        except ValueError:
            pass

    pdf_url = f"https://www.biorxiv.org/content/{norm}v{version}.full.pdf"
    pdf_res = _paced_request(
        client,
        "GET",
        pdf_url,
        retry_statuses=_SERVER_RETRY_STATUSES,
    )
    p_status = pdf_res.status if pdf_res is not None else 500
    p_bytes = pdf_res.body if pdf_res is not None else b""
    magic = detect_magic(p_bytes)
    if p_status == 429 or magic in ("text/html_bot_block", "application/xml_error"):
        if p_status not in {429, 503}:
            limiter.halve()
        tables.attempt(
            {
                "paper": key,
                "tier": "host",
                "date": today,
                "outcome": "blocked",
                "detail": f"biorxiv:{p_status}:{magic}",
            }
        )
        return RouteResult(paper_key=key, route="biorxiv_blocked", lost_items=1)

    pdf_name = f"{article_base(key)}.pdf"
    ver = (
        verify_asset(p_bytes, pdf_name, "pdf")
        if p_status == 200
        else verify_asset(b"", pdf_name, "pdf")
    )
    if ver.state != "held":
        return RouteResult(paper_key=key, route="biorxiv_failed", lost_items=1)

    tables.write_file(
        key,
        "pdf",
        pdf_name,
        p_bytes,
        tier="host",
        state="held",
        source="biorxiv",
        url=pdf_url,
        fetched=today,
        mime="application/pdf",
    )
    inv = extract_pdf_captions_and_citations(p_bytes)
    caption_canon = {canonical_label_key(c) for c in inv.caption_items}
    held = 0
    unavailable = 0
    for cap in inv.caption_items:
        item_id = canonical_label_key(cap)
        tables.put_item(
            {
                "paper": key,
                "item_id": item_id,
                "item_type": _classify_bundle_label(cap)
                if ("supp" in cap.lower() or "extended" in cap.lower() or " s" in cap.lower())
                else "main_fig",
                "label": cap,
                "state": "held",
                "href": pdf_name,
                "discovered_from": "biorxiv_pdf",
            }
        )
        tables.put_item_file(
            {
                "paper": key,
                "item_id": item_id,
                "file_kind": "pdf",
                "file_name": pdf_name,
                "role": "caption_anchor",
            }
        )
        held += 1
    for cited in inv.cited_items:
        canon = canonical_label_key(cited)
        if canon in caption_canon:
            continue
        if not ("supp" in cited.lower() or " s" in cited.lower() or "extended" in cited.lower()):
            continue
        tables.put_item(
            {
                "paper": key,
                "item_id": canon,
                "item_type": _classify_bundle_label(cited),
                "label": cited,
                "state": "declared_unavailable",
                "discovered_from": "biorxiv_pdf_citation",
            }
        )
        unavailable += 1

    return RouteResult(
        paper_key=key,
        route="biorxiv_pdf",
        held_items=held,
        unavailable_items=unavailable,
    )
