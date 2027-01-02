"""Versioned PMC Open Access S3 synchronization and JATS XML asset inventory parser."""

from __future__ import annotations

import datetime as dt
import hashlib
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from labpaper.acquire.http import (
    HttpResult,
    PacedClient,
    RateLimiter,
    Traffic,
    Transport,
    TryAgain,
)
from labpaper.acquire.ladder import EMBARGO_DAYS, replaced_pdfs, settle
from labpaper.curation.assets import (
    BULK_SUPPLEMENT_CAP_BYTES,
    PRIORITY_SUPPLEMENT_CAP_BYTES,
    VIDEO_EXTS,
    maybe_record_deferred_asset,
    record_deferred_asset,
)
from labpaper.curation.verify import verify_asset
from labpaper.errors import PdfDependencyError
from labpaper.keys import article_base, paper_key, safe_name
from labpaper.store.tables import PaperTables

#: Base URL for the versioned PMC Open Access S3 bucket.
BUCKET_URL = "https://pmc-oa-opendata.s3.amazonaws.com"

#: Default non-video supplement download cap for bulk GEO papers (10 MiB).
BULK_SUPPLEMENT_MAX_BYTES = BULK_SUPPLEMENT_CAP_BYTES

#: Default non-video supplement download cap for priority papers (100 MiB).
PRIORITY_SUPPLEMENT_MAX_BYTES = PRIORITY_SUPPLEMENT_CAP_BYTES

#: Layout version stamped in PMC sync attempt details.
LAYOUT = 3

#: XLink ``href`` Clark-notation attribute name.
XLINK_HREF = "{http://www.w3.org/1999/xlink}href"

#: Candidate extensions appended when JATS ``xlink:href`` omits an image/PDF suffix.
IMAGE_FALLBACK_EXTS: tuple[str, ...] = (".jpg", ".jpeg", ".png", ".tif", ".tiff", ".gif", ".pdf")

#: Host substrings identifying external database/code links excluded from supplement inventories.
DB_ACCESSION_HOST_HINTS: tuple[str, ...] = (
    "ncbi.nlm.nih.gov/geo",
    "ncbi.nlm.nih.gov/sra",
    "ncbi.nlm.nih.gov/bioproject",
    "ncbi.nlm.nih.gov/nuccore",
    "ebi.ac.uk/arrayexpress",
    "ebi.ac.uk/ena",
    "ebi.ac.uk/biostudies",
    "github.com",
    "gitlab.com",
    "rcsb.org",
    "uniprot.org",
    "encodeproject.org",
    "nemoarchive.org",
    "brainimagelibrary.org",
    "cellxgene",
    "ucsc.edu",
    "proteomexchange.org",
    "pride",
)

#: Accession token pattern identifying database identifiers excluded from supplement inventories.
DB_ACCESSION_RE = re.compile(
    r"\b(?:GSE\d+|GSM\d+|SRP\d+|SRR\d+|PRJNA\d+|PRJEB\d+|E-MTAB-\d+|PXD\d+|PDB:\s*\w{4})\b",
    re.IGNORECASE,
)

_DOCTYPE_RE = re.compile(rb"<!DOCTYPE\b(?:\[[^\]]*\]|[^>])*>", re.IGNORECASE)
_VERSION_KEY_RE = re.compile(r"^(PMC\d+)\.(\d+)/(.+)$", re.IGNORECASE)
_SUPP_FIG_LABEL_RE = re.compile(r"^(?:fig(?:ure)?\.?\s*)?s\d+", re.IGNORECASE)
_TABLE_EXTS = frozenset({".xlsx", ".xls", ".csv", ".tsv", ".tab"})
_EXTERNAL_SCHEMES = ("http://", "https://", "ftp://")


@dataclass(frozen=True, slots=True)
class JatsAsset:
    """One logical figure or supplement asset declared in JATS XML."""

    item_id: str
    item_type: str
    label: str | None
    caption: str | None
    href: str | None
    kind: str
    source_tag: str


@dataclass(frozen=True, slots=True)
class S3Object:
    """One object entry from a PMC S3 ListObjectsV2 response."""

    key: str
    size: int
    etag: str | None = None

    @property
    def name(self) -> str:
        """Return the relative object path below ``PMC<id>.<ver>/``."""
        return self.key.split("/", 1)[1] if "/" in self.key else self.key


@dataclass(frozen=True, slots=True)
class PmcSyncResult:
    """Summary of one paper's versioned PMC S3 synchronization."""

    paper_key: str
    pmcid: str
    version_prefix: str | None
    xml_fetched: bool
    pdf_fetched: bool
    held_items: int
    deferred_items: int
    unavailable_items: int
    replaced_pdfs: int
    outcome: str


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _clean_text(element: ET.Element | None) -> str | None:
    if element is None:
        return None
    text = " ".join("".join(element.itertext()).split())
    return text or None


def _child_by_tag(element: ET.Element, name: str) -> ET.Element | None:
    for child in element:
        if _local_tag(child.tag) == name:
            return child
    return None


def _iter_descendants(element: ET.Element, name: str) -> Iterable[ET.Element]:
    for node in element.iter():
        if node is not element and _local_tag(node.tag) == name:
            yield node


def _get_href(element: ET.Element) -> str | None:
    raw = element.get(XLINK_HREF) or element.get("href")
    if not raw:
        return None
    stripped = raw.strip()
    return stripped or None


def _is_db_accession(href: str | None, text: str | None = None) -> bool:
    href_low = (href or "").lower()
    if any(hint in href_low for hint in DB_ACCESSION_HOST_HINTS):
        return True
    if href and DB_ACCESSION_RE.search(href):
        return True
    return bool(href_low.startswith(_EXTERNAL_SCHEMES) and text and DB_ACCESSION_RE.search(text))


def _is_external_url(href: str | None) -> bool:
    return bool(href and href.lower().startswith(_EXTERNAL_SCHEMES))


def _parse_jats_root(xml_bytes: bytes) -> ET.Element:
    stripped = xml_bytes.lstrip()
    head = stripped[:64].lower()
    if head.startswith((b"<!doctype html", b"<html", b"<head", b"<script", b"<error")):
        raise ValueError("input is HTML or an XML error payload, not JATS XML")
    try:
        return ET.fromstring(stripped)
    except ET.ParseError:
        cleaned = _DOCTYPE_RE.sub(b"", stripped, count=1)
        return ET.fromstring(cleaned)


def _unique_item_id(candidate: str, seen: set[str]) -> str:
    if candidate not in seen:
        seen.add(candidate)
        return candidate
    suffix = 2
    while f"{candidate}_{suffix}" in seen:
        suffix += 1
    unique = f"{candidate}_{suffix}"
    seen.add(unique)
    return unique


def _classify_fig(label: str | None, href: str | None) -> str:
    lbl_low = (label or "").lower()
    href_low = (href or "").lower()
    if "extended data" in lbl_low or "esm" in href_low:
        return "extended_data"
    if "supp" in lbl_low or _SUPP_FIG_LABEL_RE.match(lbl_low):
        return "supp_fig"
    return "main_fig"


def _classify_supp(label: str | None, href: str | None) -> str:
    lbl_low = (label or "").lower()
    ext = Path(href).suffix.lower() if href else ""
    if ext in VIDEO_EXTS or "movie" in lbl_low or "video" in lbl_low:
        return "supp_movie"
    if "table" in lbl_low or ext in _TABLE_EXTS:
        return "supp_table"
    if "fig" in lbl_low:
        return "supp_fig"
    return "supp_data"


def parse_jats_assets(xml_bytes: bytes) -> list[JatsAsset]:
    """Parse logical figures, supplements, and standalone media from JATS XML.

    Handles JATS XML without an ``<?xml`` declaration (starting at ``<!DOCTYPE article`` or
    ``<article``), includes standalone ``<media>`` tags outside ``<supplementary-material>``,
    and excludes ``<ext-link>`` database/code accessions.

    Parameters
    ----------
    xml_bytes : bytes
        Raw JATS XML document bytes.

    Returns
    -------
    list of JatsAsset
        Logical assets in document order with unique ``item_id`` values.
    """
    root = _parse_jats_root(xml_bytes)
    assets: list[JatsAsset] = []
    seen_ids: set[str] = set()
    handled_media: set[int] = set()

    fig_idx = 0
    for fig in root.iter():
        if _local_tag(fig.tag) != "fig":
            continue
        fig_idx += 1
        label = _clean_text(_child_by_tag(fig, "label"))
        caption = _clean_text(_child_by_tag(fig, "caption"))
        href: str | None = None
        for graphic in _iter_descendants(fig, "graphic"):
            href = _get_href(graphic)
            if href:
                break
        if href is None:
            for media in _iter_descendants(fig, "media"):
                handled_media.add(id(media))
                href = _get_href(media)
                if href:
                    break
        if _is_db_accession(href):
            continue
        item_id = _unique_item_id(fig.get("id") or f"fig_{fig_idx}", seen_ids)
        assets.append(
            JatsAsset(
                item_id=item_id,
                item_type=_classify_fig(label, href),
                label=label,
                caption=caption,
                href=href,
                kind="figure",
                source_tag="fig",
            )
        )

    supp_idx = 0
    for sm in root.iter():
        if _local_tag(sm.tag) != "supplementary-material":
            continue
        supp_idx += 1
        label = _clean_text(_child_by_tag(sm, "label")) or _clean_text(_child_by_tag(sm, "title"))
        caption = _clean_text(_child_by_tag(sm, "caption"))
        media_nodes = list(_iter_descendants(sm, "media"))
        for m in media_nodes:
            handled_media.add(id(m))
        href = next((h for m in media_nodes if (h := _get_href(m))), None) or _get_href(sm)

        # If a <supplementary-material> has no local media/href and only <ext-link> references
        # (such as GEO/GitHub/PDB database links), exclude it rather than creating a false item.
        if href is None:
            ext_links = list(_iter_descendants(sm, "ext-link"))
            if ext_links:
                continue
        if _is_db_accession(href, label):
            continue

        item_id = _unique_item_id(sm.get("id") or f"supp_{supp_idx}", seen_ids)
        assets.append(
            JatsAsset(
                item_id=item_id,
                item_type=_classify_supp(label, href),
                label=label,
                caption=caption,
                href=href,
                kind="supplement",
                source_tag="supplementary-material",
            )
        )

    media_idx = 0
    for media in root.iter():
        if _local_tag(media.tag) != "media" or id(media) in handled_media:
            continue
        href = _get_href(media)
        if not href or _is_external_url(href) or _is_db_accession(href):
            continue
        media_idx += 1
        label = _clean_text(_child_by_tag(media, "label")) or Path(href).name
        caption = _clean_text(_child_by_tag(media, "caption"))
        ext = Path(href).suffix.lower()
        item_type = "supp_movie" if ext in VIDEO_EXTS else "supp_data"
        item_id = _unique_item_id(media.get("id") or f"media_{media_idx}", seen_ids)
        assets.append(
            JatsAsset(
                item_id=item_id,
                item_type=item_type,
                label=label,
                caption=caption,
                href=href,
                kind="supplement",
                source_tag="media",
            )
        )

    return assets


def _single_part_md5(etag: str | None) -> str | None:
    if not etag:
        return None
    cleaned = etag.strip().strip('"').lower()
    if (
        len(cleaned) == 32
        and "-" not in cleaned
        and all(ch in "0123456789abcdef" for ch in cleaned)
    ):
        return cleaned
    return None


def _s3_get(
    client: PacedClient,
    url: str,
    *,
    expected_etag: str | None = None,
) -> HttpResult:
    expected_md5 = _single_part_md5(expected_etag)

    def _validate_md5(result: HttpResult) -> None:
        resp_md5 = _single_part_md5(result.headers.get("etag")) or expected_md5
        if resp_md5 is not None:
            actual = hashlib.md5(result.body, usedforsecurity=False).hexdigest()
            if actual != resp_md5:
                raise TryAgain(f"MD5 mismatch for {url}")

    return client.request("GET", url, allow_statuses=(200,), validate=_validate_md5)


def _list_pmc_versions_with_client(
    pmcid: str,
    client: PacedClient,
    *,
    bucket_url: str = BUCKET_URL,
) -> tuple[str | None, list[S3Object]]:
    norm_pmc = pmcid.strip().upper()
    if not norm_pmc.startswith("PMC"):
        norm_pmc = f"PMC{norm_pmc}"
    base = bucket_url.rstrip("/")
    token: str | None = None
    by_version: dict[int, tuple[str, list[S3Object]]] = {}

    while True:
        params: dict[str, str] = {"list-type": "2", "prefix": f"{norm_pmc}."}
        if token is not None:
            params["continuation-token"] = token
        url = f"{base}/?{urllib.parse.urlencode(params)}"
        result = _s3_get(client, url)
        root = ET.fromstring(result.body)
        for node in root.iter():
            if _local_tag(node.tag) != "Contents":
                continue
            key_text = _clean_text(_child_by_tag(node, "Key"))
            size_text = _clean_text(_child_by_tag(node, "Size"))
            etag_text = _clean_text(_child_by_tag(node, "ETag"))
            if not key_text:
                continue
            match = _VERSION_KEY_RE.match(key_text)
            if not match or match.group(1).upper() != norm_pmc:
                continue
            version = int(match.group(2))
            prefix = f"{match.group(1)}.{version}"
            size = int(size_text) if size_text and size_text.isdigit() else 0
            etag = etag_text.strip('"') if etag_text else None
            bucket = by_version.setdefault(version, (prefix, []))
            bucket[1].append(S3Object(key=key_text, size=size, etag=etag))

        truncated = (_clean_text(_child_by_tag(root, "IsTruncated")) or "").lower() == "true"
        token = _clean_text(_child_by_tag(root, "NextContinuationToken")) if truncated else None
        if not truncated or not token:
            break

    if not by_version:
        return None, []
    latest_ver = max(by_version)
    prefix, objects = by_version[latest_ver]
    return prefix, sorted(objects, key=lambda obj: obj.key)


def list_pmc_versions(
    pmcid: str,
    transport: Transport,
    limiter: RateLimiter,
    *,
    bucket_url: str = BUCKET_URL,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[str | None, list[S3Object]]:
    """List ``s3://pmc-oa-opendata`` for ``pmcid`` and return its highest version prefix and objects.

    Parameters
    ----------
    pmcid : str
        PubMed Central identifier (e.g. ``"PMC9001"``).
    transport : Transport
        HTTP transport for S3 ListObjectsV2 queries.
    limiter : RateLimiter
        Rate limiter pacing bucket requests.
    bucket_url : str
        Base URL of the S3 bucket.
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Retry attempts per request.
    sleep : callable
        Backoff sleep function.

    Returns
    -------
    tuple of (str or None, list of S3Object)
        ``(latest_prefix, objects)`` where ``latest_prefix`` has the form ``PMC<id>.<ver>``,
        or ``(None, [])`` if no versioned objects exist.
    """
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    return _list_pmc_versions_with_client(pmcid, client, bucket_url=bucket_url)


def match_s3_object(href: str | None, objects_by_name: Mapping[str, S3Object]) -> S3Object | None:
    """Match a JATS ``xlink:href`` to an S3 object in a paper's versioned prefix."""
    if not href:
        return None
    base_name = Path(href).name
    if base_name in objects_by_name:
        return objects_by_name[base_name]
    if href in objects_by_name:
        return objects_by_name[href]
    for ext in IMAGE_FALLBACK_EXTS:
        candidate = f"{base_name}{ext}"
        if candidate in objects_by_name:
            return objects_by_name[candidate]
    lower_map = {name.lower(): obj for name, obj in objects_by_name.items()}
    if base_name.lower() in lower_map:
        return lower_map[base_name.lower()]
    for ext in IMAGE_FALLBACK_EXTS:
        candidate = f"{base_name}{ext}".lower()
        if candidate in lower_map:
            return lower_map[candidate]
    target_stem = Path(base_name).stem.lower()
    stem_matches = [
        obj for name, obj in objects_by_name.items() if Path(name).stem.lower() == target_stem
    ]
    if stem_matches:
        return max(stem_matches, key=lambda obj: (obj.size, obj.key))
    return None


def replace_lower_tier_pdfs(tables: PaperTables, paper_keys: Iterable[str]) -> dict[str, int]:
    """Drop automated lower-tier PDFs superseded by held PMC XML, preserving human uploads.

    Returns
    -------
    dict of str to int
        Per-paper count of dropped automated PDF rows for keys with at least one drop.
    """
    dropped_by_key: dict[str, int] = {}
    for key in paper_keys:
        dropped = 0
        for row in replaced_pdfs(tables.files_for(key)):
            tables.drop_file(row)
            dropped += 1
        if dropped > 0:
            dropped_by_key[key] = dropped
    return dropped_by_key


def _sync_pmc_paper_with_client(
    tables: PaperTables,
    paper: str,
    pmcid: str,
    client: PacedClient,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    bucket_url: str = BUCKET_URL,
    commit: bool = True,
    embargo_days: int = EMBARGO_DAYS,
) -> PmcSyncResult:
    key = paper_key(paper)
    base = bucket_url.rstrip("/")

    version_prefix, objects = _list_pmc_versions_with_client(pmcid, client, bucket_url=base)
    if version_prefix is None:
        tables.attempt(
            {"paper": key, "tier": "pmc", "date": today, "outcome": "absent", "detail": pmcid}
        )
        return PmcSyncResult(
            paper_key=key,
            pmcid=pmcid,
            version_prefix=None,
            xml_fetched=False,
            pdf_fetched=False,
            held_items=0,
            deferred_items=0,
            unavailable_items=0,
            replaced_pdfs=0,
            outcome="absent",
        )

    objects_by_name = {Path(obj.name).name: obj for obj in objects}
    xml_obj = next((obj for obj in objects if obj.name.lower().endswith(".xml")), None)
    pdf_obj = next((obj for obj in objects if obj.name.lower().endswith(".pdf")), None)

    xml_fetched = False
    pdf_fetched = False
    held_items = 0
    deferred_items = 0
    unavailable_items = 0

    if xml_obj is not None:
        xml_url = f"{base}/{xml_obj.key}"
        xml_res = _s3_get(client, xml_url, expected_etag=xml_obj.etag)
        xml_bytes = xml_res.body
        tables.write_file(
            key,
            "xml",
            f"{article_base(key)}.xml",
            xml_bytes,
            tier="pmc",
            state="held",
            source="pmc",
            url=xml_url,
            fetched=today,
            etag=xml_obj.etag,
            mime="application/xml",
        )
        xml_fetched = True

        for asset in parse_jats_assets(xml_bytes):
            s3_obj = match_s3_object(asset.href, objects_by_name)
            if s3_obj is None:
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "declared_unavailable",
                        "href": asset.href,
                        "discovered_from": "jats_xml",
                        "note": "absent from PMC S3",
                    }
                )
                unavailable_items += 1
                continue

            fname = Path(s3_obj.name).name
            if not safe_name(fname):
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "declared_unavailable",
                        "href": asset.href,
                        "discovered_from": "jats_xml",
                        "note": "unsafe S3 filename",
                    }
                )
                unavailable_items += 1
                continue

            obj_url = f"{base}/{s3_obj.key}"
            if (
                maybe_record_deferred_asset(
                    tables,
                    key,
                    item_id=asset.item_id,
                    file_name=fname,
                    url=obj_url,
                    size=s3_obj.size,
                    kind=asset.kind,
                    item_type=asset.item_type,
                    label=asset.label,
                    caption=asset.caption,
                    href=asset.href,
                    tier="pmc",
                    source="pmc",
                    discovered_from="jats_xml",
                    etag=s3_obj.etag,
                    supplement_max_bytes=supplement_max_bytes,
                    client=client,
                )
                is not None
            ):
                deferred_items += 1
                continue

            asset_res = _s3_get(client, obj_url, expected_etag=s3_obj.etag)
            payload = asset_res.body
            content_type = (asset_res.headers.get("content-type") or "").lower()
            if content_type.startswith("video/"):
                record_deferred_asset(
                    tables,
                    key,
                    item_id=asset.item_id,
                    file_name=fname,
                    url=obj_url,
                    size=s3_obj.size,
                    kind=asset.kind,
                    item_type="supp_movie",
                    label=asset.label,
                    caption=asset.caption,
                    href=asset.href,
                    tier="pmc",
                    source="pmc",
                    discovered_from="jats_xml",
                    etag=s3_obj.etag,
                    reason="video content-type",
                )
                deferred_items += 1
                continue

            try:
                ver = verify_asset(payload, fname, asset.kind)
            except PdfDependencyError:
                ver = None

            if ver is not None and ver.state == "lost":
                tables.put_item(
                    {
                        "paper": key,
                        "item_id": asset.item_id,
                        "item_type": asset.item_type,
                        "label": asset.label,
                        "caption": asset.caption,
                        "state": "lost",
                        "href": asset.href,
                        "discovered_from": "jats_xml",
                        "note": ver.reason,
                    }
                )
                continue

            asset_state = ver.state if ver is not None else "held"
            asset_mime = (ver.mime if ver is not None and ver.mime else None) or (
                content_type or None
            )
            asset_note = ver.reason if (ver is not None and asset_state != "held") else None

            tables.write_file(
                key,
                asset.kind,
                fname,
                payload,
                tier="pmc",
                state=asset_state,
                source="pmc",
                url=obj_url,
                label=asset.label,
                caption=asset.caption,
                fetched=today,
                etag=s3_obj.etag,
                width=ver.width if ver is not None else None,
                height=ver.height if ver is not None else None,
                effective_dpi=ver.effective_dpi if ver is not None else None,
                mime=asset_mime,
                note=asset_note,
            )
            tables.put_item(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "item_type": asset.item_type,
                    "label": asset.label,
                    "caption": asset.caption,
                    "state": asset_state,
                    "href": asset.href,
                    "discovered_from": "jats_xml",
                    "note": asset_note,
                }
            )
            tables.put_item_file(
                {
                    "paper": key,
                    "item_id": asset.item_id,
                    "file_kind": asset.kind,
                    "file_name": fname,
                    "role": "primary",
                }
            )
            if asset_state == "held":
                held_items += 1
    elif pdf_obj is not None:
        pdf_url = f"{base}/{pdf_obj.key}"
        pdf_res = _s3_get(client, pdf_url, expected_etag=pdf_obj.etag)
        tables.write_file(
            key,
            "pdf",
            f"{article_base(key)}.pdf",
            pdf_res.body,
            tier="pmc",
            state="held",
            source="pmc",
            url=pdf_url,
            fetched=today,
            etag=pdf_obj.etag,
            mime="application/pdf",
        )
        pdf_fetched = True

    tables.attempt(
        {
            "paper": key,
            "tier": "pmc",
            "date": today,
            "outcome": "fetched",
            "detail": f"{version_prefix} v{LAYOUT}",
        }
    )

    replaced_count = 0
    if commit:
        settle(tables, today, embargo_days=embargo_days)
        tables.save(today)
        if xml_fetched:
            replaced_count = replace_lower_tier_pdfs(tables, (key,)).get(key, 0)
            if replaced_count > 0:
                settle(tables, today, embargo_days=embargo_days)
                tables.save(today)

    return PmcSyncResult(
        paper_key=key,
        pmcid=pmcid,
        version_prefix=version_prefix,
        xml_fetched=xml_fetched,
        pdf_fetched=pdf_fetched,
        held_items=held_items,
        deferred_items=deferred_items,
        unavailable_items=unavailable_items,
        replaced_pdfs=replaced_count,
        outcome="fetched",
    )


def sync_pmc_paper(
    tables: PaperTables,
    paper: str,
    pmcid: str,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    supplement_max_bytes: int | None = None,
    bucket_url: str = BUCKET_URL,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
    commit: bool = True,
    embargo_days: int = EMBARGO_DAYS,
) -> PmcSyncResult:
    """Sync one paper from versioned ``s3://pmc-oa-opendata`` (``PMC<id>.<ver>/``).

    Writes PMC XML and in-policy figures/supplements, emits ``declared_unavailable`` for
    XML-declared assets absent from S3 and ``cataloged_deferred`` via
    :func:`labpaper.curation.assets.maybe_record_deferred_asset` for videos or oversized
    supplements, and replaces automated lower-tier PDFs only after PMC XML and tables commit
    (never deleting ``source == "human_upload"`` files).

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    paper : str
        Paper key to synchronize.
    pmcid : str
        PubMed Central identifier (e.g. ``"PMC9001"``).
    transport : Transport
        HTTP transport for S3 requests.
    limiter : RateLimiter
        Rate limiter pacing bucket requests.
    today : datetime.date
        UTC sync date.
    supplement_max_bytes : int, optional
        Override supplement download size cap in bytes; defaults to 100 MiB for priority
        papers and 10 MiB for bulk GEO papers.
    bucket_url : str
        Base URL of the PMC S3 bucket.
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Retry attempts per request.
    sleep : callable
        Backoff sleep function.
    commit : bool
        When True (default), commit PMC XML before dropping automated lower-tier PDFs in a
        second commit.
    embargo_days : int
        Publication embargo window in days; ``0`` disables the embargo wait.

    Returns
    -------
    PmcSyncResult
        Summary of fetched, deferred, unavailable, and replaced assets.
    """
    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    return _sync_pmc_paper_with_client(
        tables,
        paper,
        pmcid,
        client,
        today,
        supplement_max_bytes=supplement_max_bytes,
        bucket_url=bucket_url,
        commit=commit,
        embargo_days=embargo_days,
    )


def pmc_sync(
    tables: PaperTables,
    transport: Transport,
    limiter: RateLimiter,
    today: dt.date,
    *,
    paper_keys: Iterable[str] | None = None,
    supplement_max_bytes: int | None = None,
    bucket_url: str = BUCKET_URL,
    traffic: Traffic | None = None,
    timeout: float = 30.0,
    tries: int = 3,
    sleep: Callable[[float], None] = time.sleep,
    commit: bool = True,
    embargo_days: int = EMBARGO_DAYS,
) -> list[PmcSyncResult]:
    """Synchronize multiple papers with PMCIDs from versioned ``s3://pmc-oa-opendata``.

    When ``commit`` is True (default), commits fetched PMC XML and assets first, then drops
    replaced automated lower-tier PDFs in a second atomic commit (always preserving human
    uploads).

    Parameters
    ----------
    tables : PaperTables
        Loaded mutable store tables.
    transport : Transport
        HTTP transport for S3 requests.
    limiter : RateLimiter
        Rate limiter pacing bucket requests.
    today : datetime.date
        UTC sync date.
    paper_keys : iterable of str, optional
        Explicit subset of paper keys to sync; when omitted, syncs all papers carrying a
        ``pmcid`` that are not retracted or skipped.
    supplement_max_bytes : int, optional
        Override supplement size cap in bytes for every synced paper.
    bucket_url : str
        Base URL of the PMC S3 bucket.
    traffic : Traffic, optional
        Optional request and byte counter.
    timeout : float
        Per-request socket timeout in seconds.
    tries : int
        Retry attempts per request.
    sleep : callable
        Backoff sleep function.
    commit : bool
        When True (default), settle and commit via :meth:`PaperTables.save`.
    embargo_days : int
        Publication embargo window in days; ``0`` disables the embargo wait.

    Returns
    -------
    list of PmcSyncResult
        One result per attempted paper in deterministic key order.
    """
    if paper_keys is None:
        targets = sorted(
            key
            for key, row in tables.papers.items()
            if row.get("pmcid") and not row.get("retracted") and row.get("status") != "skipped"
        )
    else:
        targets = [paper_key(k) for k in paper_keys if paper_key(k) in tables.papers]

    client = PacedClient(
        transport,
        limiter,
        traffic=traffic,
        timeout=timeout,
        tries=tries,
        sleep=sleep,
    )
    raw_results: list[PmcSyncResult] = []
    xml_keys: list[str] = []

    for key in targets:
        pmcid = tables.papers[key].get("pmcid")
        if not pmcid:
            continue
        res = _sync_pmc_paper_with_client(
            tables,
            key,
            str(pmcid),
            client,
            today,
            supplement_max_bytes=supplement_max_bytes,
            bucket_url=bucket_url,
            commit=False,
        )
        raw_results.append(res)
        if res.xml_fetched:
            xml_keys.append(key)

    if not raw_results or not commit:
        return raw_results

    settle(tables, today, embargo_days=embargo_days)
    tables.save(today)

    replaced_by_key = replace_lower_tier_pdfs(tables, xml_keys)
    if replaced_by_key:
        settle(tables, today, embargo_days=embargo_days)
        tables.save(today)

    return [
        PmcSyncResult(
            paper_key=r.paper_key,
            pmcid=r.pmcid,
            version_prefix=r.version_prefix,
            xml_fetched=r.xml_fetched,
            pdf_fetched=r.pdf_fetched,
            held_items=r.held_items,
            deferred_items=r.deferred_items,
            unavailable_items=r.unavailable_items,
            replaced_pdfs=replaced_by_key.get(r.paper_key, 0),
            outcome=r.outcome,
        )
        for r in raw_results
    ]
