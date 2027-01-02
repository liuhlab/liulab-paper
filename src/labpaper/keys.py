"""Canonical paper key normalization, placeholder filtering, and filesystem naming."""

from __future__ import annotations

import hashlib
import os
import re
import time
import urllib.parse
from collections.abc import Iterable
from pathlib import Path

from labpaper.errors import InvalidKeyError

_PAPERS_DIR = "papers"

#: PMIDs below this value linked only from BioProject XML are treated as placeholders.
PLACEHOLDER_BELOW = 100_000

#: Link source string identifying BioProject XML records.
BIOPROJECT_XML = "BioProject XML"

#: Prefix for synthetic local manuscript keys.
LOCAL_PREFIX = "local:"

#: Maximum UTF-8 byte length of a stored file basename (leaving room for ``.zst``).
NAME_MAX_BYTES = 200

#: Maximum UTF-8 byte length of a preserved file extension when truncating long names.
SUFFIX_MAX_BYTES = 16

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_PMID_RE = re.compile(r"(?:pmid:)?(\d+)", re.IGNORECASE)
_DOI_PREFIX_RE = re.compile(r"^(?:doi:|https?://(?:dx\.)?doi\.org/)", re.IGNORECASE)
_LOCAL_RE = re.compile(r"^local:([0-9A-HJKMNP-TV-Z]{26})$", re.IGNORECASE)
_ORCID_HYPHENATED = re.compile(r"\d{4}-\d{4}-\d{4}-\d{3}[\dX]")
_ORCID_COMPACT = re.compile(r"(?<!\d)(\d{4})(\d{4})(\d{4})(\d{3}[\dX])(?!\d)")


def norm_doi(text: str) -> str:
    """Normalize a DOI string by stripping prefixes/URLs and lower-casing."""
    stripped = text.strip()
    return _DOI_PREFIX_RE.sub("", stripped).strip().lower()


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


def is_local_key(key: str) -> bool:
    """Return whether ``key`` is a valid canonical ``local:<26-char ULID>`` key."""
    return bool(_LOCAL_RE.fullmatch(key)) and key.startswith(LOCAL_PREFIX) and key[6:].isupper()


def _encode_crockford(value: int, length: int) -> str:
    chars: list[str] = []
    for _ in range(length):
        chars.append(_CROCKFORD[value & 0x1F])
        value >>= 5
    return "".join(reversed(chars))


def new_local_key(*, timestamp_ms: int | None = None) -> str:
    """Generate a new time-sortable synthetic paper key ``local:<26-char Crockford ULID>``."""
    ts = int(time.time() * 1000) if timestamp_ms is None else timestamp_ms
    if ts < 0 or ts >= (1 << 48):
        raise ValueError(f"ULID timestamp out of 48-bit range: {ts}")
    rand = int.from_bytes(os.urandom(10), "big")
    return f"{LOCAL_PREFIX}{_encode_crockford(ts, 10)}{_encode_crockford(rand, 16)}"


def paper_key(text: str) -> str:
    """Normalize a PMID, DOI, or ``local:<ulid>`` string into its canonical paper key.

    Raises
    ------
    InvalidKeyError
        If ``text`` is not a valid PMID, DOI, or ``local:`` key.

    Examples
    --------
    >>> paper_key("PMID:39637862")
    '39637862'
    >>> paper_key("https://doi.org/10.1101/2024.01.15.575678")
    '10.1101/2024.01.15.575678'
    """
    stripped = text.strip()
    if not stripped:
        raise InvalidKeyError("paper key cannot be empty")
    if local_match := _LOCAL_RE.fullmatch(stripped):
        return f"{LOCAL_PREFIX}{local_match.group(1).upper()}"
    if stripped.lower().startswith(LOCAL_PREFIX):
        raise InvalidKeyError(f"invalid local paper key: {text!r}")
    if pmid_match := _PMID_RE.fullmatch(stripped):
        digits = pmid_match.group(1)
        if int(digits) <= 0:
            raise InvalidKeyError(f"PMID must be positive: {text!r}")
        return str(int(digits))
    doi = norm_doi(stripped)
    if not doi.startswith("10.") or "/" not in doi or any(ch.isspace() for ch in doi):
        raise InvalidKeyError(f"not a valid PMID, DOI, or local key: {text!r}")
    return doi


def is_placeholder(key: str, sources: Iterable[str]) -> bool:
    """Return whether ``key`` is a small BioProject-XML-only placeholder PMID."""
    return key.isdigit() and int(key) < PLACEHOLDER_BELOW and set(sources) <= {BIOPROJECT_XML}


def paper_dir(key: str) -> Path:
    """Return the relative directory for ``key`` under the store root.

    Preserves the GCS ``papers/<group>/<key>`` layout for PMIDs and ``papers/doi/<quoted>``
    for DOIs, and places synthetic local manuscripts under ``papers/local/<ulid>``.

    Examples
    --------
    >>> paper_dir("39637862").as_posix()
    'papers/39637nnn/39637862'
    >>> paper_dir("10.1101/2024.01.15.575678").as_posix()
    'papers/doi/10.1101%2F2024.01.15.575678'
    """
    if key.isdigit():
        return Path(_PAPERS_DIR, f"{key[:-3]}nnn", key)
    if is_local_key(key):
        return Path(_PAPERS_DIR, "local", key.removeprefix(LOCAL_PREFIX))
    return Path(_PAPERS_DIR, "doi", urllib.parse.quote(key, safe=""))


def article_base(key: str) -> str:
    """Return the filesystem-safe basename prefix for ``key``'s XML and PDF files."""
    if key.isdigit():
        return key
    if is_local_key(key):
        return key.removeprefix(LOCAL_PREFIX)
    return urllib.parse.quote(key, safe="")


def safe_name(name: str) -> bool:
    """Return whether ``name`` is a safe single-component filename."""
    return (
        bool(name)
        and "/" not in name
        and "\\" not in name
        and not name.startswith(".")
        and "\x00" not in name
    )


def stored_name(name: str) -> str:
    """Cap ``name`` to 200 UTF-8 bytes with a deterministic hash tag while preserving extension.

    Raises
    ------
    ValueError
        If ``name`` is empty or contains path separators or a leading dot.
    """
    if not safe_name(name):
        raise ValueError(f"unsafe filename: {name!r}")
    encoded = name.encode("utf-8")
    if len(encoded) <= NAME_MAX_BYTES:
        return name
    suffix = Path(name).suffix
    suffix_bytes = suffix.encode("utf-8")
    if len(suffix_bytes) > SUFFIX_MAX_BYTES:
        suffix = ""
        suffix_bytes = b""
    tag = "~" + hashlib.sha256(encoded).hexdigest()[:16]
    tag_bytes = tag.encode("utf-8")
    stem = name[: len(name) - len(suffix)] if suffix else name
    budget = NAME_MAX_BYTES - len(tag_bytes) - len(suffix_bytes)
    trimmed = stem.encode("utf-8")[:budget].decode("utf-8", errors="ignore")
    return f"{trimmed}{tag}{suffix}"
