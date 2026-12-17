"""Pure URL/header dedup and priority scoring.

Wave 1 scanner module.  Imports only the standard library (and, optionally,
sibling scanner contracts); importing it must not touch config, network, files
or the clock.  Every function is deterministic: callers pass ``now`` explicitly.

Design choices / constants are documented inline so tests can rely on ordering
and monotonicity rather than exact magic numbers.
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field
from typing import Iterable
from urllib.parse import urlsplit, urlunsplit

__all__ = [
    "normalize_url",
    "headers_fingerprint",
    "unit_key",
    "ChannelRef",
    "ScanUnit",
    "build_units",
    "sort_units",
    "compute_priority",
    "staleness_from",
]


# ---------------------------------------------------------------------------
# URL / header canonicalization
# ---------------------------------------------------------------------------

_DEFAULT_PORTS = {"http": 80, "https": 443}


def _strip_suffix_and_fragment(url: str) -> str:
    """Drop the pipeline's ``$...`` metadata suffix and any ``#fragment``.

    The existing pipeline splits ``url$extra`` with ``partition("$")`` (see
    ``utils/channel.py`` and ``service/proxy.py``) and the suffix is display /
    whitelist metadata, not part of the request target.
    """
    url = url.strip()
    url = url.partition("$")[0]
    url = url.partition("#")[0]
    return url.strip()


def normalize_url(url: str) -> str:
    """Return a canonical form of ``url`` suitable for deduplication.

    Rules:
    - strip surrounding whitespace; drop ``$...`` metadata suffix and ``#fragment``
    - lowercase scheme and hostname
    - drop default ports (http :80, https :443)
    - keep userinfo, path and query verbatim (query order is NOT normalized)
    - unparseable input is returned as the stripped/suffix-stripped string, never raises
    """
    if not isinstance(url, str):
        try:
            url = str(url)
        except Exception:
            return ""
    raw = _strip_suffix_and_fragment(url)
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
    except ValueError:
        return raw

    scheme = parts.scheme.lower()
    netloc = parts.netloc
    if netloc:
        userinfo = ""
        hostport = netloc
        if "@" in netloc:
            userinfo, _, hostport = netloc.rpartition("@")
            userinfo += "@"
        host = hostport
        port: str | None = None
        if hostport.startswith("["):
            # IPv6 literal, possibly with :port after the closing bracket.
            end = hostport.find("]")
            if end != -1:
                host = hostport[: end + 1]
                rest = hostport[end + 1 :]
                if rest.startswith(":"):
                    port = rest[1:]
        elif ":" in hostport:
            host, _, port = hostport.rpartition(":")

        host = host.lower()
        # Drop empty or default port for the scheme.  Keep non-numeric ports
        # as-is so malformed input round-trips gracefully.
        if port:
            if port.isdigit() and _DEFAULT_PORTS.get(scheme) == int(port):
                port = None
        elif port == "":
            port = None
        netloc = userinfo + host + (f":{port}" if port else "")

    try:
        return urlunsplit((scheme, netloc, parts.path, parts.query, ""))
    except ValueError:
        return raw


def headers_fingerprint(headers: dict | None) -> str:
    """Stable fingerprint of an HTTP headers mapping.

    Header names are compared case-insensitively and values are trimmed;
    entries are sorted by lowercase name, serialized as canonical JSON
    (compact, ASCII-escaped, UTF-8) and hashed with SHA-256.  ``None`` or an
    empty mapping yields ``""``.  Different keys or values yield different
    fingerprints; insertion order is irrelevant.
    """
    if not headers:
        return ""
    canonical: dict[str, str] = {}
    for key, value in headers.items():
        name = str(key).strip().lower()
        text = "" if value is None else str(value).strip()
        # Duplicate header names differing only in case: keep both
        # deterministically instead of letting insertion order decide.
        if name in canonical and canonical[name] != text:
            existing = canonical[name]
            canonical[name] = "\x00".join(sorted((existing, text)))
        else:
            canonical[name] = text
    payload = json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def unit_key(url: str, headers: dict | None = None) -> str:
    """Deterministic compact key for a ``(normalized_url, headers)`` unit.

    Format: ``"<normalized_url>|<headers_fingerprint>"`` (the fingerprint part
    is omitted when there are no headers, keeping the common case readable).
    """
    normalized = normalize_url(url)
    fingerprint = headers_fingerprint(headers)
    if not fingerprint:
        return normalized
    return f"{normalized}|{fingerprint}"


# ---------------------------------------------------------------------------
# Priority scoring
# ---------------------------------------------------------------------------

# Documented linear weights for ``compute_priority``.  The raw score is a
# weighted sum of the normalized inputs, then squashed through ``x / (1 + x)``
# so the result is bounded in [0, 1) while remaining strictly monotonic in
# every input (for the normalized domain).  ``source_yield`` has a small
# weight so that channel value and staleness dominate when close.
_W_CHANNEL = 0.40
_W_KNOWN = 0.25
_W_STALE = 0.20
_W_YIELD = 0.15


def _clamp01(value: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if math.isnan(number):
        return 0.0
    if number < 0.0:
        return 0.0
    if number > 1.0:
        return 1.0
    return number


def _non_negative(value: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if math.isnan(number) or number < 0.0:
        return 0.0
    if math.isinf(number):
        return 1e9
    return number


def staleness_from(
    last_result_at: float | None, now: float, ttl: float
) -> float:
    """Map last-result timestamp to a non-negative staleness value.

    - never seen (``None``) -> ``1.0``
    - fresh (age <= 0) -> ``0.0``
    - linearly grows with age, reaching ``1.0`` at ``age == ttl``
    - age beyond ``ttl`` keeps growing (>= 1.0), capped only by ``compute_priority``
    """
    if last_result_at is None:
        return 1.0
    try:
        age = float(now) - float(last_result_at)
        ttl_f = float(ttl)
    except (TypeError, ValueError):
        return 1.0
    if math.isnan(age) or age <= 0.0:
        return 0.0
    if not (ttl_f > 0.0):
        return 1.0
    return age / ttl_f


def compute_priority(
    *,
    channel_priority: float = 0.0,
    known_rank: float = 0.0,
    staleness: float = 0.0,
    source_yield: float = 0.5,
    attempt_penalty: float = 0.0,
) -> float:
    """Score one scan unit in ``[0, 1)``; higher means scan sooner.

    All positive dimensions are monotonic non-decreasing (strictly increasing
    on the normalized 0..1 domain); ``attempt_penalty`` monotonically lowers
    the score.  Inputs outside 0..1 are clamped for the positive dimensions;
    ``staleness`` > 1 is clamped to 1 so it cannot swamp the others.
    """
    c = _clamp01(channel_priority)
    k = _clamp01(known_rank)
    s = _clamp01(staleness)
    y = _clamp01(source_yield)
    p = _non_negative(attempt_penalty)

    base = _W_CHANNEL * c + _W_KNOWN * k + _W_STALE * s + _W_YIELD * y
    # Squash into [0, 1); a penalty of 1 already halves the priority, larger
    # penalties keep reducing it asymptotically toward 0.
    if p:
        base = base / (1.0 + p)
    return base / (1.0 + base)


# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ChannelRef:
    """One channel/source referencing a URL (possibly with headers)."""

    category: str
    name: str
    url: str
    headers: dict | None = None
    source: str | None = None
    channel_priority: float = 0.0
    known_rank: float = 0.0
    last_result_at: float | None = None
    attempt_penalty: float = 0.0


@dataclass
class ScanUnit:
    """A deduplicated scan target: one normalized URL + headers set."""

    unit_key: str
    url: str
    headers: dict | None
    refs: list[ChannelRef] = field(default_factory=list)
    priority: float = 0.0
    source: str | None = None


def _ref_priority(ref: ChannelRef, now: float | None, ttl: float) -> float:
    staleness = (
        staleness_from(ref.last_result_at, now, ttl) if now is not None else 0.0
    )
    return compute_priority(
        channel_priority=ref.channel_priority,
        known_rank=ref.known_rank,
        staleness=staleness,
        # A unit-level source_yield is not known at ref time; the default 0.5
        # keeps refs comparable and lets caller-supplied channel factors rank them.
        source_yield=0.5,
        attempt_penalty=ref.attempt_penalty,
    )


def build_units(
    refs: Iterable[ChannelRef],
    *,
    now: float | None = None,
    ttl: float = 3600.0,
) -> list[ScanUnit]:
    """Group refs by ``(normalized_url, headers_fingerprint)`` into ScanUnits.

    - All refs are preserved in first-seen order.
    - ``http://``/``https://`` scheme difference is NOT merged (it is a
      different request target); only case/default-port/suffix/fragment are
      normalized away.
    - Headers are kept as the original dict from the first ref (or None).
    - ``source`` is the first ref's source.
    - ``priority`` is the MAXIMUM of per-ref ``compute_priority`` values: a
      unit serving at least one more valuable/staler channel wins, without
      double-counting duplicate refs from fan-out.
    - When ``now`` is given, per-ref staleness is derived from
      ``last_result_at`` and ``ttl``; otherwise staleness is treated as 0.
    - Returned list is sorted with ``sort_units`` (priority desc, key asc).
    """
    grouped: dict[str, ScanUnit] = {}
    effective_now = now
    for ref in refs:
        key = unit_key(ref.url, ref.headers)
        priority = _ref_priority(ref, effective_now, ttl)
        existing = grouped.get(key)
        if existing is None:
            grouped[key] = ScanUnit(
                unit_key=key,
                url=normalize_url(ref.url),
                headers=ref.headers,
                refs=[ref],
                priority=priority,
                source=ref.source,
            )
        else:
            existing.refs.append(ref)
            if priority > existing.priority:
                existing.priority = priority
    return sort_units(grouped.values())


def sort_units(units: Iterable[ScanUnit]) -> list[ScanUnit]:
    """Return a new list sorted by priority descending, unit_key ascending."""
    return sorted(units, key=lambda u: (-u.priority, u.unit_key))
