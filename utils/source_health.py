"""Persistent per-source health state with a stepped retry ladder.

A source (subscribe/EPG url) that fails is not retried on every run: each
consecutive failure pushes its next retry further out (1h -> 6h -> 24h cap, see
``utils.retry_policy.retry_delay(..., scope="source")``). A success clears the
record so the ladder starts over at the first rung.

State is a plain ``dict`` keyed by source url and persisted with gzip+pickle,
mirroring ``utils.frozen``. ``utils.tools.reenable_expired_disabled_urls`` reads
``get_retry_after`` through its ``retry_after_lookup`` hook, which is how an
auto-disabled source comes back: the marker in the config file says "disabled
at T", the health store says "retry after T+n".
"""
import gzip
import os
import pickle
import time
from typing import Dict, Optional

from utils.retry_policy import TRANSIENT, retry_delay

# url -> {"failures": int, "kind": str, "last_failure": int, "retry_after": int}
_health: Dict[str, Dict] = {}


def _now_ts(now=None) -> int:
    """Coerce *now* (None / epoch number / datetime) to epoch seconds."""
    if now is None:
        return int(time.time())
    if isinstance(now, (int, float)):
        return int(now)
    try:
        return int(now.timestamp())
    except AttributeError:
        return int(time.time())


def record_failure(url: str, kind: str = TRANSIENT, now=None) -> int:
    """Record a failed fetch of *url* and return the epoch second it may be retried.

    The delay comes from the source-scope ladder, so repeated failures back off
    instead of hammering a dead source on every update.
    """
    if not url:
        return 0
    now_ts = _now_ts(now)
    meta = _health.get(url) or {}
    failures = int(meta.get("failures", 0)) + 1
    retry_after = now_ts + retry_delay(failures, kind, scope="source")
    _health[url] = {
        "failures": failures,
        "kind": kind,
        "last_failure": now_ts,
        "retry_after": retry_after,
    }
    return retry_after


def record_success(url: str, now=None) -> None:
    """Clear the failure record for *url* (resets the ladder to its first rung)."""
    if not url:
        return
    _health.pop(url, None)


def get_retry_after(url: str) -> Optional[int]:
    """Return the epoch second *url* may be retried, or None when healthy/unknown."""
    if not url:
        return None
    meta = _health.get(url)
    if not meta:
        return None
    retry_after = meta.get("retry_after")
    return int(retry_after) if retry_after is not None else None


def get_failures(url: str) -> int:
    """Return the consecutive failure count recorded for *url* (0 when healthy)."""
    if not url:
        return 0
    return int((_health.get(url) or {}).get("failures", 0))


def is_blocked(url: str, now=None) -> bool:
    """True while *url* is still inside its retry window."""
    retry_after = get_retry_after(url)
    if retry_after is None:
        return False
    return retry_after > _now_ts(now)


def reset() -> None:
    """Drop all in-memory state (tests)."""
    _health.clear()


def load(path: Optional[str]) -> None:
    """Merge persisted health state from *path* (no-op when missing/corrupt)."""
    if not path or not os.path.exists(path):
        return
    try:
        with gzip.open(path, "rb") as f:
            data = pickle.load(f)
        if isinstance(data, dict):
            for url, meta in data.items():
                if isinstance(meta, dict) and url not in _health:
                    _health[url] = meta
    except Exception:
        pass


def save(path: Optional[str]) -> None:
    """Persist the health state to *path* (gzip+pickle)."""
    if not path:
        return
    try:
        dirp = os.path.dirname(path)
        if dirp:
            os.makedirs(dirp, exist_ok=True)
        with gzip.open(path, "wb") as f:
            pickle.dump(dict(_health), f)
    except Exception:
        pass


__all__ = [
    "record_failure",
    "record_success",
    "get_retry_after",
    "get_failures",
    "is_blocked",
    "reset",
    "load",
    "save",
]
