import gzip
import os
import pickle
import time
from typing import Dict, Optional, Set

from utils.retry_policy import CONTENT, TRANSIENT, retry_delay

_frozen: Dict[str, Dict] = {}

_VALID_KINDS = (TRANSIENT, CONTENT)


def _now_ts() -> int:
    return int(time.time())


def _resolve_now(now=None):
    if now is None:
        return _now_ts()
    if isinstance(now, bool):
        return _now_ts()
    if isinstance(now, int):
        return now
    try:
        value = float(now)
    except (TypeError, ValueError):
        return _now_ts()
    return int(value) if value.is_integer() else value


def _coerce_ts(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _coerce_optional_ts(value) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _normalize_entry(entry) -> Optional[Dict]:
    """Normalize a stored entry (current or legacy shape) into the rung state.

    Legacy fields: ``bad_count`` -> ``failures``, ``frozen_until`` ->
    ``retry_after``, ``last_bad`` -> ``last_failed_at``, ``last_good`` kept.
    Returns None when the entry is not a mapping (malformed).
    """
    if not isinstance(entry, dict):
        return None
    raw_failures = entry.get("failures", entry.get("bad_count", 0))
    try:
        failures = max(0, int(raw_failures))
    except (TypeError, ValueError):
        failures = 0
    kind = entry.get("kind")
    if kind not in _VALID_KINDS:
        kind = TRANSIENT
    raw_last_failed = entry.get("last_failed_at", entry.get("last_bad", 0))
    raw_retry_after = entry.get("retry_after", entry.get("frozen_until"))
    return {
        "failures": failures,
        "kind": kind,
        "last_failed_at": _coerce_ts(raw_last_failed, 0),
        "retry_after": _coerce_optional_ts(raw_retry_after),
        "last_good": _coerce_ts(entry.get("last_good", 0), 0),
    }


def mark_url_bad(url: str, kind: str = TRANSIENT, now=None) -> None:
    if not url:
        return
    now_ts = _resolve_now(now)
    existing = _normalize_entry(_frozen.get(url))
    failures = (existing["failures"] if existing else 0) + 1
    if kind not in _VALID_KINDS:
        kind = TRANSIENT
    _frozen[url] = {
        "failures": failures,
        "kind": kind,
        "last_failed_at": now_ts,
        "retry_after": now_ts + retry_delay(failures, kind, scope="url"),
        "last_good": existing["last_good"] if existing else 0,
    }


def mark_url_good(url: str, now=None) -> None:
    if not url:
        return
    # A success clears the ladder so the next failure starts at rung 1.
    _frozen.pop(url, None)


def is_url_frozen(url: str, now=None) -> bool:
    meta = _frozen.get(url)
    if not meta:
        return False
    retry_after = meta.get("retry_after")
    if retry_after is None:
        return False
    now_ts = _resolve_now(now)
    # Read-only: an expired window keeps the failure rung for the next failure.
    return now_ts < retry_after


def get_current_frozen_set(now=None) -> Set[str]:
    now_ts = _resolve_now(now)
    res = set()
    for url, meta in list(_frozen.items()):
        if not isinstance(meta, dict):
            continue
        retry_after = meta.get("retry_after")
        if retry_after is not None and now_ts < retry_after:
            res.add(url)
    return res


def load(path: Optional[str]) -> None:
    if not path or not os.path.exists(path):
        return
    try:
        with gzip.open(path, "rb") as f:
            data = pickle.load(f)
            if isinstance(data, dict):
                for k, v in data.items():
                    if not isinstance(k, str) or k in _frozen:
                        continue
                    normalized = _normalize_entry(v)
                    if normalized is not None:
                        _frozen[k] = normalized
    except Exception:
        pass


def save(path: Optional[str]) -> None:
    if not path:
        return
    try:
        dirp = os.path.dirname(path)
        if dirp:
            os.makedirs(dirp, exist_ok=True)
        with gzip.open(path, "wb") as f:
            pickle.dump(_frozen, f)
    except Exception:
        pass


__all__ = ["mark_url_bad", "mark_url_good", "is_url_frozen", "get_current_frozen_set", "load", "save"]
