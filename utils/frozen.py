"""Legacy URL-freeze helpers backed by the durable scan state store.

Historically this module kept an in-memory ``_frozen`` dict persisted to
``output/data/frozen.gz``.  The scanner work moved durable failure/backoff
state into :class:`utils.scan.store.ScanStateStore`; this module is now a
compatibility adapter:

* Without a bound store (isolated tests, legacy callers) every function keeps
  its exact historical in-memory behaviour.
* With a bound store (``bind_store`` / ``unbind_store``), read helpers
  (``is_url_frozen``, ``get_current_frozen_set``) also reflect store failed
  items and open URL circuits read-only, and ``mark_url_bad`` /
  ``mark_url_good`` mirror their state into the store on a best-effort basis.
* ``import_legacy_frozen(store, path, now=...)`` migrates a legacy
  ``frozen.gz`` file into the store (delegates to ``store.import_frozen``).
"""

import gzip
import os
import pickle
import time
from typing import Any, Dict, Optional, Set

MAX_BACKOFF = 24 * 3600
BASE_BACKOFF = 60

_frozen: Dict[str, Dict] = {}

# Optional durable store binding (set by main.py / tests).
_bound_store: Any = None
_store_frozen: Set[str] = set()


def _now_ts() -> int:
    return int(time.time())


def _now(now: Optional[float] = None) -> float:
    return float(time.time() if now is None else now)


def bind_store(store: Any) -> None:
    """Bind a scan state store to this adapter (idempotent)."""
    global _bound_store
    _bound_store = store
    if store is not None:
        sync_from_store(store)


def unbind_store() -> None:
    """Drop the store binding and clear the mirrored frozen URL set."""
    global _bound_store
    _bound_store = None
    _store_frozen.clear()


def get_bound_store() -> Any:
    return _bound_store


def _store_frozen_urls(store: Any, now: Optional[float] = None) -> Set[str]:
    """Read frozen URLs from ``store`` without mutating it."""
    at = _now(now)
    urls: Set[str] = set()
    try:
        failed = store.list_items(state="failed")
    except Exception:
        failed = []
    for item in failed or []:
        next_retry = getattr(item, "next_retry_at", None)
        if next_retry is not None and next_retry > at:
            url = getattr(item, "url", None)
            if url:
                urls.add(url)
    try:
        circuits = store.list_scope_health(scope="url")
    except Exception:
        circuits = []
    for health in circuits or []:
        state = getattr(health, "state", None)
        if state not in ("open", "half_open"):
            continue
        open_until = getattr(health, "open_until", None)
        if open_until is None or open_until > at:
            key = getattr(health, "key", None)
            if key:
                urls.add(key)
    return urls


def _is_frozen_in_store(store: Any, url: str, now: Optional[float] = None) -> bool:
    """Read-only direct lookup of store failure/circuit for ``url``."""
    at = _now(now)
    candidates = [url]
    try:
        from utils.scan.priority import normalize_url

        normalized = normalize_url(url)
        if normalized and normalized not in candidates:
            candidates.append(normalized)
    except Exception:
        normalized = None
    for key in candidates:
        try:
            item = store.get_item(key)
        except Exception:
            item = None
        if item is not None:
            state = getattr(item, "state", None)
            next_retry = getattr(item, "next_retry_at", None)
            if state == "failed" and (next_retry is None or next_retry > at):
                return True
    for scope_key in candidates:
        try:
            health = store.get_scope_health("url", scope_key)
        except Exception:
            health = None
        if health is not None and getattr(health, "state", None) in ("open", "half_open"):
            open_until = getattr(health, "open_until", None)
            if open_until is None or open_until > at:
                return True
    # Fingerprinted unit keys (url|^{headers}) are not addressable by raw URL;
    # fall back to scanning failed items/circuits by their ``url`` field.
    try:
        failed = store.list_items(state="failed")
    except Exception:
        failed = []
    for item in failed or []:
        item_url = getattr(item, "url", None)
        if item_url != url and (not normalized or item_url != normalized):
            continue
        next_retry = getattr(item, "next_retry_at", None)
        if next_retry is None or next_retry > at:
            return True
    try:
        circuits = store.list_scope_health(scope="url")
    except Exception:
        circuits = []
    for health in circuits or []:
        if getattr(health, "state", None) not in ("open", "half_open"):
            continue
        key = getattr(health, "key", None)
        if key != url and (not normalized or key != normalized):
            continue
        open_until = getattr(health, "open_until", None)
        if open_until is None or open_until > at:
            return True
    return False


def sync_from_store(store: Any = None, *, now: Optional[float] = None) -> Set[str]:
    """Refresh the in-memory mirror from ``store`` and return the frozen set."""
    global _store_frozen
    target = store if store is not None else _bound_store
    if target is None:
        return set()
    try:
        _store_frozen = _store_frozen_urls(target, now=now)
    except Exception:
        _store_frozen = set()
    return set(_store_frozen)


def import_legacy_frozen(store: Any, path: Optional[str], *, now: Optional[float] = None) -> int:
    """Import a legacy ``frozen.gz`` file into ``store``; returns imported count."""
    if store is None or not path:
        return 0
    try:
        return int(store.import_frozen(path, now=now) or 0)
    except Exception:
        return 0


def mark_url_bad(url: str, initial: bool = False) -> None:
    if not url:
        return
    meta = _frozen.setdefault(url, {"bad_count": 0, "last_bad": 0, "last_good": 0, "frozen_until": None})
    if initial:
        meta["bad_count"] = max(meta["bad_count"], 3)
    meta["bad_count"] += 1
    meta["last_bad"] = _now_ts()
    backoff = min(MAX_BACKOFF, (2 ** meta["bad_count"]) * BASE_BACKOFF)
    meta["frozen_until"] = _now_ts() + backoff
    if _bound_store is not None:
        _store_frozen.add(url)
        _sync_bad_to_store(url, meta)

def _sync_bad_to_store(url: str, meta: Dict) -> None:
    store = _bound_store
    if store is None:
        return
    try:
        from utils.scan.contracts import ITEM_FAILED, Scope, ScanItem
        from utils.scan.priority import normalize_url

        now = _now(meta.get("last_bad"))
        next_retry = meta.get("frozen_until")
        existing = store.get_item(url)
        if existing is None:
            item = ScanItem(
                unit_key=url,
                url=url,
                state=ITEM_FAILED,
                failures=int(meta.get("bad_count") or 1),
                last_error_class="unknown",
                next_retry_at=next_retry,
                created_at=now,
                updated_at=now,
            )
            store.upsert_item(item)
        # Open a URL circuit keyed by the normalized URL: the scheduler checks
        # circuits by normalized unit URL, and ``is_url_frozen`` reflects open
        # URL circuits read-only for legacy callers.
        circuit_key = normalize_url(url) or url
        try:
            health = store.get_scope_health(Scope.URL.value, circuit_key)
            if health is not None and health.state in ("open", "half_open"):
                open_until = health.open_until
                if open_until is not None and open_until >= (next_retry or 0):
                    return
            store.open_circuit(
                Scope.URL.value,
                circuit_key,
                open_until=float(next_retry or now),
                error_class="unknown",
                now=now,
            )
        except Exception:
            pass
    except Exception:
        pass


def mark_url_good(url: str) -> None:
    if not url:
        return
    meta = _frozen.get(url)
    if meta:
        meta["last_good"] = _now_ts()
        meta["bad_count"] = max(0, meta.get("bad_count", 0) - 1)
        meta["frozen_until"] = None
        if meta["bad_count"] == 0:
            _frozen.pop(url, None)
    _store_frozen.discard(url)
    _sync_good_to_store(url)


def _sync_good_to_store(url: str) -> None:
    store = _bound_store
    if store is None:
        return
    try:
        from utils.scan.contracts import ITEM_FAILED, ITEM_PENDING, Scope, ScanItem

        existing = store.get_item(url)
        if existing is not None and existing.state == ITEM_FAILED and existing.result is None:
            # ``upsert_item`` preserves existing progress, so reset through the
            # dedicated transition.
            store.reset_item(url, now=_now())
        try:
            from utils.scan.priority import normalize_url

            circuit_key = normalize_url(url) or url
        except Exception:
            circuit_key = url
        for key in {url, circuit_key}:
            try:
                store.close_circuit(Scope.URL.value, key, now=_now())
            except Exception:
                pass
    except Exception:
        pass


def is_url_frozen(url: str) -> bool:
    meta = _frozen.get(url)
    if meta:
        fu = meta.get("frozen_until")
        if fu:
            now = _now_ts()
            if fu > now:
                return True
            meta["frozen_until"] = None
            meta["bad_count"] = max(0, meta.get("bad_count", 0) - 1)
            if meta["bad_count"] == 0:
                _frozen.pop(url, None)
    if url in _store_frozen:
        # Expire the mirror lazily if the store says it is no longer frozen.
        store = _bound_store
        if store is None:
            return True
        if _is_frozen_in_store(store, url, now=_now_ts()):
            return True
        _store_frozen.discard(url)
        return False
    if _bound_store is not None:
        return _is_frozen_in_store(_bound_store, url, now=_now_ts())
    return False


def get_current_frozen_set() -> Set[str]:
    now = _now_ts()
    res = set()
    for url, meta in list(_frozen.items()):
        fu = meta.get("frozen_until")
        if fu and fu > now:
            res.add(url)
        else:
            is_url_frozen(url)
    if _bound_store is not None:
        res |= sync_from_store(_bound_store, now=now)
    else:
        res |= set(_store_frozen)
    return res


def load(path: Optional[str]) -> None:
    if not path or not os.path.exists(path):
        return
    try:
        with gzip.open(path, "rb") as f:
            data = pickle.load(f)
            if isinstance(data, dict):
                for k, v in data.items():
                    if k not in _frozen:
                        _frozen[k] = v
    except Exception:
        pass
    if _bound_store is not None:
        import_legacy_frozen(_bound_store, path)


def save(path: Optional[str]) -> None:
    if not path:
        return
    try:
        dirp = os.path.dirname(path)
        if dirp:
            os.makedirs(dirp, exist_ok=True)
        payload = dict(_frozen)
        if _bound_store is not None:
            now = _now_ts()
            for url in sync_from_store(_bound_store, now=now):
                if url not in payload:
                    payload[url] = {
                        "bad_count": 1,
                        "last_bad": now,
                        "last_good": 0,
                        "frozen_until": now + BASE_BACKOFF,
                    }
        with gzip.open(path, "wb") as f:
            pickle.dump(payload, f)
    except Exception:
        pass


__all__ = [
    "mark_url_bad",
    "mark_url_good",
    "is_url_frozen",
    "get_current_frozen_set",
    "load",
    "save",
    "bind_store",
    "unbind_store",
    "get_bound_store",
    "sync_from_store",
    "import_legacy_frozen",
]
