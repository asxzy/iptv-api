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
import tempfile
import time as _time_mod
import weakref
from typing import Any, Dict, Optional, Set

MAX_BACKOFF = 24 * 3600
BASE_BACKOFF = 60

_frozen: Dict[str, Dict] = {}

# Optional durable store binding (set by main.py / tests).
_bound_store: Any = None
_store_frozen: Set[str] = set()
# Legacy in-memory entries snapshot captured while a store is bound so
# unbinding restores exactly the legacy file state.
_bound_pre_frozen: Optional[Dict[str, Dict]] = None


def _now_ts() -> int:
    return int(_time_mod.time())


def _now(now: Optional[float] = None) -> float:
    return float(_time_mod.time() if now is None else now)


def bind_store(store: Any) -> None:
    """Bind a scan state store to this adapter (idempotent)."""
    global _bound_store, _bound_pre_frozen
    if store is _bound_store:
        if store is not None:
            sync_from_store(store)
        return
    _bound_store = store
    if store is not None:
        if _bound_pre_frozen is None:
            _bound_pre_frozen = {k: dict(v) if isinstance(v, dict) else v for k, v in _frozen.items()}
        sync_from_store(store)
    else:
        _bound_pre_frozen = None


def unbind_store() -> None:
    """Drop the store binding and clear mirrored/store-derived state.

    Legacy entries that were already in ``_frozen`` before binding remain
    (restored from the pre-bind snapshot); store-only entries and the stale
    ``_store_frozen`` mirror are cleared so reads reflect only legacy state.
    """
    global _bound_store, _bound_pre_frozen
    _bound_store = None
    _store_frozen.clear()
    if _bound_pre_frozen is not None:
        # Drop store-only entries mirrored into the legacy map while bound;
        # pre-existing legacy entries (even if refreshed while bound) stay.
        for key in list(_frozen):
            if key not in _bound_pre_frozen:
                _frozen.pop(key, None)
        _bound_pre_frozen = None


def get_bound_store() -> Any:
    return _bound_store


def _normalized_url(url: str) -> str:
    try:
        from utils.scan.priority import normalize_url

        return normalize_url(url) or url
    except Exception:
        return url


def _matches_url(value: Optional[str], url: str, normalized: Optional[str]) -> bool:
    """True when ``value`` addresses ``url`` raw, normalized or fingerprinted."""
    if not value:
        return False
    if value == url or (normalized and value == normalized):
        return True
    base = value.split("|", 1)[0] if isinstance(value, str) else value
    if base != value and (base == url or (normalized and base == normalized)):
        return True
    return bool(normalized and _normalized_url(value) == normalized)


def _store_frozen_urls(store: Any, now: Optional[float] = None) -> Set[str]:
    """Read frozen URLs from ``store`` without mutating it.

    Failed items can carry fingerprint-suffixed unit keys (``url|headers``);
    they are matched through their ``url`` field (raw or normalized).  URL
    circuits likewise match on the key raw/normalized.
    """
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
            unit_key = getattr(item, "unit_key", None)
            effective = url or (unit_key.split("|", 1)[0] if isinstance(unit_key, str) else None)
            if effective:
                urls.add(effective)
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
    normalized = _normalized_url(url) if url else None
    candidates = [c for c in (url, normalized) if c]
    for key in list(candidates):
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
    # fall back to scanning failed items/circuits by their url / normalized key.
    try:
        failed = store.list_items(state="failed")
    except Exception:
        failed = []
    for item in failed or []:
        item_url = getattr(item, "url", None)
        if not _matches_url(item_url, url, normalized):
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
        if not _matches_url(key, url, normalized):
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

def _matching_store_items(store: Any, url: str) -> list:
    """All store items whose raw/normalized URL matches ``url`` (any key)."""
    normalized = _normalized_url(url) if url else url
    seen = set()
    matches = []
    try:
        for item in store.list_items() or []:
            unit_key = getattr(item, "unit_key", None)
            if unit_key in seen:
                continue
            item_url = getattr(item, "url", None)
            if _matches_url(item_url, url, normalized) or _matches_url(unit_key, url, normalized):
                seen.add(unit_key)
                matches.append(item)
    except Exception:
        pass
    return matches


def _sync_bad_to_store(url: str, meta: Dict) -> None:
    store = _bound_store
    if store is None:
        return
    try:
        from utils.scan.contracts import ITEM_FAILED, Scope, ScanItem
        from utils.scan.priority import normalize_url

        now = _now(meta.get("last_bad"))
        next_retry = meta.get("frozen_until")
        circuit_key = normalize_url(url) or url
        matching = _matching_store_items(store, url)
        # Create the legacy raw-key item only when the store has no item at
        # all for this URL: never duplicate/clobber an existing raw,
        # normalized or fingerprinted item's progress.
        if not matching:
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

        # Existing failed items (including fingerprinted unit keys) get their
        # retry window extended in place; done/leased items keep their state
        # and are frozen via the URL circuit below.
        for item in matching:
            unit_key = getattr(item, "unit_key", None)
            if not unit_key or getattr(item, "state", None) != ITEM_FAILED:
                continue
            old_retry = getattr(item, "next_retry_at", None)
            try:
                new_retry = max(float(old_retry or 0.0), float(next_retry or now))
            except (TypeError, ValueError):
                new_retry = next_retry
            try:
                if new_retry != old_retry:
                    _update_failed_retry(store, unit_key, new_retry, now)
            except Exception:
                pass

        # Open a URL circuit keyed by the normalized URL: the scheduler checks
        # circuits by normalized unit URL, and ``is_url_frozen`` reflects open
        # URL circuits read-only for legacy callers.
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


def _update_failed_retry(store: Any, unit_key: str, next_retry: float, now: float) -> None:
    """Extend a failed item's retry window without touching its result/progress."""
    transaction = getattr(store, "_transaction", None)
    if transaction is None:
        raise RuntimeError("store does not expose a transaction")
    with transaction() as conn:
        conn.execute(
            "UPDATE scan_items SET next_retry_at = ?, updated_at = ? "
            "WHERE unit_key = ? AND state = 'failed'",
            (float(next_retry), float(now), unit_key),
        )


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
        from utils.scan.contracts import ITEM_FAILED, Scope

        # All matching items (raw key, normalized key or fingerprinted unit
        # key): failed ones with no last-known-good result reset to pending;
        # done items keep their result.
        for item in _matching_store_items(store, url):
            unit_key = getattr(item, "unit_key", None)
            if not unit_key:
                continue
            if getattr(item, "state", None) == ITEM_FAILED and getattr(item, "result", None) is None:
                store.reset_item(unit_key, now=_now())
        existing = store.get_item(url)
        if existing is not None and existing.state == ITEM_FAILED and existing.result is None:
            store.reset_item(url, now=_now())

        circuit_keys = {url, _normalized_url(url)}
        try:
            from utils.scan.priority import normalize_url

            circuit_keys.add(normalize_url(url) or url)
        except Exception:
            pass
        for key in list(circuit_keys):
            if key:
                try:
                    store.close_circuit(Scope.URL.value, key, now=_now())
                except Exception:
                    pass
        # Also close any URL circuit stored under a matching raw/normalized key.
        try:
            circuits = store.list_scope_health(scope=Scope.URL.value)
        except Exception:
            circuits = []
        for health in circuits or []:
            key = getattr(health, "key", None)
            if key and _matches_url(key, url, _normalized_url(url)):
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


# Stores (by id) whose legacy frozen.gz has been migrated/synced into memory
# by ``load()`` — prevents re-importing on repeated calls / migration loops.
_load_initialised_stores: "weakref.WeakSet[Any]" = weakref.WeakSet()


def load_payload(path: Optional[str]) -> Dict:
    """Read a legacy ``frozen.gz`` payload without mutating any state."""
    if not path or not os.path.exists(path):
        return {}
    try:
        with gzip.open(path, "rb") as f:
            data = pickle.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def store_has_item(store: Any, url: str) -> bool:
    """Public read-only check whether ``store`` already tracks ``url`` (any variant)."""
    return _store_item_exists(store, url)


def _store_item_exists(store: Any, url: str) -> bool:
    """True if ``store`` already has an item for ``url`` (any variant)."""
    normalized = _normalized_url(url) if url else url
    for key in {url, normalized}:
        if not key:
            continue
        try:
            if store.get_item(key) is not None:
                return True
        except Exception:
            pass
    try:
        for item in store.list_items() or []:
            item_url = getattr(item, "url", None)
            if _matches_url(item_url, url, normalized):
                return True
    except Exception:
        pass
    return False


def import_missing_legacy(store: Any, path: Optional[str], *, now: Optional[float] = None) -> int:
    """Import only legacy ``frozen.gz`` URLs the store does not already track.

    Single-owner, idempotent: URLs represented by an existing store item
    (raw, normalized or fingerprinted key) are skipped so newer store state
    is never duplicated or overridden by stale legacy progress.
    """
    if store is None or not path:
        return 0
    data = load_payload(path)
    if not data:
        return 0
    missing = {
        k: v for k, v in data.items()
        if isinstance(k, str) and k and not _store_item_exists(store, k)
    }
    if not missing:
        return 0
    if len(missing) == len(data):
        return import_legacy_frozen(store, path, now=now)
    import tempfile as _tf

    dirp = os.path.dirname(path) or "."
    prefix = f"{os.path.basename(path)}.migrate.{os.getpid()}."
    fd, tmp_path = _tf.mkstemp(dir=dirp, prefix=prefix, suffix=".gz")
    try:
        with os.fdopen(fd, "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb") as gz:
                pickle.dump(missing, gz)
        return import_legacy_frozen(store, tmp_path, now=now)
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass


def load(path: Optional[str]) -> None:
    if not path or not os.path.exists(path):
        return
    data = load_payload(path)
    if data:
        for k, v in data.items():
            if k not in _frozen:
                _frozen[k] = v
    store = _bound_store
    if store is None:
        return
    # Idempotent single-owner migration: each bound store imports the legacy
    # file at most once, and only URLs the store does not already track.
    if store in _load_initialised_stores:
        return
    _load_initialised_stores.add(store)
    try:
        import_missing_legacy(store, path)
    except Exception:
        pass


def save(path: Optional[str]) -> None:
    """Atomically persist the frozen map (gzip temp + fsync + os.replace).

    Raises on failure after removing the temp file; the previous target file
    is left untouched (never a partially written target).
    """
    if not path:
        return
    dirp = os.path.dirname(path) or "."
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
    prefix = f"{os.path.basename(path)}.tmp.{os.getpid()}."
    fd, tmp_path = tempfile.mkstemp(dir=dirp, prefix=prefix, suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb") as gz:
                pickle.dump(payload, gz)
            raw.flush()
            os.fsync(raw.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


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
    "load_payload",
    "store_has_item",
    "import_missing_legacy",
]
