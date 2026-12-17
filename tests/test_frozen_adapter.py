"""Tests for the legacy ``frozen`` compatibility adapter over the scan store.

The adapter keeps legacy in-memory behaviour when no store is bound, mirrors
store failures/circuits read-only when bound, syncs ``mark_url_bad`` /
``mark_url_good`` into the store and migrates a legacy ``frozen.gz`` file.
"""
from __future__ import annotations

import gzip
import os
import pickle
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

import utils.frozen as frozen
from utils.scan.contracts import (
    CIRCUIT_HALF_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_PENDING,
    Scope,
    ScopeHealth,
    ScanItem,
)
from utils.scan.store import ScanStateStore


class FakeClock:
    def __init__(self, start: float = 10_000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


@pytest.fixture(autouse=True)
def _clean_adapter(monkeypatch):
    """Isolate module-level state between tests."""
    monkeypatch.setattr(frozen, "_frozen", {})
    monkeypatch.setattr(frozen, "_bound_store", None)
    monkeypatch.setattr(frozen, "_store_frozen", set())
    monkeypatch.setattr(frozen, "_bound_pre_frozen", None)
    yield
    frozen.unbind_store()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        yield st
    finally:
        st.close()


class _FrozenNow:
    """Point the adapter's wall-clock reads at a fake clock."""

    def __init__(self, monkeypatch, clock):
        monkeypatch.setattr(frozen, "_now_ts", lambda: int(clock()))
        monkeypatch.setattr(frozen, "_now", lambda now=None: float(clock() if now is None else now))


# ---------------------------------------------------------------------------
# 1. Legacy (unbound) behaviour is unchanged
# ---------------------------------------------------------------------------


def test_unbound_legacy_memory_behaviour(monkeypatch, clock, tmp_path):
    _FrozenNow(monkeypatch, clock)
    url = "http://legacy.example/a.ts"
    other = "http://legacy.example/b.ts"

    assert frozen.is_url_frozen(url) is False
    frozen.mark_url_bad(url)
    assert frozen.is_url_frozen(url) is True
    assert frozen.get_current_frozen_set() == {url}

    # Good decrements bad_count; not frozen after the paired good call.
    frozen.mark_url_good(url)
    assert frozen.is_url_frozen(url) is False
    assert frozen.get_current_frozen_set() == set()

    # Expiry lazily clears the entry.
    frozen.mark_url_bad(other)
    assert frozen.is_url_frozen(other) is True
    clock.advance(frozen.MAX_BACKOFF + 10)
    assert frozen.is_url_frozen(other) is False
    assert other not in frozen._frozen

    # save/load round-trip via gzip pickle.
    frozen.mark_url_bad(url)
    path = tmp_path / "frozen.gz"
    frozen.save(str(path))
    assert os.path.exists(path)
    with gzip.open(path, "rb") as f:
        payload = pickle.load(f)
    assert url in payload and "frozen_until" in payload[url]

    monkeypatch.setattr(frozen, "_frozen", {})
    frozen.load(str(path))
    assert url in frozen._frozen
    # Missing/corrupt paths are quietly ignored.
    frozen.load(str(tmp_path / "nope.gz"))
    corrupt = tmp_path / "corrupt.gz"
    corrupt.write_bytes(b"not-gzip")
    frozen.load(str(corrupt))


def test_unbound_mark_bad_initial_backoff_and_cap(monkeypatch, clock):
    _FrozenNow(monkeypatch, clock)
    url = "http://legacy.example/init.ts"
    frozen.mark_url_bad(url, initial=True)
    meta = frozen._frozen[url]
    assert meta["bad_count"] == 4
    assert meta["frozen_until"] == int(clock()) + min(frozen.MAX_BACKOFF, (2 ** 4) * frozen.BASE_BACKOFF)

    clock.advance(frozen.MAX_BACKOFF + 1)
    frozen.mark_url_bad(url)
    assert frozen._frozen[url]["frozen_until"] <= int(clock()) + frozen.MAX_BACKOFF


# ---------------------------------------------------------------------------
# 2. Legacy frozen.gz migration into the store
# ---------------------------------------------------------------------------


def test_legacy_frozen_file_migrates_into_store_idempotently(tmp_path, clock, store):
    path = tmp_path / "frozen.gz"
    now = int(clock())
    payload = {
        "http://old.example/1.ts": {
            "bad_count": 2,
            "last_bad": now - 30,
            "last_good": 0,
            "frozen_until": now + 500,
        },
        "http://old.example/2.ts": {
            "bad_count": 1,
            "last_bad": now - 1000,
            "last_good": 0,
            "frozen_until": now - 10,  # expired but bad_count > 0
        },
        "http://old.example/good.ts": {
            "bad_count": 0,
            "last_bad": 0,
            "last_good": now,
            "frozen_until": None,
        },
    }
    with gzip.open(path, "wb") as f:
        pickle.dump(payload, f)

    imported = frozen.import_legacy_frozen(store, str(path), now=clock())
    assert imported == 2

    first = store.get_item("http://old.example/1.ts")
    assert first is not None
    assert first.url == "http://old.example/1.ts"
    assert first.state == ITEM_FAILED
    assert first.next_retry_at == now + 500
    assert first.last_error_class == "unknown"
    assert first.attempts == 0
    assert first.failures == 2

    second = store.get_item("http://old.example/2.ts")
    assert second is not None and second.state == ITEM_FAILED
    assert second.next_retry_at <= clock()
    assert store.get_item("http://old.example/good.ts") is None

    # Re-import never clobbers an existing item.
    clock.advance(600)  # item becomes due after its retry window
    store.claim_due("scheduler", now=clock(), limit=100)
    store.complete_item("http://old.example/1.ts", owner="scheduler", result={"speed": 3.0}, now=clock())
    assert frozen.import_legacy_frozen(store, str(path), now=clock()) == 0
    done = store.get_item("http://old.example/1.ts")
    assert done.state == ITEM_DONE and done.result == {"speed": 3.0}

    # Missing path / disabled store are safe.
    assert frozen.import_legacy_frozen(store, str(tmp_path / "missing.gz")) == 0
    assert frozen.import_legacy_frozen(None, str(path)) == 0


def test_load_with_bound_store_imports_legacy_entries(tmp_path, clock, store):
    _FrozenNow(monkeypatch=None, clock=clock) if False else None
    path = tmp_path / "frozen.gz"
    now = int(clock())
    with gzip.open(path, "wb") as f:
        pickle.dump(
            {
                "http://old.example/a.ts": {
                    "bad_count": 1,
                    "last_bad": now,
                    "frozen_until": now + 300,
                }
            },
            f,
        )
    frozen.bind_store(store)
    frozen.load(str(path))
    item = store.get_item("http://old.example/a.ts")
    assert item is not None and item.state == ITEM_FAILED
    # In-memory legacy behaviour is still populated.
    assert "http://old.example/a.ts" in frozen._frozen


# ---------------------------------------------------------------------------
# 3. Bound store reflection is read-only and expiry aware
# ---------------------------------------------------------------------------


def test_bound_is_url_frozen_reflects_failed_items_and_circuits(monkeypatch, clock, store):
    _FrozenNow(monkeypatch, clock)
    now = clock()

    store.upsert_item(
        ScanItem(
            unit_key="http://store.example/failed.ts",
            url="http://store.example/failed.ts",
            state=ITEM_FAILED,
            last_error_class="connect_timeout",
            next_retry_at=now + 120,
        )
    )
    store.open_circuit(Scope.URL.value, "http://store.example/circuit.ts", open_until=now + 90, now=now)
    store.open_circuit(Scope.URL.value, "http://store.example/expired.ts", open_until=now + 5, now=now)
    store.upsert_item(
        ScanItem(
            unit_key="http://store.example/done.ts",
            url="http://store.example/done.ts",
            state=ITEM_DONE,
            result={"speed": 4.0},
        )
    )
    store.save_scope_health(
        ScopeHealth(
            scope=Scope.URL.value,
            key="http://store.example/half.ts",
            state=CIRCUIT_HALF_OPEN,
            updated_at=now,
        )
    )

    frozen.bind_store(store)

    assert frozen.get_bound_store() is store
    assert frozen.is_url_frozen("http://store.example/failed.ts") is True
    assert frozen.is_url_frozen("http://store.example/circuit.ts") is True
    # Past its open_until the URL circuit is already expired, even though the
    # stored state still reads "open".
    clock.advance(10)
    assert frozen.is_url_frozen("http://store.example/expired.ts") is False
    assert frozen.is_url_frozen("http://store.example/done.ts") is False
    assert frozen.is_url_frozen("http://store.example/unknown.ts") is False

    current = frozen.get_current_frozen_set()
    assert "http://store.example/failed.ts" in current
    assert "http://store.example/circuit.ts" in current
    assert "http://store.example/expired.ts" not in current
    assert "http://store.example/done.ts" not in current

    # Reads never mutate the store.
    assert store.get_item("http://store.example/unknown.ts") is None

    # Advancing past the failure retry makes it unfrozen without any write.
    clock.advance(200)
    assert frozen.is_url_frozen("http://store.example/failed.ts") is False
    assert frozen.is_url_frozen("http://store.example/circuit.ts") is False

    frozen.unbind_store()
    assert frozen.get_bound_store() is None
    assert frozen.is_url_frozen("http://store.example/failed.ts") is False


# ---------------------------------------------------------------------------
# 4. mark_url_bad / mark_url_good sync with the bound store
# ---------------------------------------------------------------------------


def test_mark_url_bad_and_good_sync_into_bound_store(monkeypatch, clock, store):
    _FrozenNow(monkeypatch, clock)
    frozen.bind_store(store)

    url = "http://sync.example/a.ts"
    frozen.mark_url_bad(url)

    item = store.get_item(url)
    assert item is not None
    assert item.state == ITEM_FAILED
    assert item.failures == 1
    assert item.next_retry_at is not None and item.next_retry_at > clock()
    assert frozen.is_url_frozen(url) is True

    # An existing item with store progress keeps its result/headers; the URL
    # circuit opening is what freezes it (revalidation keeps last-known-good).
    store.upsert_item(
        ScanItem(
            unit_key="http://existing.example/z.ts",
            url="http://existing.example/z.ts",
            headers={"User-Agent": "ua"},
            host="existing.example",
            state=ITEM_DONE,
            result={"speed": 9.9},
        )
    )
    frozen.mark_url_bad("http://existing.example/z.ts")
    updated = store.get_item("http://existing.example/z.ts")
    assert updated.state == ITEM_DONE
    assert updated.headers == {"User-Agent": "ua"}
    assert updated.host == "existing.example"
    assert updated.result == {"speed": 9.9}
    assert frozen.is_url_frozen("http://existing.example/z.ts") is True

    # mark_url_good clears a failed legacy item and closes the URL circuit.
    frozen.mark_url_good(url)
    cleared = store.get_item(url)
    assert cleared is not None
    assert cleared.state == ITEM_PENDING
    assert cleared.next_retry_at is None
    assert frozen.is_url_frozen(url) is False

    # A done item with a result is never downgraded by mark_url_good.
    frozen.mark_url_good("http://existing.example/z.ts")
    assert store.get_item("http://existing.example/z.ts").state == ITEM_DONE
    assert frozen.is_url_frozen("http://existing.example/z.ts") is False

    # URL circuit is closed by mark_url_good.
    store.open_circuit(Scope.URL.value, url, open_until=clock() + 50, now=clock())
    frozen.mark_url_good(url)
    health = store.get_scope_health(Scope.URL.value, url)
    assert health.state == "closed"


def test_save_with_bound_store_exports_store_frozen_snapshot(monkeypatch, clock, store, tmp_path):
    _FrozenNow(monkeypatch, clock)
    frozen.bind_store(store)
    store.upsert_item(
        ScanItem(
            unit_key="http://export.example/a.ts",
            url="http://export.example/a.ts",
            state=ITEM_FAILED,
            next_retry_at=clock() + 100,
        )
    )
    frozen.sync_from_store(store, now=clock())
    path = tmp_path / "frozen.gz"
    frozen.save(str(path))
    with gzip.open(path, "rb") as f:
        payload = pickle.load(f)
    assert "http://export.example/a.ts" in payload


# ---------------------------------------------------------------------------
# 5. M2: fingerprinted unit keys, mismatch/normalized, unbind state, migration
# ---------------------------------------------------------------------------


def test_fingerprinted_unit_key_failed_item_matches_by_url(monkeypatch, clock, store):
    _FrozenNow(monkeypatch, clock)
    now = clock()
    from utils.scan.priority import unit_key

    url = "http://fp.example/a.ts"
    key = unit_key(url, {"User-Agent": "ua"})
    assert key != url
    store.upsert_item(
        ScanItem(
            unit_key=key,
            url=url,
            headers={"User-Agent": "ua"},
            state=ITEM_FAILED,
            next_retry_at=now + 120,
        )
    )
    frozen.bind_store(store)
    assert frozen.is_url_frozen(url) is True
    assert url in frozen.get_current_frozen_set()
    assert frozen.is_url_frozen("http://FP.EXAMPLE/a.ts") is True

    # Store url-scope circuit keyed by normalized url with a non-normalized input.
    other = "http://Circuit.Example:80/b.ts"
    store.open_circuit(Scope.URL.value, "http://circuit.example/b.ts", open_until=now + 100, now=now)
    assert frozen.is_url_frozen(other) is True
    assert frozen.is_url_frozen("http://CIRCUIT.example/b.ts") is True


def test_unbind_clears_store_mirror_and_preserves_legacy_state(monkeypatch, clock, store, tmp_path):
    _FrozenNow(monkeypatch, clock)
    legacy = "http://legacy-bound.example/a.ts"
    # Legacy in-memory entry exists before binding.
    frozen.mark_url_bad(legacy)
    assert frozen.is_url_frozen(legacy) is True

    frozen.bind_store(store)
    now = clock()
    store.upsert_item(ScanItem(
        unit_key="http://store-only.example/b.ts",
        url="http://store-only.example/b.ts",
        state=ITEM_FAILED,
        next_retry_at=now + 100,
    ))
    frozen.sync_from_store(store)
    assert "http://store-only.example/b.ts" in frozen._store_frozen
    assert frozen.is_url_frozen("http://store-only.example/b.ts") is True

    frozen.unbind_store()
    assert frozen.get_bound_store() is None
    assert frozen._store_frozen == set()
    assert frozen.is_url_frozen("http://store-only.example/b.ts") is False
    # Legacy entry mirrored partially remains readable, no store leak.
    assert frozen.is_url_frozen(legacy) is True
    assert frozen.get_current_frozen_set() == {legacy}


def test_load_migration_idempotent_and_does_not_override_store_progress(tmp_path, clock, store):
    path = tmp_path / "frozen.gz"
    now = int(clock())
    with gzip.open(path, "wb") as f:
        pickle.dump(
            {
                "http://old.example/progressed.ts": {
                    "bad_count": 3, "last_bad": now - 10, "frozen_until": now + 500,
                },
                "http://old.example/new.ts": {
                    "bad_count": 1, "last_bad": now - 10, "frozen_until": now + 500,
                },
            },
            f,
        )
    # Store already has newer DONE result for one URL.
    store.upsert_item(ScanItem(
        unit_key="http://old.example/progressed.ts",
        url="http://old.example/progressed.ts",
        state=ITEM_DONE,
        result={"speed": 9.9},
        result_at=now - 5,
    ))
    frozen.bind_store(store)
    frozen.load(str(path))
    progressed = store.get_item("http://old.example/progressed.ts")
    assert progressed.state == ITEM_DONE and progressed.result == {"speed": 9.9}
    new_item = store.get_item("http://old.example/new.ts")
    assert new_item is not None and new_item.state == ITEM_FAILED
    # Second load does not re-import or reset anything.
    frozen.load(str(path))
    assert store.get_item("http://old.example/new.ts").state == ITEM_FAILED
    assert store.get_item("http://old.example/progressed.ts").state == ITEM_DONE


def test_mark_bad_and_good_sync_fingerprinted_item(monkeypatch, clock, store):
    _FrozenNow(monkeypatch, clock)
    from utils.scan.priority import unit_key

    url = "http://fp-sync.example/a.ts"
    key = unit_key(url, {"User-Agent": "ua"})
    store.upsert_item(ScanItem(
        unit_key=key, url=url, headers={"User-Agent": "ua"},
        state=ITEM_DONE, result={"speed": 7.0},
    ))
    frozen.bind_store(store)
    frozen.mark_url_bad(url)
    assert frozen.is_url_frozen(url) is True
    # Circuit opened at normalized url key.
    health = store.get_scope_health(Scope.URL.value, url)
    assert health is not None and health.state == "open"
    # Done item preserved (freeze comes from circuit).
    assert store.get_item(key).state == ITEM_DONE
    frozen.mark_url_good(url)
    assert store.get_scope_health(Scope.URL.value, url).state == "closed"
    assert frozen.is_url_frozen(url) is False


def test_import_missing_legacy_skips_urls_with_fingerprinted_store_item(tmp_path, clock, store):
    url = "http://fp-legacy.example/a.ts"
    from utils.scan.priority import unit_key

    key = unit_key(url, {"User-Agent": "ua"})
    store.upsert_item(ScanItem(
        unit_key=key, url=url, headers={"User-Agent": "ua"},
        state=ITEM_DONE, result={"speed": 8.8},
    ))
    path = tmp_path / "frozen.gz"
    now = int(clock())
    with gzip.open(path, "wb") as f:
        pickle.dump({
            url: {"bad_count": 5, "last_bad": now - 10, "frozen_until": now + 999},
            "http://fp-legacy.example/fresh.ts": {
                "bad_count": 1, "last_bad": now - 10, "frozen_until": now + 999,
            },
        }, f)
    imported = frozen.import_missing_legacy(store, str(path), now=clock())
    assert imported == 1
    assert store.get_item(key).state == ITEM_DONE
    assert store.get_item(key).result == {"speed": 8.8}
    assert store.get_item("http://fp-legacy.example/fresh.ts").state == ITEM_FAILED
    # Idempotent: no new rows / no clobber on a second call.
    assert frozen.import_missing_legacy(store, str(path), now=clock()) == 0
