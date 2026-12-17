"""Tests for the durable scan state store (``utils.scan.store``).

Run with the project's working interpreter (local broken certifi shim):

    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_scan_contracts.py tests/test_scan_store.py -q

No network and no sleeps: a fake clock drives every lease/TTL decision, and
concurrency is exercised with real threads on a shared store.
"""
from __future__ import annotations

import asyncio
import gzip
import json
import pickle
import pathlib
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from utils.scan.contracts import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_LEASED,
    ITEM_PENDING,
    SOURCE_ACTIVE,
    SOURCE_QUARANTINED,
    ScanItem,
    ScopeHealth,
    SourceHealth,
)
from utils.scan.store import ScanStateStore


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class FakeClock:
    """Deterministic, manually advanced clock."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "state.db"), clock=clock, lease_seconds=30.0)
    try:
        yield st
    finally:
        st.close()


def _write_frozen(path, payload) -> str:
    with gzip.open(str(path), "wb") as fh:
        pickle.dump(payload, fh)
    return str(path)


def _tables(db_path) -> set[str]:
    conn = sqlite3.connect(str(db_path))
    try:
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Schema / lifecycle
# ---------------------------------------------------------------------------

def test_schema_created_with_version_and_wal(tmp_path, clock):
    db_path = tmp_path / "state.db"
    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st.schema_version == "1"
        assert {"scan_items", "scope_health", "sources", "meta"} <= _tables(db_path)

        conn = sqlite3.connect(str(db_path))
        try:
            assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
            version = conn.execute(
                "SELECT value FROM meta WHERE key = 'schema_version'"
            ).fetchone()[0]
            assert version == "1"
        finally:
            conn.close()
    finally:
        st.close()


def test_schema_is_idempotent_and_data_survives_reopen(tmp_path, clock):
    db_path = str(tmp_path / "state.db")
    st = ScanStateStore(db_path, clock=clock)
    st.upsert_item(ScanItem(unit_key="u1", url="http://a/x.m3u8", source="src"))
    [leased] = st.claim_due("w1")
    assert leased.unit_key == "u1"
    assert st.complete_item("u1", "w1", {"speed": 3.5}) is True
    st.close()
    st.close()  # idempotent

    st2 = ScanStateStore(db_path, clock=clock)
    try:
        assert st2.schema_version == "1"
        assert st2.recovered_from_corrupt is False
        assert st2.quarantined_path is None
        item = st2.get_item("u1")
        assert item is not None
        assert item.state == ITEM_DONE
        assert item.attempts == 1
        assert item.result == {"speed": 3.5}
        assert st2.get_item("missing") is None
        st2.close()
        st2.close()
    finally:
        st2.close()


def test_context_manager_closes(tmp_path, clock):
    with ScanStateStore(str(tmp_path / "state.db"), clock=clock) as st:
        st.upsert_item(ScanItem(unit_key="u", url="u"))
        assert st.get_item("u") is not None
    # A closed store still allows re-opening the same path afterwards.
    with ScanStateStore(str(tmp_path / "state.db"), clock=clock) as st:
        assert st.get_item("u") is not None


# ---------------------------------------------------------------------------
# Item upsert / read
# ---------------------------------------------------------------------------

def test_upsert_new_item_defaults_and_roundtrip(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="u1", url="http://a/x", headers={"User-Agent": "ua"}, host="a"))
    item = store.get_item("u1")
    assert item.state == ITEM_PENDING
    assert item.attempts == 0
    assert item.failures == 0
    assert item.headers == {"User-Agent": "ua"}
    assert item.host == "a"
    assert item.created_at == now
    assert item.updated_at == now
    assert item.result is None
    assert item.lease_owner is None


def test_upsert_updates_metadata_without_resetting_progress(store, clock):
    store.upsert_item(ScanItem(unit_key="u1", url="http://a/old.m3u8", host="a"))
    store.claim_due("w1")
    store.complete_item("u1", "w1", {"speed": 1.0})
    before = store.get_item("u1")

    clock.advance(5)
    store.upsert_item(
        ScanItem(
            unit_key="u1",
            url="http://a/new.m3u8",
            host="a",
            source="s2",
            headers={"Referer": "http://a/"},
        )
    )
    after = store.get_item("u1")
    assert after.url == "http://a/new.m3u8"
    assert after.source == "s2"
    assert after.headers == {"Referer": "http://a/"}
    assert after.state == ITEM_DONE == before.state
    assert after.attempts == before.attempts == 1
    assert after.result == before.result == {"speed": 1.0}
    assert after.result_at == before.result_at
    assert after.created_at == before.created_at
    assert after.updated_at == clock()


def test_upsert_does_not_clear_pending_retry(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="u", url="u", state=ITEM_FAILED, failures=2,
                               last_error_class="http_server", next_retry_at=now + 60))
    store.upsert_item(ScanItem(unit_key="u", url="u2"))
    item = store.get_item("u")
    assert item.url == "u2"
    assert item.state == ITEM_FAILED
    assert item.failures == 2
    assert item.last_error_class == "http_server"
    assert item.next_retry_at == now + 60


def test_headers_and_result_serialize_non_ascii(store):
    store.upsert_item(ScanItem(unit_key="u", url="http://a/x",
                               headers={"Referer": "http://例子.cn/频道"}))
    assert store.get_item("u").headers == {"Referer": "http://例子.cn/频道"}
    store.claim_due("w")
    store.complete_item("u", "w", {"name": "频道", "speed": 2})
    assert store.get_item("u").result == {"name": "频道", "speed": 2}


def test_list_items_filter_and_order(store):
    for key in ("b", "a", "c"):
        store.upsert_item(ScanItem(unit_key=key, url=key, state=ITEM_PENDING))
    store.upsert_item(ScanItem(unit_key="d", url="d", state=ITEM_FAILED))
    assert [i.unit_key for i in store.list_items()] == ["a", "b", "c", "d"]
    assert [i.unit_key for i in store.list_items(state=ITEM_FAILED)] == ["d"]
    assert store.list_items(state=ITEM_DONE) == []


def test_reset_and_delete_item(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    store.claim_due("w")
    store.complete_item("u", "w", {"speed": 1.0}, ttl_seconds=60)
    assert store.reset_item("u") is True
    item = store.get_item("u")
    assert item.state == ITEM_PENDING
    assert item.next_retry_at is None
    assert item.lease_owner is None
    assert item.result == {"speed": 1.0}
    assert store.delete_item("u") is True
    assert store.get_item("u") is None
    assert store.delete_item("u") is False


# ---------------------------------------------------------------------------
# Claiming / leases
# ---------------------------------------------------------------------------

def test_claim_due_skips_fresh_done_and_not_due_items(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="p-due", url="u1"))
    store.upsert_item(ScanItem(unit_key="p-future", url="u2", next_retry_at=now + 60))
    store.upsert_item(ScanItem(unit_key="d-fresh", url="u3", state=ITEM_DONE, result={"x": 1}))
    store.upsert_item(ScanItem(unit_key="d-ttl", url="u4", state=ITEM_DONE, next_retry_at=now - 1))
    store.upsert_item(ScanItem(unit_key="f-due", url="u5", state=ITEM_FAILED, next_retry_at=now))
    store.upsert_item(ScanItem(unit_key="f-future", url="u6", state=ITEM_FAILED,
                               next_retry_at=now + 30))

    claimed = store.claim_due("w1", limit=10)
    assert sorted(i.unit_key for i in claimed) == ["d-ttl", "f-due", "p-due"]
    for item in claimed:
        assert item.state == ITEM_LEASED
        assert item.lease_owner == "w1"
        assert item.lease_expires_at == now + 30
        assert item.attempts == 0  # claiming never counts an attempt
    assert store.claim_due("w2", limit=10) == []


def test_claim_due_is_deterministic_nulls_first_then_unit_key(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="b", url="u", state=ITEM_FAILED, next_retry_at=now - 5))
    store.upsert_item(ScanItem(unit_key="a", url="u", state=ITEM_FAILED, next_retry_at=now - 5))
    store.upsert_item(ScanItem(unit_key="c", url="u", state=ITEM_PENDING))
    store.upsert_item(ScanItem(unit_key="z", url="u", state=ITEM_PENDING))
    keys = [i.unit_key for i in store.claim_due("w", limit=4)]
    assert keys == ["c", "z", "a", "b"]
    assert store.claim_due("w", limit=0) == []


def test_claim_due_honours_per_call_lease(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    [item] = store.claim_due("w", lease_seconds=5)
    assert item.lease_expires_at == clock() + 5


def test_expired_lease_requeues_with_unchanged_attempts(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="u", url="u", state=ITEM_FAILED, attempts=2, failures=1,
                               last_error_class="connect_timeout", next_retry_at=now))
    [claimed] = store.claim_due("w1")
    assert claimed.state == ITEM_LEASED
    assert claimed.attempts == 2

    clock.advance(31)
    assert store.requeue_expired_leases() == 1
    item = store.get_item("u")
    assert item.state == ITEM_FAILED
    assert item.attempts == 2
    assert item.failures == 1
    assert item.last_error_class == "connect_timeout"
    assert item.next_retry_at == now
    assert item.lease_owner is None
    assert item.lease_expires_at is None
    assert store.requeue_expired_leases() == 0


def test_claim_due_requeues_expired_lease_first(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    [first] = store.claim_due("w1")
    assert first.lease_owner == "w1"
    clock.advance(31)
    [second] = store.claim_due("w2")
    assert second.unit_key == "u"
    assert second.lease_owner == "w2"
    assert second.attempts == 0
    item = store.get_item("u")
    assert item.lease_owner == "w2"
    assert item.lease_expires_at == clock() + 30


def test_renew_lease_only_for_live_owner(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    [item] = store.claim_due("w1")
    assert item.lease_expires_at == clock() + 30

    clock.advance(10)
    assert store.renew_lease("u", "w2") is False
    assert store.renew_lease("u", "w1") is True
    assert store.get_item("u").lease_expires_at == clock() + 30
    assert store.renew_lease("missing", "w1") is False

    store.release_lease("u", "w1")
    assert store.renew_lease("u", "w1") is False


def test_complete_requires_owner_and_applies_ttl(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    store.claim_due("w1")

    assert store.complete_item("u", "w2", {"x": 1}) is False
    assert store.get_item("u").state == ITEM_LEASED
    assert store.complete_item("u", "w1", {"speed": 2.0}, ttl_seconds=120) is True

    done = store.get_item("u")
    assert done.state == ITEM_DONE
    assert done.attempts == 1
    assert done.failures == 0
    assert done.last_error_class is None
    assert done.result == {"speed": 2.0}
    assert done.result_at == now
    assert done.next_retry_at == now + 120
    assert done.lease_owner is None
    assert done.lease_expires_at is None

    # Not due again until the TTL elapses.
    assert store.claim_due("w1") == []
    # A finished item is no longer completable.
    assert store.complete_item("u", "w1", {}) is False


def test_complete_without_ttl_is_immediately_due(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u", state=ITEM_FAILED, next_retry_at=clock()))
    store.claim_due("w1")
    at = clock()
    assert store.complete_item("u", "w1", {"ok": True}) is True
    item = store.get_item("u")
    assert item.state == ITEM_DONE
    assert item.next_retry_at == at
    # Done-without-TTL is immediately claimable again rather than never due.
    claimed = store.claim_due("w2", now=at)
    assert [c.unit_key for c in claimed] == ["u"]


def test_mark_failed_preserves_last_known_good(store, clock):
    store.upsert_item(ScanItem(unit_key="u", url="u"))
    store.claim_due("w1")
    store.complete_item("u", "w1", {"speed": 9.0}, ttl_seconds=60)
    good = store.get_item("u")

    clock.advance(60)
    [leased] = store.claim_due("w2")
    assert leased.unit_key == "u"

    retry_at = clock() + 300
    assert store.mark_failed("u", "wrong", "http_server", retry_at) is False
    assert store.get_item("u").state == ITEM_LEASED
    assert store.mark_failed("u", "w2", "http_server", retry_at) is True

    failed = store.get_item("u")
    assert failed.state == ITEM_FAILED
    assert failed.attempts == 2
    assert failed.failures == 1
    assert failed.last_error_class == "http_server"
    assert failed.next_retry_at == retry_at
    # Last known good result survives a failed revalidation.
    assert failed.result == {"speed": 9.0}
    assert failed.result_at == good.result_at
    assert failed.lease_owner is None
    assert failed.lease_expires_at is None


def test_mark_failed_accepts_enum_error_class(store, clock):
    from utils.scan.contracts import ErrorClass

    store.upsert_item(ScanItem(unit_key="u", url="u"))
    store.claim_due("w")
    store.mark_failed("u", "w", ErrorClass.HTTP_AUTH, clock() + 10)
    assert store.get_item("u").last_error_class == "http_auth"


def test_release_lease_restores_previous_state_without_penalty(store, clock):
    # done -> revalidation lease -> cancelled: back to done, no attempt bump.
    store.upsert_item(ScanItem(unit_key="d", url="d"))
    store.claim_due("w1")
    store.complete_item("d", "w1", {"speed": 1}, ttl_seconds=10)
    clock.advance(10)
    [leased] = store.claim_due("w2")
    assert leased.state == ITEM_LEASED

    assert store.release_lease("d", "wrong") is False
    assert store.release_lease("d", "w2") is True
    item = store.get_item("d")
    assert item.state == ITEM_DONE
    assert item.attempts == 1
    assert item.failures == 0
    assert item.result == {"speed": 1}
    assert item.lease_owner is None
    assert item.lease_expires_at is None

    # pending -> lease -> cancelled: back to pending, still un-attempted.
    store.upsert_item(ScanItem(unit_key="p", url="p"))
    store.claim_due("w3")
    assert store.release_lease("p", "w3") is True
    pending = store.get_item("p")
    assert pending.state == ITEM_PENDING
    assert pending.attempts == 0
    assert pending.failures == 0


def test_concurrent_claimers_never_share_an_item(tmp_path):
    total = 20
    st = ScanStateStore(str(tmp_path / "state.db"), lease_seconds=3600.0)
    try:
        for i in range(total):
            st.upsert_item(ScanItem(unit_key=f"u{i:02d}", url=f"http://h/{i}"))

        claimed: list[str] = []
        guard = threading.Lock()

        def worker(name: str) -> None:
            mine: list[str] = []
            while True:
                batch = st.claim_due(name, limit=1)
                if not batch:
                    break
                mine.extend(item.unit_key for item in batch)
            with guard:
                claimed.extend(mine)

        async def run() -> None:
            await asyncio.gather(*(asyncio.to_thread(worker, f"w{i}") for i in range(8)))

        asyncio.run(run())

        assert len(claimed) == total
        assert len(set(claimed)) == total
        assert sorted(claimed) == sorted(f"u{i:02d}" for i in range(total))
        assert all(st.get_item(key).state == ITEM_LEASED for key in claimed)
    finally:
        st.close()


def test_two_store_instances_claim_disjointly(tmp_path):
    db_path = str(tmp_path / "state.db")
    a = ScanStateStore(db_path, lease_seconds=3600.0)
    b = ScanStateStore(db_path, lease_seconds=3600.0)
    try:
        for i in range(10):
            a.upsert_item(ScanItem(unit_key=f"u{i}", url=f"http://h/{i}"))
        got_a: list[str] = []
        got_b: list[str] = []
        for _ in range(50):
            batch_a = a.claim_due("a", limit=1)
            batch_b = b.claim_due("b", limit=1)
            got_a.extend(item.unit_key for item in batch_a)
            got_b.extend(item.unit_key for item in batch_b)
            if not batch_a and not batch_b:
                break
        assert set(got_a).isdisjoint(got_b)
        assert len(got_a) + len(got_b) == 10
    finally:
        a.close()
        b.close()


# ---------------------------------------------------------------------------
# Scope health / circuits
# ---------------------------------------------------------------------------

def test_scope_health_roundtrip_and_listing(store, clock):
    assert store.get_scope_health("host", "nope") is None
    store.save_scope_health(ScopeHealth(scope="host", key="a", state=CIRCUIT_CLOSED,
                                        updated_at=clock()))
    store.save_scope_health(ScopeHealth(scope="host", key="b", state=CIRCUIT_OPEN,
                                        open_until=clock() + 60, failures=2,
                                        last_error_class="http_server"))
    store.save_scope_health(ScopeHealth(scope="url", key="u", state=CIRCUIT_CLOSED))

    got = store.get_scope_health("host", "a")
    assert got.state == CIRCUIT_CLOSED
    assert store.get_scope_health("host", "b").open_until == clock() + 60
    assert {h.key for h in store.list_scope_health(scope="host")} == {"a", "b"}
    assert [h.key for h in store.list_scope_health(state=CIRCUIT_OPEN)] == ["b"]
    assert len(store.list_scope_health()) == 3

    # save_scope_health is an upsert, not an insert-or-ignore.
    store.save_scope_health(ScopeHealth(scope="host", key="a", state=CIRCUIT_OPEN,
                                        open_until=clock() + 5, updated_at=clock()))
    assert store.get_scope_health("host", "a").state == CIRCUIT_OPEN


def test_acquire_half_open_single_owner_semantics(store, clock):
    now = clock()
    # Missing and closed circuits never hand out a half-open slot.
    assert store.acquire_half_open("host", "missing", "o1") is False
    store.save_scope_health(ScopeHealth(scope="host", key="closed", state=CIRCUIT_CLOSED))
    assert store.acquire_half_open("host", "closed", "o1") is False

    store.open_circuit("host", "k", open_until=now + 100, error_class="connect_timeout")
    # Cooldown still running.
    assert store.acquire_half_open("host", "k", "o1") is False
    assert store.get_scope_health("host", "k").state == CIRCUIT_OPEN

    clock.advance(101)
    assert store.acquire_half_open("host", "k", "o1") is True
    health = store.get_scope_health("host", "k")
    assert health.state == CIRCUIT_HALF_OPEN
    assert health.half_open_owner == "o1"
    assert health.half_open_until == clock() + 30

    # Exactly one live owner at a time.
    assert store.acquire_half_open("host", "k", "o2") is False
    assert store.get_scope_health("host", "k").half_open_owner == "o1"

    # A cancelled probe releases only for its owner and stays half-open.
    assert store.release_half_open("host", "k", "o2") is False
    assert store.release_half_open("host", "k", "o1") is True
    health = store.get_scope_health("host", "k")
    assert health.half_open_owner is None
    assert health.half_open_until is None
    assert health.state == CIRCUIT_HALF_OPEN

    # Released slot is immediately claimable by another owner.
    assert store.acquire_half_open("host", "k", "o2") is True

    # An expired half-open holder can be taken over.
    clock.advance(31)
    assert store.acquire_half_open("host", "k", "o3") is True
    assert store.get_scope_health("host", "k").half_open_owner == "o3"


def test_acquire_half_open_respects_limit_and_reclaims_expired_slots(store, clock):
    now = clock()
    store.open_circuit("host", "k", open_until=now + 100, error_class="connect_timeout")
    clock.advance(101)

    # limit=2 admits two distinct owners for the same key.
    assert store.acquire_half_open("host", "k", "o1", limit=2) is True
    assert store.acquire_half_open("host", "k", "o2", limit=2) is True
    # A third owner is refused while both slots are live.
    assert store.acquire_half_open("host", "k", "o3", limit=2) is False
    assert store.get_scope_health("host", "k").state == CIRCUIT_HALF_OPEN

    # Releasing one slot admits the third owner.
    assert store.release_half_open("host", "k", "o1") is True
    assert store.acquire_half_open("host", "k", "o3", limit=2) is True
    assert store.acquire_half_open("host", "k", "o4", limit=2) is False

    # Expired slots are reclaimed once their lease elapses.
    clock.advance(31)  # o2/o3 default 30s lease expired
    assert store.acquire_half_open("host", "k", "o4", limit=2) is True
    assert store.acquire_half_open("host", "k", "o5", limit=2) is True

    # Closing clears every slot; re-opening also clears every slot.
    store.close_circuit("host", "k")
    assert store.get_scope_health("host", "k").state == CIRCUIT_CLOSED
    store.open_circuit("host", "k", open_until=clock(), error_class="http_timeout")
    assert store.acquire_half_open("host", "k", "o1", limit=2) is True
    assert store.acquire_half_open("host", "k", "o2", limit=2) is True
    store.open_circuit("host", "k", open_until=clock() + 60, error_class="http_timeout")
    # The old slots do not survive the re-open.
    clock.advance(61)
    assert store.acquire_half_open("host", "k", "o1", limit=2) is True
    assert store.acquire_half_open("host", "k", "o2", limit=2) is True
    assert store.acquire_half_open("host", "k", "o3", limit=2) is False


def test_open_and_close_circuit(store, clock):
    now = clock()
    store.open_circuit("host", "k", open_until=now + 60, error_class="http_server")
    health = store.get_scope_health("host", "k")
    assert health.state == CIRCUIT_OPEN
    assert health.failures == 1
    assert health.open_until == now + 60
    assert health.last_error_class == "http_server"

    store.open_circuit("host", "k", open_until=now + 120, error_class="http_server")
    assert store.get_scope_health("host", "k").failures == 2

    store.close_circuit("host", "k")
    health = store.get_scope_health("host", "k")
    assert health.state == CIRCUIT_CLOSED
    assert health.failures == 0
    assert health.open_until is None
    assert health.last_error_class is None

    # Closing an unknown scope/key creates a healthy row.
    store.close_circuit("url", "missing")
    assert store.get_scope_health("url", "missing").state == CIRCUIT_CLOSED


def test_open_circuit_clears_half_open_fields(store, clock):
    now = clock()
    store.open_circuit("host", "k", open_until=now)
    assert store.acquire_half_open("host", "k", "o1") is True
    store.open_circuit("host", "k", open_until=now + 60, error_class="http_server")
    health = store.get_scope_health("host", "k")
    assert health.state == CIRCUIT_OPEN
    assert health.half_open_owner is None
    assert health.half_open_until is None


def test_record_scope_failure_convenience(store, clock):
    now = clock()
    store.record_scope_failure("ip", "1.2.3.4", "connect_refused", next_probe_at=now + 30)
    health = store.get_scope_health("ip", "1.2.3.4")
    assert health.state == CIRCUIT_OPEN
    assert health.open_until == now + 30
    assert health.last_error_class == "connect_refused"
    assert health.failures == 1


# ---------------------------------------------------------------------------
# Source health / yield
# ---------------------------------------------------------------------------

def test_source_health_success_failure_yield_and_persistence(tmp_path, clock):
    db_path = str(tmp_path / "state.db")
    st = ScanStateStore(db_path, clock=clock)
    try:
        assert st.get_source("src") is None

        health = st.record_source_success("src")
        assert health.state == SOURCE_ACTIVE
        assert health.yield_success == 1
        assert health.yield_total == 1
        assert health.updated_at == clock()

        health = st.record_source_failure("src", "connect_timeout")
        assert health.failures == 1
        assert health.yield_success == 1
        assert health.yield_total == 2
        assert health.last_error_class == "connect_timeout"
        assert health.state == SOURCE_ACTIVE
        assert health.quarantined_until is None

        until = clock() + 3600
        health = st.record_source_failure("src", "http_auth", quarantined_until=until)
        assert health.state == SOURCE_QUARANTINED
        assert health.quarantined_until == until
        assert health.failures == 2
        assert health.yield_total == 3
    finally:
        st.close()

    st = ScanStateStore(db_path, clock=clock)
    try:
        got = st.get_source("src")
        assert got.state == SOURCE_QUARANTINED
        assert got.quarantined_until == until
        assert got.failures == 2
        assert got.yield_total == 3
        assert got.yield_success == 1

        # Success clears the quarantine and resets the failure streak.
        got = st.record_source_success("src")
        assert got.state == SOURCE_ACTIVE
        assert got.quarantined_until is None
        assert got.failures == 0
        assert got.yield_success == 2
        assert got.yield_total == 4

        assert [s.source for s in st.list_sources()] == ["src"]
        assert [s.source for s in st.list_sources(state=SOURCE_QUARANTINED)] == []
        st.save_source(SourceHealth(source="other", state=SOURCE_QUARANTINED,
                                    quarantined_until=clock() + 10, yield_total=5))
        assert [s.source for s in st.list_sources(state=SOURCE_QUARANTINED)] == ["other"]
    finally:
        st.close()


# ---------------------------------------------------------------------------
# Legacy frozen import
# ---------------------------------------------------------------------------

def test_import_frozen_creates_failed_items(store, clock, tmp_path):
    now = clock()
    path = _write_frozen(
        tmp_path / "frozen.gz",
        {
            "http://a/frozen": {"bad_count": 3, "frozen_until": now + 500,
                                "last_bad": now - 10, "last_good": 0},
            "http://a/expired": {"bad_count": 1, "frozen_until": now - 5,
                                 "last_bad": now - 100, "last_good": 0},
            "http://a/nountil": {"bad_count": 2, "frozen_until": None,
                                 "last_bad": now - 20, "last_good": 0},
            "http://a/good": {"bad_count": 0, "frozen_until": None,
                              "last_bad": now - 100, "last_good": now - 5},
        },
    )

    assert store.import_frozen(path) == 3

    frozen = store.get_item("http://a/frozen")
    assert frozen.state == ITEM_FAILED
    assert frozen.failures == 3
    assert frozen.last_error_class == "unknown"
    assert frozen.next_retry_at == now + 500
    assert frozen.url == "http://a/frozen"
    assert frozen.created_at == now - 10
    assert frozen.attempts == 0

    expired = store.get_item("http://a/expired")
    assert expired.state == ITEM_FAILED
    assert expired.next_retry_at == now

    nountil = store.get_item("http://a/nountil")
    assert nountil.state == ITEM_FAILED
    assert nountil.failures == 2
    assert nountil.next_retry_at == now

    assert store.get_item("http://a/good") is None

    # Re-importing is a no-op: no duplicates, no overwrites.
    assert store.import_frozen(path) == 0


def test_import_frozen_does_not_overwrite_existing_progress(store, clock, tmp_path):
    now = clock()
    store.upsert_item(ScanItem(unit_key="http://a/x", url="http://a/x"))
    store.claim_due("w")
    store.complete_item("http://a/x", "w", {"speed": 4.0})

    path = _write_frozen(tmp_path / "frozen.gz",
                         {"http://a/x": {"bad_count": 2, "frozen_until": now + 60}})
    assert store.import_frozen(path) == 0
    item = store.get_item("http://a/x")
    assert item.state == ITEM_DONE
    assert item.result == {"speed": 4.0}
    assert item.failures == 0


def test_import_frozen_missing_or_corrupt_returns_zero(store, tmp_path):
    assert store.import_frozen(str(tmp_path / "nope.gz")) == 0
    assert store.import_frozen("") == 0

    garbage = tmp_path / "garbage.gz"
    garbage.write_bytes(b"not a gzip stream at all")
    assert store.import_frozen(str(garbage)) == 0

    not_a_dict = tmp_path / "list.gz"
    with gzip.open(str(not_a_dict), "wb") as fh:
        pickle.dump(["nope"], fh)
    assert store.import_frozen(str(not_a_dict)) == 0


# ---------------------------------------------------------------------------
# Corruption recovery
# ---------------------------------------------------------------------------

def test_corrupt_database_is_quarantined_and_replaced(tmp_path, clock):
    db_path = tmp_path / "state.db"
    payload = b"garbage-bytes-not-a-sqlite-database" * 200
    db_path.write_bytes(payload)
    (tmp_path / "state.db-wal").write_bytes(b"stale wal")
    (tmp_path / "state.db-shm").write_bytes(b"stale shm")
    corrupt_before = sorted(p.name for p in tmp_path.iterdir())

    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st.recovered_from_corrupt is True
        assert st.quarantined_path is not None
        quarantined = pathlib.Path(st.quarantined_path)
        assert quarantined.exists()
        assert quarantined.name.startswith("state.db.corrupt.")
        assert quarantined.read_bytes() == payload
        # No sibling from the corrupt file remains under the live name, and
        # nothing is left dangling next to it.
        assert sorted(p.name for p in tmp_path.iterdir()) == sorted(
            [quarantined.name, "state.db", "state.db-shm", "state.db-wal"]
        )
        assert corrupt_before == ["state.db", "state.db-shm", "state.db-wal"]

        assert st.schema_version == "1"
        st.upsert_item(ScanItem(unit_key="u", url="http://a/x"))
        assert st.get_item("u").url == "http://a/x"
        assert st.snapshot_stats()["total"] == 1
    finally:
        st.close()

    # A clean reopen is not reported as recovery and keeps the new data.
    st2 = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st2.recovered_from_corrupt is False
        assert st2.quarantined_path is None
        assert st2.get_item("u") is not None
    finally:
        st2.close()


def test_corrupt_database_without_siblings_is_quarantined(tmp_path, clock):
    db_path = tmp_path / "state.db"
    db_path.write_bytes(b"\x00\x01\x02 definitely not sqlite")
    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st.recovered_from_corrupt is True
        assert st.quarantined_path is not None
        assert pathlib.Path(st.quarantined_path).exists()
        assert st.schema_version() == "1"
        assert st.schema_version == "1"
    finally:
        st.close()


def test_fresh_database_is_not_reported_as_recovered(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "brand-new.db"), clock=clock)
    try:
        assert st.recovered_from_corrupt is False
        assert st.quarantined_path is None
    finally:
        st.close()


# ---------------------------------------------------------------------------
# Stats / pruning
# ---------------------------------------------------------------------------

def test_snapshot_stats_empty_database(store):
    stats = store.snapshot_stats()
    json.dumps(stats)  # JSON-serializable
    assert stats["total"] == 0
    assert stats["pending"] == stats["leased"] == stats["done"] == stats["failed"] == 0
    assert stats["retrying"] == 0
    assert stats["errors_by_class"] == {}
    assert stats["open_circuits"] == {}
    assert stats["half_open_circuits"] == {}
    assert stats["quarantined_sources"] == 0
    assert stats["next_retry_at"] is None


def test_snapshot_stats_on_populated_store(store, clock):
    now = clock()
    store.upsert_item(ScanItem(unit_key="p1", url="u1"))
    store.upsert_item(ScanItem(unit_key="p2", url="u2", next_retry_at=now + 100))
    store.upsert_item(ScanItem(unit_key="d1", url="u3", state=ITEM_DONE, next_retry_at=now + 500))
    store.upsert_item(ScanItem(unit_key="f1", url="u4", state=ITEM_FAILED,
                               last_error_class="connect_timeout", next_retry_at=now + 50))
    store.upsert_item(ScanItem(unit_key="f2", url="u5", state=ITEM_FAILED,
                               last_error_class="connect_timeout", next_retry_at=now + 60))
    store.upsert_item(ScanItem(unit_key="f3", url="u6", state=ITEM_FAILED,
                               last_error_class="http_auth", next_retry_at=now + 70))
    store.upsert_item(ScanItem(unit_key="l1", url="u7"))
    store.claim_due("w", limit=1)  # f3 is the only due item (next_retry_at NULL)

    store.open_circuit("host", "a.example", open_until=now + 10)
    store.open_circuit("host", "b.example", open_until=now + 10)
    store.open_circuit("url", "http://x/1", open_until=now + 10)
    store.save_scope_health(ScopeHealth(scope="host", key="half.example",
                                        state=CIRCUIT_HALF_OPEN,
                                        half_open_owner="w", half_open_until=now + 10))
    store.record_source_failure("q1", "http_auth", quarantined_until=now + 100)
    store.save_source(SourceHealth(source="q2", state=SOURCE_QUARANTINED, quarantined_until=None))
    store.record_source_success("ok")

    stats = store.snapshot_stats()
    json.dumps(stats)
    assert stats["total"] == 7
    assert stats["pending"] == 2  # p1, p2
    assert stats["leased"] == 1  # f3, claimed above
    assert stats["done"] == 1
    assert stats["failed"] == 3
    assert stats["retrying"] == 4  # p2, f1, f2, f3 (pending/failed and in the future)
    assert stats["errors_by_class"] == {"connect_timeout": 2, "http_auth": 1}
    assert stats["open_circuits"] == {
        "host": ["a.example", "b.example"],
        "url": ["http://x/1"],
    }
    assert stats["half_open_circuits"] == {"host": ["half.example"]}
    assert stats["quarantined_sources"] == 2
    assert stats["next_retry_at"] == now + 50


def test_prune_removes_stale_terminal_items_and_closed_health(store, clock):
    now = clock()
    cutoff = now - 30 * 86400
    store.upsert_item(ScanItem(unit_key="old-done", url="u", state=ITEM_DONE,
                               updated_at=cutoff - 1))
    store.upsert_item(ScanItem(unit_key="old-failed", url="u", state=ITEM_FAILED,
                               updated_at=cutoff - 1))
    store.upsert_item(ScanItem(unit_key="new-done", url="u", state=ITEM_DONE,
                               updated_at=cutoff + 1))
    store.upsert_item(ScanItem(unit_key="old-pending", url="u", state=ITEM_PENDING,
                               updated_at=cutoff - 1))
    store.save_scope_health(ScopeHealth(scope="host", key="old", state=CIRCUIT_CLOSED,
                                        updated_at=cutoff - 1))
    store.save_scope_health(ScopeHealth(scope="host", key="new", state=CIRCUIT_CLOSED,
                                        updated_at=cutoff + 1))
    store.save_scope_health(ScopeHealth(scope="host", key="open", state=CIRCUIT_OPEN,
                                        updated_at=cutoff - 1))

    assert store.prune(now=now) == 3
    assert store.get_item("old-done") is None
    assert store.get_item("old-failed") is None
    assert store.get_item("new-done") is not None
    assert store.get_item("old-pending") is not None
    assert store.get_scope_health("host", "old") is None
    assert store.get_scope_health("host", "new") is not None
    assert store.get_scope_health("host", "open") is not None
    assert store.prune(now=now) == 0
    # A zero max age also drops the "new" done item and closed row (updated_at == now).
    assert store.prune(now=now, max_age_seconds=0) == 2
    assert store.get_item("new-done") is None
    assert store.get_scope_health("host", "new") is None


def test_meta_helpers_roundtrip(store):
    assert store.meta_get("schema_version") == "1"
    store.meta_set("last_run", "42")
    assert store.meta_get("last_run") == "42"
    assert store.meta_get("missing") is None


# ---------------------------------------------------------------------------
# Schema migration / version guard
# ---------------------------------------------------------------------------

def _create_old_schema_db(db_path, *, with_meta_version: str | None = None) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "CREATE TABLE scan_items (unit_key TEXT PRIMARY KEY, url TEXT NOT NULL)"
        )
        if with_meta_version is not None:
            conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
            conn.execute(
                "INSERT INTO meta (key, value) VALUES ('schema_version', ?)",
                (with_meta_version,),
            )
        conn.execute(
            "INSERT INTO scan_items (unit_key, url) VALUES (?, ?)",
            ("http://old.example/a", "http://old.example/a"),
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("with_meta_version", [None, "0"])
def test_old_schema_db_is_migrated_in_place_not_quarantined(
    tmp_path, clock, with_meta_version
):
    db_path = tmp_path / "state.db"
    _create_old_schema_db(db_path, with_meta_version=with_meta_version)

    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st.recovered_from_corrupt is False
        assert st.quarantined_path is None
        assert st.schema_version == "1"
        item = st.get_item("http://old.example/a")
        assert item is not None
        assert item.url == "http://old.example/a"
        assert item.state == ITEM_PENDING
        assert item.attempts == 0
        assert item.failures == 0
        assert item.lease_owner is None
        # Claiming works on the migrated row (all columns exist).
        claimed = st.claim_due("w", now=clock(), limit=5)
        assert [c.unit_key for c in claimed] == ["http://old.example/a"]
        assert claimed[0].state == ITEM_LEASED
        # No quarantine files were created next to the DB.
        assert not [p for p in tmp_path.iterdir() if ".corrupt." in p.name]
    finally:
        st.close()


def test_old_schema_db_missing_scope_and_source_tables_migrates(tmp_path, clock):
    db_path = tmp_path / "state.db"
    _create_old_schema_db(db_path)
    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert _tables(db_path) >= {
            "scan_items",
            "scope_health",
            "half_open_slots",
            "sources",
            "meta",
        }
        st.record_source_success("src")
        st.open_circuit("host", "h", open_until=clock() + 10)
        assert st.get_source("src") is not None
        assert st.get_scope_health("host", "h").state == CIRCUIT_OPEN
    finally:
        st.close()


def test_newer_schema_version_is_rejected_without_quarantine(tmp_path, clock):
    db_path = tmp_path / "state.db"
    st = ScanStateStore(str(db_path), clock=clock)
    try:
        st.meta_set("schema_version", "99")
    finally:
        st.close()

    with pytest.raises((RuntimeError, ValueError)) as excinfo:
        ScanStateStore(str(db_path), clock=clock)
    assert "99" in str(excinfo.value)
    # The newer DB is untouched, no corrupt copy exists, version not downgraded.
    assert not [p for p in tmp_path.iterdir() if ".corrupt." in p.name]
    conn = sqlite3.connect(str(db_path))
    try:
        version = conn.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()[0]
        assert version == "99"
    finally:
        conn.close()


def test_corrupt_quarantine_suffix_uses_injected_clock(tmp_path, clock):
    db_path = tmp_path / "state.db"
    db_path.write_bytes(b"not a sqlite file at all")
    st = ScanStateStore(str(db_path), clock=clock)
    try:
        assert st.recovered_from_corrupt is True
        assert st.quarantined_path == f"{db_path}.corrupt.{int(clock() * 1000)}"
    finally:
        st.close()


# ---------------------------------------------------------------------------
# import_frozen key normalization
# ---------------------------------------------------------------------------

def _write_frozen(path, payload) -> str:
    with gzip.open(str(path), "wb") as fh:
        pickle.dump(payload, fh)
    return str(path)


def test_import_frozen_normalizes_legacy_keys_to_scheduler_unit_key(tmp_path, clock):
    from utils.scan.priority import unit_key

    store = ScanStateStore(str(tmp_path / "state.db"), clock=clock)
    try:
        now = clock()
        path = _write_frozen(
            tmp_path / "frozen.gz",
            {
                "HTTP://Host.Example:80/a#frag": {
                    "bad_count": 2,
                    "frozen_until": now + 500,
                    "last_bad": now - 10,
                },
                # Collides with the row above after normalization: first wins.
                "http://host.example:80/a": {
                    "bad_count": 9,
                    "frozen_until": now + 900,
                    "last_bad": now - 5,
                },
            },
        )
        assert store.import_frozen(path) == 1
        key = unit_key("http://host.example:80/a#frag")
        item = store.get_item(key)
        assert item is not None
        assert item.url == "http://host.example/a"
        assert item.state == ITEM_FAILED
        assert item.failures == 2
        assert item.next_retry_at == now + 500
        assert len(store.list_items()) == 1
        # Legacy raw key is not inserted.
        assert store.get_item("HTTP://Host.Example:80/a#frag") is None
    finally:
        store.close()


def test_import_frozen_reimport_and_non_normalized_header_unit(tmp_path, clock):
    from utils.scan.priority import unit_key

    store = ScanStateStore(str(tmp_path / "state.db"), clock=clock)
    try:
        now = clock()
        # Scheduler already created a pending unit for the normalized URL.
        norm = "http://host.example/a"
        store.upsert_item(ScanItem(unit_key=unit_key(norm), url=norm))
        path = _write_frozen(
            tmp_path / "frozen.gz",
            {"HTTP://Host.Example:80/a#x": {"bad_count": 1, "frozen_until": now + 60}},
        )
        assert store.import_frozen(path) == 0
        item = store.get_item(unit_key(norm))
        assert item.state == ITEM_PENDING
        assert item.failures == 0
    finally:
        store.close()


def test_import_frozen_scheduler_add_refs_respects_imported_cooldown(tmp_path, clock):
    """A legacy frozen key must match the scheduler's unit_key and back off."""
    import asyncio as _asyncio

    from utils.scan.contracts import ProbeOutcome
    from utils.scan.priority import ChannelRef, unit_key
    from utils.scan.scheduler import ScanScheduler

    store = ScanStateStore(str(tmp_path / "state.db"), clock=clock, lease_seconds=30.0)
    try:
        now = clock()
        path = _write_frozen(
            tmp_path / "frozen.gz",
            {
                "HTTP://Host.Example:80/a#frag": {
                    "bad_count": 2,
                    "frozen_until": now + 500,
                    "last_bad": now - 10,
                }
            },
        )
        assert store.import_frozen(path, now=now) == 1
        key = unit_key("http://host.example:80/a#frag")
        assert store.get_item(key).state == ITEM_FAILED

        calls: list[str] = []

        async def prober(url, headers=None, **kwargs):
            calls.append(url)
            return ProbeOutcome(url=url, ok=True, result={"speed": 1.0})

        scheduler = ScanScheduler(
            store,
            prober,
            config=SimpleNamespace(
                urls_limit=10,
                speed_test_timeout=5,
                speed_test_limit=2,
                scan_max_concurrency=2,
                scan_lease_seconds=30.0,
                scan_heartbeat_seconds=15.0,
                scan_ttl_seconds=0.0,
                scan_stale_grace_seconds=86400.0,
                scan_host_promote_after=2,
                scan_ip_promote_after=3,
                scan_half_open_limit=1,
            ),
            clock=clock,
        )
        scheduler.add_refs(
            [ChannelRef(category="news", name="A", url="HTTP://Host.Example:80/a#frag")]
        )
        report = _asyncio.run(scheduler.run())
        assert calls == [], "imported failure cooldown must prevent an immediate probe"
        assert report.probed == 0
        assert len(store.list_items()) == 1
    finally:
        store.close()
