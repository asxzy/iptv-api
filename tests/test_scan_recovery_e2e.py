"""Independent end-to-end recovery / durability verification (Wave 4).

Covers the scanner's recovery invariants across real process boundaries and
store reopens:

1. Kill / restart without cleanup: completed fresh items are not re-probed,
   leased items from a dead owner return pending without consuming attempts,
   pending items are probed; previous good output is preserved and served as
   last-known-good; a real SIGKILLed subprocess is recovered by a fresh
   process.
2. SIGTERM checkpoint / graceful exit through ``utils.scan.lifecycle``:
   stop_event set, in-flight probes cancelled, leases released without
   penalising attempts/failures, a checkpoint marker written, process exits
   with code 0 promptly, and the item is probed on restart.
3. Expiring source quarantine -> cooldown -> half-open single probe ->
   recovery, surviving restarts, without ever modifying ``subscribe.txt``.
4. Store/scheduler invariants end-to-end: commit-before-announce, task
   cancellation, half-open breaker through the scheduler, and quality
   rejection never touching breakers/failures.
5. Legacy symbols still importable and the deleted ``v2/`` tree is gone.

Run with the project's working interpreter (local broken certifi shim):

    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_scan_recovery_e2e.py -q

No real network.  The only subprocesses are small self-contained drivers
written into ``tmp_path``; no repository file is touched.
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from unittest.mock import patch

import pytest

from utils.scan.bootstrap import apply_bootstrap, completed_results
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
    ErrorClass,
    ProbeOutcome,
    ScanItem,
    Scope,
)
from utils.scan.priority import ChannelRef, unit_key
from utils.scan.scheduler import ScanScheduler
from utils.scan.source_health import SourceHealthManager
from utils.scan.store import ScanStateStore
from updates.subscribe.source_fetcher import (
    FetchedEntry,
    SourceFetchOutcome,
    stream_available_sources,
)

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SHIM = "/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4"

CHANNEL_ITEMS = {"News": {"CCTV1": [{"url": "http://tpl.example/1.ts"}]}}


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now

    def set(self, value: float) -> float:
        self.now = float(value)
        return self.now


class FakeConfig:
    DEFAULTS = {
        "urls_limit": 10,
        "speed_test_timeout": 10,
        "speed_test_limit": 10,
        "scan_max_concurrency": 10,
        "scan_lease_seconds": 60.0,
        "scan_heartbeat_seconds": 15.0,
        "scan_ttl_seconds": 0.0,
        "scan_stale_grace_seconds": 86400.0,
        "scan_host_promote_after": 2,
        "scan_ip_promote_after": 3,
        "scan_half_open_limit": 1,
    }

    def __init__(self, **overrides) -> None:
        values = dict(self.DEFAULTS)
        values.update(overrides)
        for key, value in values.items():
            setattr(self, key, value)


def ok(url: str, **kwargs) -> ProbeOutcome:
    payload = {"speed": 2.0, "delay": 10, "resolution": "1920x1080"}
    payload.update(kwargs.pop("result", {}) or {})
    return ProbeOutcome(url=url, ok=True, result=payload, **kwargs)


def fail(url: str, error_class: ErrorClass, **kwargs) -> ProbeOutcome:
    return ProbeOutcome(
        url=url,
        ok=False,
        error_class=error_class,
        stage=kwargs.pop("stage", "headers"),
        **kwargs,
    )


def ref(category, name, url, **kwargs) -> ChannelRef:
    return ChannelRef(category=category, name=name, url=url, **kwargs)


def make_prober(behaviour=None):
    calls: list[str] = []

    async def prober(url, headers=None, **kwargs):
        calls.append(url)
        if behaviour is not None:
            return await behaviour(url, headers)
        return ok(url)

    return prober, calls


def make_scheduler(store, prober, clock, **kwargs) -> ScanScheduler:
    kwargs.setdefault("config", FakeConfig())
    kwargs.setdefault("clock", clock)
    return ScanScheduler(store, prober, **kwargs)


def done_item(key: str, url: str, *, cate="News", name="CCTV1", result_at=1000.0,
              next_retry_at=None, attempts=1, result=None, headers=None,
              host=None, source=None) -> ScanItem:
    payload = {
        "url": url,
        "speed": 4.5,
        "delay": 12,
        "resolution": "1920x1080",
        "origin": "subscribe",
        "host": host or "cdn.example",
        "ipv_type": "ipv4",
        "cate": cate,
        "name": name,
        "refs": [{"category": cate, "name": name, "source": source}],
    }
    if result:
        payload.update(result)
    return ScanItem(
        unit_key=key,
        url=url,
        headers=headers,
        host=host or "cdn.example",
        source=source,
        state=ITEM_DONE,
        attempts=attempts,
        failures=0,
        next_retry_at=next_retry_at,
        result=payload,
        result_at=result_at,
        created_at=result_at,
        updated_at=result_at,
    )


class RecordingLogger:
    def __init__(self) -> None:
        self.info_calls = []

    def info(self, msg, *args, **kwargs):
        self.info_calls.append((msg, args))

    def debug(self, *args, **kwargs):
        pass

    def warning(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass

    def exception(self, *args, **kwargs):
        pass


def _subprocess_env(extra_path: str = "") -> dict:
    path_parts = [_REPO_ROOT, _SHIM]
    if extra_path:
        path_parts.append(extra_path)
    existing = os.environ.get("PYTHONPATH")
    if existing:
        path_parts.append(existing)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(path_parts)
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


def _wait_for_file(path, timeout=5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.01)
    return False


def _wait_for_json(path, timeout=5.0, predicate=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    data = json.load(handle)
                if predicate is None or predicate(data):
                    return data
            except (OSError, ValueError):
                pass
        time.sleep(0.01)
    return None


def _upsert_leased(st, item: ScanItem, owner: str, expires_at: float,
                   prior_state: str = ITEM_PENDING) -> None:
    """Insert an item already held under a (dead) lease, exactly as claim_due leaves it."""
    st.upsert_item(item)
    claimed = st.claim_due(owner, now=expires_at - st.lease_seconds, limit=100, lease_seconds=st.lease_seconds)
    assert any(c.unit_key == item.unit_key for c in claimed), "seed claim failed"
    # Force the requested expiry/prior state directly so the test is deterministic
    # regardless of the store's configured lease length.
    with st._transaction() as conn:
        conn.execute(
            "UPDATE scan_items SET state=?, lease_owner=?, lease_expires_at=?, "
            "leased_from_state=? WHERE unit_key=?",
            (ITEM_LEASED, owner, expires_at, prior_state, item.unit_key),
        )


@pytest.fixture(autouse=True)
def _clean_result_store():
    from utils.result_store import result_store

    result_store.clear()
    yield
    result_store.clear()


# ---------------------------------------------------------------------------
# 1. Kill / restart without cleanup (deterministic, fake clock)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_restart_without_cleanup_skips_done_requeues_leased_and_probes_pending(tmp_path):
    clock = FakeClock(1000.0)
    db_path = str(tmp_path / "scan.db")

    done_key = unit_key("http://cdn.example/done.ts")
    leased_key = unit_key("http://cdn.example/leased.ts")
    pending_key = unit_key("http://cdn.example/pending.ts")
    done_url = "http://cdn.example/done.ts"
    leased_url = "http://cdn.example/leased.ts"
    pending_url = "http://cdn.example/pending.ts"

    # Seed state before the "crash": one fresh done item, one leased by a dead
    # owner with an expired lease and a couple of prior attempts, one pending.
    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        store.upsert_item(
            done_item(
                done_key,
                done_url,
                result_at=990.0,
                next_retry_at=1500.0,
                attempts=2,
            )
        )
        store.upsert_item(
            ScanItem(
                unit_key=leased_key,
                url=leased_url,
                host="cdn.example",
                state=ITEM_PENDING,
                attempts=3,
                failures=1,
                created_at=900.0,
                updated_at=900.0,
            )
        )
        _upsert_leased(
            store,
            store.get_item(leased_key),
            owner="dead-worker",
            expires_at=950.0,  # already in the past at clock=1000
            prior_state=ITEM_PENDING,
        )
        store.upsert_item(
            ScanItem(
                unit_key=pending_key,
                url=pending_url,
                host="cdn.example",
                state=ITEM_PENDING,
                created_at=950.0,
                updated_at=950.0,
            )
        )
        # Sanity: the leased row is still leased and the done row is fresh.
        assert store.get_item(leased_key).state == ITEM_LEASED
        assert store.get_item(leased_key).lease_expires_at == 950.0
        assert store.get_item(done_key).state == ITEM_DONE
    finally:
        store.close()

    # Restart with NO cleanup: open a brand new store on the same file.
    reopened = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        # Explicit requeue of expired leases does not touch attempts/failures.
        requeued = reopened.requeue_expired_leases(now=clock())
        assert requeued == 1
        requeued_item = reopened.get_item(leased_key)
        assert requeued_item.state == ITEM_PENDING
        assert requeued_item.lease_owner is None
        assert requeued_item.attempts == 3
        assert requeued_item.failures == 1

        probed: list[str] = []
        callback_events: list[tuple[str, str, dict | None]] = []

        async def prober(url, headers=None, **kwargs):
            probed.append(url)
            return ok(url, result={"speed": 7.0})

        async def callback(item, outcome):
            # Commit-before-announce: the row is already terminal at callback time.
            stored = reopened.get_item(item.unit_key)
            callback_events.append((item.unit_key, stored.state, stored.result))

        scheduler = make_scheduler(
            reopened,
            prober,
            clock,
            config=FakeConfig(scan_ttl_seconds=200.0, scan_lease_seconds=30.0),
            result_callback=callback,
        )
        scheduler.add_refs(
            [
                ref("News", "CCTV1", done_url),
                ref("News", "CCTV1", leased_url),
                ref("News", "CCTV2", pending_url),
            ]
        )
        report = await scheduler.run()

        # The fresh done item is never re-probed (its next_retry_at=1500 > 1000).
        assert done_url not in probed
        assert report.skipped_fresh == 1

        # The requeued leased item and the pending item are each probed once.
        assert probed.count(leased_url) == 1
        assert probed.count(pending_url) == 1
        assert report.probed == 2
        assert report.succeeded == 2

        # Prior attempts were not incremented by requeue/claim: only completion adds 1.
        leased_after = reopened.get_item(leased_key)
        assert leased_after.state == ITEM_DONE
        assert leased_after.attempts == 4  # 3 prior + 1 completion
        assert leased_after.failures == 0
        assert leased_after.result["speed"] == 7.0
        pending_after = reopened.get_item(pending_key)
        assert pending_after.state == ITEM_DONE
        assert pending_after.attempts == 1
        assert pending_after.result["speed"] == 7.0

        # Done item untouched (result preserved, attempts unchanged, next retry kept).
        done_after = reopened.get_item(done_key)
        assert done_after.state == ITEM_DONE
        assert done_after.attempts == 2
        assert done_after.result["speed"] == 4.5

        # Callback contract: terminal state + result present at announcement time.
        assert len(callback_events) == 2
        for key, state, result in callback_events:
            assert state == ITEM_DONE, f"{key} not committed before callback"
            assert isinstance(result, dict) and result["speed"] == 7.0
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_restart_without_explicit_requeue_claim_due_requeues_expired_lease(tmp_path):
    """Even without calling requeue_expired_leases, claim_due recovers the item."""
    clock = FakeClock(2000.0)
    db_path = str(tmp_path / "scan.db")
    leased_key = unit_key("http://cdn.example/leased.ts")
    leased_url = "http://cdn.example/leased.ts"
    pending_key = unit_key("http://cdn.example/pending.ts")
    pending_url = "http://cdn.example/pending.ts"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        store.upsert_item(
            ScanItem(
                unit_key=leased_key,
                url=leased_url,
                host="cdn.example",
                state=ITEM_PENDING,
                attempts=5,
                failures=2,
                created_at=1900.0,
                updated_at=1900.0,
            )
        )
        _upsert_leased(store, store.get_item(leased_key), "dead", 1950.0, ITEM_PENDING)
        store.upsert_item(
            ScanItem(
                unit_key=pending_key,
                url=pending_url,
                host="cdn.example",
                state=ITEM_PENDING,
                created_at=1900.0,
                updated_at=1900.0,
            )
        )
        # A first claim_due at restart requeues the expired lease and can claim it.
        claimed = store.claim_due("new-worker", now=clock(), limit=10, lease_seconds=30.0)
        keys = {c.unit_key for c in claimed}
        assert leased_key in keys and pending_key in keys
        for item in claimed:
            assert item.state == ITEM_LEASED  # in-memory copy reflects the claim
            assert item.lease_owner == "new-worker"
        # attempts/failures are still untouched until completion/failure.
        assert store.get_item(leased_key).attempts == 5
        assert store.get_item(leased_key).failures == 2
        assert store.get_item(leased_key).state == ITEM_LEASED
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 1b. Bootstrap / last-known-good output survives restart
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bootstrap_preserves_last_known_good_output_while_restart_scan_is_pending(tmp_path):
    from utils.aggregator import ResultAggregator

    clock = FakeClock(1000.0)
    db_path = str(tmp_path / "scan.db")
    good_key = unit_key("http://cdn.example/good.ts")
    good_url = "http://cdn.example/good.ts"
    leased_key = unit_key("http://cdn.example/leased.ts")
    leased_url = "http://cdn.example/leased.ts"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        store.upsert_item(
            done_item(
                good_key,
                good_url,
                cate="News",
                name="CCTV1",
                result_at=990.0,
                next_retry_at=1500.0,
                result={"speed": 6.0, "delay": 10},
            )
        )
        store.upsert_item(
            ScanItem(
                unit_key=leased_key,
                url=leased_url,
                host="cdn.example",
                state=ITEM_PENDING,
                created_at=900.0,
                updated_at=900.0,
            )
        )
        _upsert_leased(store, store.get_item(leased_key), "dead", 950.0, ITEM_PENDING)

        # Simulate the durable output store still holding the previous good file
        # content from before the crash, marked stale while processing resumes.
        from utils.result_store import result_store as rs

        stale_txt = tmp_path / "result.txt"
        stale_txt.write_text("News,#genre#\nCCTV1,http://cdn.example/good.ts\n", encoding="utf-8")
        rs.store_file(str(stale_txt), stale_txt.read_text(encoding="utf-8"), stale=True)
        stale_mtime = stale_txt.stat().st_mtime
    finally:
        store.close()

    reopened = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        # Before any new probe completes: bootstrap returns the previous good result.
        grouped, meta = completed_results(reopened, now=clock(), stale_grace_seconds=86400.0)
        assert [it["url"] for it in grouped["News"]["CCTV1"]] == [good_url]
        assert grouped["News"]["CCTV1"][0]["speed"] == 6.0
        assert grouped["News"]["CCTV1"][0]["stale"] is False
        assert meta.total_count == 1 and meta.stale_count == 0

        calls = []

        def fake_write(data, *args, **kwargs):
            calls.append(data)

        base_data = {"News": {"CCTV1": [], "CCTV2": []}}
        with patch("utils.aggregator.write_channel_to_file", side_effect=fake_write):
            agg = ResultAggregator(
                base_data=base_data,
                first_channel_name="CCTV1",
                ipv6_support=True,
                write_interval=999.0,
                result={},
                stat_logger=RecordingLogger(),
            )
            try:
                merged = apply_bootstrap(agg, reopened, now=clock(), stale_grace_seconds=86400.0)
                assert merged == 1
                assert agg.stale_count == 0
                await agg.flush_once(force=True)
            finally:
                agg._stopped = True

        assert len(calls) == 1
        urls = [it["url"] for it in calls[0]["News"]["CCTV1"]]
        assert urls == [good_url], "previous good result must be rendered after restart"
        assert calls[0]["News"]["CCTV1"][0]["speed"] == 6.0
        assert calls[0]["News"]["CCTV1"][0]["stale"] is False

        # The leased item (requeued pending) was not fabricated into the output.
        assert calls[0]["News"]["CCTV2"] == []

        # Stale/last-known-good store entry remained valid and marked stale.
        content, is_stale = rs.get_with_status(str(stale_txt))
        assert content is not None and good_url in content
        assert is_stale is True
        assert stale_txt.exists()
        assert good_url in stale_txt.read_text(encoding="utf-8")

        # The served response (Flask route) returns the stored content with the
        # stale marker while the new scan is still pending.
        from service.app import app
        from utils.config import config

        with patch.object(
            type(config), "final_file", new_callable=lambda: property(lambda self: str(stale_txt))
        ):
            with app.test_client() as client:
                resp = client.get("/txt")
        assert resp.status_code == 200
        assert good_url in resp.get_data(as_text=True)
        assert resp.headers.get("X-Result-Stale") == "1"
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_failed_revalidation_keeps_last_known_good_and_serves_stale_after_restart(tmp_path):
    clock = FakeClock(1000.0)
    db_path = str(tmp_path / "scan.db")
    key = unit_key("http://cdn.example/good.ts")
    url = "http://cdn.example/good.ts"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        store.upsert_item(
            done_item(
                key,
                url,
                result_at=900.0,
                next_retry_at=950.0,  # TTL expired at clock=1000 -> due
                attempts=1,
                result={"speed": 5.0},
            )
        )
    finally:
        store.close()

    reopened = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        announced = []

        async def prober(url_, headers=None, **kwargs):
            return fail(url_, ErrorClass.HTTP_NOT_FOUND)

        scheduler = make_scheduler(
            reopened,
            prober,
            clock,
            config=FakeConfig(scan_ttl_seconds=100.0, scan_stale_grace_seconds=86400.0),
            result_callback=lambda item, outcome: announced.append(item),
        )
        scheduler.add_refs([ref("News", "CCTV1", url)])
        report = await scheduler.run()

        assert report.failed == 1
        assert report.stale_served == 1
        assert len(announced) == 1
        assert announced[0].result["speed"] == 5.0
        assert announced[0].result.get("stale") is True
        stored = reopened.get_item(key)
        assert stored.state == ITEM_FAILED
        assert stored.result["speed"] == 5.0
        assert stored.attempts == 2
        assert stored.failures == 1
        assert stored.last_error_class == "http_not_found"

        # Reopen again: the last-known-good result is still included (stale) by
        # bootstrap even though the item is failed.
        reopened.close()
        third = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
        try:
            grouped, meta = completed_results(third, now=clock(), stale_grace_seconds=86400.0)
            items = grouped["News"]["CCTV1"]
            assert len(items) == 1
            assert items[0]["url"] == url
            assert items[0]["stale"] is True
            assert meta.stale_count == 1
        finally:
            third.close()
            reopened.close()
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 1c. Real SIGKILL / restart subprocess test
# ---------------------------------------------------------------------------

_KILL_DRIVER = r'''
import asyncio
import json
import os
import sys

from utils.scan.contracts import ProbeOutcome
from utils.scan.priority import ChannelRef, unit_key
from utils.scan.scheduler import ScanScheduler
from utils.scan.store import ScanStateStore


class Config:
    urls_limit = 10
    speed_test_timeout = 10
    speed_test_limit = 10
    scan_max_concurrency = 1
    scan_lease_seconds = 0.2
    scan_heartbeat_seconds = 0.1
    scan_ttl_seconds = 100000.0
    scan_stale_grace_seconds = 86400.0
    scan_host_promote_after = 2
    scan_ip_promote_after = 3
    scan_half_open_limit = 1


def clock():
    return 5000.0


async def main():
    db_path = sys.argv[1]
    mode = sys.argv[2]
    marker = sys.argv[3]
    report_path = sys.argv[4]
    first_url = "http://kill.example/first.ts"
    second_url = "http://kill.example/second.ts"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=0.2)
    probed = []

    if mode == "victim":
        async def prober(url, headers=None, **kwargs):
            probed.append(url)
            if url == first_url:
                return ProbeOutcome(
                    url=url, ok=True,
                    result={"speed": 8.0, "delay": 5, "resolution": "1920x1080"},
                )
            # Second item: signal the parent and block forever (until SIGKILL).
            tmp = marker + ".tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                handle.write("started")
            os.replace(tmp, marker)
            await asyncio.Event().wait()
            return ProbeOutcome(url=url, ok=True, result={})

        scheduler = ScanScheduler(
            store, prober, config=Config(), clock=clock, max_concurrency=1,
            lease_seconds=0.2, heartbeat_seconds=0.1, urls_limit=0,
        )
        scheduler.add_refs([
            ChannelRef(category="News", name="CCTV1", url=first_url),
            ChannelRef(category="News", name="CCTV1", url=second_url),
        ])
        report = await scheduler.run()
        with open(report_path, "w", encoding="utf-8") as handle:
            json.dump({"probed": probed, "report": report.to_dict()}, handle)
        store.close()
    else:
        async def prober(url, headers=None, **kwargs):
            probed.append(url)
            return ProbeOutcome(
                url=url, ok=True,
                result={"speed": 3.0, "delay": 7, "resolution": "1280x720"},
            )

        # Advance the fake clock far past the 0.2s lease so the killed in-flight
        # item is expired; claim_due requeues it without any manual cleanup.
        later = lambda: 6000.0
        store.close()
        store = ScanStateStore(db_path, clock=later, lease_seconds=0.2)
        scheduler = ScanScheduler(
            store, prober, config=Config(), clock=later, max_concurrency=1,
            lease_seconds=0.2, heartbeat_seconds=0.1, urls_limit=0,
        )
        scheduler.add_refs([
            ChannelRef(category="News", name="CCTV1", url=first_url),
            ChannelRef(category="News", name="CCTV1", url=second_url),
        ])
        report = await scheduler.run()
        items = {
            item.unit_key: {
                "state": item.state,
                "attempts": item.attempts,
                "result": item.result,
                "lease_owner": item.lease_owner,
            }
            for item in store.list_items()
        }
        out = {
            "probed": probed,
            "report": report.to_dict(),
            "items": items,
            "first_key": unit_key(first_url),
            "second_key": unit_key(second_url),
        }
        tmp = report_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(out, handle)
        os.replace(tmp, report_path)
        store.close()


asyncio.run(main())
'''


def test_kill_sigkill_in_flight_item_and_restart_process_recovers_without_reprobing_done(tmp_path):
    driver = tmp_path / "kill_driver.py"
    driver.write_text(_KILL_DRIVER, encoding="utf-8")
    db_path = str(tmp_path / "scan.db")
    marker = tmp_path / "second_started"
    victim_report = tmp_path / "victim_report.json"
    restart_report = tmp_path / "restart_report.json"

    victim = subprocess.Popen(
        [sys.executable, str(driver), db_path, "victim", str(marker), str(victim_report)],
        cwd=str(tmp_path),
        env=_subprocess_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        assert _wait_for_file(marker, timeout=8.0), (
            "victim never reached the in-flight second probe: "
            + (victim.stderr.read().decode("utf-8", "replace") if victim.poll() is not None else "")
        )
        victim.send_signal(signal.SIGKILL)
        victim.wait(timeout=5.0)
    finally:
        if victim.poll() is None:
            victim.kill()
            victim.wait(timeout=5.0)

    # Inspect state immediately after the kill with a fresh store (same process).
    clock = FakeClock(5000.0)
    store = ScanStateStore(db_path, clock=clock, lease_seconds=0.2)
    try:
        first_key = unit_key("http://kill.example/first.ts")
        second_key = unit_key("http://kill.example/second.ts")
        first = store.get_item(first_key)
        second = store.get_item(second_key)
        assert first.state == ITEM_DONE, "completed item before the kill must persist"
        assert first.result["speed"] == 8.0
        assert first.attempts == 1
        assert second.state == ITEM_LEASED, "in-flight item remains leased after SIGKILL"
        assert second.lease_owner is not None
        assert second.attempts == 0
        assert second.failures == 0
    finally:
        store.close()

    # Restart in a NEW process with the clock advanced far beyond the 0.2s lease.
    proc = subprocess.run(
        [sys.executable, str(driver), db_path, "restart", str(marker), str(restart_report)],
        cwd=str(tmp_path),
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, f"restart driver failed: {proc.stderr}"
    data = json.loads(restart_report.read_text(encoding="utf-8"))

    # Only the non-completed (killed) item is probed by the new process.
    assert data["probed"] == ["http://kill.example/second.ts"]
    assert data["report"]["probed"] == 1
    assert data["report"]["skipped_fresh"] == 1

    first_after = data["items"][data["first_key"]]
    second_after = data["items"][data["second_key"]]
    assert first_after["state"] == ITEM_DONE
    assert first_after["result"]["speed"] == 8.0
    assert first_after["attempts"] == 1
    assert second_after["state"] == ITEM_DONE
    assert second_after["attempts"] == 1
    assert second_after["result"]["speed"] == 3.0
    assert second_after["lease_owner"] is None


# ---------------------------------------------------------------------------
# 2. SIGTERM checkpoint / graceful exit subprocess test
# ---------------------------------------------------------------------------

_TERM_DRIVER = r'''
import asyncio
import json
import os
import sys

from utils.scan.contracts import ProbeOutcome
from utils.scan.lifecycle import run_with_graceful_shutdown
from utils.scan.priority import ChannelRef, unit_key
from utils.scan.scheduler import ScanScheduler
from utils.scan.store import ScanStateStore


class Config:
    urls_limit = 10
    speed_test_timeout = 10
    speed_test_limit = 10
    scan_max_concurrency = 1
    scan_lease_seconds = 60.0
    scan_heartbeat_seconds = 30.0
    scan_ttl_seconds = 100000.0
    scan_stale_grace_seconds = 86400.0
    scan_host_promote_after = 2
    scan_ip_promote_after = 3
    scan_half_open_limit = 1


def clock():
    return 5000.0


async def main():
    db_path = sys.argv[1]
    mode = sys.argv[2]
    marker = sys.argv[3]
    checkpoint = sys.argv[4]
    report_path = sys.argv[5]
    url = "http://term.example/slow.ts"
    key = unit_key(url)
    store = ScanStateStore(db_path, clock=clock, lease_seconds=60.0)
    probed = []

    if mode == "victim":
        async def prober(url_, headers=None, **kwargs):
            probed.append(url_)
            tmp = marker + ".tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                handle.write("started")
            os.replace(tmp, marker)
            # Block until cancelled by scheduler.stop() from the shutdown watcher.
            await asyncio.sleep(60)
            return ProbeOutcome(url=url_, ok=True, result={})

        stop_event = asyncio.Event()

        async def scenario(controller):
            # The controller owns the stop event; the scheduler observes it.
            scheduler = ScanScheduler(
                store, prober, config=Config(), clock=clock, max_concurrency=1,
                stop_event=controller.stop_event, result_callback=None,
                lease_seconds=60.0, heartbeat_seconds=30.0, urls_limit=0,
            )
            scheduler.add_refs([
                ChannelRef(category="News", name="CCTV1", url=url),
            ])

            async def watch_stop():
                await controller.stop_event.wait()
                await scheduler.stop("sigterm")

            watcher = asyncio.create_task(watch_stop())
            try:
                report = await scheduler.run()
            finally:
                if not watcher.done():
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)

            # Checkpoint after the scheduler has released all leases.
            item = store.get_item(key)
            payload = {
                "mode": "victim",
                "probed": probed,
                "report": report.to_dict(),
                "state": item.state,
                "attempts": item.attempts,
                "failures": item.failures,
                "lease_owner": item.lease_owner,
            }
            tmp = report_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                json.dump(payload, handle)
            os.replace(tmp, report_path)
            with open(checkpoint, "w", encoding="utf-8") as handle:
                handle.write("checkpointed")
            store.close()
            return payload

        result = await run_with_graceful_shutdown(scenario, drain_timeout=3.0)
        if result is None:
            # Forced/drain timeout would be a failure for this test.
            with open(checkpoint + ".forced", "w", encoding="utf-8") as handle:
                handle.write("forced")
            raise SystemExit(2)
        raise SystemExit(0)
    else:
        async def prober(url_, headers=None, **kwargs):
            probed.append(url_)
            return ProbeOutcome(
                url=url_, ok=True,
                result={"speed": 5.0, "delay": 4, "resolution": "1920x1080"},
            )

        scheduler = ScanScheduler(
            store, prober, config=Config(), clock=clock, max_concurrency=1,
            lease_seconds=60.0, heartbeat_seconds=30.0, urls_limit=0,
        )
        scheduler.add_refs([
            ChannelRef(category="News", name="CCTV1", url=url),
        ])
        report = await scheduler.run()
        item = store.get_item(key)
        payload = {
            "mode": "restart",
            "probed": probed,
            "report": report.to_dict(),
            "state": item.state,
            "attempts": item.attempts,
            "failures": item.failures,
            "lease_owner": item.lease_owner,
            "result": item.result,
        }
        tmp = report_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)
        os.replace(tmp, report_path)
        store.close()
        raise SystemExit(0)


asyncio.run(main())
'''


def test_sigterm_checkpoints_releases_lease_without_penalty_and_restart_probes(tmp_path):
    driver = tmp_path / "term_driver.py"
    driver.write_text(_TERM_DRIVER, encoding="utf-8")
    db_path = str(tmp_path / "scan.db")
    marker = tmp_path / "probe_started"
    checkpoint = tmp_path / "checkpoint"
    victim_report = tmp_path / "victim.json"
    restart_report = tmp_path / "restart.json"

    proc = subprocess.Popen(
        [sys.executable, str(driver), db_path, "victim", str(marker),
         str(checkpoint), str(victim_report)],
        cwd=str(tmp_path),
        env=_subprocess_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert _wait_for_file(marker, timeout=8.0), "victim never started its probe"
        started = time.time()
        proc.send_signal(signal.SIGTERM)
        try:
            returncode = proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5.0)
            pytest.fail("SIGTERM did not shut the process down within 5s")
        elapsed = time.time() - started
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)

    stderr = proc.stderr.read() if proc.stderr else ""
    assert returncode == 0, f"graceful exit code expected 0, got {returncode}: {stderr}"
    assert elapsed < 5.0, f"graceful shutdown took too long: {elapsed:.2f}s"
    assert checkpoint.exists(), "checkpoint marker missing after SIGTERM"
    assert not (tmp_path / "checkpoint.forced").exists(), "shutdown was forced, not graceful"

    data = json.loads(victim_report.read_text(encoding="utf-8"))
    assert data["probed"] == ["http://term.example/slow.ts"]
    assert data["state"] == ITEM_PENDING, "in-flight item must be restored pending"
    assert data["attempts"] == 0, "cancellation must not increment attempts"
    assert data["failures"] == 0, "cancellation must not increment failures"
    assert data["lease_owner"] is None, "lease must be released on graceful stop"
    assert data["report"]["probed"] == 0
    assert data["report"]["cancelled"] >= 1

    # Restart: a new process probes the pending item and completes it.
    proc2 = subprocess.run(
        [sys.executable, str(driver), db_path, "restart", str(marker),
         str(checkpoint), str(restart_report)],
        cwd=str(tmp_path),
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc2.returncode == 0, f"restart driver failed: {proc2.stderr}"
    after = json.loads(restart_report.read_text(encoding="utf-8"))
    assert after["probed"] == ["http://term.example/slow.ts"]
    assert after["state"] == ITEM_DONE
    assert after["attempts"] == 1
    assert after["failures"] == 0
    assert after["result"]["speed"] == 5.0


# ---------------------------------------------------------------------------
# 3. Source quarantine -> cooldown -> half-open -> recovery
# ---------------------------------------------------------------------------


def _source_failure(source: str, error_class: str = "connect_timeout") -> SourceFetchOutcome:
    return SourceFetchOutcome(source=source, ok=False, error_class=error_class, error="boom")


def _source_success(source: str, entries: int = 1, fetched_at: float = 0.0) -> SourceFetchOutcome:
    return SourceFetchOutcome(
        source=source,
        ok=True,
        entries=tuple(
            FetchedEntry(category="News", name="CCTV1", url=f"http://{i}.example/1.ts")
            for i in range(entries)
        ),
        fetched_at=fetched_at,
    )


def _make_health(store, clock, tmp_path, **overrides):
    kwargs = dict(
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=600.0,
        snapshot_dir=str(tmp_path / "snapshots"),
        snapshot_ttl_seconds=300.0,
    )
    kwargs.update(overrides)
    return SourceHealthManager(store, **kwargs)


def test_source_quarantine_cooldown_half_open_backoff_recovery_with_restart(tmp_path):
    db = str(tmp_path / "scan.db")
    clock = FakeClock(1000.0)
    bad = "http://bad.example/list.txt"
    good = "http://good.example/list.txt"

    store = ScanStateStore(db, clock=clock, lease_seconds=30.0)
    try:
        health = _make_health(store, clock, tmp_path)

        # 1. Transport failure quarantines the source; another source stays available.
        out = health.record_outcome(_source_failure(bad), now=clock())
        assert out.state == SOURCE_QUARANTINED
        assert out.failures == 1
        assert out.last_error_class == "connect_timeout"
        assert out.quarantined_until == clock() + 60.0
        assert out.yield_success == 0 and out.yield_total == 1
        assert health.is_available(bad) is False
        assert health.next_retry_at(bad) == out.quarantined_until
        assert health.is_available(good) is True
        assert health.claim_probe(bad) is False

        # 2. Before cooldown expires: still unavailable.
        clock.advance(59.0)
        assert health.is_available(bad) is False
        assert health.next_retry_at(bad) is not None
        assert health.claim_probe(bad) is False

        # 3. Past cooldown: available, but only ONE half-open probe is admitted.
        clock.advance(2.0)
        assert health.is_available(bad) is True
        assert health.next_retry_at(bad) is None
        assert health.claim_probe(bad) is True
        assert health.claim_probe(bad) is False
        assert health.probe_in_flight(bad) is True

        # Releasing the claim (e.g. cancelled probe) makes it claimable again
        # without penalty.
        health.release_probe(bad)
        assert health.probe_in_flight(bad) is False
        assert store.get_source(bad).failures == 1

        # 4. Failed half-open probe re-quarantines with a larger backoff.
        assert health.claim_probe(bad) is True
        first_until = out.quarantined_until
        out2 = health.record_outcome(_source_failure(bad), now=clock())
        assert out2.state == SOURCE_QUARANTINED
        assert out2.failures == 2
        assert out2.yield_total == 2 and out2.yield_success == 0
        cd2 = out2.quarantined_until - clock()
        assert cd2 > 60.0
        assert cd2 <= health.max_quarantine
        assert out2.quarantined_until > first_until
        assert health.is_available(bad) is False
        assert health.claim_probe(bad) is False

        # 5. Persist across restart mid-quarantine.
        saved = store.get_source(bad)
        store.close()
        store = ScanStateStore(db, clock=clock, lease_seconds=30.0)
        health = _make_health(store, clock, tmp_path)
        persisted = store.get_source(bad)
        assert persisted.state == SOURCE_QUARANTINED
        assert persisted.failures == 2
        assert persisted.quarantined_until == saved.quarantined_until
        assert persisted.yield_total == 2
        assert health.is_available(bad) is False
        assert health.next_retry_at(bad) == saved.quarantined_until
        # A restart loses only the transient in-flight claim, never the quarantine.
        assert health.probe_in_flight(bad) is False

        # 6. Advance past the second cooldown; single half-open probe succeeds and recovers.
        clock.set(saved.quarantined_until + 1.0)
        assert health.is_available(bad) is True
        assert health.claim_probe(bad) is True
        assert health.claim_probe(bad) is False
        recovered = health.record_outcome(_source_success(bad), now=clock())
        assert recovered.state == SOURCE_ACTIVE
        assert recovered.failures == 0
        assert recovered.quarantined_until is None
        assert recovered.last_error_class is None
        assert recovered.yield_success == 1
        assert recovered.yield_total == 3
        assert health.is_available(bad) is True
        assert health.claim_probe(bad) is True

        # A fresh failure after recovery starts over at the base cooldown.
        at = clock()
        again = health.record_outcome(_source_failure(bad), now=at)
        assert again.failures == 1
        assert again.quarantined_until == at + 60.0

        # 7. Snapshot reuse: only successes are cached; the success snapshot is fresh.
        cached = health.cached_outcome(bad, now=at)
        assert cached is not None and cached.ok is True
        assert cached.source == bad
        older = health.cached_outcome(bad, now=at + health.snapshot_ttl_seconds + 1)
        assert older is None
    finally:
        store.close()


@pytest.mark.asyncio
async def test_source_stream_restart_mid_quarantine_never_modifies_subscribe_file(tmp_path):
    db = str(tmp_path / "scan.db")
    clock = FakeClock(2000.0)
    bad = "http://bad.example/list.txt"
    good = "http://good.example/list.txt"

    subscribe = tmp_path / "subscribe.txt"
    original_text = "# user list\n" + bad + "\n" + good + "\n"
    subscribe.write_text(original_text, encoding="utf-8")
    before_bytes = subscribe.read_bytes()
    before_stat = subscribe.stat()

    fetch_calls: list[str] = []

    async def failing_fetch(entry):
        source = entry["url"] if isinstance(entry, dict) else entry
        fetch_calls.append(source)
        if source == bad:
            raise ConnectionError("connection reset")
        return {"CCTV1": [{"url": "http://cdn.example/live.ts"}]}

    store = ScanStateStore(db, clock=clock, lease_seconds=30.0)
    try:
        health = _make_health(store, clock, tmp_path)
        skipped = []
        outcomes = [
            out async for out in stream_available_sources(
                [bad, good],
                health,
                channel_items=CHANNEL_ITEMS,
                open_unmatch_category=False,
                fetch_fn=failing_fetch,
                on_skip=lambda e: skipped.append(e),
                now=clock,
            )
        ]
        assert [o.source for o in outcomes] == [bad, good]
        assert fetch_calls == [bad, good]
        bad_health = store.get_source(bad)
        assert bad_health.state == SOURCE_QUARANTINED
        assert bad_health.quarantined_until == clock() + 60.0
        good_health = store.get_source(good)
        assert good_health.state == SOURCE_ACTIVE and good_health.yield_success == 1
    finally:
        store.close()

    # Restart: quarantined source is skipped without fetching, healthy one runs.
    clock.advance(10.0)
    fetch_calls.clear()
    store = ScanStateStore(db, clock=clock, lease_seconds=30.0)
    try:
        health = _make_health(store, clock, tmp_path)
        skipped = []
        outcomes = [
            out async for out in stream_available_sources(
                [bad, good],
                health,
                channel_items=CHANNEL_ITEMS,
                open_unmatch_category=False,
                fetch_fn=failing_fetch,
                on_skip=lambda e: skipped.append(e),
                now=clock,
            )
        ]
        assert skipped == [bad]
        assert fetch_calls == [good]
        assert [o.source for o in outcomes] == [good]

        # After the cooldown, the stream admits the source again (single half-open)
        # and a successful fetch recovers it.
        clock.advance(55.0)
        clock.advance(100.0)
        async def ok_fetch(entry):
            source = entry["url"] if isinstance(entry, dict) else entry
            fetch_calls.append(source)
            return {"CCTV1": [{"url": "http://cdn.example/live2.ts"}]}

        outcomes = [
            out async for out in stream_available_sources(
                [bad], health, fetch_fn=ok_fetch, now=clock,
            )
        ]
        assert [o.ok for o in outcomes] == [True]
        final = store.get_source(bad)
        assert final.state == SOURCE_ACTIVE
        assert final.failures == 0
        assert final.yield_success == 1
        assert final.yield_total == 2
    finally:
        store.close()

    # subscribe.txt is never modified by any of this.
    assert subscribe.read_bytes() == before_bytes
    assert subscribe.read_text(encoding="utf-8") == original_text
    assert subscribe.stat().st_size == before_stat.st_size
    assert subscribe.stat().st_mtime == before_stat.st_mtime


# ---------------------------------------------------------------------------
# 4. Store/scheduler invariants regression e2e
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_commit_before_announce_for_success_quality_failure_and_stale(tmp_path):
    clock = FakeClock(1000.0)
    store = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        seen: list[dict] = []

        async def callback(item, outcome):
            stored = store.get_item(item.unit_key)
            seen.append(
                {
                    "key": item.unit_key,
                    "item_state": item.state,
                    "stored_state": stored.state,
                    "stored_result": stored.result,
                    "stored_attempts": stored.attempts,
                    "item_result": item.result,
                    "outcome_ok": outcome.ok,
                }
            )

        async def prober(url, headers=None, **kwargs):
            if url.endswith("/good"):
                return ok(url, result={"speed": 3.0})
            if url.endswith("/quality"):
                return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))
            return fail(url, ErrorClass.HTTP_NOT_FOUND)

        # Each URL gets its own host so the dead URL's circuit cannot defer peers.
        scheduler = make_scheduler(
            store, prober, clock, result_callback=callback,
            config=FakeConfig(scan_ttl_seconds=100.0, scan_stale_grace_seconds=86400.0),
        )
        scheduler.add_refs(
            [
                ref("News", "CCTV1", "http://good.example/good"),
                ref("News", "CCTV2", "http://quality.example/quality"),
                ref("News", "CCTV3", "http://dead.example/dead"),
            ]
        )
        report = await scheduler.run()
        assert report.probed == 3 and report.succeeded == 2 and report.failed == 1
        assert len(seen) == 3

        by_key = {entry["key"]: entry for entry in seen}
        good = by_key[unit_key("http://good.example/good")]
        assert good["stored_state"] == ITEM_DONE
        assert good["item_state"] == ITEM_DONE
        assert good["stored_result"]["speed"] == 3.0
        assert good["stored_attempts"] == 1

        quality = by_key[unit_key("http://quality.example/quality")]
        assert quality["stored_state"] == ITEM_DONE
        assert quality["item_state"] == ITEM_DONE
        assert quality["stored_result"]["quality_flags"] == ["low_speed"]

        dead = by_key[unit_key("http://dead.example/dead")]
        assert dead["stored_state"] == ITEM_FAILED
        assert dead["item_state"] == ITEM_FAILED
        assert dead["outcome_ok"] is False

        # Now force a stale re-announcement: revalidate a done item by moving the
        # clock past its TTL, and make the probe fail.
        async def failing_prober(url, headers=None, **kwargs):
            return fail(url, ErrorClass.HTTP_NOT_FOUND)

        clock.advance(200.0)
        stale_seen = []

        async def stale_callback(item, outcome):
            stored = store.get_item(item.unit_key)
            stale_seen.append((item, stored))

        scheduler2 = make_scheduler(
            store, failing_prober, clock, result_callback=stale_callback,
            config=FakeConfig(scan_ttl_seconds=100.0, scan_stale_grace_seconds=86400.0),
        )
        scheduler2.add_refs([ref("News", "CCTV1", "http://good.example/good")])
        report2 = await scheduler2.run()
        assert report2.failed >= 1 and report2.stale_served >= 1
        good_key = unit_key("http://good.example/good")
        good_seen = [(item, stored) for item, stored in stale_seen if item.unit_key == good_key]
        assert len(good_seen) == 1
        announced, stored = good_seen[0]
        assert stored.state == ITEM_FAILED, "failure transition is committed before callback"
        assert announced.result.get("stale") is True
        assert announced.result["speed"] == 3.0
        assert stored.result["speed"] == 3.0
    finally:
        store.close()


@pytest.mark.asyncio
async def test_cancel_scheduler_task_releases_lease_without_penalty(tmp_path):
    clock = FakeClock(1000.0)
    store = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        started = asyncio.Event()
        gate = asyncio.Event()
        probe_started = asyncio.Event()

        async def prober(url, headers=None, **kwargs):
            started.set()
            probe_started.set()
            try:
                await gate.wait()
            except asyncio.CancelledError:
                raise
            return ok(url)

        scheduler = make_scheduler(store, prober, clock, max_concurrency=1)
        key = unit_key("http://cdn.example/slow.ts")
        scheduler.add_refs([ref("News", "CCTV1", "http://cdn.example/slow.ts")])

        task = asyncio.create_task(scheduler.run())
        await asyncio.wait_for(started.wait(), timeout=2.0)
        # While running: the store row is leased.
        leased = store.get_item(key)
        assert leased.state == ITEM_LEASED
        assert leased.lease_owner == "scheduler"

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

        after = store.get_item(key)
        assert after.state == ITEM_PENDING
        assert after.lease_owner is None
        assert after.lease_expires_at is None
        assert after.attempts == 0
        assert after.failures == 0
        assert after.last_error_class is None

        # Restart/run again on the same store: the item is due and probed.
        gate.set()
        calls_normal = []

        async def prober2(url, headers=None, **kwargs):
            calls_normal.append(url)
            return ok(url, result={"speed": 9.0})

        scheduler2 = make_scheduler(store, prober2, clock, max_concurrency=1)
        scheduler2.add_refs([ref("News", "CCTV1", "http://cdn.example/slow.ts")])
        report = await scheduler2.run()
        assert calls_normal == ["http://cdn.example/slow.ts"]
        assert report.probed == 1 and report.succeeded == 1
        final = store.get_item(key)
        assert final.state == ITEM_DONE
        assert final.attempts == 1
        assert final.failures == 0
        assert final.result["speed"] == 9.0
    finally:
        store.close()


@pytest.mark.asyncio
async def test_breaker_half_open_through_scheduler_survives_restart(tmp_path):
    clock = FakeClock(1000.0)
    db_path = str(tmp_path / "scan.db")
    host = "flaky.example"
    u1 = f"http://{host}/one.ts"
    u2 = f"http://{host}/two.ts"
    u3 = f"http://{host}/three.ts"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        # Open the host circuit directly (as if previous failures had tripped it).
        open_until = clock() + 60.0
        store.open_circuit(Scope.HOST.value, host, open_until=open_until,
                           error_class="connect_refused", now=clock())
        health0 = store.get_scope_health(Scope.HOST, host)
        assert health0.state == CIRCUIT_OPEN
        assert health0.failures == 1

        # Restart the store mid-open: circuit survives the reopen.
        store.close()
        store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
        persisted = store.get_scope_health(Scope.HOST, host)
        assert persisted.state == CIRCUIT_OPEN
        assert persisted.open_until == open_until

        # During cooldown: items are deferred, not probed, no failures recorded.
        probed: list[str] = []

        async def ok_prober(url, headers=None, **kwargs):
            probed.append(url)
            return ok(url, result={"speed": 4.0})

        scheduler = make_scheduler(store, ok_prober, clock, max_concurrency=2)
        scheduler.add_refs([ref("News", "CCTV1", u1), ref("News", "CCTV1", u2)])
        report = await scheduler.run()
        assert probed == []
        assert report.probed == 0
        assert report.deferred_cooldown == 2
        for url in (u1, u2):
            item = store.get_item(unit_key(url))
            assert item.state == ITEM_PENDING
            assert item.attempts == 0 and item.failures == 0
        assert store.get_scope_health(Scope.HOST, host).state == CIRCUIT_OPEN

        # Advance past cooldown: exactly ONE half-open probe is admitted.
        clock.advance(61.0)
        started = asyncio.Event()
        gate = asyncio.Event()

        async def slow_ok(url, headers=None, **kwargs):
            probed.append(url)
            started.set()
            await gate.wait()
            return ok(url, result={"speed": 4.0})

        scheduler2 = make_scheduler(store, slow_ok, clock, max_concurrency=2)
        scheduler2.add_refs([ref("News", "CCTV1", u1), ref("News", "CCTV1", u2)])
        task = asyncio.create_task(scheduler2.run())
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.sleep(0)
        assert len(probed) == 1, "only one half-open probe may be in flight"
        health_half = store.get_scope_health(Scope.HOST, host)
        assert health_half.state == CIRCUIT_HALF_OPEN
        assert health_half.half_open_owner is not None
        assert health_half.half_open_owner.startswith("scheduler")
        gate.set()
        report2 = await task
        assert report2.probed == 1 and report2.succeeded == 1
        assert report2.deferred_cooldown >= 1
        closed = store.get_scope_health(Scope.HOST, host)
        assert closed.state == CIRCUIT_CLOSED
        assert closed.failures == 0
        assert closed.open_until is None

        # The deferred peer becomes probeable now that the circuit closed.
        clock.advance(1.0)
        scheduler3 = make_scheduler(store, ok_prober, clock, max_concurrency=2)
        scheduler3.add_refs([ref("News", "CCTV1", u2)])
        report3 = await scheduler3.run()
        assert report3.probed == 1 and report3.succeeded == 1

        # Re-open the host circuit and verify a failed half-open probe reopens
        # with a larger backoff.
        open_until2 = clock() + 30.0
        store.open_circuit(Scope.HOST.value, host, open_until=open_until2,
                           error_class="connect_refused", now=clock())
        before = store.get_scope_health(Scope.HOST, host)
        clock.advance(31.0)

        async def failing_prober(url, headers=None, **kwargs):
            probed.append(url)
            return fail(url, ErrorClass.CONNECT_REFUSED)

        scheduler4 = make_scheduler(store, failing_prober, clock, max_concurrency=1)
        scheduler4.add_refs([ref("News", "CCTV1", u3)])
        report4 = await scheduler4.run()
        assert report4.failed == 1
        after = store.get_scope_health(Scope.HOST, host)
        assert after.state == CIRCUIT_OPEN
        assert after.failures == before.failures + 1
        # New cooldown must be larger than the 30s that just elapsed.
        assert (after.open_until - clock()) > 30.0
        assert after.half_open_owner is None
        assert after.half_open_until is None
    finally:
        store.close()


@pytest.mark.asyncio
async def test_quality_rejection_never_opens_breakers_or_increments_failures(tmp_path):
    clock = FakeClock(1000.0)
    store = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        urls = [
            "http://host1.example/a.ts",
            "http://host2.example/b.ts",
        ]
        probed: list[str] = []

        async def prober(url, headers=None, **kwargs):
            probed.append(url)
            if url.endswith("/a.ts"):
                # Quality flag on an ok outcome.
                return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))
            # Quality error class reported as ok=False.
            return ProbeOutcome(
                url=url, ok=False, error_class=ErrorClass.LOW_RESOLUTION,
                stage="ffmpeg",
                result={"speed": 0.01, "resolution": "320x240"},
            )

        announced = []

        async def callback(item, outcome):
            announced.append(item)

        scheduler = make_scheduler(
            store, prober, clock, max_concurrency=2, result_callback=callback,
            config=FakeConfig(urls_limit=10),
        )
        scheduler.add_refs([ref("News", "CCTV1", u) for u in urls])
        report = await scheduler.run()

        assert sorted(probed) == sorted(urls)
        assert report.succeeded == 1
        assert report.failed == 1
        # No URL/HOST/IP/source circuit was opened.
        assert store.list_scope_health() == []
        assert report.open_circuits == {}
        assert any("low_speed" in (it.result or {}).get("quality_flags", []) for it in announced)
        assert any("low_resolution" in (it.result or {}).get("quality_flags", []) for it in announced)

        for url in urls:
            item = store.get_item(unit_key(url))
            assert item.state == ITEM_DONE
            assert item.failures == 0
            assert item.attempts == 1
            assert item.last_error_class is None
            assert item.result["quality_flags"]

        # A fresh run after the clock advances does not see the items as
        # breaker-penalised; the peer URL on the same host would still be probed.
        clock.advance(1.0)
        peer = "http://host1.example/peer.ts"

        async def prober_peer(url, headers=None, **kwargs):
            return ok(url, result={"speed": 4.0})

        scheduler2 = make_scheduler(store, prober_peer, clock, max_concurrency=1)
        scheduler2.add_refs([ref("News", "CCTV1", peer)])
        report2 = await scheduler2.run()
        assert report2.probed == 1 and report2.succeeded == 1
        assert store.list_scope_health() == []
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 5. Lightweight regression gate
# ---------------------------------------------------------------------------


def test_legacy_symbols_importable_and_v2_tree_deleted():
    from main import process_subscribe_source, test_speed

    assert callable(process_subscribe_source)
    assert callable(test_speed)
    assert not os.path.exists(os.path.join(_REPO_ROOT, "v2")), "v2/ rewrite must be deleted"
