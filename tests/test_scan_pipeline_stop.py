"""Tests for B2 fallback and H1/H2/H3 pipeline shutdown semantics."""
from __future__ import annotations

import asyncio
import os
import sys
from unittest.mock import patch

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

import main as main_mod
import utils.constants as constants
import utils.frozen as frozen
import utils.processing_status as ps
from utils.config import config
from utils.scan.store import ScanStateStore
from utils.scan.contracts import ProbeOutcome


class FakeAggregator:
    def __init__(self):
        self.items = []
        self.flushed = 0
        self.is_last = False
        self.completed = set()
        self._task = None
        self.stopped = False

    def add_item(self, cate, name, item, is_channel_last=False, is_last=False, is_valid=True, stale=False):
        self.items.append(dict(cate=cate, name=name, item=dict(item), is_valid=is_valid))

    def mark_channel_complete(self, cate, name):
        self.completed.add((cate, name))

    async def flush_once(self, force=False):
        self.flushed += 1

    async def stop(self):
        self.stopped = True
        self.flushed += 1
        return self.result

    @property
    def result(self):
        grouped = {}
        for e in self.items:
            grouped.setdefault(e["cate"], {}).setdefault(e["name"], []).append(e["item"])
        return grouped


def _patch_config(monkeypatch, name, value):
    descriptor = getattr(type(config), name, None)
    if isinstance(descriptor, property):
        monkeypatch.setattr(type(config), name, property(lambda self, _v=value: _v))
    else:
        monkeypatch.setattr(config, name, value, raising=False)


@pytest.fixture(autouse=True)
def isolate(monkeypatch, tmp_path):
    monkeypatch.setattr(constants, "cache_path", str(tmp_path / "cache.gz"))
    monkeypatch.setattr(constants, "frozen_path", str(tmp_path / "frozen.gz"))
    monkeypatch.setattr(constants, "log_path", str(tmp_path / "log" / "log.log"))
    monkeypatch.setattr(constants, "speed_test_log_path", str(tmp_path / "log" / "speed.log"))
    monkeypatch.setattr(constants, "result_log_path", str(tmp_path / "log" / "result.log"))
    monkeypatch.setattr(constants, "statistic_log_path", str(tmp_path / "log" / "statistic.log"))
    monkeypatch.setattr(constants, "unmatch_log_path", str(tmp_path / "log" / "unmatch.log"))
    monkeypatch.setattr(constants, "local_path", str(tmp_path / "local.txt"))
    monkeypatch.setattr(constants, "local_dir_path", str(tmp_path / "local_dir"))
    monkeypatch.setattr(constants, "whitelist_path", str(tmp_path / "whitelist.txt"))
    monkeypatch.setattr(constants, "blacklist_path", str(tmp_path / "blacklist.txt"))
    monkeypatch.setattr(constants, "subscribe_path", str(tmp_path / "subscribe.txt"))
    monkeypatch.setattr(constants, "epg_path", str(tmp_path / "epg.txt"))
    monkeypatch.setattr(constants, "epg_result_path", str(tmp_path / "epg.xml"))
    monkeypatch.setattr(constants, "epg_gz_result_path", str(tmp_path / "epg.gz"))
    monkeypatch.setattr(constants, "ipv4_result_path", str(tmp_path / "ipv4.txt"))
    monkeypatch.setattr(constants, "ipv6_result_path", str(tmp_path / "ipv6.txt"))
    monkeypatch.setattr(constants, "hls_result_path", str(tmp_path / "hls.txt"))
    monkeypatch.setattr(constants, "hls_ipv4_result_path", str(tmp_path / "hls_ipv4.txt"))
    monkeypatch.setattr(constants, "hls_ipv6_result_path", str(tmp_path / "hls_ipv6.txt"))
    monkeypatch.setattr(ps, "_STATUS_FILE", str(tmp_path / "processing_status.json"))

    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\n", encoding="utf-8")
    (tmp_path / "local.txt").write_text("CCTV-1,http://local.example/a.ts\n", encoding="utf-8")
    defaults = {
        "source_file": str(tmp_path / "demo.txt"),
        "final_file": str(tmp_path / "result.txt"),
        "open_method": {"subscribe": False, "epg": False, "local": True},
        "open_subscribe": False,
        "open_epg": False,
        "open_local": True,
        "open_history": False,
        "open_speed_test": True,
        "open_full_speed_test": True,
        "open_deep_probe": False,
        "open_full_probe": False,
        "open_realtime_write": False,
        "open_unmatch_category": False,
        "open_auto_disable_source": False,
        "open_rtmp": False,
        "open_scan_persist": True,
        "scan_state_db_path": str(tmp_path / "scan_state.db"),
        "scan_lease_seconds": 60.0,
        "scan_heartbeat_seconds": 15.0,
        "scan_ttl_seconds": 0.0,
        "scan_stale_grace_seconds": 86400.0,
        "scan_backoff_base": 60.0,
        "scan_backoff_max": 600.0,
        "scan_source_quarantine_seconds": 300.0,
        "scan_source_snapshot_ttl_seconds": 60.0,
        "urls_limit": 20,
        "speed_test_timeout": 10,
        "speed_test_limit": 5,
        "speed_test_filter_host": False,
        "open_filter_resolution": False,
        "open_filter_speed": False,
        "open_headers": True,
        "open_supply": False,
        "open_ipv6": False,
        "ipv6_support": False,
        "ipv_type": "all",
        "min_resolution_value": 0,
        "min_speed": 0.0,
        "resolution_speed_map": {},
        "location_list": [],
        "isp_list": [],
    }
    for key, value in defaults.items():
        _patch_config(monkeypatch, key, value)
    import utils.channel as channel_mod

    monkeypatch.setattr(channel_mod, "open_filter_speed", False)
    monkeypatch.setattr(channel_mod, "open_filter_resolution", False)
    monkeypatch.setattr(channel_mod, "min_resolution_value", 0)
    monkeypatch.setattr(channel_mod, "min_speed", 0.0)
    monkeypatch.setattr(channel_mod, "resolution_speed_map", {})
    monkeypatch.setattr(channel_mod, "location_list", [])
    monkeypatch.setattr(channel_mod, "isp_list", [])
    monkeypatch.setattr(channel_mod, "open_supply", False)
    monkeypatch.setattr(channel_mod, "open_history", False)
    monkeypatch.setattr(channel_mod, "open_local", True)
    monkeypatch.setattr(channel_mod, "open_rtmp", False)
    from utils.channel import ip_checker

    monkeypatch.setattr(ip_checker, "get_ipv_type", lambda url: "ipv4")
    monkeypatch.setattr(ip_checker, "get_ip", lambda url: None)
    import utils.aggregator as aggregator_mod

    monkeypatch.setattr(aggregator_mod, "write_channel_to_file", lambda *a, **k: None)
    monkeypatch.setattr(frozen, "_frozen", {})
    monkeypatch.setattr(frozen, "_bound_store", None)
    monkeypatch.setattr(frozen, "_store_frozen", set())
    monkeypatch.setattr(frozen, "_bound_pre_frozen", None)
    ps.status.reset()
    yield
    frozen.unbind_store()
    ps.status.reset()


def _install_agg(us, agg):
    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start


@pytest.mark.asyncio
async def test_prepare_scan_store_falls_back_to_memory_when_persist_create_fails(tmp_path, monkeypatch, caplog):
    us = main_mod.UpdateSource()
    us.scan_clock = lambda: 10_000.0
    monkeypatch.setattr(us, "_create_scan_store", lambda: (_ for _ in ()).throw(RuntimeError("db locked")))
    store = us._prepare_scan_store()
    assert store is not None
    assert us.scan_store is store
    assert us._scan_store_owned is True
    # Usable in-memory store and normally closed.
    us._close_scan_store()
    assert us.scan_store is None


@pytest.mark.asyncio
async def test_main_uses_memory_fallback_and_still_writes_output(tmp_path, monkeypatch, caplog):
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    agg = FakeAggregator()
    _install_agg(us, agg)
    monkeypatch.setattr(us, "_create_scan_store", lambda: (_ for _ in ()).throw(RuntimeError("disk full")))

    async def prober(url, headers=None, **kwargs):
        return ProbeOutcome(url=url, ok=True, result={"speed": 5.0, "delay": 10, "resolution": "1920x1080"})

    us.scan_prober = prober
    closed = []
    orig_close = ScanStateStore.close

    def spy_close(self):
        closed.append(self)
        return orig_close(self)

    monkeypatch.setattr(ScanStateStore, "close", spy_close)
    import logging

    caplog.set_level(logging.INFO)
    await us.main()
    assert agg.items, "base/local items should be emitted in fallback"
    assert ps.status.phase() != "error"
    assert us.scan_store is None
    assert closed, "in-memory fallback store must be closed"
    log_text = "\n".join(r.getMessage() for r in caplog.records)
    # Logger may write via file not caplog; also check file log.
    if os.path.exists(constants.log_path):
        log_text += open(constants.log_path, encoding="utf-8").read()
    assert "in-memory" in log_text.lower() or "non-persistent" in log_text.lower()


@pytest.mark.asyncio
async def test_scan_pipeline_without_store_uses_base_only_fallback(tmp_path, monkeypatch):
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    agg = FakeAggregator()
    _install_agg(us, agg)
    # Force preparation to fail completely (persist + memory fallback both fail).
    monkeypatch.setattr(us, "_create_scan_store", lambda: (_ for _ in ()).throw(RuntimeError("no store")))
    import utils.scan.store as store_mod

    class FailingMemoryStore:
        def __init__(self, *a, **k):
            raise RuntimeError("memory unavailable")

    # Only fail the memory fallback instance creation in _prepare_scan_store.
    calls = {"n": 0}
    orig_cls = main_mod.ScanStateStore

    def fake_cls(*a, **k):
        calls["n"] += 1
        raise RuntimeError("cannot open any store")

    monkeypatch.setattr(main_mod, "ScanStateStore", fake_cls)
    await us.main()
    assert us.scan_store is None
    assert agg.items, "fallback still emits base items"
    assert ps.status.phase() != "error"


@pytest.mark.asyncio
async def test_pipeline_waits_but_wakes_promptly_on_stop_event(tmp_path, monkeypatch):
    """H1: slow producer awaiting an Event; stop_event must wake the loop."""
    (tmp_path / "subscribe.txt").write_text("http://slow.example/list.txt\n", encoding="utf-8")
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)
    stop_event = asyncio.Event()
    producer_started = asyncio.Event()
    never = asyncio.Event()

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    us.scan_store = store
    agg = FakeAggregator()
    _install_agg(us, agg)

    async def prober(url, headers=None, **kwargs):
        return ProbeOutcome(url=url, ok=True, result={"speed": 5.0, "delay": 10, "resolution": "1920x1080"})

    us.scan_prober = prober

    async def slow_stream(entries, health_manager, **kwargs):
        producer_started.set()
        await never.wait()
        yield  # pragma: no cover
        return

    us.source_fetcher = slow_stream

    async def trigger_stop():
        await asyncio.wait_for(producer_started.wait(), timeout=2.0)
        # Give the loop a moment to enter wait(); then request stop.
        await asyncio.sleep(0.02)
        stop_event.set()

    stopper = asyncio.create_task(trigger_stop())
    await asyncio.wait_for(us.main(stop_event), timeout=3.0)
    await stopper
    assert us.scan_store is None


@pytest.mark.asyncio
async def test_refs_registered_during_idle_gap_are_not_lost(tmp_path, monkeypatch):
    """H2: refs registered between run() returning and wait must be picked up."""
    (tmp_path / "subscribe.txt").write_text("http://src.example/list.txt\n", encoding="utf-8")
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    us.scan_store = store
    agg = FakeAggregator()
    _install_agg(us, agg)
    probed = []
    ran = asyncio.Event()

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ProbeOutcome(url=url, ok=True, result={"speed": 5.0, "delay": 10, "resolution": "1920x1080"})

    us.scan_prober = prober

    async def slow_stream(entries, health_manager, **kwargs):
        # Wait until main is inside or just after the first scheduler.run,
        # then yield an entry at the idle gap.
        await asyncio.wait_for(ran.wait(), timeout=2.0)
        yield __import__("updates.subscribe.source_fetcher", fromlist=["SourceFetchOutcome"]).SourceFetchOutcome(
            source="http://src.example/list.txt",
            ok=True,
            entries=(
                __import__("updates.subscribe.source_fetcher", fromlist=["FetchedEntry"]).FetchedEntry(
                    category="News", name="CCTV-1", url="http://late.example/a.ts",
                    source="http://src.example/list.txt"),
            ),
            fetched_at=10_000.0,
        )

    us.source_fetcher = slow_stream

    # Wrap the scheduler's run to inject the registration *right after* run()
    # finishes (inside the gap before main waits), and hold the first wait.
    from utils.scan.scheduler import ScanScheduler
    orig_run = ScanScheduler.run

    async def wrapped_run(self_sched, *a, **kw):
        report = await orig_run(self_sched, *a, **kw)
        if not self_sched._test_injected:
            self_sched._test_injected = True
            # Register a ref directly at the idle gap, simulating the producer
            # having registered while main is between run() and wait().
            from utils.scan.priority import ChannelRef
            self_sched.add_refs([ChannelRef(category="News", name="CCTV-1", url="http://gap.example/a.ts")])
            # Bump version as _register_outcome_entries would.
            us._refs_version += 1
            ran.set()
        return report

    ScanScheduler._test_injected = False
    # Add attribute class-level for test.
    monkeypatch.setattr(ScanScheduler, "run", wrapped_run, raising=False)
    monkeypatch.setattr(ScanScheduler, "_test_injected", False, raising=False)
    await asyncio.wait_for(us.main(), timeout=3.0)
    assert "http://gap.example/a.ts" in probed, "ref registered in idle gap must be probed"
    assert "http://late.example/a.ts" in probed
    assert us.scan_store is None


@pytest.mark.asyncio
async def test_cleanup_runs_even_when_save_cache_raises(tmp_path, monkeypatch):
    """H3: failing _save_cache must still close the scan store / release leases."""
    _patch_config(monkeypatch, "open_history", True)
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    us.scan_store = store
    agg = FakeAggregator()
    _install_agg(us, agg)

    async def prober(url, headers=None, **kwargs):
        return ProbeOutcome(url=url, ok=True, result={"speed": 5.0, "delay": 10, "resolution": "1920x1080"})

    us.scan_prober = prober
    monkeypatch.setattr(us, "_save_cache", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("disk error")))
    await us.main()
    assert us.scan_store is None
    assert agg.stopped
    # Store really closed: a separate connection sees no lease.
    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    try:
        items = reopened.list_items()
        assert all(it.lease_owner is None for it in items)
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_cleanup_on_cancel_stops_aggregator_and_closes_store(tmp_path, monkeypatch):
    """H3: cancellation while an aggregator background task runs cleans both."""
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    us.scan_store = store
    started = asyncio.Event()
    stop_forever = asyncio.Event()
    agg = FakeAggregator()
    task_holder = {}

    async def agg_loop():
        started.set()
        try:
            await stop_forever.wait()
        except asyncio.CancelledError:
            raise

    async def _start(cache):
        us.aggregator = agg
        agg._task = asyncio.create_task(agg_loop())

    us._start_aggregator = _start
    # Block inside the pipeline at a point that can be cancelled.
    from utils.scan.scheduler import ScanScheduler

    async def blocking_run(self_sched, *a, **kw):
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.sleep(10)
        return None

    monkeypatch.setattr(ScanScheduler, "run", blocking_run)

    main_task = asyncio.create_task(us.main())
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await asyncio.sleep(0.02)
    main_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await main_task
    assert us.scan_store is None
    task = agg._task
    assert task is None or task.done()
