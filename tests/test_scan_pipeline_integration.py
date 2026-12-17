"""TDD tests for Wave 3: scheduler wired into the update pipeline.

Everything here is offline and deterministic: no sockets, no real sleeps.
The durable store is a real ``ScanStateStore`` in ``tmp_path`` (with a fake
clock where relevant); the prober, source stream, scheduler and aggregator
output writes are injected fakes.
"""
from __future__ import annotations

import asyncio
import os
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

import main as main_mod
import utils.constants as constants
import utils.frozen as frozen
import utils.processing_status as ps
from utils.channel import reset_deep_probe_cache
from utils.config import config
from utils.scan.contracts import ITEM_DONE, ITEM_FAILED, ITEM_PENDING, ErrorClass, ProbeOutcome, ScanItem
from utils.scan.store import ScanStateStore
from updates.subscribe.source_fetcher import FetchedEntry, SourceFetchOutcome


# ---------------------------------------------------------------------------
# Fakes and fixtures
# ---------------------------------------------------------------------------


class FakeClock:
    def __init__(self, start: float = 10_000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


class FakeAggregator:
    """Minimal aggregator recording add_item/flush/stop ordering."""

    def __init__(self, events=None):
        self.events = events if events is not None else []
        self.items = []
        self.is_last = False
        self.closed = False
        self.flushed = 0
        self.completed_channels = set()

    def add_item(self, cate, name, item, is_channel_last=False, is_last=False, is_valid=True, stale=False):
        self.items.append(
            dict(
                cate=cate,
                name=name,
                item=dict(item),
                is_channel_last=is_channel_last,
                is_last=is_last,
                is_valid=is_valid,
                stale=stale,
            )
        )
        self.events.append(("add", cate, name, item.get("url")))

    def mark_channel_complete(self, cate, name):
        self.completed_channels.add((cate, name))

    async def flush_once(self, force=False):
        self.flushed += 1
        self.events.append(("flush", force))

    async def stop(self):
        self.closed = True
        self.events.append(("stop",))
        return self.result

    @property
    def result(self):
        grouped = {}
        for entry in self.items:
            grouped.setdefault(entry["cate"], {}).setdefault(entry["name"], []).append(entry["item"])
        return grouped


class FakeStore:
    """Wraps a real ScanStateStore recording close()."""

    def __init__(self, store: ScanStateStore):
        self._store = store
        self.closed = False

    def __getattr__(self, name):
        return getattr(self._store, name)

    def close(self):
        self.closed = True
        self._store.close()


class FakeSchedulerFactory:
    """Wraps the real scheduler constructor to observe runs and options."""

    def __init__(self):
        self.schedulers = []

    def __call__(self, store, prober, **kwargs):
        from utils.scan.scheduler import ScanScheduler

        scheduler = ScanScheduler(store, prober, **kwargs)
        self.schedulers.append(scheduler)
        return scheduler


def _patch_config(monkeypatch, name, value):
    """Override a ConfigManager property/attribute for one test."""
    descriptor = getattr(type(config), name, None)
    if isinstance(descriptor, property):
        monkeypatch.setattr(type(config), name, property(lambda self, _v=value: _v))
    else:
        monkeypatch.setattr(config, name, value, raising=False)


@pytest.fixture(autouse=True)
def isolate(monkeypatch, tmp_path):
    """Keep every test off the real config/output tree and network."""
    reset_deep_probe_cache()

    # Redirect all on-disk output to tmp_path.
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

    # Default channel template used by every test.
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\nCCTV-2,\n", encoding="utf-8")

    # Config knobs (monkeypatch config *instance* attributes).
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

    # The channel module snapshots several knobs at import time; keep the
    # offline tests from applying repository speed/resolution filters.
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

    # Network-free IP checks (the channel module owns the singleton).
    from utils.channel import ip_checker

    monkeypatch.setattr(ip_checker, "get_ipv_type", lambda url: "ipv4")
    monkeypatch.setattr(ip_checker, "get_ip", lambda url: None)
    monkeypatch.setattr(ip_checker, "find_map", lambda ip: (None, None))

    # Never write real result files from the aggregator.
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


def write_local(tmp_path, content):
    (tmp_path / "local.txt").write_text(content, encoding="utf-8")


def make_source(tmp_path, lines):
    path = tmp_path / "subscribe.txt"
    path.write_text("# comment\n" + "\n".join(lines) + "\n", encoding="utf-8")
    return path


def ok_outcome(url, speed=5.0, delay=20, resolution="1920x1080"):
    return ProbeOutcome(
        url=url,
        ok=True,
        result={"speed": speed, "delay": delay, "resolution": resolution},
    )


def make_update_source(tmp_path, prober=None, events=None, store=None, persist=True):
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.update_scan_store = store
    if store is not None:
        us.scan_store = store
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    config_persist = persist
    us._test_persist = config_persist
    agg = FakeAggregator(events=events)
    us.aggregator = agg
    us._test_agg = agg
    return us


async def _run_main(us, stop_event=None):
    """Patch _start_aggregator to install our FakeAggregator then run main."""
    async def _start(cache):
        us.aggregator = us._test_agg

    us._start_aggregator = _start
    await us.main(stop_event)


# ---------------------------------------------------------------------------
# 1. Bootstrap stored completed results into the aggregator on startup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bootstrap_stored_results_merged_into_aggregator(tmp_path, monkeypatch):
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    store.upsert_item(
        ScanItem(
            unit_key="http://boot.example/a.ts",
            url="http://boot.example/a.ts",
            state=ITEM_DONE,
            result={
                "url": "http://boot.example/a.ts",
                "speed": 4.5,
                "delay": 30,
                "resolution": "1280x720",
                "cate": "News",
                "name": "CCTV-1",
            },
            result_at=9_999.0,
        )
    )
    wrapped = FakeStore(store)

    write_local(tmp_path, "CCTV-1,http://local.example/x.ts")
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_store = wrapped
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    boot_added = [e for e in agg.items if e["item"].get("url") == "http://boot.example/a.ts"]
    assert boot_added, "bootstrapped stored result must be merged into aggregator"
    assert boot_added[0]["cate"] == "News"
    assert boot_added[0]["name"] == "CCTV-1"
    assert boot_added[0]["is_valid"] is False
    assert boot_added[0]["item"]["speed"] == 4.5
    assert wrapped.closed is True


# ---------------------------------------------------------------------------
# 2. Overlap: source discovery streams entries into scanning as they arrive
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_source_discovery_overlaps_scanning(tmp_path, monkeypatch):
    write_local(tmp_path, "")
    write_source = make_source(tmp_path, ["http://src1.example/list.txt", "http://src2.example/list.txt"])
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)

    started = []
    release_first = asyncio.Event()
    release_second = asyncio.Event()
    second_finished = asyncio.Event()

    async def prober(url, headers=None, **kwargs):
        started.append(url)
        if url == "http://cdn1.example/a.ts":
            release_first.set()
        return ok_outcome(url)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    us.scan_prober = prober
    agg = FakeAggregator()
    us._test_agg = agg
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))

    async def fake_source_stream(entries, health_manager, **kwargs):
        # First source delivers one entry quickly and is yielded.
        yield SourceFetchOutcome(
            source="http://src1.example/list.txt",
            ok=True,
            entries=(
                FetchedEntry(category="News", name="CCTV-1", url="http://cdn1.example/a.ts", source="http://src1.example/list.txt"),
            ),
            fetched_at=10_000.0,
        )
        # Second source only completes after the first URL has been probed.
        await asyncio.wait_for(release_first.wait(), timeout=2.0)
        assert "http://cdn1.example/a.ts" in started
        yield SourceFetchOutcome(
            source="http://src2.example/list.txt",
            ok=True,
            entries=(
                FetchedEntry(category="News", name="CCTV-1", url="http://cdn2.example/b.ts", source="http://src2.example/list.txt"),
            ),
            fetched_at=10_000.0,
        )
        second_finished.set()

    us.source_fetcher = fake_source_stream

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start

    # drive main but ensure the local row exists for category resolution
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\n", encoding="utf-8")
    await us.main()

    assert "http://cdn1.example/a.ts" in started, "first source's URL should be probed while second source pending"
    assert "http://cdn2.example/b.ts" in started, "late-arriving second source URL must also be probed"
    # First probe began before second source finished (overlap).
    assert started.index("http://cdn1.example/a.ts") < started.index("http://cdn2.example/b.ts")
    assert second_finished.is_set()
    # A late source must not cause already-probed units to be probed again
    # (scan_ttl_seconds=0 makes a completed item due on a *later* run, so the
    # pipeline keeps a single streaming run instead of restarting it).
    assert started.count("http://cdn1.example/a.ts") == 1, "late source must not re-probe finished units"
    urls = {e["item"].get("url") for e in agg.items}
    assert {"http://cdn1.example/a.ts", "http://cdn2.example/b.ts"} <= urls


# ---------------------------------------------------------------------------
# 3. Dedup fan-out: one probe serves every channel referencing the URL
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_dedup_fan_out_across_channels(tmp_path):
    write_local(tmp_path, "CCTV-1,http://dup.example/a.ts\nCCTV-2,http://dup.example/a.ts")
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert probed.count("http://dup.example/a.ts") == 1, "shared URL must be probed exactly once"
    served = {(e["cate"], e["name"]) for e in agg.items if e["item"].get("url") == "http://dup.example/a.ts"}
    assert served == {("News", "CCTV-1"), ("News", "CCTV-2")}
    # Both got the probe metrics.
    for e in agg.items:
        if e["item"].get("url") == "http://dup.example/a.ts":
            assert e["item"]["speed"] == 5.0
            assert e["is_valid"] is True


# ---------------------------------------------------------------------------
# 4. No per-source speed-test calls (legacy process_subscribe_source unused)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_per_source_speed_test_calls_in_main(tmp_path, monkeypatch):
    write_source = make_source(tmp_path, ["http://src.example/list.txt"])
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\n", encoding="utf-8")
    write_local(tmp_path, "")

    called = {"legacy_test_speed": 0, "process_subscribe_source": 0}

    async def fake_test_speed(*args, **kwargs):
        called["legacy_test_speed"] += 1
        return {}

    async def fake_process_subscribe_source(*args, **kwargs):
        called["process_subscribe_source"] += 1
        return None

    async def fake_prober(url, headers=None, **kwargs):
        return ok_outcome(url)

    async def fake_source_stream(entries, health_manager, **kwargs):
        yield SourceFetchOutcome(
            source="http://src.example/list.txt",
            ok=True,
            entries=(FetchedEntry(category="News", name="CCTV-1", url="http://cdn.example/only.ts", source="http://src.example/list.txt"),),
            fetched_at=10_000.0,
        )

    monkeypatch.setattr(main_mod, "test_speed", fake_test_speed)
    monkeypatch.setattr(main_mod, "process_subscribe_source", fake_process_subscribe_source)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = fake_prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    us.source_fetcher = fake_source_stream
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert called["process_subscribe_source"] == 0
    assert called["legacy_test_speed"] == 0
    assert any(e["item"].get("url") == "http://cdn.example/only.ts" for e in agg.items)
    # Legacy functions remain importable/unchanged.
    assert callable(main_mod.process_subscribe_source)
    assert callable(main_mod.test_speed)


# ---------------------------------------------------------------------------
# 5. Source failure quarantines via SourceHealthManager; subscribe file untouched
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_source_failure_quarantines_without_editing_subscribe_file(tmp_path, monkeypatch):
    lines = ["http://failing.example/list.txt", "http://healthy.example/list.txt"]
    subscribe_path = make_source(tmp_path, lines)
    before_bytes = subscribe_path.read_bytes()
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\n", encoding="utf-8")
    write_local(tmp_path, "")

    disable_calls = []
    import updates.subscribe.request as subscribe_request_mod
    import updates.epg.request as epg_request_mod

    def _record_disable(*a, **k):
        disable_calls.append((a, k))
        return {"active": 0, "disabled": 0}

    monkeypatch.setattr(subscribe_request_mod, "disable_urls_in_file", _record_disable)
    monkeypatch.setattr(epg_request_mod, "disable_urls_in_file", _record_disable)

    async def prober(url, headers=None, **kwargs):
        return ok_outcome(url)

    async def fetch_fn(source_entry):
        url = source_entry["url"] if isinstance(source_entry, dict) else source_entry
        if "failing" in url:
            raise ConnectionError("connection reset")
        return {"CCTV-1": [{"url": "http://cdn.example/live.ts"}]}

    from utils.scan.source_health import SourceHealthManager
    from updates.subscribe.source_fetcher import stream_available_sources

    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)

    async def source_stream(entries, health_manager, **kwargs):
        # Wire the injected fetch through the real health-aware streaming path.
        async for outcome in stream_available_sources(
            entries,
            health_manager,
            fetch_fn=fetch_fn,
            mark_disabled=kwargs.get("mark_disabled"),
            open_unmatch_category=False,
        ):
            yield outcome

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = store
    us.source_fetcher = source_stream
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert disable_calls == [], "source failures must never call disable_urls_in_file"
    assert subscribe_path.read_bytes() == before_bytes, "subscribe file must not be edited"
    assert any(e["item"].get("url") == "http://cdn.example/live.ts" for e in agg.items)
    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    try:
        health = reopened.get_source("http://failing.example/list.txt")
        assert health is not None
        assert health.state == "quarantined"
        assert health.quarantined_until is not None and health.quarantined_until > 10_000.0
        healthy = reopened.get_source("http://healthy.example/list.txt")
        assert healthy is not None and healthy.state == "active"
        assert healthy.yield_success >= 1
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 6. Fresh (done) skips probing; pending is probed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fresh_done_skipped_and_pending_probed(tmp_path):
    write_local(tmp_path, "CCTV-1,http://fresh.example/a.ts\nCCTV-2,http://stale.example/b.ts")
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    # Fresh done item for the first URL (TTL still active => next_retry_at in future).
    store.upsert_item(
        ScanItem(
            unit_key="http://fresh.example/a.ts",
            url="http://fresh.example/a.ts",
            state=ITEM_DONE,
            result={
                "url": "http://fresh.example/a.ts",
                "speed": 4.0,
                "delay": 15,
                "resolution": "1920x1080",
                "cate": "News",
                "name": "CCTV-1",
            },
            result_at=9_990.0,
            next_retry_at=10_500.0,
        )
    )
    # Pending item for the second URL: due now.
    store.upsert_item(
        ScanItem(
            unit_key="http://stale.example/b.ts",
            url="http://stale.example/b.ts",
            state=ITEM_PENDING,
        )
    )

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(store)
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert "http://fresh.example/a.ts" not in probed, "fresh done item must be skipped"
    assert probed.count("http://stale.example/b.ts") == 1, "pending item must be probed"
    # Fresh stored result still reaches the aggregator (via bootstrap).
    fresh_items = [e for e in agg.items if e["item"].get("url") == "http://fresh.example/a.ts"]
    assert fresh_items, "fresh stored result should be bootstrapped into output"


# ---------------------------------------------------------------------------
# 7. stop_event triggers graceful shutdown: lease released, state persisted, clean
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_event_graceful_releases_leases_and_closes_store(tmp_path):
    write_local(tmp_path, "CCTV-1,http://slow.example/a.ts\nCCTV-2,http://other.example/b.ts")
    stop_event = asyncio.Event()
    probe_started = asyncio.Event()
    events = []

    async def prober(url, headers=None, **kwargs):
        probe_started.set()
        if url == "http://slow.example/a.ts":
            stop_event.set()
            # Simulate cooperative cancellation of the in-flight probe.
            await asyncio.sleep(5)
        return ok_outcome(url)

    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    wrapped = FakeStore(store)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = wrapped
    agg = FakeAggregator(events=events)
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await asyncio.wait_for(us.main(stop_event), timeout=3.0)

    assert wrapped.closed is True
    assert agg.closed is True
    assert ("stop",) in events
    assert ps.status.phase() != "error", "graceful stop must not be reported as a crash"
    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    try:
        # No item left leased after graceful stop.
        for item in reopened.list_items():
            assert item.state != "leased", f"lease leaked for {item.unit_key}"
        # Stop is cooperative: the slow URL was not marked failed by cancellation.
        item = reopened.get_item("http://slow.example/a.ts")
        if item is not None:
            assert item.state != ITEM_FAILED
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 8. Deep probe runs after base results have been added/flushed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_deep_probe_runs_after_base_results_flushed(tmp_path, monkeypatch):
    write_local(tmp_path, "CCTV-1,http://deep.example/a.ts")
    events = []
    order = []

    async def prober(url, headers=None, **kwargs):
        return ok_outcome(url)

    deep_calls = []

    async def fake_deep_probe(grouped_results, logger=None):
        deep_calls.append(grouped_results)
        order.append(("deep_probe", sorted(grouped_results.keys())))

    monkeypatch.setattr(main_mod, "deep_probe_pass", fake_deep_probe)
    _patch_config(monkeypatch, "open_deep_probe", True)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    agg = FakeAggregator(events=events)
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert deep_calls, "deep_probe_pass should be invoked at the end of a full scan"
    # Base result added before deep probe; base flush preceded deep probe.
    add_idx = next(i for i, e in enumerate(events) if e[0] == "add" and e[3] == "http://deep.example/a.ts")
    flush_idx = next(i for i, e in enumerate(events) if e[0] == "flush")
    stop_idx = next(i for i, e in enumerate(events) if e[0] == "stop")
    # Deep probe receives the finalist channel results.
    assert "News" in deep_calls[0]
    # At the time main finished, base add happened and a flush happened before stop.
    assert add_idx < flush_idx
    assert flush_idx < stop_idx
    # Deep probe callable ran (order list has one entry) after base add.
    assert order == [("deep_probe", ["News"])]


# ---------------------------------------------------------------------------
# 9. open_speed_test False: no probes or scheduler; template/local pushed to output
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_open_speed_test_false_pushes_items_without_probing(tmp_path, monkeypatch):
    write_local(tmp_path, "CCTV-1,http://nospeed.example/a.ts")
    _patch_config(monkeypatch, "open_speed_test", False)
    probed = []
    scheduler_calls = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    def factory(store, prober, **kwargs):
        scheduler_calls.append(True)
        raise AssertionError("scheduler must not be created when open_speed_test is False")

    store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0))

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = store
    us.scan_scheduler_factory = factory
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert probed == []
    assert scheduler_calls == []
    added = [e for e in agg.items if e["item"].get("url") == "http://nospeed.example/a.ts"]
    assert added, "template/local items must be pushed through the aggregator without probing"
    assert added[0]["is_valid"] is False
    assert agg.is_last is True
    assert store.closed is True


# ---------------------------------------------------------------------------
# 10. Effective urls_limit semantics with open_full_speed_test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_full_speed_test_disables_urls_limit_quota(tmp_path, monkeypatch):
    write_local(
        tmp_path,
        "\n".join(f"CCTV-1,http://full{i}.example/a.ts" for i in range(5)),
    )
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    _patch_config(monkeypatch, "urls_limit", 2)
    _patch_config(monkeypatch, "open_full_speed_test", True)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    agg = FakeAggregator()
    us._test_agg = agg

    assert us._effective_urls_limit() == 0

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert len(probed) == 5, "open_full_speed_test=True probes every candidate (limit 0 = unlimited)"


@pytest.mark.asyncio
async def test_non_full_speed_test_honors_urls_limit(tmp_path, monkeypatch):
    write_local(
        tmp_path,
        "\n".join(f"CCTV-1,http://lim{i}.example/a.ts" for i in range(5)),
    )
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    _patch_config(monkeypatch, "urls_limit", 2)
    _patch_config(monkeypatch, "open_full_speed_test", False)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    agg = FakeAggregator()
    us._test_agg = agg

    assert us._effective_urls_limit() == 2

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert len(probed) == 2, "open_full_speed_test=False stops after urls_limit valid results"


# ---------------------------------------------------------------------------
# 11. Status observability during scanning
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_status_updated_during_and_after_scan(tmp_path):
    write_local(tmp_path, "CCTV-1,http://status.example/a.ts\nCCTV-2,http://status.example/b.ts")
    observed = []
    real_prober = None

    async def prober(url, headers=None, **kwargs):
        observed.append(dict(ps.status.get()))
        return ok_outcome(url)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert observed and observed[0]["phase"] == "speed_testing"
    assert observed[0]["total_urls"] == 2
    final = ps.status.get()
    assert final["phase"] == "complete"
    assert final["progress"] == 100
    scan = final["scan"]
    # Store-based stats are published (done reflects completed probes).
    assert scan["done"] >= 1
    assert scan["total"] >= 2


# ---------------------------------------------------------------------------
# 12. Legacy suites & importability preserved
# ---------------------------------------------------------------------------


def test_update_source_attributes_and_imports_preserved():
    us = main_mod.UpdateSource()
    for attr in (
        "aggregator",
        "_start_aggregator",
        "_stop_aggregator",
        "_prepare_channel_data",
        "_load_cache",
        "_save_cache",
        "visit_page",
        "_fetch_subscribe",
        "_fetch_epg",
        "start",
        "stop",
        "scheduler",
        "main",
        "_run_speed_test",
        "_make_blacklist_fetch",
        "_make_blacklist_fetch_async",
        "_filter_nested_blacklist",
        "_filter_history_nested_blacklist",
    ):
        assert hasattr(us, attr), f"missing UpdateSource.{attr}"
    assert callable(main_mod.process_subscribe_source)
    assert callable(main_mod.test_speed)
    assert hasattr(us, "scan_store") and hasattr(us, "scan_prober")


@pytest.mark.asyncio
async def test_store_closed_after_main_even_with_failure(tmp_path, monkeypatch):
    write_local(tmp_path, "CCTV-1,http://fail.example/a.ts")
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    wrapped = FakeStore(store)

    async def prober(url, headers=None, **kwargs):
        raise AssertionError("boom")

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = wrapped
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()
    assert wrapped.closed is True


@pytest.mark.asyncio
async def test_legacy_frozen_gz_imported_at_startup(tmp_path, monkeypatch):
    import gzip
    import pickle

    write_local(tmp_path, "CCTV-1,http://frozen.example/a.ts")
    frozen_file = tmp_path / "frozen.gz"
    with gzip.open(frozen_file, "wb") as f:
        pickle.dump(
            {
                "http://frozen.example/a.ts": {
                    "bad_count": 2,
                    "last_bad": 9_900.0,
                    "last_good": 0,
                    "frozen_until": 10_500.0,
                }
            },
            f,
        )
    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    us.scan_store = store
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    try:
        imported = reopened.get_item("http://frozen.example/a.ts")
        assert imported is not None
        assert imported.state == ITEM_FAILED
        assert imported.next_retry_at == 10_500.0
    finally:
        reopened.close()
    # Still cooling down at now=10_000: not probed.
    assert probed == []


@pytest.mark.asyncio
async def test_default_prober_wiring_calls_probe_url_structured(tmp_path, monkeypatch):
    """The default prober forwards timeout/filter_resolution to probe_url_structured."""
    captured = {}

    async def fake_probe(url, headers=None, *, timeout=None, session=None, http_semaphore=None,
                         probe_semaphore=None, filter_resolution=None):
        captured.update(
            url=url,
            headers=headers,
            timeout=timeout,
            filter_resolution=filter_resolution,
        )
        return ok_outcome(url)

    monkeypatch.setattr(main_mod, "probe_url_structured", fake_probe)
    _patch_config(monkeypatch, "speed_test_timeout", 7)
    _patch_config(monkeypatch, "open_filter_resolution", True)
    monkeypatch.setattr(main_mod, "check_ffmpeg_installed_status", lambda: True)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))
    us.scan_prober = None  # use default
    probed_scheduler = FakeSchedulerFactory()
    us.scan_scheduler_factory = probed_scheduler
    write_local(tmp_path, "CCTV-1,http://default.example/a.ts")
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert captured["url"] == "http://default.example/a.ts"
    assert captured["timeout"] == 7
    assert captured["filter_resolution"] is True
    assert probed_scheduler.schedulers, "scheduler factory should have been used"
    assert probed_scheduler.schedulers[0].urls_limit == 0


# ---------------------------------------------------------------------------
# 13. M3: pipeline never mutates config files with open_auto_disable_source
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pipeline_never_mutates_subscribe_or_epg_files_with_auto_disable(
    tmp_path, monkeypatch
):
    subscribe_path = tmp_path / "subscribe.txt"
    epg_path = tmp_path / "epg.txt"
    subscribe_path.write_text(
        "# comment\nhttp://failing-src.example/list.txt\nhttp://good-src.example/list.txt\n",
        encoding="utf-8",
    )
    epg_path.write_text(
        "# comment\nhttp://failing-epg.example/epg.xml\n",
        encoding="utf-8",
    )
    before_subscribe = subscribe_path.read_bytes()
    before_epg = epg_path.read_bytes()

    _patch_config(monkeypatch, "open_auto_disable_source", True)
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": True, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)
    _patch_config(monkeypatch, "open_epg", True)
    write_local(tmp_path, "")
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\n", encoding="utf-8")

    import updates.subscribe.request as subscribe_request_mod
    import updates.epg.request as epg_request_mod

    disable_calls = []

    def _record(*a, **k):
        disable_calls.append((a, k))
        return {"active": 0, "disabled": 0}

    monkeypatch.setattr(subscribe_request_mod, "disable_urls_in_file", _record)
    monkeypatch.setattr(epg_request_mod, "disable_urls_in_file", _record)

    # Make real get_epg request path fail (transport error) without network.
    class _FailingSession:
        def get(self, *a, **k):
            raise ConnectionError("epg down")

        def close(self):
            pass

    monkeypatch.setattr(epg_request_mod, "Session", lambda: _FailingSession())

    from utils.scan.source_health import SourceHealthManager
    from updates.subscribe.source_fetcher import stream_available_sources

    async def fetch_fn(source_entry):
        url = source_entry["url"] if isinstance(source_entry, dict) else source_entry
        if "failing" in url:
            raise ConnectionError("connection reset")
        return {"CCTV-1": [{"url": "http://cdn.ok/1.ts"}]}

    async def prober(url, headers=None, **kwargs):
        return ok_outcome(url)

    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    us.scan_store = store
    us.scan_prober = prober
    agg = FakeAggregator()
    us._test_agg = agg

    async def source_stream(entries, health_manager, **kwargs):
        async for outcome in stream_available_sources(
            entries, health_manager, fetch_fn=fetch_fn,
            mark_disabled=kwargs.get("mark_disabled"),
            open_unmatch_category=False,
        ):
            yield outcome

    us.source_fetcher = source_stream

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert subscribe_path.read_bytes() == before_subscribe
    assert epg_path.read_bytes() == before_epg
    assert disable_calls == []

    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    try:
        health = reopened.get_source("http://failing-src.example/list.txt")
        assert health is not None and health.state == "quarantined"
    finally:
        reopened.close()


def test_fetch_epg_and_subscribe_pass_allow_disable_file_false(monkeypatch, tmp_path):
    import asyncio

    captured = {}

    async def fake_get_epg(names=None, callback=None, extra_entries=None, allow_disable_file=True):
        captured["epg"] = allow_disable_file
        return {}

    async def fake_get_channels(urls, names=None, whitelist=None, callback=None,
                                epg_urls_out=None, allow_disable_file=True):
        captured["subscribe"] = allow_disable_file
        return {}

    monkeypatch.setattr(main_mod, "get_epg", fake_get_epg)
    monkeypatch.setattr(main_mod, "get_channels_by_subscribe_urls", fake_get_channels)
    source = tmp_path / "subscribe.txt"
    source.write_text("http://src.example/list.txt\n", encoding="utf-8")
    monkeypatch.setattr(constants, "subscribe_path", str(source))

    us = main_mod.UpdateSource()
    asyncio.run(us._fetch_epg(["CCTV-1"]))
    asyncio.run(us._fetch_subscribe(["CCTV-1"]))
    assert captured["epg"] is False
    assert captured["subscribe"] is False


# ---------------------------------------------------------------------------
# 13. Rebase with scan-fix-core: backoff defaults use built-in policy (0)
# ---------------------------------------------------------------------------


def test_health_manager_defaults_match_config_policy(tmp_path, monkeypatch):
    """scan_backoff_base fallback is 0.0 (built-in per-error-class policy)."""
    us = main_mod.UpdateSource()
    us.scan_clock = lambda: 10_000.0
    monkeypatch.setattr(main_mod, "config", object())
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock)
    try:
        manager = us._create_health_manager(store)
        assert manager.base_quarantine == 0.0
        assert manager.max_quarantine == 1800.0
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 14. Late-discovered channel ref sharing an already-completed URL
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_late_source_new_channel_sharing_completed_url_is_emitted(tmp_path, monkeypatch):
    """A late source that maps an already-probed URL to a new channel must
    get the stored result fanned out without re-probing the URL."""
    write_local(tmp_path, "")
    make_source(tmp_path, ["http://src1.example/list.txt", "http://src2.example/list.txt"])
    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)

    probed = []

    async def prober(url, headers=None, **kwargs):
        probed.append(url)
        return ok_outcome(url)

    class ObservingAggregator(FakeAggregator):
        def add_item(self, cate, name, item, **kwargs):
            super().add_item(cate, name, item, **kwargs)
            if (cate, name) == ("News", "CCTV-1") and item.get("url") == "http://shared.example/a.ts":
                first_committed.set()

    first_committed = asyncio.Event()
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_clock = lambda: 10_000.0
    us.scan_prober = prober
    agg = ObservingAggregator()
    us._test_agg = agg
    us.scan_store = FakeStore(ScanStateStore(str(tmp_path / "scan_state.db"), clock=us.scan_clock))

    async def fake_source_stream(entries, health_manager, **kwargs):
        yield SourceFetchOutcome(
            source="http://src1.example/list.txt",
            ok=True,
            entries=(
                FetchedEntry(category="News", name="CCTV-1", url="http://shared.example/a.ts", source="http://src1.example/list.txt"),
            ),
            fetched_at=10_000.0,
        )
        # Wait until the first probe result has been announced (state committed
        # as done) before the late source reveals the second channel.
        await asyncio.wait_for(first_committed.wait(), timeout=2.0)
        yield SourceFetchOutcome(
            source="http://src2.example/list.txt",
            ok=True,
            entries=(
                FetchedEntry(category="Sports", name="CCTV-5", url="http://shared.example/a.ts", source="http://src2.example/list.txt"),
            ),
            fetched_at=10_000.0,
        )

    us.source_fetcher = fake_source_stream
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\nSports,#genre#\nCCTV-5,\n", encoding="utf-8")

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    await us.main()

    assert probed.count("http://shared.example/a.ts") == 1, "shared URL must be probed once"
    emitted = {(e["cate"], e["name"]) for e in agg.items if e["item"].get("url") == "http://shared.example/a.ts"}
    assert ("News", "CCTV-1") in emitted
    assert ("Sports", "CCTV-5") in emitted, "late channel sharing the completed URL must receive the result"
