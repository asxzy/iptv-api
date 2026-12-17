"""Tests for main.py wiring the shared resolver, session and semaphores.

The production pipeline used to construct ScanScheduler without a resolver,
shared aiohttp session or HTTP/probe semaphores, so the IP circuit breaker
was never reachable and every URL probe paid a fresh TCP/TLS handshake.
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
from utils.channel import reset_deep_probe_cache
from utils.config import config
from utils.scan.contracts import ErrorClass, ProbeOutcome
from utils.scan.store import ScanStateStore


class FakeAggregator:
    def __init__(self):
        self.items = []
        self.is_last = False
        self.stopped = False
        self._task = None

    def add_item(self, cate, name, item, is_last=False, is_valid=True, stale=False):
        self.items.append(dict(cate=cate, name=name, item=dict(item)))

    def mark_channel_complete(self, cate, name):
        pass

    async def flush_once(self, force=False):
        pass

    async def stop(self):
        self.stopped = True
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


def _ok(url):
    return ProbeOutcome(
        url=url,
        ok=True,
        result={"speed": 5.0, "delay": 20, "resolution": "1920x1080"},
    )


def _fail(url, error_class=ErrorClass.CONNECT_REFUSED):
    return ProbeOutcome(url=url, ok=False, error_class=error_class)


@pytest.fixture(autouse=True)
def isolate(monkeypatch, tmp_path):
    reset_deep_probe_cache()
    for name, filename in (
        ("cache_path", "cache.gz"),
        ("frozen_path", "frozen.gz"),
        ("log_path", "log/log.log"),
        ("speed_test_log_path", "log/speed.log"),
        ("result_log_path", "log/result.log"),
        ("statistic_log_path", "log/statistic.log"),
        ("unmatch_log_path", "log/unmatch.log"),
        ("local_path", "local.txt"),
        ("local_dir_path", "local_dir"),
        ("whitelist_path", "whitelist.txt"),
        ("blacklist_path", "blacklist.txt"),
        ("subscribe_path", "subscribe.txt"),
        ("epg_path", "epg.txt"),
        ("epg_result_path", "epg.xml"),
        ("epg_gz_result_path", "epg.gz"),
        ("ipv4_result_path", "ipv4.txt"),
        ("ipv6_result_path", "ipv6.txt"),
        ("hls_result_path", "hls.txt"),
        ("hls_ipv4_result_path", "hls_ipv4.txt"),
        ("hls_ipv6_result_path", "hls_ipv6.txt"),
    ):
        target = tmp_path / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(constants, name, str(target))
    import utils.processing_status as ps

    monkeypatch.setattr(ps, "_STATUS_FILE", str(tmp_path / "processing_status.json"))
    (tmp_path / "demo.txt").write_text("News,#genre#\nCCTV-1,\nCCTV-2,\n", encoding="utf-8")
    (tmp_path / "local.txt").write_text(
        "CCTV-1,http://edge-a.example/a.ts\nCCTV-2,http://edge-b.example/b.ts\n",
        encoding="utf-8",
    )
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
        "scan_backoff_base": 0.0,
        "scan_backoff_max": 0.0,
        "scan_max_concurrency": 2,
        "scan_ip_promote_after": 2,
        "scan_host_promote_after": 2,
        "scan_source_quarantine_seconds": 300.0,
        "scan_source_snapshot_ttl_seconds": 60.0,
        "urls_limit": 20,
        "speed_test_timeout": 10,
        "speed_test_limit": 3,
        "ffmpeg_concurrency": 2,
        "speed_test_filter_host": False,
        "open_filter_resolution": False,
        "open_filter_speed": False,
        "min_resolution_value": 0,
        "min_speed": 0.0,
        "resolution_speed_map": {},
        "location_list": [],
        "isp_list": [],
        "ipv_type": "all",
        "open_supply": False,
        "open_ipv6": False,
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
    monkeypatch.setattr(ip_checker, "find_map", lambda ip: (None, None))
    import utils.aggregator as aggregator_mod

    monkeypatch.setattr(aggregator_mod, "write_channel_to_file", lambda *a, **k: None)
    import utils.frozen as frozen

    monkeypatch.setattr(frozen, "_frozen", {})
    monkeypatch.setattr(frozen, "_bound_store", None)
    monkeypatch.setattr(frozen, "_store_frozen", set())
    monkeypatch.setattr(frozen, "_bound_pre_frozen", None)
    ps.status.reset()
    yield
    frozen.unbind_store()
    ps.status.reset()


def _make_us(prober):
    us = main_mod.UpdateSource()
    us.ipv6_support = True
    us.scan_prober = prober
    us.scan_clock = lambda: 10_000.0
    agg = FakeAggregator()
    us._test_agg = agg

    async def _start(cache):
        us.aggregator = agg

    us._start_aggregator = _start
    return us, agg


@pytest.mark.asyncio
async def test_ip_circuit_opens_in_pipeline_with_injected_resolver(tmp_path):
    """Two transport failures on one host open the IP circuit via the resolver."""
    calls = []

    async def prober(url, headers=None, **kwargs):
        calls.append(kwargs)
        return _fail(url)

    us, _ = _make_us(prober)

    class FakeResolver:
        def peek(self, host, now=None):
            return None

        async def resolve(self, host, *, now=None):
            return "203.0.113.9"

    us.scan_resolver = FakeResolver()
    await us.main()

    assert len(calls) == 2
    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: 10_000.0)
    try:
        health = reopened.get_scope_health("ip", "203.0.113.9")
        assert health is not None, "IP circuit must be opened in production pipeline"
        assert health.state in ("open", "half_open")
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_scheduler_forwards_shared_session_and_semaphores(tmp_path):
    captured = []

    async def prober(url, headers=None, **kwargs):
        captured.append(kwargs)
        return _ok(url)

    us, _ = _make_us(prober)
    sentinel_session = object()
    http_sem = asyncio.Semaphore(3)
    probe_sem = asyncio.Semaphore(2)
    us.scan_session = sentinel_session
    us.scan_http_semaphore = http_sem
    us.scan_probe_semaphore = probe_sem

    await us.main()

    assert len(captured) == 2
    for kwargs in captured:
        assert kwargs["session"] is sentinel_session
        assert kwargs["http_semaphore"] is http_sem
        assert kwargs["probe_semaphore"] is probe_sem


@pytest.mark.asyncio
async def test_default_session_is_shared_and_closed_after_pipeline(tmp_path, monkeypatch):
    sessions = []

    class FakeProbeSession:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    def fake_create(concurrency):
        s = FakeProbeSession()
        sessions.append(s)
        return s

    captured = []

    async def fake_probe(url, headers=None, *, timeout=None, session=None,
                         http_semaphore=None, probe_semaphore=None, filter_resolution=None):
        captured.append(session)
        return _ok(url)

    monkeypatch.setattr(main_mod, "create_speed_test_session", fake_create)
    monkeypatch.setattr(main_mod, "probe_url_structured", fake_probe)
    monkeypatch.setattr(main_mod, "check_ffmpeg_installed_status", lambda: False)

    us, _ = _make_us(None)
    us.scan_prober = None
    us.scan_session = None
    await us.main()

    assert len(captured) == 2
    assert captured[0] is captured[1], "all probes must share one session"
    assert captured[0] is not None
    assert len(sessions) == 1
    assert sessions[0].closed is True, "shared session must be closed on cleanup"
    assert us.scan_session is None
    assert us.scan_http_semaphore is not None
    assert us.scan_probe_semaphore is not None
    assert us.scan_resolver is not None


@pytest.mark.asyncio
async def test_second_update_round_builds_fresh_scheduler_and_session(tmp_path, monkeypatch):
    """A scheduler/health manager bound to a closed store must not be reused."""
    sessions = []

    class FakeProbeSession:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    def fake_create(concurrency):
        s = FakeProbeSession()
        sessions.append(s)
        return s

    seen_sessions = []

    async def fake_probe(url, headers=None, *, timeout=None, session=None,
                         http_semaphore=None, probe_semaphore=None, filter_resolution=None):
        seen_sessions.append(session)
        return _ok(url)

    monkeypatch.setattr(main_mod, "create_speed_test_session", fake_create)
    monkeypatch.setattr(main_mod, "probe_url_structured", fake_probe)
    monkeypatch.setattr(main_mod, "check_ffmpeg_installed_status", lambda: False)

    us, _ = _make_us(None)
    us.scan_prober = None
    await us.main()

    assert us.scan_scheduler is None
    assert us.scan_health_manager is None
    assert us.scan_session is None
    await us.main()

    assert len(sessions) == 2
    assert sessions[0].closed is True
    assert sessions[1].closed is True
    assert len(seen_sessions) == 4
    assert seen_sessions[0] is seen_sessions[1] is sessions[0]
    assert seen_sessions[2] is seen_sessions[3] is sessions[1]


@pytest.mark.asyncio
async def test_pipeline_prunes_stale_terminal_rows_before_closing_store(tmp_path):
    """The persistent DB must not grow without bound: prune old terminal rows."""
    from utils.scan.contracts import ITEM_DONE, ScanItem

    now = 10_000_000.0  # 115 days on; default retention window is 30 days
    store = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: now)
    store.upsert_item(
        ScanItem(
            unit_key="http://ancient.example/old.ts",
            url="http://ancient.example/old.ts",
            state=ITEM_DONE,
            result={"url": "http://ancient.example/old.ts", "speed": 1.0},
            updated_at=1.0,
            result_at=1.0,
        )
    )

    async def prober(url, headers=None, **kwargs):
        return _ok(url)

    us, _ = _make_us(prober)
    us.scan_clock = lambda: now
    us.scan_store = store
    await us.main()

    assert us.scan_store is None
    reopened = ScanStateStore(str(tmp_path / "scan_state.db"), clock=lambda: now)
    try:
        assert reopened.get_item("http://ancient.example/old.ts") is None
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_pipeline_passes_use_snapshots_and_clock_to_source_stream(tmp_path, monkeypatch):
    """The pipeline must reuse fresh source snapshots within their TTL."""
    from updates.subscribe.source_fetcher import FetchedEntry, SourceFetchOutcome

    _patch_config(monkeypatch, "open_method", {"subscribe": True, "epg": False, "local": True})
    _patch_config(monkeypatch, "open_subscribe", True)
    (tmp_path / "subscribe.txt").write_text(
        "http://source.example/list.txt\n", encoding="utf-8"
    )
    captured = {}

    async def source_stream(entries, health_manager, **kwargs):
        captured.update(kwargs)
        yield SourceFetchOutcome(
            source="http://source.example/list.txt",
            ok=True,
            entries=(
                FetchedEntry(
                    category="News",
                    name="CCTV-1",
                    url="http://cdn.example/a.ts",
                    source="http://source.example/list.txt",
                ),
            ),
            fetched_at=10_000.0,
        )

    async def prober(url, headers=None, **kwargs):
        return _ok(url)

    us, _ = _make_us(prober)
    us.source_fetcher = source_stream
    await us.main()

    assert captured.get("use_snapshots") is True
    assert captured.get("now") is not None
    assert callable(captured.get("now"))
    assert captured["now"]() == 10_000.0
