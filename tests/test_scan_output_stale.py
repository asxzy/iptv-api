"""Tests for durable output bootstrap, atomic writes and stale serving.

Covers Wave 2 (output-stale):
* ``utils.scan.bootstrap.completed_results`` / ``apply_bootstrap``
* stale metadata in ``utils.result_store`` + atomic file writes
* ``ResultAggregator`` stale handling, early-stop output and crash safety
* stale last-known-good serving in ``utils.tools.get_result_file_content``

Run with the project's working interpreter:
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_scan_output_stale.py -q

No network, no sleeps: fake clocks and tmp_path only.
"""
from __future__ import annotations

import json
import os
import stat
from unittest.mock import patch

import pytest

from utils.result_store import _ResultStore, atomic_write_text, result_store
from utils.scan.bootstrap import apply_bootstrap, completed_results
from utils.scan.contracts import ITEM_DONE, ITEM_FAILED, ITEM_PENDING, ScanItem
from utils.scan.store import ScanStateStore


# ---------------------------------------------------------------------------
# Helpers / fixtures
# ---------------------------------------------------------------------------

class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


@pytest.fixture(autouse=True)
def _clean_result_store():
    result_store.clear()
    yield
    result_store.clear()


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        yield st
    finally:
        st.close()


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


def _metrics(url="http://cdn.example/1.ts", **extra):
    data = {
        "url": url,
        "speed": 5.0,
        "delay": 50,
        "resolution": "1920x1080",
        "origin": "subscribe",
        "host": "cdn.example",
        "ipv_type": "ipv4",
    }
    data.update(extra)
    return data


def _result(cate=None, name=None, url="http://cdn.example/1.ts", **extra):
    data = _metrics(url=url, **extra)
    if cate is not None:
        data["cate"] = cate
    if name is not None:
        data["name"] = name
    return data


def _upsert_done(st, key, url, result, *, result_at=1000.0, **kwargs):
    st.upsert_item(
        ScanItem(
            unit_key=key,
            url=url,
            state=ITEM_DONE,
            result=result,
            result_at=result_at,
            created_at=result_at,
            updated_at=result_at,
            **kwargs,
        )
    )


def _base_data():
    return {
        "Sports": {"CCTV1": []},
        "News": {"CCTV2": []},
    }


# ---------------------------------------------------------------------------
# 1 & 2. Bootstrap: completed_results / stale classification
# ---------------------------------------------------------------------------

def test_completed_results_groups_placements_and_marks_stale(store, clock):
    # Fresh done item with explicit cate/name.
    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"),
                 result_at=1000.0)
    # Fresh done item fanned out through refs to two channels.
    _upsert_done(
        store, "u2", "http://cdn.example/2.ts",
        _result(url="http://cdn.example/2.ts", refs=[
            {"category": "News", "name": "CCTV2"},
            {"category": "Sports", "name": "CCTV1"},
        ]),
        result_at=1000.0,
    )
    # Done item with no placement info: cannot be placed, skipped.
    _upsert_done(store, "u3", "http://cdn.example/3.ts",
                 _metrics(url="http://cdn.example/3.ts"), result_at=1000.0)
    # Pending item is never included even if it somehow carries a result.
    store.upsert_item(ScanItem(
        unit_key="u4", url="http://cdn.example/4.ts", state=ITEM_PENDING,
        result=_result("Sports", "CCTV1", url="http://cdn.example/4.ts"),
        result_at=1000.0,
    ))
    # Failed item with a retained last-known-good result -> included, stale.
    store.upsert_item(ScanItem(
        unit_key="u5", url="http://cdn.example/5.ts", state=ITEM_FAILED,
        result=_result("Sports", "CCTV1", url="http://cdn.example/5.ts"),
        result_at=1000.0,
    ))
    # Failed item without a result is skipped.
    store.upsert_item(ScanItem(
        unit_key="u6", url="http://cdn.example/6.ts", state=ITEM_FAILED,
        result=None,
    ))
    # Done item older than the grace window -> stale.
    _upsert_done(store, "u7", "http://cdn.example/7.ts",
                 _result("News", "CCTV2", url="http://cdn.example/7.ts"),
                 result_at=800.0)

    now = 1050.0  # u1/u2 age 50 (fresh), u7 age 250 (stale with grace=100)
    grouped, meta = completed_results(store, now=now, stale_grace_seconds=100.0)

    assert set(grouped.keys()) == {"Sports", "News"}
    sports_urls = [it["url"] for it in grouped["Sports"]["CCTV1"]]
    assert sorted(sports_urls) == sorted([
        "http://cdn.example/1.ts",
        "http://cdn.example/2.ts",
        "http://cdn.example/5.ts",
    ])
    assert [it["url"] for it in grouped["News"]["CCTV2"]] == [
        "http://cdn.example/2.ts",
        "http://cdn.example/7.ts",
    ]
    # Fan-out placed u2 in both channels; unplaceable/pending skipped.
    all_urls = {
        it["url"]
        for names in grouped.values()
        for items in names.values()
        for it in items
    }
    assert "http://cdn.example/3.ts" not in all_urls
    assert "http://cdn.example/4.ts" not in all_urls
    assert "http://cdn.example/6.ts" not in all_urls

    # Metric keys preserved and stale marker present on every item.
    first = grouped["Sports"]["CCTV1"][0]
    for key in ("url", "speed", "delay", "resolution", "origin", "host", "ipv_type"):
        assert key in first
    assert first["speed"] == 5.0
    stale_by_url = {
        it["url"]: it["stale"]
        for names in grouped.values()
        for items in names.values()
        for it in items
    }
    assert stale_by_url["http://cdn.example/1.ts"] is False
    assert stale_by_url["http://cdn.example/2.ts"] is False
    assert stale_by_url["http://cdn.example/5.ts"] is True   # failed -> stale
    assert stale_by_url["http://cdn.example/7.ts"] is True   # too old -> stale

    # Per-placement metadata: u1 (1) + u2 fans out to 2 channels + u5 (1) + u7 (1).
    assert len(meta) == 5
    meta_urls = {m["url"] for m in meta}
    assert "http://cdn.example/1.ts" in meta_urls
    assert "http://cdn.example/3.ts" not in meta_urls
    for entry in meta:
        for key in ("url", "result_at", "stale"):
            assert key in entry
    assert sum(1 for m in meta if m["stale"]) == 2
    assert meta.stale_count == 2

    # Bootstrap must not mutate the result dicts held by the store.
    assert "stale" not in (store.get_item("u1").result or {})
    assert "stale" not in (store.get_item("u2").result or {})


def test_completed_results_meta_count(store):
    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"))
    _upsert_done(
        store, "u2", "http://cdn.example/2.ts",
        _result(url="http://cdn.example/2.ts", refs=[
            {"category": "News", "name": "CCTV2"},
            {"category": "Sports", "name": "CCTV1"},
        ]),
    )
    grouped, meta = completed_results(store, now=1000.0, stale_grace_seconds=100.0)
    assert len(meta) == 3
    assert meta.stale_count == 0
    assert meta.total_count == 3
    assert sum(len(items) for names in grouped.values() for items in names.values()) == 3


def test_last_known_good_from_failed_revalidation_is_included_stale(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "lkg.db"), clock=clock, lease_seconds=30.0)
    try:
        st.upsert_item(ScanItem(unit_key="u", url="http://cdn.example/u.ts"))
        [leased] = st.claim_due("w1")
        assert leased.unit_key == "u"
        res = _result("Sports", "CCTV1", url="http://cdn.example/u.ts")
        assert st.complete_item("u", "w1", res, ttl_seconds=60.0) is True
        good = st.get_item("u")
        assert good.state == ITEM_DONE

        clock.advance(60.0)
        [leased] = st.claim_due("w2")
        assert leased.unit_key == "u"
        assert st.mark_failed("u", "w2", "http_server", clock() + 300.0) is True
        failed = st.get_item("u")
        assert failed.state == ITEM_FAILED
        assert failed.result == res  # store keeps last-known-good

        grouped, meta = completed_results(st, now=clock(), stale_grace_seconds=86400.0)
        items = grouped["Sports"]["CCTV1"]
        assert len(items) == 1
        assert items[0]["url"] == "http://cdn.example/u.ts"
        assert items[0]["stale"] is True
        assert meta[0]["stale"] is True
        assert meta[0]["state"] == ITEM_FAILED
        assert meta.stale_count == 1
    finally:
        st.close()


def test_stale_determination_boundaries_and_no_limit(store):
    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"),
                 result_at=1000.0)

    # Age exactly equal to grace is not "older than" the grace window.
    grouped, meta = completed_results(store, now=1100.0, stale_grace_seconds=100.0)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is False
    assert meta[0]["stale"] is False

    # One second past grace -> stale (still included as last-known-good).
    grouped, meta = completed_results(store, now=1101.0, stale_grace_seconds=100.0)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is True
    assert meta.stale_count == 1

    # grace <= 0 disables stale classification entirely.
    grouped, meta = completed_results(store, now=10_000_000.0, stale_grace_seconds=0)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is False
    assert meta.stale_count == 0
    grouped, meta = completed_results(store, now=10_000_000.0, stale_grace_seconds=-5)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is False


def test_missing_result_at_is_stale_with_positive_grace(store):
    store.upsert_item(ScanItem(
        unit_key="u", url="http://cdn.example/u.ts", state=ITEM_DONE,
        result=_result("Sports", "CCTV1", url="http://cdn.example/u.ts"),
        result_at=None,
    ))
    grouped, meta = completed_results(store, now=1000.0, stale_grace_seconds=10.0)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is True
    assert meta.stale_count == 1

    grouped, meta = completed_results(store, now=1000.0, stale_grace_seconds=0)
    assert grouped["Sports"]["CCTV1"][0]["stale"] is False


def test_completed_results_default_now_uses_store_clock(store, clock):
    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"),
                 result_at=1000.0)
    clock.advance(500.0)
    grouped, meta = completed_results(store, stale_grace_seconds=100.0)
    assert meta.stale_count == 1
    assert grouped["Sports"]["CCTV1"][0]["stale"] is True


@pytest.mark.asyncio
async def test_stale_last_known_good_written_even_if_fresh_filters_reject_it(store):
    """A stale last-known-good filtered out of fresh ranking still renders."""
    from utils.aggregator import ResultAggregator

    # speed 0.01 is below config min_speed 0.08 -> rejected by fresh filters.
    low = _result("Sports", "CCTV1", url="http://stale.example/low.ts",
                  speed=0.01, delay=20, resolution="1920x1080")
    _upsert_done(store, "u-low", "http://stale.example/low.ts", low, result_at=800.0)

    calls = []
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data=_base_data(), first_channel_name="CCTV1", ipv6_support=True,
            write_interval=999.0, result={}, stat_logger=RecordingLogger(),
        )
        try:
            assert apply_bootstrap(agg, store, now=1000.0, stale_grace_seconds=100.0) == 1
            assert agg.stale_count == 1
            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    assert len(calls) == 1
    urls = [it["url"] for it in calls[0]["Sports"]["CCTV1"]]
    assert "http://stale.example/low.ts" in urls
    assert any(it.get("stale") for it in calls[0]["Sports"]["CCTV1"])


# ---------------------------------------------------------------------------
# 3. apply_bootstrap into ResultAggregator + force flush
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_apply_bootstrap_merges_into_aggregator_and_survives_flush(store, clock):
    from utils.aggregator import ResultAggregator

    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"),
                 result_at=1000.0)
    _upsert_done(store, "u2", "http://cdn.example/2.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/2.ts"),
                 result_at=800.0)  # stale with grace=100
    _upsert_done(store, "u3", "http://cdn.example/3.ts",
                 _result("News", "CCTV2", url="http://cdn.example/3.ts"),
                 result_at=900.0)

    calls = []

    def fake_write(data, ipv6=False, first_channel_name=None, skip_print=False, is_last=False):
        calls.append(data)

    logger = RecordingLogger()
    with patch("utils.aggregator.write_channel_to_file", side_effect=fake_write):
        agg = ResultAggregator(
            base_data=_base_data(),
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={},
            stat_logger=logger,
        )
        try:
            merged_count = apply_bootstrap(
                agg, store, now=1000.0, stale_grace_seconds=100.0
            )
            assert merged_count == 3
            assert agg.stale_count == 1

            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    assert len(calls) == 1
    merged = calls[0]
    sports = {it["url"]: it for it in merged["Sports"]["CCTV1"]}
    assert "http://cdn.example/1.ts" in sports
    assert "http://cdn.example/2.ts" in sports
    assert sports["http://cdn.example/2.ts"]["stale"] is True
    assert sports["http://cdn.example/1.ts"]["stale"] is False
    assert [it["url"] for it in merged["News"]["CCTV2"]] == ["http://cdn.example/3.ts"]

    stored = result_store.get_data()
    assert stored is not None
    assert {it["url"] for it in stored["Sports"]["CCTV1"]} == {
        "http://cdn.example/1.ts", "http://cdn.example/2.ts"
    }
    assert [it["url"] for it in stored["News"]["CCTV2"]] == ["http://cdn.example/3.ts"]


@pytest.mark.asyncio
async def test_apply_bootstrap_max_items(store):
    from utils.aggregator import ResultAggregator

    _upsert_done(store, "u1", "http://cdn.example/1.ts",
                 _result("Sports", "CCTV1", url="http://cdn.example/1.ts"))
    _upsert_done(store, "u2", "http://cdn.example/2.ts",
                 _result("News", "CCTV2", url="http://cdn.example/2.ts"))
    logger = RecordingLogger()
    with patch("utils.aggregator.write_channel_to_file"):
        agg = ResultAggregator(
            base_data=_base_data(), first_channel_name="CCTV1", ipv6_support=True,
            write_interval=999.0, result={}, stat_logger=logger,
        )
        try:
            assert apply_bootstrap(agg, store, now=1000.0, max_items=1) == 1
            assert apply_bootstrap(agg, store, now=1000.0, max_items=0) == 0
        finally:
            agg._stopped = True


@pytest.mark.asyncio
async def test_force_flush_preserves_cached_results_without_new_items():
    from utils.aggregator import ResultAggregator

    cached = _metrics(url="http://cached.example/1.ts")
    cached.update({"origin": "subscribe"})
    calls = []
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data=_base_data(),
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={"Sports": {"CCTV1": [cached]}},
            stat_logger=RecordingLogger(),
        )
        try:
            # No add_item calls at all — only the cached result from startup.
            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    assert len(calls) == 1
    urls = [it["url"] for it in calls[0]["Sports"]["CCTV1"]]
    assert urls == ["http://cached.example/1.ts"]
    assert [it["url"] for it in result_store.get_data()["Sports"]["CCTV1"]] == [
        "http://cached.example/1.ts"
    ]


# ---------------------------------------------------------------------------
# 4. Atomic write / crash safety
# ---------------------------------------------------------------------------

def test_atomic_write_text_replaces_and_preserves_previous_on_failure(tmp_path):
    path = tmp_path / "result.txt"
    atomic_write_text(str(path), "old content")
    assert path.read_text(encoding="utf-8") == "old content"

    # Simulate a crash at the rename step: previous content must remain intact.
    with patch("os.replace", side_effect=OSError("simulated kill before rename")):
        with pytest.raises(OSError):
            atomic_write_text(str(path), "new content")
    assert path.read_text(encoding="utf-8") == "old content"
    leftovers = [p.name for p in tmp_path.iterdir() if ".tmp." in p.name]
    assert leftovers == []

    # Successful replacement preserves the existing file's permissions.
    os.chmod(path, 0o600)
    atomic_write_text(str(path), "new content")
    assert path.read_text(encoding="utf-8") == "new content"
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


@pytest.mark.asyncio
async def test_aggregator_failed_later_flush_keeps_previous_output(tmp_path):
    from utils.aggregator import ResultAggregator

    out_path = tmp_path / "result.txt"
    calls = []

    def good_write(data, ipv6=False, first_channel_name=None, skip_print=False, is_last=False):
        calls.append(data)
        atomic_write_text(str(out_path), json.dumps(data, sort_keys=True))

    item1 = {"url": "http://cdn.example/1.ts", "speed": 5.0, "delay": 50,
             "resolution": "1920x1080", "origin": "subscribe", "ipv_type": "ipv4"}
    item2 = {"url": "http://cdn.example/2.ts", "speed": 4.0, "delay": 60,
             "resolution": "1920x1080", "origin": "subscribe", "ipv_type": "ipv4"}

    with patch("utils.aggregator.write_channel_to_file", side_effect=good_write):
        agg = ResultAggregator(
            base_data=_base_data(), first_channel_name="CCTV1", ipv6_support=True,
            write_interval=999.0, result={}, stat_logger=RecordingLogger(),
        )
        try:
            agg.add_item("Sports", "CCTV1", item1, is_valid=True)
            await agg.flush_once(force=True)
            first_good = out_path.read_text(encoding="utf-8")
            assert "http://cdn.example/1.ts" in first_good
            assert "http://cdn.example/2.ts" not in first_good
            assert result_store.get_data()["Sports"]["CCTV1"][0]["url"] == item1["url"]

            # Now a later flush fails mid-write (simulated crash/kill).
            agg.add_item("Sports", "CCTV1", item2, is_valid=True)
            with patch("utils.aggregator.write_channel_to_file",
                       side_effect=RuntimeError("simulated crash mid-write")):
                await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    # Previous good file and in-memory store/aggregator result remain intact.
    assert out_path.read_text(encoding="utf-8") == first_good
    assert "http://cdn.example/2.ts" not in out_path.read_text(encoding="utf-8")
    stored = result_store.get_data()
    assert [it["url"] for it in stored["Sports"]["CCTV1"]] == [item1["url"]]
    assert [it["url"] for it in agg.result["Sports"]["CCTV1"]] == [item1["url"]]


# ---------------------------------------------------------------------------
# 5. Early-stop channel completion writes output + statistics
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_early_stopped_channel_writes_output_and_statistics():
    from utils.aggregator import ResultAggregator

    logger = RecordingLogger()
    calls = []
    item = _metrics(url="http://cdn.example/early.ts")
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data=_base_data(), first_channel_name="CCTV1", ipv6_support=True,
            write_interval=999.0, result={}, stat_logger=logger,
        )
        try:
            agg.add_item("Sports", "CCTV1", item, is_channel_last=True, is_valid=True)
            # Scan for the channel stops early; no further items arrive.
            assert len(logger.info_calls) >= 1
            stats_after_add = len(logger.info_calls)
            await agg.flush_once(force=True)
            assert len(logger.info_calls) == stats_after_add
        finally:
            agg._stopped = True

    assert len(calls) == 1
    assert [it["url"] for it in calls[0]["Sports"]["CCTV1"]] == [item["url"]]
    assert [it["url"] for it in result_store.get_data()["Sports"]["CCTV1"]] == [item["url"]]


@pytest.mark.asyncio
async def test_mark_channel_complete_emits_statistics_once_and_writes():
    from utils.aggregator import ResultAggregator

    logger = RecordingLogger()
    calls = []
    item = _metrics(url="http://cdn.example/complete.ts")
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data=_base_data(), first_channel_name="CCTV1", ipv6_support=True,
            write_interval=999.0, result={}, stat_logger=logger,
        )
        try:
            agg.add_item("Sports", "CCTV1", item, is_valid=False)
            assert logger.info_calls == []
            agg.mark_channel_complete("Sports", "CCTV1")
            first_count = len(logger.info_calls)
            assert first_count >= 1
            # Idempotent: marking complete twice does not duplicate statistics.
            agg.mark_channel_complete("Sports", "CCTV1")
            assert len(logger.info_calls) == first_count

            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    assert len(calls) == 1
    assert [it["url"] for it in calls[0]["Sports"]["CCTV1"]] == [item["url"]]
    assert [it["url"] for it in result_store.get_data()["Sports"]["CCTV1"]] == [item["url"]]


# ---------------------------------------------------------------------------
# 6. Result store stale metadata + file-backed atomic persistence
# ---------------------------------------------------------------------------

def test_result_store_stale_metadata_and_existing_api():
    store = _ResultStore()
    assert store.get("output/result.txt") is None
    assert store.get_stale("output/result.txt") is False
    assert store.get_with_status("output/result.txt") == (None, False)

    # Existing positional API still works and defaults to fresh.
    store.store("output/result.txt", "fresh")
    assert store.get("output/result.txt") == "fresh"
    assert store.get_stale("output/result.txt") is False
    assert store.get_with_status("output/result.txt") == ("fresh", False)

    store.store("output/result.txt", "last-known-good", stale=True)
    assert store.get("output/result.txt") == "last-known-good"
    assert store.get_stale("output/result.txt") is True
    assert store.get_with_status("output/result.txt") == ("last-known-good", True)

    # Writing fresh content again clears stale metadata.
    store.store("output/result.txt", "newer")
    assert store.get_stale("output/result.txt") is False

    store.set_stale("output/result.txt", True)
    assert store.get_stale("output/result.txt") is True
    store.set_stale("output/result.txt", False)
    assert store.get_stale("output/result.txt") is False

    store.store_data({"Sports": {"CCTV1": []}})
    assert store.get_data() == {"Sports": {"CCTV1": []}}

    store.store("output/result.m3u", "stale m3u", stale=True)
    store.clear()
    assert store.get("output/result.m3u") is None
    assert store.get_stale("output/result.m3u") is False
    assert store.get_data() is None


def test_result_store_store_file_writes_atomically_with_stale_metadata(tmp_path):
    store = _ResultStore()
    path = tmp_path / "output" / "result.txt"
    store.store_file(str(path), "line1\nline2", stale=True)
    assert path.read_text(encoding="utf-8") == "line1\nline2"
    assert store.get(str(path)) == "line1\nline2"
    assert store.get_with_status(str(path)) == ("line1\nline2", True)
    assert store.get_stale(str(path)) is True

    store.store_file(str(path), "fresh content")
    assert path.read_text(encoding="utf-8") == "fresh content"
    assert store.get_with_status(str(path)) == ("fresh content", False)


# ---------------------------------------------------------------------------
# 7. get_result_file_content / Flask route stale serving
# ---------------------------------------------------------------------------

@pytest.fixture
def client():
    from service.app import app
    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def test_stale_last_known_good_served_with_header_while_processing(client):
    from utils.config import config
    txt_path = os.path.splitext(config.final_file)[0] + ".txt"
    result_store.store(txt_path, "CCTV1,http://stale.example/1.ts", stale=True)

    with patch("os.path.exists", return_value=False), \
            patch("utils.processing_status.read_status_file",
                  return_value={"is_processing": True, "phase": "speed_testing",
                                "progress": 10}):
        resp = client.get("/txt")

    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "http://stale.example/1.ts" in body
    assert resp.headers.get("X-Result-Stale") == "1"


def test_processing_progress_tip_when_no_last_known_good(client):
    from utils.config import config
    txt_path = os.path.splitext(config.final_file)[0] + ".txt"
    assert result_store.get(txt_path) is None

    with patch("os.path.exists", return_value=False), \
            patch("utils.processing_status.read_status_file",
                  return_value={"is_processing": True, "phase": "speed_testing",
                                "progress": 42, "tested_urls": 1, "total_urls": 2,
                                "current_url": "http://x.example/1.ts",
                                "current_name": "CCTV1"}):
        resp = client.get("/txt")

    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "42%" in body
    assert resp.headers.get("X-Result-Stale") is None


def test_waiting_tip_when_not_processing_and_no_data(client):
    with patch("os.path.exists", return_value=False), \
            patch("utils.processing_status.read_status_file",
                  return_value={"is_processing": False}):
        resp = client.get("/txt")
    from utils.constants import waiting_tip
    assert waiting_tip in resp.get_data(as_text=True)
    assert resp.headers.get("X-Result-Stale") is None


def test_file_fallback_carries_stale_header_when_metadata_stale(tmp_path):
    from service.app import app

    path = tmp_path / "result.txt"
    path.write_text("CCTV1,http://file.example/1.ts", encoding="utf-8")
    result_store.set_stale(str(path), True)

    with app.test_request_context("/"):
        from utils.tools import get_result_file_content
        resp = get_result_file_content(path=str(path), file_type="txt")

    assert resp.get_data(as_text=True) == "CCTV1,http://file.example/1.ts"
    assert resp.headers.get("X-Result-Stale") == "1"
