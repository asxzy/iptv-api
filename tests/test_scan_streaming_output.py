"""Streaming output tests (B1): new categories/names and retained origins.

Covers:
* aggregator full-force and partial (affected) paths retaining channels that
  exist only in incoming results (not in base_data);
* main pipeline emitting retained-origin (whitelist/hls) entries into the
  aggregator without probing, and nested-blacklist filtering non-retained
  streamed entries before registration using the shared cache.
"""
from __future__ import annotations

import asyncio
import os
import sys
from unittest.mock import patch

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

from utils.result_store import result_store
from utils.scan.contracts import ProbeOutcome, ScanItem
from utils.scan.store import ScanStateStore
from updates.subscribe.source_fetcher import FetchedEntry, SourceFetchOutcome
import main as main_mod
import utils.constants as constants
from utils.config import config


class FakeAggregator:
    def __init__(self):
        self.items = []
        self.flushed = 0
        self.is_last = False
        self.completed = set()

    def add_item(self, cate, name, item, is_channel_last=False, is_last=False, is_valid=True, stale=False):
        self.items.append(dict(cate=cate, name=name, item=dict(item), is_valid=is_valid))

    def mark_channel_complete(self, cate, name):
        self.completed.add((cate, name))

    async def flush_once(self, force=False):
        self.flushed += 1

    async def stop(self):
        self.flushed += 1
        return self.result

    @property
    def result(self):
        grouped = {}
        for e in self.items:
            grouped.setdefault(e["cate"], {}).setdefault(e["name"], []).append(e["item"])
        return grouped


def _item(url, speed=5.0, origin="subscribe"):
    return {
        "url": url,
        "speed": speed,
        "delay": 20,
        "resolution": "1920x1080",
        "origin": origin,
        "host": "cdn.example",
        "ipv_type": "ipv4",
    }


@pytest.mark.asyncio
async def test_aggregator_force_flush_includes_new_category_and_name_not_in_base():
    result_store.clear()
    from utils.aggregator import ResultAggregator

    calls = []
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data={"News": {"CCTV1": []}},
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={},
        )
        try:
            agg.add_item("Movies", "NewChannel", _item("http://new.example/a.ts"), is_valid=True)
            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    assert calls, "write should be called"
    assert [it["url"] for it in calls[-1]["Movies"]["NewChannel"]] == ["http://new.example/a.ts"]
    assert "http://new.example/a.ts" in [it["url"] for it in agg.result["Movies"]["NewChannel"]]
    stored = result_store.get_data()
    assert [it["url"] for it in stored["Movies"]["NewChannel"]] == ["http://new.example/a.ts"]


@pytest.mark.asyncio
async def test_aggregator_partial_force_flush_keeps_new_channel_category():
    """Partial (non-force) flush with ``affected`` for a new category/name."""
    result_store.clear()
    from utils.aggregator import ResultAggregator

    calls = []
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data={"News": {"CCTV1": []}},
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={},
        )
        try:
            agg.realtime_write = True
            agg._min_items_before_flush = 1
            agg.add_item("Sports2", "OnlyNew", _item("http://onlynew.example/a.ts"), is_valid=True)
            # force=False exercises the ``affected`` partial path.
            await agg.flush_once()
        finally:
            agg._stopped = True

    assert calls
    assert [it["url"] for it in calls[-1]["Sports2"]["OnlyNew"]] == ["http://onlynew.example/a.ts"]
    stored = result_store.get_data()
    assert "http://onlynew.example/a.ts" in [it["url"] for it in stored["Sports2"]["OnlyNew"]]


def test_aggregator_stale_items_in_new_category_are_kept():
    import utils.aggregator as agg_mod

    captured = []
    with patch.object(agg_mod, "write_channel_to_file",
                      side_effect=lambda data, *a, **kw: captured.append(data)):
        agg = agg_mod.ResultAggregator(
            base_data={"News": {"CCTV1": []}},
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={},
        )
        stale = _item("http://stale.example/x.ts")
        stale["stale"] = True
        agg.add_item("NewCate", "NewName", stale, stale=True)
        asyncio.run(agg.flush_once(force=True))
        agg._stopped = True

    assert "NewCate" in captured[-1]
    assert [it["url"] for it in captured[-1]["NewCate"]["NewName"]] == ["http://stale.example/x.ts"]
    assert captured[-1]["NewCate"]["NewName"][0].get("stale") is True


# ---------------------------------------------------------------------------
# main._register_outcome_entries
# ---------------------------------------------------------------------------

class FakeScheduler:
    def __init__(self):
        self.added = []

    def add_refs(self, refs):
        self.added.extend(refs)


def _make_us(agg, blacklist=None):
    us = main_mod.UpdateSource()
    us.aggregator = agg
    us.blacklist = blacklist or []
    us.nested_blacklist_cache = {}
    us._scan_metadata = {}
    us._scan_channels = set()
    us._scan_registered = 0
    us._refs_version = 0
    return us


def test_register_outcome_emits_retained_origin_without_probing():
    agg = FakeAggregator()
    us = _make_us(agg)
    sched = FakeScheduler()
    outcome = SourceFetchOutcome(
        source="http://src.example/list.txt",
        ok=True,
        entries=(
            FetchedEntry(category="News", name="CCTV1", url="http://wl.example/a.ts",
                         origin="whitelist", extra_info="wl"),
            FetchedEntry(category="News", name="CCTV2", url="http://live.example/b.ts",
                         origin="hls"),
            FetchedEntry(category="News", name="CCTV3", url="http://probe.example/c.ts",
                         origin="subscribe", source="http://src.example/list.txt"),
        ),
    )
    added = us._register_outcome_entries(sched, outcome)
    assert added == 1
    assert [r.url for r in sched.added] == ["http://probe.example/c.ts"]
    retained = {(e["cate"], e["name"]): e for e in agg.items}
    assert ("News", "CCTV1") in retained
    assert retained[("News", "CCTV1")]["is_valid"] is False
    assert retained[("News", "CCTV1")]["item"]["origin"] == "whitelist"
    assert ("News", "CCTV2") in retained
    assert retained[("News", "CCTV2")]["item"]["origin"] == "hls"


def test_register_outcome_nested_blacklist_drops_and_reuses_cache(monkeypatch):
    agg = FakeAggregator()
    us = _make_us(agg, blacklist=["blockedword"])
    sched = FakeScheduler()
    calls = []

    def fake_fetch(headers):
        def _fetch(url):
            calls.append(url)
            if "blocked" in url:
                # Target playlist redirects to blocked placeholder.
                return [url, "http://cdn.example/blockedword/master.m3u8"], ""
            return [url], ""
        return _fetch

    monkeypatch.setattr(us, "_make_blacklist_fetch", lambda: fake_fetch)
    entries = (
        FetchedEntry(category="News", name="CCTV1", url="http://src.example/good.m3u8", origin="subscribe"),
        FetchedEntry(category="News", name="CCTV1", url="http://src.example/blocked.m3u8", origin="subscribe"),
        FetchedEntry(category="News", name="CCTV2", url="http://src.example/keyword-blockedword.ts", origin="subscribe"),
    )
    outcome = SourceFetchOutcome(source="http://src.example/list.txt", ok=True, entries=entries)
    added = us._register_outcome_entries(sched, outcome)
    # good.m3u8 passes; blocked.m3u8 dropped via redirect target; keyword dropped.
    assert added == 1
    assert [r.url for r in sched.added] == ["http://src.example/good.m3u8"]
    assert all(e["item"]["url"] != "http://src.example/blocked.m3u8" for e in agg.items)
    # good.m3u8's verdict is cached in the shared flat per-URL cache
    assert "http://src.example/good.m3u8" in us.nested_blacklist_cache
    assert us.nested_blacklist_cache["http://src.example/good.m3u8"] is False
    # Second outcome with same URL must not fetch again thanks to the cache.
    calls.clear()
    sched2 = FakeScheduler()
    us2 = _make_us(FakeAggregator(), blacklist=["blockedword"])
    us2.nested_blacklist_cache = us.nested_blacklist_cache
    us2.nested_blacklist_lock = us.nested_blacklist_lock
    # Actually reuse the same instance us to share cache; just add same entry.
    added2 = us._register_outcome_entries(sched2, SourceFetchOutcome(
        source="http://src.example/list.txt", ok=True,
        entries=(FetchedEntry(category="News", name="CCTV1", url="http://src.example/good.m3u8", origin="subscribe"),),
    ))
    assert added2 == 1
    assert calls == [], "cached verdict should avoid re-fetching"


@pytest.mark.asyncio
async def test_aggregator_keeps_retained_origin_entry_for_existing_channel():
    """Whitelist/hls entries emitted with is_valid=False (unprobed delay=-1)
    must still serialize for template channels, not be dropped by ranking."""
    from utils.aggregator import ResultAggregator

    calls = []
    with patch("utils.aggregator.write_channel_to_file",
               side_effect=lambda data, *a, **kw: calls.append(data)):
        agg = ResultAggregator(
            base_data={"News": {"CCTV1": []}},
            first_channel_name="CCTV1",
            ipv6_support=True,
            write_interval=999.0,
            result={},
        )
        try:
            agg.add_item(
                "News", "CCTV1",
                {"url": "http://wl.example/a.ts", "origin": "whitelist",
                 "host": "wl.example", "ipv_type": "ipv4",
                 "speed": 0.0, "delay": -1, "resolution": "None"},
                is_valid=False,
            )
            await agg.flush_once(force=True)
        finally:
            agg._stopped = True

    urls = [it["url"] for it in calls[-1]["News"]["CCTV1"]]
    assert "http://wl.example/a.ts" in urls
    assert [it["url"] for it in agg.result["News"]["CCTV1"]] == ["http://wl.example/a.ts"]
