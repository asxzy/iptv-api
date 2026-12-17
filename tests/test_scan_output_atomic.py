"""Atomic result writes (M1): txt + m3u pair, cache and frozen saves."""
from __future__ import annotations

import asyncio
import gzip
import os
import pickle
import sys
from unittest.mock import patch

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

import utils.channel as channel_mod
import utils.constants as constants
import utils.frozen as frozen
from utils.result_store import _ResultStore


def _sample_data():
    return {
        "Sports": {
            "CCTV1": [
                {"url": "http://new.example/1.ts", "origin": "subscribe", "ipv_type": "ipv4",
                 "host": "new.example", "speed": 5.0, "delay": 20, "resolution": "1920x1080"},
            ]
        }
    }


def test_process_write_content_atomic_pair_and_cleans_temp_on_replace_failure(tmp_path):
    path = tmp_path / "result.txt"
    content_path = str(path)
    data = _sample_data()

    assert channel_mod.process_write_content(
        path=content_path, data=data, first_channel_name="CCTV1", enable_log=False, is_last=True
    ) is True
    assert path.exists()
    m3u_path = tmp_path / "result.m3u"
    assert m3u_path.exists()
    old_txt = path.read_text(encoding="utf-8")
    old_m3u = m3u_path.read_text(encoding="utf-8")

    # Force replace failure: previous txt and m3u stay intact, no temp files.
    calls = {"n": 0}
    real_replace = os.replace

    def failing_replace(src, dst):
        calls["n"] += 1
        raise OSError("simulated crash mid-write")

    new_data = {
        "Sports": {
            "CCTV1": [
                {"url": "http://different.example/2.ts", "origin": "subscribe", "ipv_type": "ipv4",
                 "host": "different.example", "speed": 4.0, "delay": 30, "resolution": "1280x720"},
            ]
        }
    }
    channel_mod._WRITTEN_CONTENT_DIGESTS.pop(content_path, None)
    with patch("os.replace", side_effect=failing_replace):
        with pytest.raises(OSError):
            channel_mod.process_write_content(
                path=content_path, data=new_data, first_channel_name="CCTV1",
                enable_log=False, is_last=False,
            )
    assert path.read_text(encoding="utf-8") == old_txt
    assert m3u_path.read_text(encoding="utf-8") == old_m3u
    leftovers = [p.name for p in tmp_path.iterdir() if ".tmp." in p.name]
    assert leftovers == []

    # Second rename (m3u) failing rolls back the txt rename as well.
    calls["n"] = 0

    def fail_second(src, dst):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("m3u replace failed")
        return real_replace(src, dst)

    channel_mod._WRITTEN_CONTENT_DIGESTS.pop(content_path, None)
    with patch("os.replace", side_effect=fail_second):
        with pytest.raises(OSError):
            channel_mod.process_write_content(
                path=content_path, data=new_data, first_channel_name="CCTV1",
                enable_log=False, is_last=False,
            )
    assert path.read_text(encoding="utf-8") == old_txt
    assert m3u_path.read_text(encoding="utf-8") == old_m3u
    assert [p.name for p in tmp_path.iterdir() if ".tmp." in p.name] == []


def test_write_channel_to_file_propagates_write_failure(tmp_path, monkeypatch):
    path = tmp_path / "result.txt"
    monkeypatch.setattr(constants, "ipv4_result_path", str(tmp_path / "ipv4.txt"))
    monkeypatch.setattr(constants, "ipv6_result_path", str(tmp_path / "ipv6.txt"))
    # Force failure inside the atomic replace.
    with patch("os.replace", side_effect=OSError("boom")):
        with pytest.raises(OSError):
            channel_mod.write_channel_to_file(
                _sample_data(), ipv6=False, first_channel_name="CCTV1", skip_print=True, is_last=True
            )


def test_save_cache_atomic_cleanup_and_previous_preserved(tmp_path, monkeypatch):
    import main as main_mod

    monkeypatch.setattr(constants, "cache_path", str(tmp_path / "cache.gz"))
    us = main_mod.UpdateSource()
    us._save_cache({"Sports": {"CCTV1": [{"url": "http://old.example/1.ts"}]}})
    before = (tmp_path / "cache.gz").read_bytes()

    with patch("os.replace", side_effect=OSError("disk full")):
        with pytest.raises(OSError):
            us._save_cache({"Sports": {"CCTV1": [{"url": "http://new.example/1.ts"}]}})
    assert (tmp_path / "cache.gz").read_bytes() == before
    assert [p.name for p in tmp_path.iterdir() if ".tmp." in p.name] == []


def test_frozen_save_atomic_cleanup_and_previous_preserved(tmp_path, monkeypatch):
    path = tmp_path / "frozen.gz"
    monkeypatch.setattr(frozen, "_frozen", {"http://old.example/a.ts": {"bad_count": 1, "frozen_until": 9999999999}})
    monkeypatch.setattr(frozen, "_bound_store", None)
    frozen.save(str(path))
    before = path.read_bytes()

    monkeypatch.setattr(frozen, "_frozen", {"http://new.example/b.ts": {"bad_count": 1, "frozen_until": 9999999999}})
    with patch("os.replace", side_effect=OSError("disk full")):
        with pytest.raises(OSError):
            frozen.save(str(path))
    assert path.read_bytes() == before
    assert [p.name for p in tmp_path.iterdir() if ".tmp." in p.name] == []


def test_aggregator_failed_real_write_does_not_update_result_or_store(tmp_path, monkeypatch):
    from utils.aggregator import ResultAggregator
    from utils.result_store import result_store

    result_store.clear()
    out = tmp_path / "result.txt"
    monkeypatch.setattr(channel_mod.constants, "ipv4_result_path", str(tmp_path / "ipv4.txt"))
    monkeypatch.setattr(channel_mod.constants, "ipv6_result_path", str(tmp_path / "ipv6.txt"))
    old_config = channel_mod.config.final_file
    channel_mod.config.__dict__["final_file"] = str(out)

    async def scenario():
        agg = ResultAggregator(
            base_data={"Sports": {"CCTV1": []}},
            first_channel_name="CCTV1", ipv6_support=True, write_interval=999.0, result={},
        )
        try:
            good_item = {"url": "http://good.example/1.ts", "origin": "subscribe", "speed": 5.0,
                         "delay": 20, "resolution": "1920x1080", "host": "good.example", "ipv_type": "ipv4"}
            agg.add_item("Sports", "CCTV1", good_item, is_valid=True)
            await agg.flush_once(force=True)
            prev_result = agg.result
            prev_stored = result_store.get_data()

            bad_item = {"url": "http://bad.example/2.ts", "origin": "subscribe", "speed": 4.0,
                        "delay": 25, "resolution": "1920x1080", "host": "bad.example", "ipv_type": "ipv4"}
            agg.add_item("Sports", "CCTV1", bad_item, is_valid=True)
            with patch("os.replace", side_effect=OSError("disk full")):
                await agg.flush_once(force=True)
            assert agg.result is prev_result or agg.result == prev_result
            assert result_store.get_data() == prev_stored
        finally:
            agg._stopped = True

    try:
        asyncio.run(scenario())
    finally:
        channel_mod.config.__dict__["final_file"] = old_config
        result_store.clear()
