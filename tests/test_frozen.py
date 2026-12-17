"""Tests for the stepped URL freeze ladder and channel failure classification."""
import gzip
import pickle

import pytest

import utils.channel as channel
import utils.constants as constants
import utils.frozen as frozen
from utils.frozen import (
    get_current_frozen_set,
    is_url_frozen,
    load,
    mark_url_bad,
    mark_url_good,
    save,
)
from utils.retry_policy import CONTENT, TRANSIENT, URL_RETRY_DELAYS


@pytest.fixture(autouse=True)
def clear_frozen_state():
    frozen._frozen.clear()
    yield
    frozen._frozen.clear()


def test_transient_failure_freezes_only_for_first_step():
    url = "http://example.test/live.m3u8"
    t0 = 1_000_000

    mark_url_bad(url, TRANSIENT, now=t0)

    meta = frozen._frozen[url]
    assert meta["failures"] == 1
    assert meta["kind"] == TRANSIENT
    assert meta["last_failed_at"] == t0
    assert meta["retry_after"] == t0 + URL_RETRY_DELAYS[0]
    assert is_url_frozen(url, now=t0 + 1) is True
    assert is_url_frozen(url, now=t0 + URL_RETRY_DELAYS[0] - 1) is True
    assert is_url_frozen(url, now=t0 + URL_RETRY_DELAYS[0]) is False


def test_expired_freeze_allows_retry_without_losing_failure_level():
    url = "http://example.test/live.m3u8"
    t0 = 2_000_000
    mark_url_bad(url, TRANSIENT, now=t0)
    expiry = t0 + URL_RETRY_DELAYS[0]

    assert is_url_frozen(url, now=expiry - 1) is True
    assert is_url_frozen(url, now=expiry) is False
    # Read-only expiry check must keep the failure rung for the next attempt.
    assert frozen._frozen[url]["failures"] == 1

    mark_url_bad(url, TRANSIENT, now=expiry)

    meta = frozen._frozen[url]
    assert meta["failures"] == 2
    assert meta["retry_after"] == expiry + URL_RETRY_DELAYS[1]
    assert is_url_frozen(url, now=expiry) is True


def test_failure_ladder_escalates_and_caps_at_24h():
    url = "http://example.test/live.m3u8"
    now = 3_000_000

    for step, delay in enumerate(URL_RETRY_DELAYS, start=1):
        mark_url_bad(url, CONTENT, now=now)
        meta = frozen._frozen[url]
        assert meta["failures"] == step
        assert meta["kind"] == CONTENT
        assert meta["retry_after"] == now + delay
        assert is_url_frozen(url, now=now + delay - 1) is True
        assert is_url_frozen(url, now=now + delay) is False
        now += delay

    # Beyond the final rung the delay stays pinned at the 24h cap.
    mark_url_bad(url, CONTENT, now=now)
    assert frozen._frozen[url]["failures"] == len(URL_RETRY_DELAYS) + 1
    assert frozen._frozen[url]["retry_after"] == now + 24 * 3600
    assert frozen._frozen[url]["retry_after"] == now + URL_RETRY_DELAYS[-1]


def test_success_resets_failure_ladder():
    url = "http://example.test/live.m3u8"
    now = 4_000_000

    mark_url_bad(url, TRANSIENT, now=now)
    mark_url_bad(url, TRANSIENT, now=now + 10)
    assert frozen._frozen[url]["failures"] == 2

    mark_url_good(url, now=now + 20)

    assert url not in frozen._frozen
    assert is_url_frozen(url, now=now + 21) is False

    mark_url_bad(url, TRANSIENT, now=now + 30)
    meta = frozen._frozen[url]
    assert meta["failures"] == 1
    assert meta["retry_after"] == now + 30 + URL_RETRY_DELAYS[0]


def test_legacy_bad_count_and_frozen_until_are_normalized(tmp_path):
    url = "http://legacy.test/live.m3u8"
    legacy = {
        url: {
            "bad_count": 3,
            "last_bad": 12_345,
            "last_good": 100,
            "frozen_until": 999_999,
        }
    }
    path = tmp_path / "frozen.gz"
    with gzip.open(path, "wb") as handle:
        pickle.dump(legacy, handle)

    load(str(path))

    meta = frozen._frozen[url]
    assert meta["failures"] == 3
    assert meta["retry_after"] == 999_999
    assert meta["last_failed_at"] == 12_345
    assert meta["last_good"] == 100
    assert meta["kind"] == TRANSIENT
    assert is_url_frozen(url, now=999_998) is True
    assert is_url_frozen(url, now=999_999) is False


def test_save_and_load_round_trip_new_entry(tmp_path):
    url = "http://roundtrip.test/live.m3u8"
    mark_url_bad(url, CONTENT, now=10_000)
    expected = dict(frozen._frozen[url])
    path = tmp_path / "nested" / "frozen.gz"

    save(str(path))
    frozen._frozen.clear()
    load(str(path))

    assert frozen._frozen[url]["kind"] == CONTENT
    assert frozen._frozen[url] == expected


def test_load_tolerates_malformed_data_and_missing_file(tmp_path):
    path = tmp_path / "bad.gz"
    with gzip.open(path, "wb") as handle:
        pickle.dump(
            {
                "http://malformed.test/a.m3u8": {
                    "bad_count": "oops",
                    "frozen_until": "not-a-time",
                },
                "http://none.test/a.m3u8": None,
                123: {"bad_count": 1},
            },
            handle,
        )

    load(str(path))  # must not raise

    malformed = frozen._frozen["http://malformed.test/a.m3u8"]
    assert malformed["failures"] == 0
    assert malformed["retry_after"] is None
    assert is_url_frozen("http://malformed.test/a.m3u8", now=1) is False
    # Non-dict entries / non-string keys are ignored rather than crashing.
    assert "http://none.test/a.m3u8" not in frozen._frozen
    assert 123 not in frozen._frozen
    load(str(tmp_path / "missing.gz"))  # must not raise


def test_is_url_frozen_is_read_only_after_expiry():
    url = "http://example.test/live.m3u8"
    mark_url_bad(url, TRANSIENT, now=2000)
    meta = dict(frozen._frozen[url])
    expiry = meta["retry_after"]

    assert is_url_frozen(url, now=expiry + 100) is False
    assert frozen._frozen[url] == meta
    assert url in frozen._frozen

    # get_current_frozen_set is also read-only and only returns active windows.
    active = "http://active.test/live.m3u8"
    mark_url_bad(active, TRANSIENT, now=expiry + 200)
    snapshot = {k: dict(v) for k, v in frozen._frozen.items()}
    frozen_set = get_current_frozen_set(now=expiry + 201)
    assert frozen_set == {active}
    assert frozen._frozen == snapshot


def test_low_resolution_result_is_not_frozen():
    assert channel.min_resolution_value > 320 * 180
    low_res = {
        "url": "http://example.test/low.m3u8",
        "delay": 120,
        "speed": 1.0,
        "resolution": "320x180",
    }

    assert channel.classify_channel_failure(low_res) is None
    assert channel.check_channel_need_frozen(low_res) is False

    timeout = {"delay": -1, "speed": 0, "resolution": "1920x1080"}
    assert channel.classify_channel_failure(timeout) == TRANSIENT
    assert channel.check_channel_need_frozen(timeout) is True

    zero_speed = {"delay": 120, "speed": 0, "resolution": "1920x1080"}
    assert channel.classify_channel_failure(zero_speed) == CONTENT
    assert channel.check_channel_need_frozen(zero_speed) is True

    # Low speed is a quality filter decision, not a freeze condition.
    low_speed = {"delay": 120, "speed": 0.001, "resolution": "1920x1080"}
    assert channel.classify_channel_failure(low_speed) is None
    assert channel.check_channel_need_frozen(low_speed) is False

    healthy = {"delay": 50, "speed": 2.0, "resolution": "1920x1080"}
    assert channel.classify_channel_failure(healthy) is None
    assert channel.check_channel_need_frozen(healthy) is False


def test_history_cache_quality_skip_does_not_mutate_frozen_state(tmp_path, monkeypatch):
    bad_url = "http://bad-history.test/live.m3u8"
    good_url = "http://good-history.test/live.m3u8"
    bad_info = {
        "url": bad_url,
        "id": 1,
        "origin": "subscribe",
        "delay": 120,
        "speed": 0,
        "resolution": "1920x1080",
    }
    good_info = {
        "url": good_url,
        "id": 2,
        "origin": "subscribe",
        "delay": 80,
        "speed": 2.0,
        "resolution": "1920x1080",
    }
    cache_file = tmp_path / "cache.gz"
    with gzip.open(cache_file, "wb") as handle:
        pickle.dump({"📺央视频道": {"CCTV-5": [bad_info, good_info]}}, handle)
    monkeypatch.setattr(constants, "cache_path", str(cache_file))

    channels = channel.get_channel_items(({}, {}), [])
    urls = [item.get("url") for item in channels["📺央视频道"]["CCTV-5"]]

    assert good_url in urls
    assert bad_url not in urls
    assert bad_url not in frozen._frozen
    assert frozen._frozen == {}
