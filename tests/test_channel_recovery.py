"""End-to-end recovery regression tests for stream-url freeze and speed-test health.

Root cause guarded here: a single transient timeout used to permanently freeze a
stream URL (or freeze it for escalating exponential backoff), so a URL that only
blinked once never came back in later update cycles.  The implementation now
uses a stepped retry ladder (``utils.retry_policy.URL_RETRY_DELAYS``), a read-only
freeze check that keeps the failure rung for the next attempt, and clears the
state on a successful speed test.

All tests are deterministic (frozen clock via ``utils.frozen._now_ts`` or explicit
``now``) and perform no network I/O: ``channel.get_speed`` is monkeypatched and
the aiohttp session factory is replaced with a fake async context manager.
"""
import asyncio
import socket
import sys
import os

import pytest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import utils.channel as channel
import utils.frozen as frozen
import utils.speed as speed_module
from utils.frozen import (
    get_current_frozen_set,
    is_url_frozen,
    mark_url_bad,
    mark_url_good,
)
from utils.processing_status import status
from utils.retry_policy import CONTENT, TRANSIENT, URL_RETRY_DELAYS

URL = "http://10.0.0.1/live.m3u8"
CATEGORY = "News"
CHANNEL_NAME = "Chan1"


@pytest.fixture(autouse=True)
def isolated_state():
    """Keep frozen/speed/processing-status state from leaking between tests."""
    frozen._frozen.clear()
    speed_module.cache.clear()
    status.reset()
    yield
    frozen._frozen.clear()
    speed_module.cache.clear()
    status.reset()


class _FakeSession:
    """Async-context-manager stand-in for aiohttp.ClientSession (no network)."""

    def __init__(self):
        self.entered = False
        self.closed = False

    async def __aenter__(self):
        self.entered = True
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.closed = True
        return False


def _run_speed_cycle(monkeypatch, url, result, now, channel_name=CHANNEL_NAME):
    """Run one full ``channel.test_speed`` cycle with a deterministic clock.

    Patches out every network boundary:
    - ``channel.get_speed`` returns *result* directly;
    - ``channel.create_speed_test_session`` returns a fake session object;
    - ``channel.check_ffmpeg_installed_status`` avoids spawning ffmpeg;
    - ``channel.deep_probe_pass`` is a no-op.
    """
    monkeypatch.setattr(frozen, "_now_ts", lambda: now)
    monkeypatch.setattr(channel, "check_ffmpeg_installed_status", lambda: False)

    sessions = []

    def fake_create_session(concurrency):
        session = _FakeSession()
        sessions.append(session)
        return session

    monkeypatch.setattr(channel, "create_speed_test_session", fake_create_session)

    calls = []

    async def fake_get_speed(info, **kwargs):
        calls.append({"info": dict(info), "session": kwargs.get("session")})
        return dict(result)

    monkeypatch.setattr(channel, "get_speed", fake_get_speed)

    async def no_deep_probe(*args, **kwargs):
        return None

    monkeypatch.setattr(channel, "deep_probe_pass", no_deep_probe)

    captured = []

    def on_task_complete(cate, name, item, is_channel_last, is_last, is_valid):
        captured.append(
            {
                "cate": cate,
                "name": name,
                "item": dict(item),
                "is_channel_last": is_channel_last,
                "is_last": is_last,
                "is_valid": is_valid,
            }
        )

    data = {
        CATEGORY: {
            channel_name: [
                {
                    "url": url,
                    "id": 1,
                    "origin": "subscribe",
                    "host": "10.0.0.1",
                    "ipv_type": "ipv4",
                }
            ]
        }
    }
    grouped = asyncio.run(channel.test_speed(data, on_task_complete=on_task_complete))
    return grouped, captured, sessions, calls


def test_one_transient_timeout_does_not_prevent_next_run_recovery(monkeypatch):
    t0 = 1_000_000
    first_rung = URL_RETRY_DELAYS[0]

    # Cycle 1: a stream URL times out.  The failure is implicit (delay == -1,
    # speed == 0) so the classify_channel_failure / apply_speed_result_health
    # path is exercised rather than a pre-tagged failure_kind.
    grouped1, captured1, sessions1, calls1 = _run_speed_cycle(
        monkeypatch, URL, {"speed": 0, "delay": -1}, t0
    )

    assert channel.classify_channel_failure({"speed": 0, "delay": -1}) == TRANSIENT
    assert grouped1[CATEGORY][CHANNEL_NAME][0]["url"] == URL
    assert len(sessions1) == 1 and sessions1[0].entered and sessions1[0].closed
    assert calls1 and isinstance(calls1[0]["session"], _FakeSession)
    assert "failure_kind" not in grouped1[CATEGORY][CHANNEL_NAME][0]
    assert "failure_kind" not in captured1[0]["item"]

    meta = frozen._frozen[URL]
    assert meta["failures"] == 1
    assert meta["kind"] == TRANSIENT
    assert meta["last_failed_at"] == t0
    assert meta["retry_after"] == t0 + first_rung

    # Frozen for only the first rung, never permanently.
    assert is_url_frozen(URL, now=t0 + 1) is True
    assert is_url_frozen(URL, now=t0 + first_rung - 1) is True
    assert is_url_frozen(URL, now=t0 + first_rung) is False
    assert is_url_frozen(URL, now=t0 + 365 * 24 * 3600) is False
    assert get_current_frozen_set(now=t0 + 1) == {URL}
    assert get_current_frozen_set(now=t0 + first_rung) == set()

    # Advance past the retry window: the URL is eligible again without the
    # failure level being mutated by the read-only expiry check.
    t1 = t0 + first_rung
    monkeypatch.setattr(frozen, "_now_ts", lambda: t1)
    assert is_url_frozen(URL) is False
    assert frozen._frozen[URL]["failures"] == 1
    assert frozen._frozen[URL]["retry_after"] == t0 + first_rung

    # Cycle 2: the same URL now passes the speed test.
    grouped2, captured2, sessions2, calls2 = _run_speed_cycle(
        monkeypatch,
        URL,
        {"speed": 2.0, "delay": 100, "resolution": "1920x1080"},
        t1,
    )

    recovered = grouped2[CATEGORY][CHANNEL_NAME][0]
    assert recovered["url"] == URL
    assert recovered["speed"] == 2.0
    assert recovered["delay"] == 100
    assert recovered["resolution"] == "1920x1080"
    assert channel.is_valid_speed_result(recovered) is True
    assert captured2[0]["is_valid"] is True
    assert "failure_kind" not in recovered
    assert "failure_kind" not in captured2[0]["item"]

    # Success clears the frozen state entirely so it is excluded from the
    # current frozen set and the ladder resets to rung 1 for a later failure.
    assert URL not in frozen._frozen
    assert is_url_frozen(URL, now=t1) is False
    assert get_current_frozen_set(now=t1) == set()
    assert get_current_frozen_set(now=t1 + 1) == set()

    # The recovered channel item is accepted back into the result structure.
    info_data = {}
    channel.append_data_to_info_data(
        info_data,
        CATEGORY,
        CHANNEL_NAME,
        [recovered],
        origin="subscribe",
        skip_validation=True,
    )
    appended_urls = [item["url"] for item in info_data[CATEGORY][CHANNEL_NAME]]
    assert appended_urls == [URL]

    # A fresh failure after recovery starts at rung 1 again.
    t2 = t1 + 50
    monkeypatch.setattr(frozen, "_now_ts", lambda: t2)
    merged = channel.apply_speed_result_health(
        {"url": URL, "id": 1, "origin": "subscribe"},
        {"speed": 0, "delay": -1},
    )
    assert "failure_kind" not in merged
    assert frozen._frozen[URL]["failures"] == 1
    assert frozen._frozen[URL]["retry_after"] == t2 + first_rung


def test_frozen_url_is_skipped_while_in_retry_window_and_kept_after(monkeypatch):
    t0 = 2_000_000
    expiry = t0 + URL_RETRY_DELAYS[0]

    mark_url_bad(URL, TRANSIENT, now=t0)
    assert frozen._frozen[URL]["failures"] == 1
    assert frozen._frozen[URL]["retry_after"] == expiry

    # Inside the retry window: append_data_to_info_data skips the frozen URL.
    monkeypatch.setattr(frozen, "_now_ts", lambda: expiry - 1)
    assert is_url_frozen(URL) is True

    info_data = {}
    item = {
        "url": URL,
        "id": 1,
        "origin": "subscribe",
        "host": "10.0.0.1",
        "ipv_type": "ipv4",
    }
    channel.append_data_to_info_data(
        info_data, CATEGORY, CHANNEL_NAME, [item], skip_validation=True
    )
    assert info_data[CATEGORY][CHANNEL_NAME] == []
    # Skipping must not mutate the stored failure level.
    assert frozen._frozen[URL]["failures"] == 1
    assert frozen._frozen[URL]["retry_after"] == expiry

    # After the retry window: not frozen, failure level preserved (read-only
    # expiry), and appending keeps the URL again.
    monkeypatch.setattr(frozen, "_now_ts", lambda: expiry)
    meta_before = dict(frozen._frozen[URL])
    assert is_url_frozen(URL) is False
    assert frozen._frozen[URL] == meta_before
    assert frozen._frozen[URL]["failures"] == 1

    info_data_after = {}
    channel.append_data_to_info_data(
        info_data_after, CATEGORY, CHANNEL_NAME, [item], skip_validation=True
    )
    urls = [entry["url"] for entry in info_data_after[CATEGORY][CHANNEL_NAME]]
    assert urls == [URL]

    # A successful result then clears the URL from frozen state.
    mark_url_good(URL, now=expiry)
    assert URL not in frozen._frozen
    assert is_url_frozen(URL, now=expiry) is False


def test_no_network_calls_in_tests(monkeypatch):
    """Guard: a full failure -> recovery cycle never touches the network."""
    def deny_network(*args, **kwargs):
        raise AssertionError("network access attempted during test")

    monkeypatch.setattr(socket.socket, "connect", deny_network)
    monkeypatch.setattr(socket.socket, "connect_ex", deny_network)
    monkeypatch.setattr(socket, "create_connection", deny_network)
    monkeypatch.setattr(socket, "getaddrinfo", deny_network)

    t0 = 3_000_000
    grouped1, captured1, sessions1, calls1 = _run_speed_cycle(
        monkeypatch,
        URL,
        {"speed": 0, "delay": -1, "failure_kind": TRANSIENT},
        t0,
    )

    # Only the fake session was created/used, and it was closed cleanly.
    assert len(sessions1) == 1
    assert sessions1[0].entered and sessions1[0].closed
    assert calls1 and calls1[0]["session"] is sessions1[0]
    # failure_kind from the speed layer must not leak into output items.
    assert "failure_kind" not in grouped1[CATEGORY][CHANNEL_NAME][0]
    assert "failure_kind" not in captured1[0]["item"]
    assert frozen._frozen[URL]["kind"] == TRANSIENT
    assert frozen._frozen[URL]["failures"] == 1

    t1 = t0 + URL_RETRY_DELAYS[0]
    grouped2, captured2, sessions2, calls2 = _run_speed_cycle(
        monkeypatch,
        URL,
        {"speed": 2.0, "delay": 100, "resolution": "1920x1080"},
        t1,
    )

    assert len(sessions2) == 1 and sessions2 is not sessions1
    assert sessions2[0].entered and sessions2[0].closed
    assert calls2 and calls2[0]["session"] is sessions2[0]
    assert URL not in frozen._frozen
    assert is_url_frozen(URL, now=t1) is False
    recovered = grouped2[CATEGORY][CHANNEL_NAME][0]
    assert recovered["url"] == URL
    assert recovered["speed"] == 2.0
    assert "failure_kind" not in recovered
    assert "failure_kind" not in captured2[0]["item"]


def test_speed_failure_kind_cleaned_before_output(monkeypatch):
    """failure_kind is internal to health tracking and never reaches output."""
    t0 = 4_000_000
    for kind, result in (
        (TRANSIENT, {"speed": 0, "delay": -1, "failure_kind": TRANSIENT}),
        (CONTENT, {"speed": 0, "delay": 100, "failure_kind": CONTENT}),
    ):
        url = f"http://10.0.0.2/{kind}.m3u8"
        grouped, captured, sessions, calls = _run_speed_cycle(
            monkeypatch, url, result, t0
        )
        stored = grouped[CATEGORY][CHANNEL_NAME][0]
        assert "failure_kind" not in stored
        assert "failure_kind" not in captured[0]["item"]
        assert frozen._frozen[url]["kind"] == kind
        assert frozen._frozen[url]["failures"] == 1
        assert is_url_frozen(url, now=t0 + 1) is True
