"""Tests for failure-kind classification in speed testing and channel integration."""
import asyncio

import aiohttp
import pytest

import utils.channel as channel
import utils.frozen as frozen
import utils.speed as speed_module
from utils.retry_policy import CONTENT, TRANSIENT


@pytest.fixture(autouse=True)
def reset_state():
    speed_module.cache.clear()
    frozen._frozen.clear()
    channel.status.reset()
    yield
    speed_module.cache.clear()
    frozen._frozen.clear()
    # test_speed() updates the global processing status; restore it so later
    # tests (e.g. result route waiting_tip checks) don't see a stale phase.
    channel.status.reset()


class _FakeSession:
    """Minimal session placeholder so get_result never opens a real client."""

    def __init__(self, exc=None, status=200):
        self.exc = exc
        self.status = status

    def get(self, *args, **kwargs):
        return _FakeRequestCM(self.exc, self.status)


class _FakeRequestCM:
    def __init__(self, exc=None, status=200):
        self.exc = exc
        self.status = status

    async def __aenter__(self):
        if self.exc is not None:
            raise self.exc
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


def _m3u8_headers(url, headers, session, semaphore=None):
    async def fake_headers(*args, **kwargs):
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    return fake_headers


def test_get_result_records_timeout_failure_kind(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        raise asyncio.TimeoutError("timed out")

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    result = asyncio.run(
        speed_module.get_result(
            "http://timeout.test/live.m3u8", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == TRANSIENT
    assert result["delay"] == -1


def test_get_result_records_protocol_failure_kind(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        raise aiohttp.ClientPayloadError("truncated payload")

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    result = asyncio.run(
        speed_module.get_result(
            "http://broken.test/live.m3u8", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == TRANSIENT


def test_direct_download_timeout_propagates_failure_kind(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {}

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        raise asyncio.TimeoutError("connect timeout")

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)

    result = asyncio.run(
        speed_module.get_result("http://x.test/live.ts", {}, None, session=object())
    )

    assert result["failure_kind"] == TRANSIENT
    assert result["delay"] == -1
    assert result["speed"] == 0.0


def test_get_result_records_content_failure_kind_for_empty_playlist(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        return "#EXTM3U\n"

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    result = asyncio.run(
        speed_module.get_result(
            "http://empty.test/live.m3u8", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == CONTENT


def test_get_result_records_content_failure_kind_for_invalid_playlist(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        return "this is not a valid playlist {{{{"

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    result = asyncio.run(
        speed_module.get_result(
            "http://garbage.test/live.m3u8", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == CONTENT


def test_get_result_propagates_content_kind_from_download(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {}

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        return {
            "speed": 0.0,
            "delay": -1,
            "size": 0,
            "time": 0.1,
            "failure_kind": CONTENT,
        }

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)

    result = asyncio.run(
        speed_module.get_result(
            "http://notfound.test/live.ts", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == CONTENT


def test_get_result_clean_download_has_no_failure_kind(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        return {}

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        return {"speed": 1.5, "delay": 120, "size": 1024, "time": 0.5}

    async def fake_probe(url, headers=None, timeout=10):
        return None

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)
    monkeypatch.setattr(speed_module, "probe_url", fake_probe)
    monkeypatch.setattr(speed_module, "_full_probe_enabled", lambda: False)

    result = asyncio.run(
        speed_module.get_result(
            "http://good.test/live.ts", {}, None, filter_resolution=False,
            session=object(),
        )
    )

    assert "failure_kind" not in result
    assert result["speed"] == 1.5
    assert result["delay"] == 120


def test_get_speed_with_download_classifies_transport_and_status_errors():
    timeout_result = asyncio.run(
        speed_module.get_speed_with_download(
            "http://timeout.test/live.ts",
            {},
            _FakeSession(exc=asyncio.TimeoutError("slow")),
            timeout=1,
        )
    )
    assert timeout_result["failure_kind"] == TRANSIENT
    assert timeout_result["delay"] == -1

    status_result = asyncio.run(
        speed_module.get_speed_with_download(
            "http://missing.test/live.ts",
            {},
            _FakeSession(status=404),
            timeout=1,
        )
    )
    assert status_result["failure_kind"] == CONTENT
    assert status_result["delay"] == -1


def test_get_result_propagates_nested_redirect_failure_kind(monkeypatch):
    async def fake_headers(url, headers, session, semaphore=None):
        if url.endswith("start.m3u8"):
            return {"Location": "final.m3u8"}
        return {"Content-Type": "application/vnd.apple.mpegurl"}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        raise asyncio.TimeoutError("timed out after redirect")

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    result = asyncio.run(
        speed_module.get_result(
            "http://redirect.test/start.m3u8", {}, None, session=object()
        )
    )

    assert result["failure_kind"] == TRANSIENT


def test_get_speed_propagates_failure_kind(monkeypatch):
    async def fake_get_result(url, headers, resolution, filter_resolution, timeout,
                              session=None, http_semaphore=None,
                              probe_semaphore=None):
        return {"speed": 0, "delay": -1, "failure_kind": TRANSIENT}

    monkeypatch.setattr(speed_module, "get_result", fake_get_result)

    result = asyncio.run(
        speed_module.get_speed(
            {"url": "http://fail.test/live.m3u8", "resolution": None,
             "ipv_type": "ipv4"},
            headers={},
            probe_semaphore=asyncio.Semaphore(1),
        )
    )

    assert result["failure_kind"] == TRANSIENT


def test_get_speed_outer_exception_sets_failure_kind(monkeypatch):
    async def fake_get_result(*args, **kwargs):
        raise asyncio.TimeoutError("outer timeout")

    monkeypatch.setattr(speed_module, "get_result", fake_get_result)

    result = asyncio.run(
        speed_module.get_speed(
            {"url": "http://outer.test/live.m3u8", "resolution": None,
             "ipv_type": "ipv4"},
            headers={},
            probe_semaphore=asyncio.Semaphore(1),
        )
    )

    assert result["failure_kind"] == TRANSIENT


def test_get_avg_result_does_not_leak_failure_kind():
    avg = speed_module.get_avg_result([
        {"speed": 0, "delay": -1, "failure_kind": TRANSIENT, "resolution": None},
    ])
    assert "failure_kind" not in avg
    assert set(avg) == {
        "speed", "delay", "resolution", "bitrate", "fps",
        "video_codec", "audio_codec",
    }


def test_failure_kind_is_removed_before_aggregator_output():
    url = "http://example.test/live.m3u8"
    info = {"url": url, "id": 1, "origin": "subscribe"}

    merged = channel.apply_speed_result_health(
        info,
        {"speed": 0, "delay": -1, "resolution": None, "failure_kind": TRANSIENT},
        now=10_000,
    )

    assert "failure_kind" not in merged
    assert merged["url"] == url
    assert merged["speed"] == 0
    assert frozen.is_url_frozen(url, now=10_001) is True
    assert frozen._frozen[url]["kind"] == TRANSIENT
    assert frozen._frozen[url]["failures"] == 1


def test_apply_speed_result_health_classifies_implicit_failures():
    url = "http://example.test/live.m3u8"
    info = {"url": url, "id": 1, "origin": "subscribe"}

    merged = channel.apply_speed_result_health(
        info, {"speed": 0, "delay": 120, "resolution": None}, now=20_000
    )
    assert "failure_kind" not in merged
    assert frozen._frozen[url]["kind"] == CONTENT
    assert frozen.is_url_frozen(url, now=20_001) is True


def test_apply_speed_result_health_does_not_freeze_low_resolution():
    url = "http://example.test/low.m3u8"
    info = {"url": url, "id": 1, "origin": "subscribe"}

    merged = channel.apply_speed_result_health(
        info, {"speed": 1.0, "delay": 80, "resolution": "320x180"}, now=30_000
    )
    assert "failure_kind" not in merged
    assert url not in frozen._frozen
    assert frozen.is_url_frozen(url, now=30_001) is False


def test_apply_speed_result_health_success_resets_ladder():
    url = "http://example.test/live.m3u8"
    info = {"url": url, "id": 1, "origin": "subscribe"}

    channel.apply_speed_result_health(
        info, {"speed": 0, "delay": -1, "failure_kind": TRANSIENT}, now=40_000
    )
    assert frozen._frozen[url]["failures"] == 1

    merged = channel.apply_speed_result_health(
        info, {"speed": 2.0, "delay": 60, "resolution": "1920x1080"}, now=41_000
    )
    assert "failure_kind" not in merged
    assert url not in frozen._frozen
    assert frozen.is_url_frozen(url, now=41_001) is False


def test_test_speed_handle_result_strips_failure_kind_and_freezes(monkeypatch):
    """End-to-end through channel.test_speed's handle_result/aggregator path."""
    url = "http://e2e.test/live.m3u8"
    captured = []

    async def fake_get_speed(data, **kwargs):
        return {"speed": 0, "delay": -1, "failure_kind": TRANSIENT}

    async def no_deep_probe(*args, **kwargs):
        return None

    monkeypatch.setattr(channel, "get_speed", fake_get_speed)
    monkeypatch.setattr(channel, "deep_probe_pass", no_deep_probe)

    def on_task_complete(cate, name, item, is_channel_last, is_last, is_valid):
        captured.append(dict(item))

    data = {"News": {"Chan1": [{"url": url, "id": 1, "origin": "subscribe"}]}}
    grouped = asyncio.run(channel.test_speed(data, on_task_complete=on_task_complete))

    stored = grouped["News"]["Chan1"][0]
    assert "failure_kind" not in stored
    assert captured and "failure_kind" not in captured[0]
    assert frozen._frozen[url]["kind"] == TRANSIENT
    assert frozen._frozen[url]["failures"] == 1
    assert frozen.is_url_frozen(url) is True
