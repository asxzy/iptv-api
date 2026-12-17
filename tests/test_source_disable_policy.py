"""Tests for source auto-disable policy and recovery (Slice 4).

Covers four regressions:
1. The per-source subscribe path disabled sources even with
   ``open_auto_disable_source = False``; the toggle now gates collection.
2. Auto-disabled EPG sources had no re-enable path.
3. Source failures now follow a persistent stepped retry ladder
   (1h -> 6h -> 24h cap) reset on success.
4. "Valid content but no matching template channels" is healthy, not a failure.
"""
import datetime
import xml.etree.ElementTree as ET

import pytest

import utils.constants as constants
import utils.source_health as source_health
import utils.tools as tools


@pytest.fixture(autouse=True)
def _clean_health(monkeypatch):
    source_health.reset()
    # Keep retry sleeps out of the test clocks.
    import utils.retry as retry_mod

    monkeypatch.setattr(retry_mod, "sleep", lambda *_a, **_k: None)
    yield
    source_health.reset()


def _write(path, text):
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def _read(path):
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


T0 = datetime.datetime(2026, 7, 14, 12, 0, 0)


# ---------------------------------------------------------------------------
# 1. toggle gating (main.py helper)
# ---------------------------------------------------------------------------

def test_main_source_disable_respects_toggle_off():
    """open_auto_disable_source=False must not collect (or comment out) a failed source."""
    import main

    disabled = set()
    collected = main.collect_disabled_source(
        disabled, "http://dead.example/x.m3u", "request failed",
        auto_disable_enabled=False, now=T0,
    )

    assert collected is False
    assert disabled == set()
    # No health recording from the collector: the fetch site owns that.
    assert source_health.get_retry_after("http://dead.example/x.m3u") is None


def test_toggle_on_collects_failed_source():
    """With the toggle on, the failed source is collected under the lock."""
    import main

    from threading import Lock

    lock = Lock()
    disabled = set()
    collected = main.collect_disabled_source(
        disabled, "http://dead.example/x.m3u", "request failed",
        lock=lock, auto_disable_enabled=True, now=T0,
    )

    assert collected is True
    assert disabled == {"http://dead.example/x.m3u"}


def test_collect_disabled_source_ignores_empty_url():
    import main

    disabled = set()
    assert main.collect_disabled_source(disabled, "", "x", auto_disable_enabled=True) is False
    assert disabled == set()


# ---------------------------------------------------------------------------
# 2/3. recovery via the source-health ladder
# ---------------------------------------------------------------------------

def test_reenable_uses_source_health_retry_timestamp(tmp_path):
    """The health retry timestamp wins over the marker+cooldown arithmetic."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://slow.example/x.m3u"
    _write(p, f"{url}\n")
    tools.disable_urls_in_file(p, [url], now=T0)

    retry_at = int(T0.timestamp()) + 48 * 3600
    source_health._health[url] = {
        "failures": 3, "kind": "transient",
        "last_failure": int(T0.timestamp()), "retry_after": retry_at,
    }

    # Marker is 25h old (past the 24h cooldown) but the ladder says "not yet".
    later = T0 + datetime.timedelta(hours=25)
    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=later, retry_after_lookup=source_health.get_retry_after,
    )
    assert n == 0
    assert url not in [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]

    # Past the health retry time it is re-enabled even though that is *earlier*
    # than the cooldown-only path would have allowed.
    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=retry_at + 1, retry_after_lookup=source_health.get_retry_after,
    )
    assert n == 1
    assert url in [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]

    # And when the health retry timestamp is EARLIER than the marker+cooldown
    # would allow, the lookup still wins (re-enabled at the health time).
    _write(p, f"{url}\n")
    tools.disable_urls_in_file(p, [url], now=T0)
    source_health._health[url] = {
        "failures": 1, "kind": "transient",
        "last_failure": int(T0.timestamp()), "retry_after": int(T0.timestamp()) + 3600,
    }
    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=T0 + datetime.timedelta(hours=2),
        retry_after_lookup=source_health.get_retry_after,
    )
    assert n == 1


def test_reenable_falls_back_to_cooldown_when_no_health_record(tmp_path):
    """No health entry -> the existing marker+cooldown behaviour is preserved."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://nohealth.example/x.m3u"
    _write(p, f"{url}\n")
    tools.disable_urls_in_file(p, [url], now=T0)

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=T0 + datetime.timedelta(hours=12),
        retry_after_lookup=source_health.get_retry_after,
    )
    assert n == 0

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=T0 + datetime.timedelta(hours=25),
        retry_after_lookup=source_health.get_retry_after,
    )
    assert n == 1


def test_reenable_without_lookup_keeps_cooldown_behavior(tmp_path):
    """Default (no lookup) path is unchanged: marker timestamp + cooldown only."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://plain.example/x.m3u"
    _write(p, f"{url}\n")
    tools.disable_urls_in_file(p, [url], now=T0)

    # A health record must be ignored when no lookup is supplied.
    source_health._health[url] = {
        "failures": 3, "kind": "transient",
        "last_failure": int(T0.timestamp()), "retry_after": int(T0.timestamp()) + 86400 * 9,
    }
    assert tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=T0 + datetime.timedelta(hours=25)) == 1


def test_source_failure_ladder_escalates_then_caps():
    url = "http://dead.example/x.m3u"
    now = 1_000_000

    assert source_health.record_failure(url, now=now) == now + 3600
    assert source_health.record_failure(url, now=now) == now + 6 * 3600
    assert source_health.record_failure(url, now=now) == now + 24 * 3600
    assert source_health.record_failure(url, now=now) == now + 24 * 3600
    assert source_health.record_failure(url, now=now) == now + 24 * 3600

    assert source_health.get_retry_after(url) == now + 24 * 3600
    assert source_health.is_blocked(url, now=now + 10) is True
    assert source_health.is_blocked(url, now=now + 24 * 3600 + 1) is False


def test_source_success_resets_failure_ladder():
    url = "http://flaky.example/x.m3u"
    now = 1_000_000

    source_health.record_failure(url, now=now)
    source_health.record_failure(url, now=now)
    assert source_health.get_failures(url) == 2

    source_health.record_success(url)
    assert source_health.get_retry_after(url) is None
    assert source_health.is_blocked(url, now=now + 10) is False

    # Back to the first rung.
    assert source_health.record_failure(url, now=now) == now + 3600


def test_source_health_persists_round_trip(tmp_path):
    url = "http://dead.example/x.m3u"
    path = str(tmp_path / "data" / "source_health.gz")
    retry_at = source_health.record_failure(url, now=1_000_000)
    source_health.save(path)

    source_health.reset()
    assert source_health.get_retry_after(url) is None

    source_health.load(path)
    assert source_health.get_retry_after(url) == retry_at
    assert source_health.get_failures(url) == 1


# ---------------------------------------------------------------------------
# 2. EPG recovery path
# ---------------------------------------------------------------------------

def test_epg_auto_disabled_source_is_reenabled_after_cooldown(tmp_path, monkeypatch):
    """get_epg must re-enable expired auto-disabled EPG sources before reading them."""
    import asyncio

    from updates.epg import request as epg_request

    url = "http://epg.example/guide.xml"
    epg_path = tmp_path / "epg.txt"
    _write(str(epg_path), f"{url}\n")
    # Freshly disabled (now) so the 24h cooldown has NOT elapsed yet.
    tools.disable_urls_in_file(str(epg_path), [url], now=datetime.datetime.now())
    assert tools.count_disabled_urls(str(epg_path)) == 1

    monkeypatch.setattr(constants, "epg_path", str(epg_path))
    monkeypatch.setattr(constants, "subscribe_disable_cooldown_hours", 24)

    fetched = []

    class _Resp:
        status_code = 200
        content = (
            b"<?xml version='1.0' encoding='UTF-8'?>"
            b"<tv><channel id='c1'><display-name>Chan</display-name></channel></tv>"
        )

        def raise_for_status(self):
            pass

    class _Session:
        def get(self, u, timeout=None, headers=None):
            fetched.append(u)
            return _Resp()

        def close(self):
            pass

    monkeypatch.setattr(epg_request, "Session", lambda: _Session())

    # Not yet expired: the disabled source is not read and nothing is fetched.
    asyncio.run(epg_request.get_epg())
    assert fetched == []
    assert tools.count_disabled_urls(str(epg_path)) == 1

    # Rewrite the marker far into the past so the cooldown has elapsed.
    _write(str(epg_path), f"# auto-disabled@2020-01-01T00:00:00 {url}\n")

    asyncio.run(epg_request.get_epg())
    assert fetched == [url]
    assert url in [e["url"] for lst in tools.get_subscribe_entries(str(epg_path)) for e in lst]
    assert tools.count_disabled_urls(str(epg_path)) == 0


def test_epg_recovery_uses_source_health_ladder(tmp_path, monkeypatch):
    """An EPG source past its marker cooldown but still inside the health ladder
    stays disabled; once the health retry time passes, get_epg re-enables and fetches it."""
    import asyncio

    from updates.epg import request as epg_request

    url = "http://epg.example/guide.xml"
    epg_path = tmp_path / "epg.txt"
    _write(str(epg_path), f"{url}\n")
    # Marker 25h old (past the 24h cooldown), but health says retry in +48h.
    past = datetime.datetime.now() - datetime.timedelta(hours=25)
    tools.disable_urls_in_file(str(epg_path), [url], now=past)
    source_health._health[url] = {
        "failures": 3, "kind": "content",
        "last_failure": int(past.timestamp()),
        "retry_after": int(datetime.datetime.now().timestamp()) + 48 * 3600,
    }
    monkeypatch.setattr(constants, "epg_path", str(epg_path))
    monkeypatch.setattr(constants, "subscribe_disable_cooldown_hours", 24)

    fetched = []

    class _Resp:
        status_code = 200
        content = (
            b"<?xml version='1.0' encoding='UTF-8'?>"
            b"<tv><channel id='c1'><display-name>Chan</display-name></channel></tv>"
        )

        def raise_for_status(self):
            pass

    class _Session:
        def get(self, u, timeout=None, headers=None):
            fetched.append(u)
            return _Resp()

        def close(self):
            pass

    monkeypatch.setattr(epg_request, "Session", lambda: _Session())

    # Health ladder still blocks -> source stays disabled, not fetched.
    asyncio.run(epg_request.get_epg())
    assert fetched == []
    assert tools.count_disabled_urls(str(epg_path)) == 1

    # Simulate the health retry timestamp having passed.
    source_health._health[url]["retry_after"] = int(datetime.datetime.now().timestamp()) - 1
    asyncio.run(epg_request.get_epg())
    assert fetched == [url]
    assert tools.count_disabled_urls(str(epg_path)) == 0


def test_epg_no_match_does_not_disable_healthy_source(tmp_path, monkeypatch):
    """Valid EPG XML whose channels match no template name is HEALTHY."""
    from updates.epg import request as epg_request

    url = "http://epg.example/other.xml"
    epg_path = tmp_path / "epg.txt"
    _write(str(epg_path), f"{url}\n")
    monkeypatch.setattr(constants, "epg_path", str(epg_path))
    monkeypatch.setattr(constants, "subscribe_disable_cooldown_hours", 24)
    monkeypatch.setattr(type(epg_request.config), "open_auto_disable_source",
                        property(lambda self: True), raising=False)

    xml = (
        b"<?xml version='1.0' encoding='UTF-8'?>"
        b"<tv>"
        b"<channel id='other.1'><display-name>Some Unlisted Channel</display-name></channel>"
        b"</tv>"
    )

    class _Resp:
        status_code = 200
        content = xml

        def raise_for_status(self):
            pass

    class _Session:
        def get(self, u, timeout=None, headers=None):
            return _Resp()

        def close(self):
            pass

    monkeypatch.setattr(epg_request, "Session", lambda: _Session())

    import asyncio

    result = asyncio.run(
        epg_request.get_epg(names=["CCTV1"])
    )

    # No disable marker written, source still active, and health is clean.
    assert tools.count_disabled_urls(str(epg_path)) == 0
    assert url in [e["url"] for lst in tools.get_subscribe_entries(str(epg_path)) for e in lst]
    assert source_health.get_retry_after(url) is None
    assert result == {}


def test_epg_invalid_content_records_failure(tmp_path, monkeypatch):
    """Unparseable EPG content is a content failure and disables when enabled."""
    from updates.epg import request as epg_request

    url = "http://epg.example/broken.xml"
    epg_path = tmp_path / "epg.txt"
    _write(str(epg_path), f"{url}\n")
    monkeypatch.setattr(constants, "epg_path", str(epg_path))
    monkeypatch.setattr(constants, "subscribe_disable_cooldown_hours", 24)
    monkeypatch.setattr(type(epg_request.config), "open_auto_disable_source",
                        property(lambda self: True), raising=False)

    class _Resp:
        status_code = 200
        content = b"<tv><channel id='x'><display-name>broken"

        def raise_for_status(self):
            pass

    class _Session:
        def get(self, u, timeout=None, headers=None):
            return _Resp()

        def close(self):
            pass

    monkeypatch.setattr(epg_request, "Session", lambda: _Session())

    import asyncio

    asyncio.run(epg_request.get_epg(names=["CCTV1"]))

    assert source_health.get_failures(url) == 1
    assert tools.count_disabled_urls(str(epg_path)) == 1


# ---------------------------------------------------------------------------
# 4. subscribe no-match / transient failure
# ---------------------------------------------------------------------------

def _run_subscribe_fetch(monkeypatch, content=None, raises=None):
    """Call _fetch_single_subscribe_sync with stubbed network; return (channels, disabled)."""
    from updates.subscribe import request as subscribe_request

    if raises is not None:
        def fake_soup(*args, **kwargs):
            raise raises
    else:
        def fake_soup(*args, **kwargs):
            class _Resp:
                encoding = "utf-8"
                text = content

            return _Resp()

    monkeypatch.setattr(subscribe_request, "get_soup_requests", fake_soup)

    disabled = []

    def mark_disabled(source_url, reason):
        disabled.append((source_url, reason))

    channels = subscribe_request._fetch_single_subscribe_sync(
        "http://src.example/list.txt",
        normalized_names={"cctv1"},
        whitelist=None,
        request_timeout=1,
        open_headers=False,
        open_unmatch_category=False,
        logger=subscribe_request.logger,
        _mode_name="subscribe",
        mark_disabled=mark_disabled,
    )
    return channels, disabled


def test_subscribe_no_match_does_not_disable_source(monkeypatch):
    """Content that matches no template channel is healthy, never disabled."""
    content = "Other Channel,http://cdn.example/other.ts\n"
    channels, disabled = _run_subscribe_fetch(monkeypatch, content=content)

    assert channels == {}
    assert disabled == []
    assert source_health.get_retry_after("http://src.example/list.txt") is None


def test_subscribe_transient_failure_records_health_and_disables_when_enabled(monkeypatch):
    """A request failure records source health and disables (toggle on)."""
    import requests

    _, disabled = _run_subscribe_fetch(monkeypatch, raises=requests.Timeout("boom"))

    url = "http://src.example/list.txt"
    assert source_health.get_failures(url) == 1
    assert source_health.get_retry_after(url) is not None
    assert len(disabled) == 1
    assert disabled[0][0] == url


def test_subscribe_empty_content_records_content_failure(monkeypatch):
    """An empty body is a content failure."""
    _, disabled = _run_subscribe_fetch(monkeypatch, content="")

    url = "http://src.example/list.txt"
    assert source_health.get_failures(url) == 1
    assert (source_health._health[url]["kind"]) == "content"
    assert len(disabled) == 1
