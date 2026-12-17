"""Regression tests for subscribe-source auto-recovery.

Root cause fixed here: subscribe sources were permanently commented out of
config/subscribe.txt on transient/template-relative failures with no way back,
so station/source counts only ever dropped. Now disabling is timestamped and
auto-recovers after a cooldown; the user's own comments are never touched.
"""
import datetime
import os
import tempfile

import utils.tools as tools


def _write(tmp, text):
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)


def _read(tmp):
    with open(tmp, "r", encoding="utf-8") as f:
        return f.read()


def test_disable_then_recover_after_cooldown(tmp_path):
    p = str(tmp_path / "subscribe.txt")
    _write(p, "http://a.com/x.m3u\nhttp://b.com/y.m3u\n")
    t0 = datetime.datetime(2026, 7, 14, 12, 0, 0)

    tools.disable_urls_in_file(p, ["http://a.com/x.m3u"], now=t0)
    # a is disabled (commented, marked), b stays active
    active = tools.get_subscribe_entries(p)
    active_urls = [e["url"] for lst in active for e in lst]
    assert "http://a.com/x.m3u" not in active_urls
    assert "http://b.com/y.m3u" in active_urls
    assert tools.count_disabled_urls(p) == 1

    # Before cooldown elapses: still disabled.
    n = tools.reenable_expired_disabled_urls(p, cooldown_hours=24,
                                             now=t0 + datetime.timedelta(hours=12))
    assert n == 0
    active_urls = [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]
    assert "http://a.com/x.m3u" not in active_urls

    # After cooldown: auto-recovered -> active again, retestable.
    n = tools.reenable_expired_disabled_urls(p, cooldown_hours=24,
                                             now=t0 + datetime.timedelta(hours=25))
    assert n == 1
    active_urls = [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]
    assert "http://a.com/x.m3u" in active_urls
    assert tools.count_disabled_urls(p) == 0


def test_user_comments_never_recovered_or_touched(tmp_path):
    p = str(tmp_path / "subscribe.txt")
    _write(p, "# my note\n# http://user-disabled.com/z.m3u\nhttp://a.com/x.m3u\n")
    t0 = datetime.datetime(2026, 7, 14, 12, 0, 0)
    # Long after any cooldown, the user's plain comments must remain commented.
    tools.reenable_expired_disabled_urls(p, cooldown_hours=1,
                                         now=t0 + datetime.timedelta(days=999))
    active_urls = [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]
    assert "http://user-disabled.com/z.m3u" not in active_urls
    assert "# my note" in _read(p)


def test_still_dead_source_refreshes_and_stays_skipped(tmp_path):
    p = str(tmp_path / "subscribe.txt")
    _write(p, "http://dead.com/x.m3u\n")
    t0 = datetime.datetime(2026, 7, 14, 12, 0, 0)
    tools.disable_urls_in_file(p, ["http://dead.com/x.m3u"], now=t0)
    # cooldown elapses -> re-enabled, retested, fails again -> re-disabled with fresh stamp
    tools.reenable_expired_disabled_urls(p, cooldown_hours=24, now=t0 + datetime.timedelta(hours=25))
    t1 = t0 + datetime.timedelta(hours=25)
    tools.disable_urls_in_file(p, ["http://dead.com/x.m3u"], now=t1)
    # fresh stamp -> not immediately re-enabled again
    n = tools.reenable_expired_disabled_urls(p, cooldown_hours=24, now=t1 + datetime.timedelta(hours=1))
    assert n == 0


def test_lookup_retry_timestamp_overrides_cooldown(tmp_path):
    """When a health lookup returns a retry time, it decides re-enablement."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://slow.com/x.m3u"
    _write(p, f"{url}\n")
    t0 = datetime.datetime(2026, 7, 14, 12, 0, 0)
    tools.disable_urls_in_file(p, [url], now=t0)

    # Health says "not until 48h after t0", even though the 24h cooldown elapsed.
    retry_at = int(t0.timestamp()) + 48 * 3600
    lookup = lambda u: retry_at if u == url else None
    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=t0 + datetime.timedelta(hours=25), retry_after_lookup=lookup,
    )
    assert n == 0

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=retry_at, retry_after_lookup=lookup,
    )
    assert n == 1
    active_urls = [e["url"] for lst in tools.get_subscribe_entries(p) for e in lst]
    assert url in active_urls


def test_lookup_none_falls_back_to_marker_cooldown(tmp_path):
    """A lookup returning None for a url falls back to marker timestamp + cooldown."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://nohealth.com/x.m3u"
    _write(p, f"{url}\n")
    t0 = datetime.datetime(2026, 7, 14, 12, 0, 0)
    tools.disable_urls_in_file(p, [url], now=t0)

    called = []
    def lookup(u):
        called.append(u)
        return None

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=t0 + datetime.timedelta(hours=12), retry_after_lookup=lookup,
    )
    assert n == 0
    assert called == [url]

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24, now=t0 + datetime.timedelta(hours=25), retry_after_lookup=lookup,
    )
    assert n == 1


def test_lookup_ignores_plain_user_comments(tmp_path):
    """Lookup callback must never resurrect user comments or plain comments."""
    p = str(tmp_path / "subscribe.txt")
    _write(p, "# my note\n# http://user-disabled.com/z.m3u\n")

    calls = []
    def lookup(u):
        calls.append(u)
        return 0

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=0, now=datetime.datetime(2030, 1, 1), retry_after_lookup=lookup,
    )
    assert n == 0
    assert calls == []
    assert "# my note" in _read(p)
    assert "# http://user-disabled.com/z.m3u" in _read(p)


def test_lookup_recovery_leaves_other_lines_intact(tmp_path):
    """A lookup-driven re-enable touches only the expired marker, leaving the rest intact."""
    p = str(tmp_path / "subscribe.txt")
    url = "http://a.com/x.m3u"
    other = "http://b.com/y.m3u"
    with open(p, "w", encoding="utf-8") as f:
        f.write(f"# my note\n{other}\n# auto-disabled@2026-07-14T12:00:00 {url}\n")

    n = tools.reenable_expired_disabled_urls(
        p, cooldown_hours=24,
        now=datetime.datetime(2026, 7, 15, 13, 0, 0),
        retry_after_lookup=lambda u: int(datetime.datetime(2026, 7, 14, 13, 0, 0).timestamp()),
    )
    assert n == 1
    lines = _read(p).splitlines()
    assert lines == ["# my note", other, url]
