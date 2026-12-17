"""Tests for utils.scan.priority (Wave 1: dedup, priority).

Run with the project's working interpreter (local broken certifi shim):
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 python3 -m pytest tests/test_scan_priority.py -q

The module is pure: no config, no network, no files, no clock unless the
caller passes ``now``.
"""
import os
import subprocess
import sys

import pytest

from utils.scan.priority import (
    ChannelRef,
    ScanUnit,
    build_units,
    compute_priority,
    headers_fingerprint,
    normalize_url,
    sort_units,
    staleness_from,
    unit_key,
)

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------------------
# normalize_url
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("http://Example.COM/a", "http://example.com/a"),
        ("  http://example.com/a  ", "http://example.com/a"),
        ("HTTP://EXAMPLE.COM:80/a", "http://example.com/a"),
        ("https://example.com:443/a", "https://example.com/a"),
        ("http://example.com:8080/a", "http://example.com:8080/a"),
        ("https://example.com:80/a", "https://example.com:80/a"),
        ("http://example.com/a$user-agent=Foo", "http://example.com/a"),
        ("http://example.com/a$", "http://example.com/a"),
        ("http://example.com/a#fragment", "http://example.com/a"),
        ("http://example.com/a?b=1#frag", "http://example.com/a?b=1"),
        ("http://User:Pass@Host.COM:80/p", "http://User:Pass@host.com/p"),
        ("http://[::1]:80/a", "http://[::1]/a"),
        ("http://[::1]:8080/a", "http://[::1]:8080/a"),
        ("http://example.com", "http://example.com"),
    ],
)
def test_normalize_url_canonical_forms(raw, expected):
    assert normalize_url(raw) == expected


def test_normalize_url_keeps_query_parameter_semantics():
    assert normalize_url("http://x.com/a?b=1") != normalize_url("http://x.com/a?b=2")
    assert normalize_url("http://x.com/a?b=1") != normalize_url("http://x.com/a")
    assert normalize_url("http://x.com/a?b=1") == normalize_url("http://X.com/a?b=1")


def test_normalize_url_query_order_is_not_reordered():
    # Documented choice: query strings are compared verbatim, not sorted.
    assert normalize_url("http://x.com/a?b=1&c=2") != normalize_url("http://x.com/a?c=2&b=1")


def test_normalize_url_malformed_input_never_raises():
    for raw in (
        "http://[::1",
        "::not a url",
        "not a url at all",
        "http://",
        "/relative/path#frag",
        "",
        "   ",
    ):
        result = normalize_url(raw)
        assert isinstance(result, str)
    assert normalize_url("") == ""
    assert normalize_url("   ") == ""
    assert normalize_url("/relative/path#frag") == "/relative/path"


# ---------------------------------------------------------------------------
# headers_fingerprint / unit_key
# ---------------------------------------------------------------------------

def test_headers_fingerprint_none_and_empty():
    assert headers_fingerprint(None) == ""
    assert headers_fingerprint({}) == ""


def test_headers_fingerprint_case_and_whitespace_insensitive():
    a = headers_fingerprint({"User-Agent": "  Foo  ", "Referer": "http://r"})
    b = headers_fingerprint({"referer": "http://r", "user-agent": "Foo"})
    assert a == b
    assert a != ""


def test_headers_fingerprint_order_insensitive_and_stable():
    one = {"A": "1", "B": "2", "C": "3"}
    two = {"C": "3", "A": "1", "B": "2"}
    assert headers_fingerprint(one) == headers_fingerprint(two)
    assert headers_fingerprint(one) == headers_fingerprint(dict(one))


def test_headers_fingerprint_distinguishes_keys_and_values():
    base = headers_fingerprint({"User-Agent": "Foo"})
    assert base != headers_fingerprint({"User-Agent": "Bar"})
    assert base != headers_fingerprint({"User-Agent": "Foo", "Referer": "x"})
    assert base != headers_fingerprint({"User-Agent": "Foo", "X-Extra": ""})


def test_unit_key_uses_normalized_url_and_fingerprint():
    url = "HTTP://Example.COM:80/a$extra"
    assert unit_key(url) == normalize_url(url)
    assert unit_key(url, None) == normalize_url(url)
    assert unit_key(url, {}) == normalize_url(url)

    with_headers = unit_key(url, {"User-Agent": "Foo"})
    assert with_headers != unit_key(url, None)
    assert headers_fingerprint({"User-Agent": "Foo"}) in with_headers
    # Same input -> same key (names case-insensitive, values trimmed only);
    # different header value (including value case) -> different key.
    assert with_headers == unit_key("http://example.com/a", {"USER-AGENT": " Foo "})
    assert with_headers != unit_key(url, {"User-Agent": "foo"})
    assert with_headers != unit_key(url, {"User-Agent": "Bar"})


# ---------------------------------------------------------------------------
# build_units
# ---------------------------------------------------------------------------

def _ref(url, name="CCTV1", category="央视", headers=None, source="src-a", **kw):
    return ChannelRef(
        category=category,
        name=name,
        url=url,
        headers=headers,
        source=source,
        **kw,
    )


def test_build_units_dedups_same_url_and_headers_across_channels():
    refs = [
        _ref("http://a.com/x", name="CCTV1", source="s1"),
        _ref("HTTP://A.COM:80/x", name="CCTV2", source="s2"),
        _ref("http://a.com/x$suffix", name="CCTV3", source="s3"),
    ]
    units = build_units(refs)
    assert len(units) == 1
    unit = units[0]
    assert unit.url == "http://a.com/x"
    assert unit.source == "s1"
    assert [r.name for r in unit.refs] == ["CCTV1", "CCTV2", "CCTV3"]
    assert unit.unit_key == unit_key("http://a.com/x")


def test_build_units_same_url_different_headers_are_separate_units():
    headers_a = {"User-Agent": "A"}
    headers_b = {"User-Agent": "B"}
    refs = [
        _ref("http://a.com/x", headers=headers_a),
        _ref("http://a.com/x", headers=headers_b),
        _ref("http://a.com/x", headers=None),
    ]
    units = build_units(refs)
    assert len(units) == 3
    assert {u.unit_key for u in units} == {
        unit_key("http://a.com/x", headers_a),
        unit_key("http://a.com/x", headers_b),
        unit_key("http://a.com/x", None),
    }
    by_key = {u.unit_key: u for u in units}
    assert by_key[unit_key("http://a.com/x", headers_a)].headers is headers_a
    assert by_key[unit_key("http://a.com/x", None)].headers is None


def test_build_units_is_sorted_by_priority_desc_then_key():
    refs = [
        _ref("http://b.com/x", channel_priority=0.1),
        _ref("http://a.com/x", channel_priority=0.9),
        _ref("http://c.com/x", channel_priority=0.1),
    ]
    units = build_units(refs)
    assert [u.url for u in units][0] == "http://a.com/x"
    assert [u.unit_key for u in units[1:]] == sorted(u.unit_key for u in units[1:])


def test_build_units_priority_is_max_of_ref_priorities():
    refs = [
        _ref("http://a.com/x", channel_priority=0.2),
        _ref("http://a.com/x", channel_priority=0.8),
    ]
    unit = build_units(refs)[0]
    assert unit.priority == pytest.approx(
        compute_priority(channel_priority=0.8, staleness=0.0)
    )
    # A unit serving a more valuable channel outranks one with only low-value refs.
    better = build_units([_ref("http://b.com/x", channel_priority=0.8)])
    worse = build_units([_ref("http://c.com/x", channel_priority=0.2)])
    assert better[0].priority > worse[0].priority


def test_build_units_uses_staleness_when_now_given():
    fresh = _ref("http://a.com/x", last_result_at=1000.0)
    never = _ref("http://b.com/x", last_result_at=None)
    units = build_units([fresh, never], now=1000.0)
    by_url = {u.url: u for u in units}
    assert by_url["http://b.com/x"].priority > by_url["http://a.com/x"].priority
    assert by_url["http://b.com/x"].priority == pytest.approx(
        compute_priority(staleness=1.0)
    )


def test_build_units_does_not_mutate_input_and_keeps_ref_order():
    refs = [_ref("http://a.com/x", name="n1"), _ref("http://a.com/x", name="n2")]
    snapshot = list(refs)
    units = build_units(refs)
    assert refs == snapshot
    assert [r.name for r in units[0].refs] == ["n1", "n2"]


def test_build_units_empty_input():
    assert build_units([]) == []


def test_build_units_accepts_generator():
    units = build_units(_ref(f"http://a.com/{i}") for i in range(3))
    assert len(units) == 3


# ---------------------------------------------------------------------------
# compute_priority
# ---------------------------------------------------------------------------

def test_compute_priority_monotonic_in_channel_priority():
    values = [compute_priority(channel_priority=v) for v in (0.0, 0.25, 0.5, 1.0)]
    assert values == sorted(values)
    assert values[-1] > values[0]


def test_compute_priority_monotonic_in_known_rank():
    values = [compute_priority(known_rank=v) for v in (0.0, 0.25, 0.5, 1.0)]
    assert values == sorted(values)
    assert values[-1] > values[0]


def test_compute_priority_monotonic_in_staleness():
    values = [compute_priority(staleness=v) for v in (0.0, 0.25, 0.5, 1.0)]
    assert values == sorted(values)
    assert values[-1] > values[0]


def test_compute_priority_monotonic_in_source_yield():
    values = [compute_priority(source_yield=v) for v in (0.0, 0.25, 0.5, 1.0)]
    assert values == sorted(values)
    assert values[-1] > values[0]


def test_compute_priority_decreases_with_attempt_penalty():
    values = [compute_priority(attempt_penalty=v) for v in (0.0, 1.0, 5.0, 100.0)]
    assert values == sorted(values, reverse=True)
    assert values[0] > values[-1]


def test_compute_priority_is_bounded_and_deterministic():
    extreme = compute_priority(
        channel_priority=10.0,
        known_rank=10.0,
        staleness=10.0,
        source_yield=10.0,
        attempt_penalty=0.0,
    )
    assert 0.0 <= extreme <= 1.0
    assert compute_priority(
        channel_priority=-5.0, known_rank=-5.0, staleness=-5.0, source_yield=-5.0
    ) >= 0.0
    assert compute_priority(attempt_penalty=10_000.0) >= 0.0
    assert compute_priority(channel_priority=0.3, staleness=0.4) == compute_priority(
        channel_priority=0.3, staleness=0.4
    )


def test_compute_priority_defaults_are_usable():
    value = compute_priority()
    assert 0.0 <= value <= 1.0


def test_staleness_from_boundaries():
    assert staleness_from(None, now=1000.0, ttl=60.0) == 1.0
    assert staleness_from(1000.0, now=1000.0, ttl=60.0) == 0.0
    assert staleness_from(1000.0, now=1030.0, ttl=60.0) == pytest.approx(0.5)
    assert staleness_from(1000.0, now=1060.0, ttl=60.0) == pytest.approx(1.0)
    assert staleness_from(1000.0, now=1600.0, ttl=60.0) > 1.0
    # Future timestamp (clock skew) never produces a negative staleness.
    assert staleness_from(2000.0, now=1000.0, ttl=60.0) == 0.0
    # Degenerate ttl must not divide by zero.
    assert staleness_from(1000.0, now=1000.0, ttl=0.0) == 0.0
    assert staleness_from(1000.0, now=1001.0, ttl=0.0) == 1.0


# ---------------------------------------------------------------------------
# sort_units
# ---------------------------------------------------------------------------

def _unit(key, priority):
    return ScanUnit(unit_key=key, url=f"http://x/{key}", headers=None, refs=[], priority=priority)


def test_sort_units_priority_desc_then_key_asc():
    units = [_unit("b", 0.5), _unit("a", 0.5), _unit("c", 0.9), _unit("d", 0.1)]
    ordered = sort_units(units)
    assert [u.unit_key for u in ordered] == ["c", "a", "b", "d"]


def test_sort_units_returns_copy_without_mutation():
    units = [_unit("b", 0.5), _unit("a", 0.5)]
    ordered = sort_units(units)
    assert ordered is not units
    assert [u.unit_key for u in units] == ["b", "a"]
    assert [u.priority for u in units] == [0.5, 0.5]


def test_sort_units_accepts_generator():
    ordered = sort_units(_unit(k, 0.1) for k in ("b", "a"))
    assert [u.unit_key for u in ordered] == ["a", "b"]


# ---------------------------------------------------------------------------
# Purity: importing the module must not pull in config / network deps.
# ---------------------------------------------------------------------------

def test_import_is_pure():
    code = (
        "import sys\n"
        "import utils.scan.priority as p\n"
        "assert 'utils.config' not in sys.modules, sorted(m for m in sys.modules if m.startswith('utils'))\n"
        "assert 'aiohttp' not in sys.modules\n"
        "assert 'requests' not in sys.modules\n"
        "print(p.normalize_url('HTTP://Example.COM:80/a'))\n"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [_REPO_ROOT] + ([env["PYTHONPATH"]] if env.get("PYTHONPATH") else [])
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "http://example.com/a"


def test_package_reexports_shared_contracts():
    import utils.scan as scan

    for name in (
        "ErrorClass",
        "ProbeOutcome",
        "Scope",
        "ScanItem",
        "ScopeHealth",
        "SourceHealth",
        "ChannelRef",
    ):
        assert name in scan.__all__
        assert getattr(scan, name) is not None
    from utils.scan.contracts import ErrorClass, ProbeOutcome, Scope, ScanItem, ScopeHealth, SourceHealth
    from utils.scan.priority import ChannelRef

    assert scan.ErrorClass is ErrorClass
    assert scan.ProbeOutcome is ProbeOutcome
    assert scan.Scope is Scope
    assert scan.ScanItem is ScanItem
    assert scan.ScopeHealth is ScopeHealth
    assert scan.SourceHealth is SourceHealth
    assert scan.ChannelRef is ChannelRef
