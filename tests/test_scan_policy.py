"""TDD tests for scanner error taxonomy (utils.scan.errors) and retry policy
(utils.scan.policy).

Run with the project's working interpreter (local broken certifi shim):
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 python3 -m pytest tests/test_scan_contracts.py tests/test_scan_policy.py -q
"""
from __future__ import annotations

import asyncio
import errno
import socket
import ssl
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest

from utils.scan.contracts import (
    ErrorClass,
    ProbeOutcome,
    Scope,
    is_local_error,
    is_quality_error,
)
from utils.scan.errors import classify_exception, classify_status, parse_retry_after
from utils.scan.policy import (
    POLICY_TABLE,
    backoff_delay,
    policy_for,
    should_promote,
    updates_health,
)


# ---------------------------------------------------------------------------
# classify_status / parse_retry_after
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status", [200, 201, 204, 206, 299])
def test_classify_status_2xx_is_ok(status):
    assert classify_status(status) == (None, None)


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_classify_status_3xx_is_handled_by_probe(status):
    assert classify_status(status) == (None, None)


@pytest.mark.parametrize("status", [401, 403])
def test_classify_status_auth(status):
    assert classify_status(status) == (ErrorClass.HTTP_AUTH, None)


@pytest.mark.parametrize("status", [404, 410])
def test_classify_status_not_found(status):
    assert classify_status(status) == (ErrorClass.HTTP_NOT_FOUND, None)


@pytest.mark.parametrize("status", [500, 502, 503, 504, 599])
def test_classify_status_server_errors(status):
    assert classify_status(status) == (ErrorClass.HTTP_SERVER, None)


@pytest.mark.parametrize("status", [400, 405, 408, 418, 451, 499])
def test_classify_status_other_4xx(status):
    assert classify_status(status) == (ErrorClass.HTTP_ERROR, None)


def test_classify_status_429_numeric_retry_after_case_insensitive():
    assert classify_status(429) == (ErrorClass.HTTP_RATE_LIMIT, None)
    assert classify_status(429, {"Retry-After": "120"}) == (
        ErrorClass.HTTP_RATE_LIMIT,
        120.0,
    )
    assert classify_status(429, {"RETRY-AFTER": "1.5"}) == (
        ErrorClass.HTTP_RATE_LIMIT,
        1.5,
    )
    assert classify_status(429, {"retry-after": "0"}) == (
        ErrorClass.HTTP_RATE_LIMIT,
        0.0,
    )


def test_classify_status_429_http_date_retry_after():
    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    later = format_datetime(now + timedelta(seconds=90))
    earlier = format_datetime(now - timedelta(seconds=30))
    # parse_retry_after uses real wall clock when now is not supplied: build
    # date relative to real now for classify_status.
    real_now = datetime.now(timezone.utc)
    future = format_datetime(real_now + timedelta(seconds=90))
    past = format_datetime(real_now - timedelta(seconds=30))

    cls, delay = classify_status(429, {"Retry-After": future})
    assert cls is ErrorClass.HTTP_RATE_LIMIT
    assert delay is not None and 80.0 <= delay <= 90.0

    cls, delay = classify_status(429, {"retry-after": past})
    assert cls is ErrorClass.HTTP_RATE_LIMIT
    assert delay == 0.0

    assert parse_retry_after(later, now=now.timestamp()) == 90.0
    assert parse_retry_after(earlier, now=now.timestamp()) == 0.0


def test_classify_status_429_invalid_retry_after_is_none():
    for value in ("", "   ", "soon", "-5", "nan", "inf", "not-a-date"):
        assert classify_status(429, {"Retry-After": value}) == (
            ErrorClass.HTTP_RATE_LIMIT,
            None,
        )


def test_parse_retry_after_edge_cases():
    now = 1_700_000_000.0
    assert parse_retry_after(None, now=now) is None
    assert parse_retry_after("", now=now) is None
    assert parse_retry_after("  ", now=now) is None
    assert parse_retry_after("abc", now=now) is None
    assert parse_retry_after("30", now=now) == 30.0
    assert parse_retry_after("30.5", now=now) == 30.5
    assert parse_retry_after("-10", now=now) is None

    future_dt = datetime.fromtimestamp(now + 45, tz=timezone.utc)
    assert parse_retry_after(format_datetime(future_dt), now=now) == 45.0
    past_dt = datetime.fromtimestamp(now - 45, tz=timezone.utc)
    assert parse_retry_after(format_datetime(past_dt), now=now) == 0.0
    assert parse_retry_after(format_datetime(future_dt)) is not None


# ---------------------------------------------------------------------------
# classify_exception
# ---------------------------------------------------------------------------


def test_classify_exception_cancelled_first():
    assert classify_exception(asyncio.CancelledError()) is ErrorClass.CANCELLED
    assert classify_exception(asyncio.CancelledError(), stage="download") is ErrorClass.CANCELLED


@pytest.mark.parametrize("stage", ["", "connect", "CONNECT", "dns", "headers", "handshake"])
def test_classify_exception_timeout_connect_stages(stage):
    assert classify_exception(TimeoutError("timed out"), stage=stage) is ErrorClass.CONNECT_TIMEOUT
    assert classify_exception(asyncio.TimeoutError(), stage=stage) is ErrorClass.CONNECT_TIMEOUT


@pytest.mark.parametrize(
    "stage",
    ["download", "content", "segment", "segments", "playlist", "media", "Download", "SEGMENT"],
)
def test_classify_exception_timeout_later_stages(stage):
    assert classify_exception(TimeoutError("timed out"), stage=stage) is ErrorClass.REQUEST_TIMEOUT
    assert classify_exception(asyncio.TimeoutError(), stage=stage) is ErrorClass.REQUEST_TIMEOUT


def test_classify_exception_dns():
    assert classify_exception(socket.gaierror(socket.EAI_NONAME, "Name or service not known")) is ErrorClass.DNS_NXDOMAIN
    assert classify_exception(socket.gaierror(socket.EAI_AGAIN, "Temporary failure")) is ErrorClass.DNS_TRANSIENT


def test_classify_exception_connect_refused_and_reset():
    assert classify_exception(ConnectionRefusedError(errno.ECONNREFUSED, "refused")) is ErrorClass.CONNECT_REFUSED
    assert classify_exception(OSError(errno.ECONNREFUSED, "refused")) is ErrorClass.CONNECT_REFUSED
    assert classify_exception(ConnectionResetError(errno.ECONNRESET, "reset")) is ErrorClass.CONNECTION_RESET
    assert classify_exception(OSError(errno.ECONNRESET, "reset")) is ErrorClass.CONNECTION_RESET
    assert classify_exception(OSError(errno.EPIPE, "broken pipe")) is ErrorClass.CONNECTION_RESET


def test_classify_exception_tls():
    assert classify_exception(ssl.SSLError("handshake failed")) is ErrorClass.TLS_ERROR
    assert classify_exception(ssl.SSLCertVerificationError("bad cert")) is ErrorClass.TLS_ERROR


def test_classify_exception_unknown():
    assert classify_exception(ValueError("weird")) is ErrorClass.UNKNOWN
    assert classify_exception(RuntimeError("boom"), stage="download") is ErrorClass.UNKNOWN


def test_classify_exception_aiohttp_duck_fakes():
    class TooManyRedirects(Exception):
        pass

    class InvalidURL(Exception):
        pass

    class InvalidSchema(Exception):
        pass

    class ClientResponseError(Exception):
        def __init__(self, status):
            self.status = status
            super().__init__(f"HTTP {status}")

    class ClientSSLError(Exception):
        pass

    class ClientConnectorError(Exception):
        def __init__(self, os_error):
            self.os_error = os_error

    class ClientPayloadError(Exception):
        pass

    class ServerDisconnectedError(Exception):
        pass

    assert classify_exception(TooManyRedirects()) is ErrorClass.REDIRECT_LOOP
    assert classify_exception(InvalidURL()) is ErrorClass.PROTOCOL_ERROR
    assert classify_exception(InvalidSchema()) is ErrorClass.PROTOCOL_ERROR
    assert classify_exception(ClientResponseError(401)) is ErrorClass.HTTP_AUTH
    assert classify_exception(ClientResponseError(404)) is ErrorClass.HTTP_NOT_FOUND
    assert classify_exception(ClientResponseError(429)) is ErrorClass.HTTP_RATE_LIMIT
    assert classify_exception(ClientResponseError(503)) is ErrorClass.HTTP_SERVER
    assert classify_exception(ClientResponseError(418)) is ErrorClass.HTTP_ERROR
    assert classify_exception(ClientSSLError()) is ErrorClass.TLS_ERROR
    assert classify_exception(ClientPayloadError()) is ErrorClass.PROTOCOL_ERROR
    assert classify_exception(ServerDisconnectedError()) is ErrorClass.CONNECTION_RESET
    assert classify_exception(ClientConnectorError(socket.gaierror(socket.EAI_NONAME, "nx"))) is ErrorClass.DNS_NXDOMAIN
    assert classify_exception(ClientConnectorError(socket.gaierror(socket.EAI_AGAIN, "tmp"))) is ErrorClass.DNS_TRANSIENT
    assert classify_exception(ClientConnectorError(ConnectionRefusedError())) is ErrorClass.CONNECT_REFUSED
    assert classify_exception(ClientConnectorError(ConnectionResetError())) is ErrorClass.CONNECTION_RESET
    assert classify_exception(ClientConnectorError(ssl.SSLError("tls"))) is ErrorClass.TLS_ERROR
    assert classify_exception(ClientConnectorError(ValueError("odd"))) is ErrorClass.UNKNOWN


def test_classify_exception_real_aiohttp_classes():
    import aiohttp

    assert classify_exception(aiohttp.InvalidURL("not a url")) is ErrorClass.PROTOCOL_ERROR
    assert classify_exception(aiohttp.ClientPayloadError("bad payload")) is ErrorClass.PROTOCOL_ERROR
    assert classify_exception(aiohttp.ServerDisconnectedError()) is ErrorClass.CONNECTION_RESET
    assert classify_exception(aiohttp.ClientConnectorError(None, ConnectionRefusedError(errno.ECONNREFUSED, "refused"))) is ErrorClass.CONNECT_REFUSED
    assert classify_exception(aiohttp.ClientConnectorError(None, socket.gaierror(socket.EAI_NONAME, "nx"))) is ErrorClass.DNS_NXDOMAIN
    assert classify_exception(aiohttp.ConnectionTimeoutError()) is ErrorClass.CONNECT_TIMEOUT
    assert classify_exception(aiohttp.ConnectionTimeoutError(), stage="download") is ErrorClass.REQUEST_TIMEOUT
    assert classify_exception(aiohttp.ServerTimeoutError(), stage="download") is ErrorClass.REQUEST_TIMEOUT


def test_parse_retry_after_http_date_without_timezone_is_utc():
    # Simulate a naive parsedate result to ensure we treat it as UTC.
    import utils.scan.errors as errors_mod

    original = errors_mod.parsedate_to_datetime
    try:
        errors_mod.parsedate_to_datetime = lambda _text: datetime(2026, 1, 1, 12, 0, 30)
        now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp()
        assert parse_retry_after("Thu, 01 Jan 2026 12:00:30", now=now) == 30.0
    finally:
        errors_mod.parsedate_to_datetime = original


# ---------------------------------------------------------------------------
# POLICY_TABLE / policy_for
# ---------------------------------------------------------------------------


def test_policy_table_covers_every_error_class():
    assert set(POLICY_TABLE.keys()) == set(ErrorClass)
    for ec in ErrorClass:
        policy = POLICY_TABLE[ec]
        assert policy.error_class is ec
        assert isinstance(policy.scope, Scope)
        assert isinstance(policy.retryable, bool)
        assert policy.base_backoff >= 0.0
        assert policy.max_backoff >= 0.0
        if is_quality_error(ec) or is_local_error(ec):
            assert policy.base_backoff == 0.0
            assert policy.max_backoff == 0.0
            assert policy.escalate_scope is None
        else:
            assert policy.base_backoff > 0.0
            assert policy.max_backoff >= policy.base_backoff
            assert policy.retryable is True
        # Serialization contract still holds for every table entry.
        assert policy.to_dict()["error_class"] == ec.value


def test_policy_for_resolves_enum_and_string_and_unknown():
    for ec in ErrorClass:
        assert policy_for(ec) is POLICY_TABLE[ec]
        assert policy_for(ec.value) is POLICY_TABLE[ec]
    assert policy_for("no-such-error-class") is POLICY_TABLE[ErrorClass.UNKNOWN]
    assert policy_for("bogus") is POLICY_TABLE[ErrorClass.UNKNOWN]


# ---------------------------------------------------------------------------
# updates_health
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "outcome",
    [
        ProbeOutcome(url="http://x/a", ok=True),
        ProbeOutcome(url="http://x/a", ok=False, error_class=None),
        ProbeOutcome(url="http://x/a", ok=True, error_class=ErrorClass.CONNECT_TIMEOUT),
        ProbeOutcome(url="http://x/a", ok=True, quality_flags=(ErrorClass.LOW_SPEED,)),
        ProbeOutcome(url="http://x/a", ok=True, error_class=ErrorClass.LOW_RESOLUTION),
        ProbeOutcome(url="http://x/a", ok=False, error_class=ErrorClass.LOW_SPEED),
        ProbeOutcome(url="http://x/a", ok=False, error_class=ErrorClass.LOW_RESOLUTION),
        ProbeOutcome(url="http://x/a", ok=False, error_class=ErrorClass.AD_PLACEHOLDER),
        ProbeOutcome(url="http://x/a", ok=False, error_class=ErrorClass.LOCAL_TIMEOUT),
        ProbeOutcome(url="http://x/a", ok=False, error_class=ErrorClass.CANCELLED),
    ],
)
def test_updates_health_false_for_ok_quality_and_local(outcome):
    assert updates_health(outcome) is False


@pytest.mark.parametrize(
    "ec",
    [
        ErrorClass.DNS_NXDOMAIN,
        ErrorClass.CONNECT_TIMEOUT,
        ErrorClass.CONNECT_REFUSED,
        ErrorClass.TLS_ERROR,
        ErrorClass.HTTP_AUTH,
        ErrorClass.HTTP_NOT_FOUND,
        ErrorClass.HTTP_RATE_LIMIT,
        ErrorClass.HTTP_SERVER,
        ErrorClass.REDIRECT_LOOP,
        ErrorClass.INVALID_CONTENT,
        ErrorClass.EMPTY_PLAYLIST,
        ErrorClass.NO_SEGMENTS,
        ErrorClass.SEGMENT_TRANSIENT,
        ErrorClass.UNKNOWN,
    ],
)
def test_updates_health_true_for_remote_failures(ec):
    outcome = ProbeOutcome(url="http://x/a", ok=False, error_class=ec)
    assert updates_health(outcome) is True


# ---------------------------------------------------------------------------
# should_promote
# ---------------------------------------------------------------------------

IMMEDIATE_HOST_ERRORS = [
    ErrorClass.DNS_NXDOMAIN,
    ErrorClass.DNS_TRANSIENT,
    ErrorClass.CONNECT_REFUSED,
    ErrorClass.TLS_ERROR,
    ErrorClass.HTTP_RATE_LIMIT,
]

MULTI_URL_HOST_ERRORS = [
    ErrorClass.CONNECT_TIMEOUT,
    ErrorClass.CONNECTION_RESET,
    ErrorClass.REQUEST_TIMEOUT,
    ErrorClass.HTTP_AUTH,
    ErrorClass.HTTP_NOT_FOUND,
    ErrorClass.INVALID_CONTENT,
    ErrorClass.EMPTY_PLAYLIST,
    ErrorClass.MALFORMED_PLAYLIST,
    ErrorClass.NO_SEGMENTS,
    ErrorClass.REDIRECT_LOOP,
    ErrorClass.SEGMENT_AUTH,
    ErrorClass.SEGMENT_NOT_FOUND,
    ErrorClass.SEGMENT_TRANSIENT,
    ErrorClass.SEGMENT_FAILURE,
    ErrorClass.HTTP_SERVER,
    ErrorClass.HTTP_ERROR,
    ErrorClass.PROTOCOL_ERROR,
]

QUALITY_AND_LOCAL_ERRORS = [
    ErrorClass.LOW_SPEED,
    ErrorClass.LOW_RESOLUTION,
    ErrorClass.AD_PLACEHOLDER,
    ErrorClass.LOCAL_TIMEOUT,
    ErrorClass.CANCELLED,
]


@pytest.mark.parametrize("ec", IMMEDIATE_HOST_ERRORS)
def test_immediate_host_promotion_from_single_url(ec):
    policy = policy_for(ec)
    assert policy.escalate_scope is Scope.HOST
    assert policy.promote_on_single is True
    assert should_promote(ec, distinct_urls=1) is Scope.HOST
    assert should_promote(ec.value, distinct_urls=5) is Scope.HOST


@pytest.mark.parametrize("ec", MULTI_URL_HOST_ERRORS)
def test_multi_url_host_promotion_never_single(ec):
    policy = policy_for(ec)
    assert policy.escalate_scope is Scope.HOST
    assert policy.promote_on_single is False
    assert policy.escalate_after >= 2
    assert should_promote(ec, distinct_urls=1) is None
    assert should_promote(ec, distinct_urls=0) is None
    assert should_promote(ec, distinct_urls=policy.escalate_after) is Scope.HOST
    assert should_promote(ec, distinct_urls=policy.escalate_after + 3) is Scope.HOST


def test_single_dead_url_content_errors_do_not_promote_host():
    for ec in (
        ErrorClass.HTTP_AUTH,
        ErrorClass.HTTP_NOT_FOUND,
        ErrorClass.INVALID_CONTENT,
        ErrorClass.EMPTY_PLAYLIST,
        ErrorClass.MALFORMED_PLAYLIST,
        ErrorClass.NO_SEGMENTS,
        ErrorClass.REDIRECT_LOOP,
    ):
        assert should_promote(ec, distinct_urls=1) is None


@pytest.mark.parametrize("ec", QUALITY_AND_LOCAL_ERRORS)
def test_quality_and_local_never_promote(ec):
    assert should_promote(ec, distinct_urls=1) is None
    assert should_promote(ec, distinct_urls=1000) is None
    policy = policy_for(ec)
    assert policy.escalate_scope is None


def test_http_rate_limit_is_host_scoped_and_respects_retry_after():
    policy = policy_for(ErrorClass.HTTP_RATE_LIMIT)
    assert policy.scope is Scope.HOST
    assert policy.respect_retry_after is True
    assert policy.promote_on_single is True


def test_ip_scope_supported_for_transport_evidence_only():
    assert Scope.IP.value == "ip"
    # All policies are host/url scoped by default; IP is never automatic.
    for ec in ErrorClass:
        policy = policy_for(ec)
        assert policy.scope is not Scope.IP
        assert policy.escalate_scope is not Scope.IP
    # Caller-supplied IP evidence promotes transport failures, not content ones.
    assert should_promote(ErrorClass.CONNECT_TIMEOUT, distinct_urls=2, scope=Scope.IP) is Scope.IP
    assert should_promote(ErrorClass.DNS_NXDOMAIN, distinct_urls=1, scope=Scope.IP) is Scope.IP
    assert should_promote(ErrorClass.CONNECT_TIMEOUT, distinct_urls=1, scope=Scope.IP) is None
    assert should_promote(ErrorClass.HTTP_NOT_FOUND, distinct_urls=5, scope=Scope.IP) is None
    assert should_promote(ErrorClass.LOW_SPEED, distinct_urls=5, scope=Scope.IP) is None


# ---------------------------------------------------------------------------
# backoff_delay
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "ec",
    QUALITY_AND_LOCAL_ERRORS,
)
def test_backoff_zero_for_quality_and_local(ec):
    assert backoff_delay(ec, 1, scope=Scope.URL, key="u") == 0.0
    assert backoff_delay(ec, 10, scope=Scope.HOST, key="h", retry_after=30.0) == 0.0


def test_backoff_exponential_with_deterministic_jitter():
    ec = ErrorClass.CONNECT_TIMEOUT
    policy = policy_for(ec)
    a = backoff_delay(ec, 1, scope=Scope.URL, key="http://x/a")
    b = backoff_delay(ec, 1, scope=Scope.URL, key="http://x/a")
    assert a == b  # deterministic across calls
    assert 0.75 * policy.base_backoff <= a <= policy.base_backoff

    # Same seed inputs, different error class: jitter is derived only from
    # (scope.value, key, failures), so the scaling factor matches.
    c = backoff_delay(ErrorClass.TLS_ERROR, 1, scope=Scope.URL, key="http://x/a")
    assert c / policy_for(ErrorClass.TLS_ERROR).base_backoff == pytest.approx(
        a / policy.base_backoff
    )

    # Different key changes the deterministic jitter (overwhelmingly likely).
    d = backoff_delay(ec, 1, scope=Scope.URL, key="http://x/b")
    assert a != d

    # Exponential growth: raw = base * 2 ** (failures - 1) times jitter in
    # [0.75, 1.0].  Jitter depends on failures, so compare bounds per step.
    f1 = backoff_delay(ec, 1, scope=Scope.URL, key="k")
    f2 = backoff_delay(ec, 2, scope=Scope.URL, key="k")
    f3 = backoff_delay(ec, 3, scope=Scope.URL, key="k")
    assert 0.75 * policy.base_backoff <= f1 <= policy.base_backoff
    assert 0.75 * policy.base_backoff * 2 <= f2 <= policy.base_backoff * 2
    assert 0.75 * policy.base_backoff * 4 <= f3 <= policy.base_backoff * 4
    assert f2 > f1 and f3 > f2


def test_backoff_failures_non_positive_treated_as_one():
    ec = ErrorClass.HTTP_SERVER
    one = backoff_delay(ec, 1, scope=Scope.HOST, key="h")
    assert backoff_delay(ec, 0, scope=Scope.HOST, key="h") == one
    assert backoff_delay(ec, -5, scope=Scope.HOST, key="h") == one


def test_backoff_capped_at_max_backoff():
    ec = ErrorClass.CONNECT_TIMEOUT
    policy = policy_for(ec)
    huge = backoff_delay(ec, 100, scope=Scope.URL, key="http://x/a")
    assert huge <= policy.max_backoff
    assert huge >= 0.75 * policy.max_backoff
    assert (
        backoff_delay(ec, 1000, scope=Scope.URL, key="http://x/a") <= policy.max_backoff
    )


def test_backoff_scope_accepts_string_and_enum_equivalently():
    ec = ErrorClass.CONNECT_TIMEOUT
    assert backoff_delay(ec, 2, scope=Scope.HOST, key="h") == backoff_delay(
        ec, 2, scope="host", key="h"
    )


def test_backoff_respects_retry_after_only_when_policy_enables_it():
    ec = ErrorClass.HTTP_RATE_LIMIT
    policy = policy_for(ec)
    assert backoff_delay(ec, 1, scope=Scope.HOST, key="h", retry_after=7.0) == 7.0
    assert backoff_delay(ec, 1, scope=Scope.HOST, key="h", retry_after=0.0) == 0.0
    # Negative is clamped to 0; huge is clamped to max_backoff.
    assert backoff_delay(ec, 1, scope=Scope.HOST, key="h", retry_after=-10.0) == 0.0
    assert (
        backoff_delay(ec, 1, scope=Scope.HOST, key="h", retry_after=policy.max_backoff * 10)
        == policy.max_backoff
    )
    # None falls back to normal exponential backoff.
    normal = backoff_delay(ec, 1, scope=Scope.HOST, key="h")
    assert normal > 0.0
    assert backoff_delay(ec, 1, scope=Scope.HOST, key="h", retry_after=None) == normal

    # Policies without respect_retry_after ignore retry_after entirely.
    other = ErrorClass.CONNECT_TIMEOUT
    assert policy_for(other).respect_retry_after is False
    ignored = backoff_delay(other, 1, scope=Scope.URL, key="u", retry_after=999.0)
    assert ignored == backoff_delay(other, 1, scope=Scope.URL, key="u")


def test_backoff_accepts_now_and_unknown_string_class():
    ec = ErrorClass.CONNECT_TIMEOUT
    a = backoff_delay(ec, 2, scope=Scope.URL, key="u", now=1_000.0)
    b = backoff_delay(ec, 2, scope=Scope.URL, key="u", now=9_999.0)
    assert a == b
    # Unknown string resolves to UNKNOWN policy and still returns a valid delay.
    d = backoff_delay("something-unknown", 1, scope=Scope.URL, key="u")
    unknown_policy = policy_for(ErrorClass.UNKNOWN)
    assert 0.75 * unknown_policy.base_backoff <= d <= unknown_policy.max_backoff


def test_backoff_configured_bounds_floor_and_cap():
    ec = ErrorClass.CONNECT_TIMEOUT
    for failures in (1, 2, 5, 50):
        delay = backoff_delay(
            ec, failures, scope=Scope.HOST, key="h", base_backoff=5.0, max_backoff=10.0
        )
        assert 0.0 < delay <= 10.0
        assert delay >= 0.75 * 5.0 or delay == 10.0
        assert delay >= 5.0 * 0.75
    # Bounded by the cap even at huge failure counts.
    capped = backoff_delay(
        ec, 1000, scope=Scope.HOST, key="h", base_backoff=5.0, max_backoff=10.0
    )
    assert 7.5 <= capped <= 10.0

    # 0 / None / 0 keeps today's exact table result.
    baseline = backoff_delay(ec, 2, scope=Scope.URL, key="u")
    assert backoff_delay(ec, 2, scope=Scope.URL, key="u", base_backoff=0, max_backoff=0) == baseline
    assert backoff_delay(ec, 2, scope=Scope.URL, key="u", base_backoff=None, max_backoff=None) == baseline

    # A base override only acts as a floor (never lowers the table base).
    floor_only = backoff_delay(ec, 1, scope=Scope.URL, key="u", base_backoff=0.001)
    assert floor_only == backoff_delay(ec, 1, scope=Scope.URL, key="u")

    # Quality/local still return 0.0 even with bounds configured.
    assert backoff_delay(
        ErrorClass.LOW_SPEED, 1, scope=Scope.URL, key="u", base_backoff=5.0, max_backoff=10.0
    ) == 0.0
    assert backoff_delay(
        ErrorClass.LOCAL_TIMEOUT, 1, scope=Scope.URL, key="u", base_backoff=5.0, max_backoff=10.0
    ) == 0.0


def test_backoff_retry_after_respects_configured_cap():
    ec = ErrorClass.HTTP_RATE_LIMIT
    assert backoff_delay(
        ec, 1, scope=Scope.HOST, key="h", retry_after=120.0, base_backoff=5.0, max_backoff=30.0
    ) == 30.0
    assert backoff_delay(
        ec, 1, scope=Scope.HOST, key="h", retry_after=12.0, base_backoff=5.0, max_backoff=30.0
    ) == 12.0
    # With no bounds the policy max_backoff (1 hour) applies as before.
    assert backoff_delay(
        ec, 1, scope=Scope.HOST, key="h", retry_after=999_999.0
    ) == policy_for(ec).max_backoff
