"""TDD tests for structured URL probing and failure classification.

``utils.scan.probe.probe_url_structured`` must return a ``ProbeOutcome`` whose
``error_class`` / ``stage`` / ``retry_after`` / ``quality_flags`` describe what
happened, while ``utils.speed.get_speed`` / ``get_result`` keep their legacy
signatures and return values.

Everything here is offline: a duck-typed fake session stands in for aiohttp's
``ClientSession`` so no socket is ever opened and no test sleeps.
"""
import asyncio
import errno
import inspect
import socket
import ssl
from types import SimpleNamespace
from email.utils import format_datetime
from datetime import datetime, timedelta, timezone

import aiohttp
import pytest

from utils.scan.contracts import ErrorClass
from utils.scan.probe import probe_url_structured


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------

class Headers(dict):
    """Case-insensitive header mapping like aiohttp's CIMultiDict."""

    def __init__(self, data=None):
        super().__init__({str(k).lower(): v for k, v in (data or {}).items()})

    def get(self, key, default=None):
        return super().get(str(key).lower(), default)


class FakeContent:
    def __init__(self, body: bytes = b"", chunks=None, error=None):
        self._body = body
        self._chunks = chunks
        self._error = error

    async def read(self, n=-1):
        if self._error is not None:
            raise self._error
        return self._body if n is None or n < 0 else self._body[:n]

    async def iter_any(self):
        if self._error is not None:
            raise self._error
        if self._chunks is not None:
            for chunk in self._chunks:
                yield chunk
            return
        if self._body:
            yield self._body


class FakeResponse:
    def __init__(self, status=200, headers=None, body=b"", chunks=None,
                 content_error=None, enter_error=None):
        self.status = status
        self.headers = Headers(headers)
        self.charset = "utf-8"
        self.content = FakeContent(body, chunks, content_error)
        self._enter_error = enter_error

    async def __aenter__(self):
        if self._enter_error is not None:
            raise self._enter_error
        return self

    async def __aexit__(self, *exc_info):
        return False


class FakeSession:
    """Routes URL -> FakeResponse | Exception | callable(url, kwargs)."""

    def __init__(self, routes=None, default=None):
        self.routes = dict(routes or {})
        self.default = default
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        route = self.routes.get(url, self.default)
        if route is None:
            raise AssertionError(f"unexpected URL requested: {url}")
        if isinstance(route, BaseException):
            raise route
        if callable(route):
            return route(url, kwargs)
        return route

    head = get


class _Key:
    """Minimal aiohttp ConnectionKey stand-in for connector errors."""

    host = "example.test"
    port = 80
    ssl = None


def connector_error(errno, message="boom"):
    return aiohttp.ClientConnectorError(_Key(), OSError(errno, message))


def cert_error():
    return aiohttp.ClientConnectorCertificateError(
        _Key(), ssl.SSLCertVerificationError(1, "certificate verify failed")
    )


def m3u8_playlist(segments=("seg0.ts", "seg1.ts"), extra=""):
    lines = ["#EXTM3U", "#EXT-X-VERSION:3", "#EXT-X-TARGETDURATION:4"]
    if extra:
        lines.append(extra)
    for seg in segments:
        lines.extend(["#EXTINF:4.0,", seg])
    return "\n".join(lines) + "\n"


def master_playlist(uri="v1/index.m3u8", resolution="1280x720", bandwidth=900000):
    return (
        "#EXTM3U\n"
        f"#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},RESOLUTION={resolution},FRAME-RATE=25.0\n"
        f"{uri}\n"
    )


def config_stub(**overrides):
    values = {
        "open_filter_speed": False,
        "min_speed": 0.0,
        "resolution_speed_map": {},
        "open_filter_resolution": False,
        "min_resolution_value": 0,
        "open_filter_ad": True,
        "speed_test_timeout": 5,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


@pytest.fixture
def scan_config(monkeypatch):
    import utils.scan.probe as probe_module

    stub = config_stub()
    monkeypatch.setattr(probe_module, "config", stub)
    return stub


async def probe(session, url="http://example.test/live.m3u8", **kwargs):
    kwargs.setdefault("timeout", 5)
    return await probe_url_structured(url, headers={}, session=session, **kwargs)


# ---------------------------------------------------------------------------
# 1. HTTP status classification
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,expected",
    [
        (401, ErrorClass.HTTP_AUTH),
        (403, ErrorClass.HTTP_AUTH),
        (404, ErrorClass.HTTP_NOT_FOUND),
        (410, ErrorClass.HTTP_NOT_FOUND),
        (400, ErrorClass.HTTP_ERROR),
        (500, ErrorClass.HTTP_SERVER),
        (503, ErrorClass.HTTP_SERVER),
    ],
)
async def test_http_status_classification(status, expected):
    outcome = await probe(FakeSession(default=FakeResponse(status=status)))

    assert outcome.ok is False
    assert outcome.error_class is expected
    assert outcome.stage == "headers"
    assert outcome.is_health_failure is True
    assert outcome.result.get("speed") in (None, 0, 0.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("header_name", ["Retry-After", "retry-after", "RETRY-AFTER"])
async def test_rate_limit_retry_after_seconds_case_insensitive(header_name):
    session = FakeSession(default=FakeResponse(status=429, headers={header_name: "42"}))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.stage == "headers"
    assert outcome.retry_after == pytest.approx(42.0)


@pytest.mark.asyncio
async def test_rate_limit_retry_after_http_date():
    when = datetime.now(timezone.utc) + timedelta(seconds=120)
    session = FakeSession(default=FakeResponse(
        status=429, headers={"Retry-After": format_datetime(when, usegmt=True)}
    ))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.retry_after is not None
    assert 60 <= outcome.retry_after <= 130


@pytest.mark.asyncio
async def test_rate_limit_without_retry_after_leaves_it_none():
    outcome = await probe(FakeSession(default=FakeResponse(status=429)))

    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.retry_after is None


@pytest.mark.asyncio
async def test_rate_limit_retry_after_http_date_uses_injected_now():
    fixed_now = 1_800_000_000.0
    when = datetime.fromtimestamp(fixed_now + 60, tz=timezone.utc)
    session = FakeSession(default=FakeResponse(
        status=429, headers={"Retry-After": format_datetime(when, usegmt=True)}
    ))
    outcome = await probe(session, now=fixed_now)
    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.retry_after == pytest.approx(60.0)

    # Callable clock variant.
    outcome2 = await probe(session, now=lambda: fixed_now)
    assert outcome2.retry_after == pytest.approx(60.0)

    # A past date clamps to 0.0.
    past = datetime.fromtimestamp(fixed_now - 120, tz=timezone.utc)
    session_past = FakeSession(default=FakeResponse(
        status=429, headers={"Retry-After": format_datetime(past, usegmt=True)}
    ))
    outcome3 = await probe(session_past, now=fixed_now)
    assert outcome3.retry_after == 0.0


@pytest.mark.asyncio
async def test_rate_limit_retry_after_extreme_year_does_not_raise():
    session = FakeSession(default=FakeResponse(
        status=429,
        headers={"Retry-After": "Mon, 01 Jan 999999 00:00:00 GMT"},
    ))
    outcome = await probe(session, now=1_800_000_000.0)
    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.retry_after is None


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["-5", "inf", "-inf", "nan", "1e999", "-1"])
async def test_rate_limit_rejects_non_finite_or_negative_retry_after(value):
    session = FakeSession(default=FakeResponse(
        status=429, headers={"Retry-After": value}
    ))
    outcome = await probe(session)
    assert outcome.error_class is ErrorClass.HTTP_RATE_LIMIT
    assert outcome.retry_after is None


def test_parse_retry_after_contract_and_edges():
    from utils.scan.errors import parse_retry_after

    now = 1_800_000_000.0
    assert parse_retry_after("-5", now=now) is None
    assert parse_retry_after("inf", now=now) is None
    assert parse_retry_after("-inf", now=now) is None
    assert parse_retry_after("nan", now=now) is None
    assert parse_retry_after("not-a-date", now=now) is None
    assert parse_retry_after("0", now=now) == 0.0
    future = datetime.fromtimestamp(now + 60, tz=timezone.utc)
    assert parse_retry_after(format_datetime(future, usegmt=True), now=now) == pytest.approx(60.0)
    # Extreme HTTP-date must not raise.
    assert parse_retry_after("Mon, 01 Jan 999999 00:00:00 GMT", now=now) is None


# ---------------------------------------------------------------------------
# 2. Redirects
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_valid_redirect_is_followed_to_success():
    session = FakeSession({
        "http://example.test/old.m3u8": FakeResponse(
            status=302, headers={"Location": "http://cdn.test/new.m3u8"}
        ),
        "http://cdn.test/new.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://cdn.test/seg0.ts": FakeResponse(body=b"x" * 4096),
        "http://cdn.test/seg1.ts": FakeResponse(body=b"x" * 4096),
    })

    outcome = await probe(session, url="http://example.test/old.m3u8")

    assert outcome.ok is True
    assert outcome.error_class is None
    assert [url for url, _ in session.calls][0] == "http://example.test/old.m3u8"


@pytest.mark.asyncio
async def test_redirect_loop_is_classified():
    session = FakeSession(default=FakeResponse(
        status=301, headers={"Location": "http://example.test/live.m3u8"}
    ))
    outcome = await probe(session)

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.REDIRECT_LOOP
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_redirect_chain_longer_than_limit_is_classified():
    session = FakeSession(default=FakeResponse(
        status=307, headers={"Location": "http://example.test/next.m3u8"}
    ))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.REDIRECT_LOOP
    assert outcome.ok is False


@pytest.mark.asyncio
async def test_redirect_to_a_failing_status_keeps_the_status_class():
    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=302, headers={"Location": "http://cdn.test/gone.m3u8"}
        ),
        "http://cdn.test/gone.m3u8": FakeResponse(status=404),
    })
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.HTTP_NOT_FOUND
    assert outcome.ok is False


# ---------------------------------------------------------------------------
# 3. Transport / DNS / TLS
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_connect_timeout():
    session = FakeSession(default=asyncio.TimeoutError())
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.CONNECT_TIMEOUT
    assert outcome.stage == "headers"
    assert outcome.is_health_failure is True


@pytest.mark.asyncio
async def test_request_timeout_while_reading_playlist():
    session = FakeSession(default=FakeResponse(
        status=200,
        headers={"Content-Type": "application/vnd.apple.mpegurl"},
        content_error=asyncio.TimeoutError(),
    ))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.REQUEST_TIMEOUT
    assert outcome.stage == "playlist"
    assert outcome.ok is False


@pytest.mark.asyncio
async def test_dns_nxdomain():
    session = FakeSession(default=socket.gaierror(socket.EAI_NONAME, "Name or service not known"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.DNS_NXDOMAIN
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_dns_transient():
    session = FakeSession(default=socket.gaierror(socket.EAI_AGAIN, "Temporary failure"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.DNS_TRANSIENT
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_connection_refused():
    session = FakeSession(default=connector_error(errno.ECONNREFUSED, "Connection refused"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.CONNECT_REFUSED
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_connection_refused_from_plain_oserror():
    session = FakeSession(default=ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.CONNECT_REFUSED


@pytest.mark.asyncio
async def test_connection_reset():
    session = FakeSession(default=ConnectionResetError(errno.ECONNRESET, "Connection reset by peer"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.CONNECTION_RESET
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_server_disconnected_is_a_reset():
    session = FakeSession(default=aiohttp.ServerDisconnectedError())
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.CONNECTION_RESET


@pytest.mark.asyncio
async def test_tls_error_from_ssl_exception():
    session = FakeSession(default=ssl.SSLError(1, "handshake failure"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.TLS_ERROR
    assert outcome.stage == "headers"


@pytest.mark.asyncio
async def test_tls_error_from_certificate_connector_error():
    session = FakeSession(default=cert_error())
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.TLS_ERROR
    assert outcome.is_health_failure is True


@pytest.mark.asyncio
async def test_invalid_url_is_a_protocol_error():
    session = FakeSession(default=FakeResponse(status=200))
    outcome = await probe(session, url="not-a-url-at-all")

    assert outcome.error_class is ErrorClass.PROTOCOL_ERROR
    assert outcome.ok is False
    assert session.calls == []


@pytest.mark.asyncio
async def test_unsupported_scheme_is_a_protocol_error():
    session = FakeSession(default=FakeResponse(status=200))
    outcome = await probe(session, url="ftp://example.test/live.m3u8")

    assert outcome.error_class is ErrorClass.PROTOCOL_ERROR
    assert session.calls == []


@pytest.mark.asyncio
async def test_unknown_transport_error():
    session = FakeSession(default=RuntimeError("who knows"))
    outcome = await probe(session)

    assert outcome.error_class is ErrorClass.UNKNOWN
    assert outcome.ok is False


# ---------------------------------------------------------------------------
# 4. Content classification
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_html_body_for_a_playlist_is_invalid_content():
    session = FakeSession(default=FakeResponse(
        status=200,
        headers={"Content-Type": "text/html; charset=utf-8"},
        body=b"<!DOCTYPE html><html><body>Welcome</body></html>",
    ))
    outcome = await probe(session)

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.INVALID_CONTENT
    assert outcome.stage == "playlist"


@pytest.mark.asyncio
async def test_empty_playlist_body():
    session = FakeSession(default=FakeResponse(
        status=200,
        headers={"Content-Type": "application/vnd.apple.mpegurl"},
        body=b"",
    ))
    outcome = await probe(session)

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.EMPTY_PLAYLIST
    assert outcome.stage == "playlist"


@pytest.mark.asyncio
async def test_malformed_playlist():
    session = FakeSession(default=FakeResponse(
        status=200,
        headers={"Content-Type": "application/vnd.apple.mpegurl"},
        body=b"#EXTM3U\n#EXTINF:not-a-number,\nseg0.ts\n",
    ))
    outcome = await probe(session)

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.MALFORMED_PLAYLIST
    assert outcome.stage == "playlist"


@pytest.mark.asyncio
async def test_playlist_without_segments_or_variants():
    session = FakeSession(default=FakeResponse(
        status=200,
        headers={"Content-Type": "application/vnd.apple.mpegurl"},
        body=b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n",
    ))
    outcome = await probe(session)

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.NO_SEGMENTS
    assert outcome.stage == "playlist"


# ---------------------------------------------------------------------------
# 5. Segment failures
# ---------------------------------------------------------------------------

def segment_session(segment_status=200, segment_error=None):
    segment = (
        segment_error if segment_error is not None else FakeResponse(status=segment_status)
    )
    return FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/seg0.ts": segment,
        "http://example.test/seg1.ts": segment,
    })


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,expected",
    [
        (401, ErrorClass.SEGMENT_AUTH),
        (403, ErrorClass.SEGMENT_AUTH),
        (404, ErrorClass.SEGMENT_NOT_FOUND),
        (410, ErrorClass.SEGMENT_NOT_FOUND),
        (500, ErrorClass.SEGMENT_TRANSIENT),
        (503, ErrorClass.SEGMENT_TRANSIENT),
        (418, ErrorClass.SEGMENT_FAILURE),
    ],
)
async def test_segment_status_classification(status, expected):
    outcome = await probe(segment_session(segment_status=status))

    assert outcome.ok is False
    assert outcome.error_class is expected
    assert outcome.stage == "segment"
    assert outcome.is_health_failure is True


@pytest.mark.asyncio
async def test_segment_timeout_is_transient():
    outcome = await probe(segment_session(segment_error=asyncio.TimeoutError()))

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.SEGMENT_TRANSIENT
    assert outcome.stage == "segment"


@pytest.mark.asyncio
async def test_segment_reset_is_transient():
    outcome = await probe(segment_session(segment_error=ConnectionResetError(errno.ECONNRESET, "reset")))

    assert outcome.error_class is ErrorClass.SEGMENT_TRANSIENT
    assert outcome.stage == "segment"


@pytest.mark.asyncio
async def test_failed_segment_download_is_never_reported_as_ok_zero_speed():
    """A dead segment must not masquerade as a live source with speed 0."""
    outcome = await probe(segment_session(segment_status=503))

    assert outcome.ok is False
    assert outcome.error_class is not None
    assert outcome.stage == "segment"


@pytest.mark.asyncio
async def test_direct_download_403_is_classified():
    session = FakeSession(default=FakeResponse(status=403))
    outcome = await probe(session, url="http://example.test/live.ts")

    assert outcome.ok is False
    assert outcome.error_class is ErrorClass.HTTP_AUTH
    assert outcome.stage == "headers"


# ---------------------------------------------------------------------------
# 6. Cancellation propagates
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cancellation_during_transport_propagates():
    started = asyncio.Event()
    never = asyncio.Event()

    class BlockingSession:
        def get(self, url, **kwargs):
            session = self

            class Ctx:
                async def __aenter__(self_inner):
                    started.set()
                    await never.wait()
                    return FakeResponse(status=200)

                async def __aexit__(self_inner, *exc):
                    return False

            session.calls = getattr(session, "calls", []) + [url]
            return Ctx()

        head = get

    task = asyncio.ensure_future(
        probe_url_structured(
            "http://example.test/live.m3u8", headers={}, session=BlockingSession(), timeout=30
        )
    )
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_cancellation_while_waiting_on_http_semaphore_propagates():
    semaphore = asyncio.Semaphore(1)
    await semaphore.acquire()

    task = asyncio.ensure_future(
        probe_url_structured(
            "http://example.test/live.m3u8",
            headers={},
            session=FakeSession(default=FakeResponse(status=200)),
            http_semaphore=semaphore,
            timeout=30,
        )
    )
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    semaphore.release()


@pytest.mark.asyncio
async def test_cancelled_error_from_transport_is_not_an_outcome():
    session = FakeSession(default=asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await probe(session)


@pytest.mark.asyncio
async def test_owned_session_is_created_and_closed():
    import utils.scan.probe as probe_module

    created = []
    closed = []

    class OwnedSession(FakeSession):
        async def close(self):
            closed.append(True)

    def fake_factory(concurrency=1):
        session = OwnedSession(default=FakeResponse(chunks=[b"z" * 65536] * 4))
        created.append(session)
        return session

    original = probe_module.speed.create_speed_test_session
    probe_module.speed.create_speed_test_session = fake_factory
    try:
        outcome = await probe_url_structured(
            "http://example.test/live.ts", {}, timeout=5, session=None
        )
    finally:
        probe_module.speed.create_speed_test_session = original

    assert outcome.ok is True
    assert len(created) == 1
    assert closed == [True]


@pytest.mark.asyncio
async def test_filter_resolution_defaults_to_config(scan_config, monkeypatch):
    import utils.scan.probe as probe_module

    scan_config.open_filter_resolution = True
    scan_config.min_resolution_value = 1920 * 1080
    probed_urls = []

    async def fake_probe_url(url, headers=None, timeout=10):
        probed_urls.append(url)
        return {"resolution": "1280x720", "fps": 25.0}

    monkeypatch.setattr(probe_module, "probe_url", fake_probe_url)

    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist(extra="#EXT-X-VERSION:3").encode(),
        ),
        "http://example.test/seg0.ts": FakeResponse(chunks=[b"q" * 65536] * 4),
        "http://example.test/seg1.ts": FakeResponse(chunks=[b"q" * 65536] * 4),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert probed_urls == ["http://example.test/live.m3u8"]
    assert outcome.result["resolution"] == "1280x720"
    assert ErrorClass.LOW_RESOLUTION in outcome.quality_flags


@pytest.mark.asyncio
async def test_filter_resolution_disabled_skips_probe(scan_config, monkeypatch):
    import utils.scan.probe as probe_module

    scan_config.open_filter_resolution = True
    calls = []

    async def fake_probe_url(url, headers=None, timeout=10):
        calls.append(url)
        return {"resolution": "1280x720"}

    monkeypatch.setattr(probe_module, "probe_url", fake_probe_url)
    session = FakeSession(default=FakeResponse(chunks=[b"q" * 65536] * 4))

    outcome = await probe(session, url="http://example.test/live.ts", filter_resolution=False)

    assert outcome.ok is True
    assert calls == []


# ---------------------------------------------------------------------------
# 7. Success metrics
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_playlist_success_preserves_legacy_metric_keys():
    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/seg0.ts": FakeResponse(chunks=[b"a" * 65536] * 4),
        "http://example.test/seg1.ts": FakeResponse(chunks=[b"b" * 65536] * 4),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert outcome.error_class is None
    assert outcome.quality_flags == ()
    assert outcome.is_health_failure is False
    assert outcome.url == "http://example.test/live.m3u8"
    for key in ("speed", "delay", "resolution"):
        assert key in outcome.result
    assert outcome.result["speed"] > 0
    assert outcome.result["delay"] >= 0


@pytest.mark.asyncio
async def test_master_playlist_success_reports_variant_resolution_and_fps():
    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=master_playlist().encode(),
        ),
        "http://example.test/v1/index.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/v1/seg0.ts": FakeResponse(chunks=[b"c" * 65536] * 4),
        "http://example.test/v1/seg1.ts": FakeResponse(chunks=[b"c" * 65536] * 4),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert outcome.result["resolution"] == "1280x720"
    assert outcome.result["fps"] == pytest.approx(25.0)


@pytest.mark.asyncio
async def test_direct_stream_download_success():
    session = FakeSession(default=FakeResponse(chunks=[b"z" * 65536] * 4))

    outcome = await probe(session, url="http://example.test/live.ts")

    assert outcome.ok is True
    assert outcome.error_class is None
    assert outcome.result["speed"] > 0
    assert outcome.result["delay"] >= 0


@pytest.mark.asyncio
async def test_caller_provided_session_is_not_closed():
    session = FakeSession(default=FakeResponse(chunks=[b"z" * 65536] * 4))
    closed = []
    session.close = lambda: closed.append(True)

    await probe(session, url="http://example.test/live.ts")

    assert closed == []


# ---------------------------------------------------------------------------
# 8. Quality rejections are successes with flags
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_low_speed_is_a_quality_flag_not_a_health_failure(scan_config):
    scan_config.open_filter_speed = True
    scan_config.min_speed = 1e9

    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/seg0.ts": FakeResponse(body=b"s" * 1024),
        "http://example.test/seg1.ts": FakeResponse(body=b"s" * 1024),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert outcome.error_class is None
    assert ErrorClass.LOW_SPEED in outcome.quality_flags
    assert outcome.is_health_failure is False
    assert outcome.result.get("speed") is not None


@pytest.mark.asyncio
async def test_low_speed_uses_the_resolution_speed_map(scan_config):
    scan_config.open_filter_speed = True
    scan_config.min_speed = 0.0001
    scan_config.resolution_speed_map = {"1280x720": 1e9}

    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=master_playlist().encode(),
        ),
        "http://example.test/v1/index.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/v1/seg0.ts": FakeResponse(body=b"s" * 1024),
        "http://example.test/v1/seg1.ts": FakeResponse(body=b"s" * 1024),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert ErrorClass.LOW_SPEED in outcome.quality_flags


@pytest.mark.asyncio
async def test_low_resolution_is_a_quality_flag(scan_config):
    scan_config.open_filter_resolution = True
    scan_config.min_resolution_value = 1920 * 1080

    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=master_playlist(resolution="640x360").encode(),
        ),
        "http://example.test/v1/index.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist().encode(),
        ),
        "http://example.test/v1/seg0.ts": FakeResponse(chunks=[b"q" * 65536] * 4),
        "http://example.test/v1/seg1.ts": FakeResponse(chunks=[b"q" * 65536] * 4),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert outcome.error_class is None
    assert ErrorClass.LOW_RESOLUTION in outcome.quality_flags
    assert outcome.is_health_failure is False
    assert outcome.result.get("resolution") == "640x360"


@pytest.mark.asyncio
async def test_ad_playlist_is_a_quality_flag(scan_config):
    scan_config.open_filter_ad = True

    session = FakeSession({
        "http://example.test/live.m3u8": FakeResponse(
            status=200,
            headers={"Content-Type": "application/vnd.apple.mpegurl"},
            body=m3u8_playlist(segments=("ads/placeholder.ts",)).encode(),
        ),
    })

    outcome = await probe(session)

    assert outcome.ok is True
    assert outcome.error_class is None
    assert ErrorClass.AD_PLACEHOLDER in outcome.quality_flags
    assert outcome.is_health_failure is False


# ---------------------------------------------------------------------------
# 9. Legacy surface unchanged
# ---------------------------------------------------------------------------

def test_legacy_get_speed_and_get_result_signatures():
    import utils.speed as speed_module

    speed_sig = inspect.signature(speed_module.get_speed)
    assert list(speed_sig.parameters) == [
        "data", "headers", "ipv6_proxy", "filter_resolution", "timeout",
        "logger", "callback", "session", "http_semaphore", "probe_semaphore",
    ]

    result_sig = inspect.signature(speed_module.get_result)
    assert list(result_sig.parameters) == [
        "url", "headers", "resolution", "filter_resolution", "timeout",
        "session", "http_semaphore", "probe_semaphore", "redirects_remaining",
    ]


@pytest.mark.asyncio
async def test_legacy_get_result_still_returns_a_plain_dict():
    import utils.speed as speed_module

    session = FakeSession(default=FakeResponse(chunks=[b"z" * 65536] * 4))
    result = await speed_module.get_result(
        "http://example.test/live.ts", {}, None, session=session
    )

    assert isinstance(result, dict)
    assert set(result) >= {"speed", "delay", "resolution"}
    assert result["speed"] > 0
    assert result["delay"] >= 0


@pytest.mark.asyncio
async def test_head_not_allowed_falls_back_to_get_classification():
    """A server rejecting HEAD with 405 must still classify the GET status."""
    class HeadRejectingSession(FakeSession):
        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return FakeResponse(status=200, chunks=[b"z" * 65536] * 4)

        def head(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return FakeResponse(status=405)

    session = HeadRejectingSession()
    outcome = await probe(session, url="http://example.test/live.ts")

    assert outcome.ok is True
    assert outcome.result["speed"] > 0


@pytest.mark.asyncio
async def test_legacy_get_result_reports_zero_speed_for_a_403():
    """Legacy callers keep the swallow-everything contract."""
    import utils.speed as speed_module

    session = FakeSession(default=FakeResponse(status=403))
    result = await speed_module.get_result(
        "http://example.test/live.ts", {}, None, session=session
    )

    assert isinstance(result, dict)
    assert result["speed"] == 0
    assert result["delay"] == -1

