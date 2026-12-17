"""Structured, classified URL probing for the scanner scheduler.

``probe_url_structured`` returns a :class:`~utils.scan.contracts.ProbeOutcome`
that carries the legacy metrics dict plus a failure taxonomy (``ErrorClass``),
the stage that failed, ``Retry-After`` and quality flags.  It reuses the
measurement and metadata-extraction logic from :mod:`utils.speed` (the
detailed helpers there do not swallow transport exceptions) while leaving the
legacy ``get_speed`` / ``get_result`` APIs untouched.

Classification notes:

* HTTP status codes are classified from the response status (401/403, 404/410,
  429 with Retry-After, 5xx, other 4xx).  Redirects are followed by hand up to
  a fixed limit; loops and exhausted chains become ``REDIRECT_LOOP``.
* Transport exceptions are classified by type, never by message text, so
  ``aiohttp`` connector errors are inspected through ``.os_error``.
* Segment download failures are classified with the segment-specific error
  classes (``SEGMENT_AUTH`` / ``SEGMENT_NOT_FOUND`` / ``SEGMENT_TRANSIENT`` /
  ``SEGMENT_FAILURE``) at stage ``segment``.
* Quality rejections (low speed, low resolution, ad placeholder) are reported
  on successful outcomes via ``quality_flags`` so they never count as health
  failures for the breaker policy.
* ``asyncio.CancelledError`` always propagates; it is never turned into a
  failed outcome.
"""
from __future__ import annotations

import asyncio
import errno
import socket
import ssl
import time
from typing import Any, Callable
from urllib.parse import urljoin, urlsplit

import aiohttp
import m3u8

import utils.speed as speed
from utils.config import config
from utils.ffmpeg import probe_url
from utils.scan import errors as _errors
from utils.scan.contracts import ErrorClass, ProbeOutcome
from utils.tools import get_resolution_value

# Maximum number of redirects followed while resolving a URL's headers.
MAX_REDIRECTS = 5

# Content types that may legitimately carry an m3u8 playlist.
_PLAYLIST_CONTENT_TYPES = tuple(speed.m3u8_headers) + (
    "text/plain",
    "application/octet-stream",
)

_PROTOCOL_ERROR_TYPES = tuple(
    cls
    for cls in (
        getattr(aiohttp, "InvalidURL", None),
        getattr(aiohttp, "InvalidSchema", None),
        getattr(aiohttp, "NonHttpUrlClientError", None),
    )
    if isinstance(cls, type)
)


# ---------------------------------------------------------------------------
# Small helpers: headers, URL validation, Retry-After
# ---------------------------------------------------------------------------

def _header(headers: dict | None, name: str, default: Any = None) -> Any:
    """Case-insensitive header lookup over a plain dict."""
    if not headers:
        return default
    wanted = name.lower()
    for key, value in headers.items():
        if str(key).lower() == wanted:
            return value
    return default


def _is_valid_http_url(url: str) -> bool:
    if not isinstance(url, str) or not url.strip():
        return False
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    return parts.scheme.lower() in ("http", "https") and bool(parts.netloc)


def _parse_retry_after(value: Any, *, now: float | None = None) -> float | None:
    """Parse Retry-After via the shared contract in :mod:`utils.scan.errors`."""
    return _errors.parse_retry_after(value, now=now)


# ---------------------------------------------------------------------------
# HTTP status classification
# ---------------------------------------------------------------------------

def _status_error_class(status: int | None) -> ErrorClass:
    if status in (401, 403):
        return ErrorClass.HTTP_AUTH
    if status in (404, 410):
        return ErrorClass.HTTP_NOT_FOUND
    if status == 429:
        return ErrorClass.HTTP_RATE_LIMIT
    if isinstance(status, int) and 500 <= status <= 599:
        return ErrorClass.HTTP_SERVER
    if isinstance(status, int) and 400 <= status <= 499:
        return ErrorClass.HTTP_ERROR
    return ErrorClass.HTTP_ERROR


def _status_failure(
    status: int | None, headers: dict | None, stage: str, *, now: float | None = None
):
    """Return (ErrorClass, stage, retry_after) for a non-200 HTTP status."""
    error_class = _status_error_class(status)
    retry_after = None
    if error_class is ErrorClass.HTTP_RATE_LIMIT:
        retry_after = _parse_retry_after(
            _header(headers, "Retry-After"), now=now
        )
    return error_class, stage, retry_after


def _segment_status_class(status: int | None) -> ErrorClass:
    if status in (401, 403):
        return ErrorClass.SEGMENT_AUTH
    if status in (404, 410):
        return ErrorClass.SEGMENT_NOT_FOUND
    if status == 429 or (isinstance(status, int) and 500 <= status <= 599):
        return ErrorClass.SEGMENT_TRANSIENT
    return ErrorClass.SEGMENT_FAILURE


# ---------------------------------------------------------------------------
# Transport exception classification
# ---------------------------------------------------------------------------

def _is_timeout(exc: BaseException) -> bool:
    return isinstance(exc, (asyncio.TimeoutError, TimeoutError))


def _is_reset(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionResetError, aiohttp.ServerDisconnectedError)):
        return True
    return isinstance(exc, OSError) and getattr(exc, "errno", None) in (
        errno.ECONNRESET,
        errno.EPIPE,
    )


def _classify_exception(exc: BaseException, stage: str) -> tuple[ErrorClass, str]:
    """Map a transport/DNS/TLS exception to an ``ErrorClass`` and stage."""
    if isinstance(exc, asyncio.CancelledError):
        raise exc

    if _is_timeout(exc):
        if stage in ("headers", "connect"):
            return ErrorClass.CONNECT_TIMEOUT, stage
        return ErrorClass.REQUEST_TIMEOUT, stage

    # TLS errors (certificate connector errors subclass ClientSSLError and
    # ClientConnectorError, so check them before the generic connector path).
    if isinstance(exc, (aiohttp.ClientSSLError, ssl.SSLError)):
        return ErrorClass.TLS_ERROR, stage

    if _PROTOCOL_ERROR_TYPES and isinstance(exc, _PROTOCOL_ERROR_TYPES):
        return ErrorClass.PROTOCOL_ERROR, stage

    if isinstance(exc, aiohttp.ClientConnectorError):
        inner = getattr(exc, "os_error", None)
        if inner is not None and inner is not exc:
            inner_class, inner_stage = _classify_exception(inner, stage)
            if inner_class is not ErrorClass.UNKNOWN:
                return inner_class, inner_stage

    if isinstance(exc, socket.gaierror):
        if getattr(exc, "errno", None) == getattr(socket, "EAI_NONAME", object()):
            return ErrorClass.DNS_NXDOMAIN, stage
        return ErrorClass.DNS_TRANSIENT, stage

    if isinstance(exc, ConnectionRefusedError) or (
        isinstance(exc, OSError) and getattr(exc, "errno", None) == errno.ECONNREFUSED
    ):
        return ErrorClass.CONNECT_REFUSED, stage

    if _is_reset(exc):
        if stage == "segment":
            return ErrorClass.SEGMENT_TRANSIENT, stage
        return ErrorClass.CONNECTION_RESET, stage

    if stage == "segment":
        return ErrorClass.SEGMENT_FAILURE, stage
    return ErrorClass.UNKNOWN, stage


def _classify_segment_exception(exc: BaseException) -> ErrorClass:
    """Segment transport failure: timeouts/resets are transient."""
    if isinstance(exc, asyncio.CancelledError):
        raise exc
    if _is_timeout(exc) or _is_reset(exc):
        return ErrorClass.SEGMENT_TRANSIENT
    return ErrorClass.SEGMENT_FAILURE


# ---------------------------------------------------------------------------
# Playlist parsing helpers
# ---------------------------------------------------------------------------

def _expects_playlist(url: str, headers: dict | None) -> bool:
    if ".m3u8" in url.lower():
        return True
    content_type = _header(headers, "Content-Type")
    if not content_type:
        return False
    lower = str(content_type).lower()
    return any(item in lower for item in speed.m3u8_headers)


def _playlist_content_error(content: str | None, headers: dict | None) -> ErrorClass | None:
    if content is None or not content.strip():
        return ErrorClass.EMPTY_PLAYLIST
    stripped = content.lstrip("\ufeff \t\r\n")
    content_type = str(_header(headers, "Content-Type") or "").lower()
    if "html" in content_type or stripped.startswith("<"):
        return ErrorClass.INVALID_CONTENT
    if content_type and not any(item in content_type for item in _PLAYLIST_CONTENT_TYPES):
        if not stripped.upper().startswith("#EXTM3U"):
            return ErrorClass.INVALID_CONTENT
    if not stripped.upper().startswith("#EXTM3U"):
        return ErrorClass.MALFORMED_PLAYLIST
    return None


async def _load_playlist(
    session, url: str, headers: dict, timeout: float, http_semaphore, now=None
):
    """Fetch and parse an m3u8 playlist.

    Returns ``(m3u8_obj, response_info, error)`` where ``error`` is ``None`` or
    a ``(ErrorClass, stage, retry_after)`` tuple.
    """
    try:
        content, info = await speed.get_url_content_detailed(
            url, headers, session, timeout, semaphore=http_semaphore
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        error_class, stage = _classify_exception(exc, "playlist")
        return None, {}, (error_class, stage, None)

    status = info.get("status")
    if status != 200:
        error_class, stage, retry_after = _status_failure(
            status, info.get("headers") or {}, "playlist", now=now
        )
        return None, info, (error_class, stage, retry_after)

    content_error = _playlist_content_error(content, info.get("headers") or {})
    if content_error is not None:
        return None, info, (content_error, "playlist", None)

    try:
        parsed = m3u8.loads(content)
    except asyncio.CancelledError:
        raise
    except Exception:
        return None, info, (ErrorClass.MALFORMED_PLAYLIST, "playlist", None)
    return parsed, info, None


async def _head(session, url: str, headers: dict, timeout: float, http_semaphore):
    async with speed._limit(http_semaphore):
        async with session.head(
            url, headers=headers, timeout=timeout, allow_redirects=False
        ) as response:
            return response.status, dict(response.headers)


# ---------------------------------------------------------------------------
# Outcome builders
# ---------------------------------------------------------------------------

def _success(url: str, info: dict, quality_flags, latency_ms: float | None) -> ProbeOutcome:
    return ProbeOutcome(
        url=url,
        ok=True,
        result=dict(info),
        error_class=None,
        quality_flags=tuple(quality_flags),
        latency_ms=latency_ms,
    )


def _failure(
    url: str,
    error_class: ErrorClass,
    stage: str,
    *,
    result: dict | None = None,
    retry_after: float | None = None,
    latency_ms: float | None = None,
    quality_flags=(),
) -> ProbeOutcome:
    return ProbeOutcome(
        url=url,
        ok=False,
        result=dict(result or {}),
        error_class=error_class,
        stage=stage,
        retry_after=retry_after,
        quality_flags=tuple(quality_flags),
        latency_ms=latency_ms,
    )


def _quality_flags(info: dict, filter_resolution: bool) -> list[ErrorClass]:
    """Evaluate quality rejections on a successful probe result."""
    flags: list[ErrorClass] = []

    speed_value = info.get("speed")
    delay = info.get("delay", -1)
    # Only treat 0 speed as a low-speed rejection when playback actually
    # completed (delay >= 0); an unmeasured (-1) result is not evidence.
    if config.open_filter_speed and speed_value is not None and isinstance(delay, (int, float)) and delay >= 0:
        speed_map = config.resolution_speed_map or {}
        threshold = speed_map.get(info.get("resolution"), config.min_speed)
        try:
            if speed_value < threshold:
                flags.append(ErrorClass.LOW_SPEED)
        except TypeError:
            pass

    resolution = info.get("resolution")
    if filter_resolution and resolution:
        try:
            if get_resolution_value(resolution) < config.min_resolution_value:
                flags.append(ErrorClass.LOW_RESOLUTION)
        except Exception:
            pass
    return flags


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

async def probe_url_structured(
    url: str,
    headers: dict | None = None,
    *,
    timeout: float | None = None,
    session=None,
    http_semaphore=None,
    probe_semaphore=None,
    filter_resolution: bool | None = None,
    now: float | Callable[[], float] | None = None,
) -> ProbeOutcome:
    """Probe ``url`` and return a classified :class:`ProbeOutcome`.

    The outcome carries legacy ``TestResult``-compatible metrics on success and
    an ``ErrorClass``/stage/``retry_after`` on failure.  Quality rejections are
    reported as successful outcomes with ``quality_flags``.

    The caller-provided ``session`` is never closed; when ``session`` is None a
    session is created via ``speed.create_speed_test_session`` and closed
    before returning.  ``asyncio.CancelledError`` always propagates.

    ``now`` optionally sets the reference time for parsing ``Retry-After``
    HTTP-dates: pass a float timestamp or a zero-argument callable.  It
    defaults to the current wall clock.
    """
    started = time.perf_counter()

    def _retry_after_now() -> float | None:
        if now is None:
            return None
        if callable(now):
            return float(now())
        return float(now)

    def elapsed_ms() -> float:
        return round((time.perf_counter() - started) * 1000.0, 2)

    if not _is_valid_http_url(url):
        return _failure(url, ErrorClass.PROTOCOL_ERROR, "headers", latency_ms=elapsed_ms())

    headers = headers or {}
    if timeout is None:
        timeout = config.speed_test_timeout
    effective_filter_resolution = (
        config.open_filter_resolution if filter_resolution is None else bool(filter_resolution)
    )

    owns_session = session is None
    if owns_session:
        session = speed.create_speed_test_session(1)

    info: dict[str, Any] = {"speed": 0.0, "delay": -1, "resolution": None}
    stage = "headers"
    try:
        # 1. HEAD with manual redirect handling / status classification.
        current_url = url
        redirects_remaining = MAX_REDIRECTS
        seen: set[str] = set()
        while True:
            seen.add(current_url)
            try:
                status, response_headers = await _head(
                    session, current_url, headers, timeout, http_semaphore
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_class, exc_stage = _classify_exception(exc, "headers")
                return _failure(
                    url, error_class, exc_stage, result=info, latency_ms=elapsed_ms()
                )

            if isinstance(status, int) and 300 <= status < 400:
                location = _header(response_headers, "Location")
                if not location:
                    return _failure(
                        url, ErrorClass.HTTP_ERROR, "headers",
                        result=info, latency_ms=elapsed_ms(),
                    )
                next_url = urljoin(current_url, str(location))
                redirects_remaining -= 1
                if redirects_remaining < 0 or next_url in seen:
                    return _failure(
                        url, ErrorClass.REDIRECT_LOOP, "headers",
                        result=info, latency_ms=elapsed_ms(),
                    )
                current_url = next_url
                continue

            if status == 200 or status in (405, 501):
                # Some origins reject HEAD; let the GET path below classify
                # the real status (and discover the content type).
                if status != 200:
                    response_headers = {}
                break

            if status != 200:
                error_class, status_stage, retry_after = _status_failure(
                    status, response_headers, "headers", now=_retry_after_now()
                )
                return _failure(
                    url, error_class, status_stage, result=info,
                    retry_after=retry_after, latency_ms=elapsed_ms(),
                )
            break

        # 2. Playlist probing or direct download measurement.
        if _expects_playlist(current_url, response_headers):
            stage = "playlist"
            parsed, _playlist_info, error = await _load_playlist(
                session, current_url, headers, timeout, http_semaphore,
                now=_retry_after_now(),
            )
            if error is not None:
                error_class, error_stage, retry_after = error
                return _failure(
                    url, error_class, error_stage, result=info,
                    retry_after=retry_after, latency_ms=elapsed_ms(),
                )

            playlist_url = current_url
            media_playlist = parsed
            if parsed.playlists:
                best = max(parsed.playlists, key=lambda p: p.stream_info.bandwidth or 0)
                stream_resolution = getattr(best.stream_info, "resolution", None)
                if stream_resolution and len(stream_resolution) == 2:
                    info["resolution"] = f"{stream_resolution[0]}x{stream_resolution[1]}"
                stream_frame_rate = getattr(best.stream_info, "frame_rate", None)
                if stream_frame_rate:
                    info["fps"] = stream_frame_rate
                variant_url = urljoin(current_url, best.uri)
                variant, _variant_info, error = await _load_playlist(
                    session, variant_url, headers, timeout, http_semaphore,
                    now=_retry_after_now(),
                )
                if error is not None:
                    error_class, error_stage, retry_after = error
                    return _failure(
                        url, error_class, error_stage, result=info,
                        retry_after=retry_after, latency_ms=elapsed_ms(),
                    )
                playlist_url = variant_url
                media_playlist = variant

            if config.open_filter_ad and speed.is_ad_playlist(media_playlist, playlist_url):
                # Preserve whatever metadata the playlist gave us; the source
                # is a placeholder/ad loop, so there is nothing to measure.
                return _success(
                    url, info, (ErrorClass.AD_PLACEHOLDER,), elapsed_ms()
                )

            segment_urls: list[str] = []
            duration_by_url: dict[str, float] = {}
            for segment in getattr(media_playlist, "segments", None) or []:
                uri = getattr(segment, "uri", None)
                if not uri:
                    continue
                segment_url = urljoin(playlist_url, uri)
                segment_urls.append(segment_url)
                if getattr(segment, "duration", None):
                    duration_by_url[segment_url] = segment.duration
            if not segment_urls:
                return _failure(
                    url, ErrorClass.NO_SEGMENTS, "playlist",
                    result=info, latency_ms=elapsed_ms(),
                )

            stage = "segment"
            sampled = segment_urls[-(speed.segment_sample_limit + 1):-1]
            if not sampled:
                sampled = segment_urls[-speed.segment_sample_limit:]
            tasks = [
                speed.get_speed_with_download_detailed(
                    segment_url, headers, session, timeout, semaphore=http_semaphore
                )
                for segment_url in sampled
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            measured: list[tuple[str, dict]] = []
            for segment_url, result in zip(sampled, results):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                if isinstance(result, BaseException):
                    error_class = _classify_segment_exception(result)
                    return _failure(
                        url, error_class, "segment", result=info, latency_ms=elapsed_ms()
                    )
                metrics, segment_info = result
                if metrics is None or segment_info.get("status") != 200:
                    error_class = _segment_status_class(segment_info.get("status"))
                    return _failure(
                        url, error_class, "segment", result=info, latency_ms=elapsed_ms()
                    )
                measured.append((segment_url, metrics))

            total_size = sum(metrics.get("size") or 0 for _, metrics in measured)
            total_time = sum(metrics.get("time") or 0 for _, metrics in measured)
            info["speed"] = total_size / total_time / 1024 / 1024 if total_time > 0 else 0.0
            delays = [
                metrics["delay"] for _, metrics in measured
                if isinstance(metrics.get("delay"), (int, float)) and metrics["delay"] >= 0
            ]
            info["delay"] = int(sum(delays) / len(delays)) if delays else -1
            seg_bytes = 0
            seg_duration = 0.0
            for segment_url, metrics in measured:
                if metrics.get("size"):
                    seg_bytes += metrics["size"]
                    duration = duration_by_url.get(segment_url)
                    if duration:
                        seg_duration += duration
            if seg_bytes > 0 and seg_duration > 0:
                info["bitrate"] = seg_bytes * 8 / seg_duration
        else:
            stage = "download"
            try:
                metrics, download_info = await speed.get_speed_with_download_detailed(
                    current_url, headers, session, timeout, semaphore=http_semaphore
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_class, exc_stage = _classify_exception(exc, "download")
                return _failure(
                    url, error_class, exc_stage, result=info, latency_ms=elapsed_ms()
                )
            if metrics is None or download_info.get("status") != 200:
                error_class, status_stage, retry_after = _status_failure(
                    download_info.get("status"), download_info.get("headers") or {},
                    "download", now=_retry_after_now(),
                )
                return _failure(
                    url, error_class, status_stage, result=info,
                    retry_after=retry_after, latency_ms=elapsed_ms(),
                )
            info["speed"] = metrics.get("speed", 0.0)
            info["delay"] = metrics.get("delay", -1)

        # 3. Optional ffprobe enrichment when resolution filtering is enabled.
        if (
            effective_filter_resolution
            and isinstance(info.get("delay"), (int, float))
            and info.get("delay") != -1
            and not info.get("resolution")
        ):
            probed = None
            try:
                async with speed._limit(probe_semaphore):
                    probed = await probe_url(current_url, headers, timeout=timeout)
            except asyncio.CancelledError:
                raise
            except Exception:
                probed = None
            if probed:
                if not info.get("resolution"):
                    info["resolution"] = probed.get("resolution")
                if not info.get("fps"):
                    info["fps"] = probed.get("fps")
                if not info.get("video_codec"):
                    info["video_codec"] = probed.get("video_codec")
                if not info.get("audio_codec"):
                    info["audio_codec"] = probed.get("audio_codec")
                if not info.get("bitrate") and probed.get("bitrate"):
                    info["bitrate"] = probed.get("bitrate")

        flags = _quality_flags(info, effective_filter_resolution)
        return _success(url, info, flags, elapsed_ms())

    except asyncio.CancelledError:
        raise
    except Exception as exc:
        error_class, exc_stage = _classify_exception(exc, stage)
        return _failure(
            url, error_class, exc_stage, result=info, latency_ms=elapsed_ms()
        )
    finally:
        if owns_session:
            await session.close()


__all__ = ["probe_url_structured"]
