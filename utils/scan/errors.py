"""Error taxonomy for the scanner subsystem.

Pure classification helpers that turn HTTP statuses, Retry-After headers and
Python/socket/TLS/aiohttp exceptions into :class:`ErrorClass` values.  Nothing
here performs I/O and nothing has side effects; all functions are
deterministic so they are cheap to unit test.

Timeout stage rule
------------------
``classify_exception(exc, stage=...)`` distinguishes connect-phase timeouts
from later-phase ones by inspecting the free-form ``stage`` label:

* stages mentioning ``download``, ``content``, ``segment``, ``playlist`` or
  ``media`` (case-insensitive substring) map ``TimeoutError`` /
  ``asyncio.TimeoutError`` to :attr:`ErrorClass.REQUEST_TIMEOUT`;
* every other stage (``""``, ``connect``, ``dns``, ``headers``, ...) maps them
  to :attr:`ErrorClass.CONNECT_TIMEOUT`.

aiohttp classes are recognised both by real (lazily imported) types and by
class-name duck typing, so tests can pass lightweight fakes without pulling in
aiohttp and callers never pay an import cost.
"""
from __future__ import annotations

import asyncio
import errno
import math
import socket
import ssl
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any

from utils.scan.contracts import ErrorClass

__all__ = [
    "classify_status",
    "parse_retry_after",
    "classify_exception",
]

# Stage markers that mean "we already connected; the timeout happened later".
_LATER_STAGE_MARKERS = (
    "download",
    "content",
    "segment",
    "playlist",
    "media",
)

# Platform aliases for "no such host" DNS errors.
_NXDOMAIN_ERRNOS = {
    code
    for code in (
        getattr(socket, "EAI_NONAME", None),
        getattr(socket, "EAI_NODATA", None),
    )
    if code is not None
}


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Parse an HTTP ``Retry-After`` header value into delay seconds.

    Accepts either a non-negative numeric number of seconds (integer or
    fractional) or an HTTP-date (RFC 7231 / IMF-fixdate and the other formats
    understood by :func:`email.utils.parsedate_to_datetime`).  Dates in the
    past are clamped to ``0.0``; an absent, empty or unparseable value yields
    ``None``.  ``now`` defaults to the current wall clock and exists so tests
    can pin time.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None

    try:
        seconds = float(text)
    except ValueError:
        seconds = None
    if seconds is not None:
        if not math.isfinite(seconds) or seconds < 0:
            return None
        return seconds

    try:
        parsed = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        # HTTP-dates are always GMT; treat naive results as UTC.
        parsed = parsed.replace(tzinfo=timezone.utc)
    try:
        parsed_ts = parsed.timestamp()
    except (OverflowError, OSError, ValueError):
        return None
    reference = time.time() if now is None else now
    try:
        delta = parsed_ts - reference
    except TypeError:
        return None
    if not math.isfinite(delta):
        return None
    return max(0.0, float(delta))


def _header_value(headers: dict[str, Any] | None, name: str) -> Any:
    """Case-insensitive header lookup that tolerates non-dict mappings."""
    if not headers:
        return None
    target = name.lower()
    try:
        items = headers.items()
    except AttributeError:
        return None
    for key, value in items:
        if str(key).lower() == target:
            return value
    return None


def classify_status(
    status: int, headers: dict | None = None
) -> tuple[ErrorClass | None, float | None]:
    """Classify an HTTP status code.

    Returns ``(error_class, retry_after)``:

    * 2xx and 3xx -> ``(None, None)`` (success; redirects are the probe's job
      and a redirect loop is reported separately as ``REDIRECT_LOOP``);
    * 401/403 -> ``HTTP_AUTH``;
    * 404/410 -> ``HTTP_NOT_FOUND``;
    * 429 -> ``HTTP_RATE_LIMIT`` plus the parsed ``Retry-After`` header
      (case-insensitive lookup, numeric seconds or HTTP-date) or ``None``;
    * 500..599 -> ``HTTP_SERVER``;
    * other 4xx (and any remaining non-2xx/3xx status) -> ``HTTP_ERROR``.

    Only 429 inspects the headers.
    """
    code = int(status)
    if 200 <= code < 400:
        return None, None
    if code in (401, 403):
        return ErrorClass.HTTP_AUTH, None
    if code in (404, 410):
        return ErrorClass.HTTP_NOT_FOUND, None
    if code == 429:
        retry_after = parse_retry_after(_header_value(headers, "Retry-After"))
        return ErrorClass.HTTP_RATE_LIMIT, retry_after
    if 500 <= code <= 599:
        return ErrorClass.HTTP_SERVER, None
    return ErrorClass.HTTP_ERROR, None


def _is_later_stage(stage: str) -> bool:
    lowered = (stage or "").lower()
    return any(marker in lowered for marker in _LATER_STAGE_MARKERS)


def _mro_names(exc: BaseException) -> set[str]:
    return {cls.__name__ for cls in type(exc).__mro__}


def _classify_exception(exc: BaseException, stage: str, depth: int) -> ErrorClass:
    # CancelledError inherits BaseException, not Exception: check it first.
    if isinstance(exc, asyncio.CancelledError):
        return ErrorClass.CANCELLED

    names = _mro_names(exc)

    # --- aiohttp (real classes and name-compatible fakes) ----------------
    if "TooManyRedirects" in names:
        return ErrorClass.REDIRECT_LOOP
    if "InvalidURL" in names or "InvalidSchema" in names:
        return ErrorClass.PROTOCOL_ERROR
    if "ClientSSLError" in names:
        return ErrorClass.TLS_ERROR
    if "ClientConnectorError" in names or hasattr(exc, "os_error"):
        os_error = getattr(exc, "os_error", None)
        if isinstance(os_error, BaseException) and depth < 4:
            return _classify_exception(os_error, stage, depth + 1)
        return ErrorClass.UNKNOWN
    if "ClientResponseError" in names:
        status = getattr(exc, "status", None)
        if isinstance(status, int):
            classified, _ = classify_status(status)
            if classified is not None:
                return classified
        return ErrorClass.UNKNOWN
    if "ClientPayloadError" in names:
        return ErrorClass.PROTOCOL_ERROR
    if "ServerDisconnectedError" in names:
        return ErrorClass.CONNECTION_RESET

    # --- timeouts ---------------------------------------------------------
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
        if _is_later_stage(stage):
            return ErrorClass.REQUEST_TIMEOUT
        return ErrorClass.CONNECT_TIMEOUT

    # --- DNS --------------------------------------------------------------
    if isinstance(exc, socket.gaierror):
        if exc.errno in _NXDOMAIN_ERRNOS:
            return ErrorClass.DNS_NXDOMAIN
        return ErrorClass.DNS_TRANSIENT

    # --- connection resets / refusals (before generic OSError) -----------
    if isinstance(exc, ConnectionRefusedError):
        return ErrorClass.CONNECT_REFUSED
    if isinstance(exc, ConnectionResetError):
        return ErrorClass.CONNECTION_RESET

    # --- TLS --------------------------------------------------------------
    if isinstance(exc, ssl.SSLError):
        return ErrorClass.TLS_ERROR

    # --- generic OSError errno mapping ------------------------------------
    if isinstance(exc, OSError):
        code = exc.errno
        if code == errno.ECONNREFUSED:
            return ErrorClass.CONNECT_REFUSED
        if code in (errno.ECONNRESET, errno.EPIPE):
            return ErrorClass.CONNECTION_RESET

    return ErrorClass.UNKNOWN


def classify_exception(exc: BaseException, *, stage: str = "") -> ErrorClass:
    """Classify an exception raised while probing a URL.

    ``stage`` is a free-form label for where the failure happened and only
    affects timeout classification: stages mentioning download/content/
    segment/playlist/media become ``REQUEST_TIMEOUT``; earlier stages become
    ``CONNECT_TIMEOUT``.  See the module docstring for details.
    """
    return _classify_exception(exc, stage, 0)
