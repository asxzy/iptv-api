"""Pure, dependency-free retry policy for source and URL blocking.

Transient failures (timeouts, dropped connections, protocol hiccups) should
not permanently ban a source or stream URL. Instead they use a stepped retry
ladder that caps at the final rung. Clean-but-unusable content (bad playlist,
wrong content type, invalid JSON) is treated as a content failure.

This module intentionally avoids importing requests/aiohttp/m3u8 at import
time; exception classes are identified by their MRO's module and name so any
environment can import ``utils.retry_policy`` cheaply.
"""

TRANSIENT = "transient"
CONTENT = "content"

# Stream URL retry ladder: 5m, 30m, 2h, 6h, 24h (cap).
URL_RETRY_DELAYS = (300, 1800, 7200, 21600, 86400)
# Subscribe/EPG source retry ladder: 1h, 6h, 24h (cap).
SOURCE_RETRY_DELAYS = (3600, 21600, 86400)

# (module, qualname) pairs for classes classified as TRANSIENT.
_TRANSIENT_TYPES = frozenset(
    {
        ("builtins", "TimeoutError"),
        ("builtins", "ConnectionError"),
        ("builtins", "OSError"),
        ("socket", "timeout"),
        ("socket", "TimeoutError"),
        ("asyncio", "TimeoutError"),
        ("asyncio.exceptions", "TimeoutError"),
        ("requests.exceptions", "Timeout"),
        ("requests.exceptions", "ConnectionError"),
        ("aiohttp.client_exceptions", "ClientConnectionError"),
        ("aiohttp.client_exceptions", "ClientPayloadError"),
        ("aiohttp.client_exceptions", "ServerTimeoutError"),
        ("aiohttp.client_exceptions", "ClientOSError"),
    }
)

# (module, qualname) pairs for classes classified as CONTENT.
_CONTENT_TYPES = frozenset(
    {
        ("builtins", "ValueError"),
        ("builtins", "UnicodeDecodeError"),
        ("json.decoder", "JSONDecodeError"),
        ("json", "JSONDecodeError"),
        ("m3u8", "ParseError"),
        ("m3u8.parser", "ParseError"),
        ("requests.exceptions", "HTTPError"),
        ("aiohttp.client_exceptions", "ContentTypeError"),
        ("aiohttp.client_exceptions", "ClientResponseError"),
    }
)


def _classify_single(exc: BaseException) -> str | None:
    """Classify one exception by walking its MRO, most specific class first."""
    for cls in type(exc).__mro__:
        key = (getattr(cls, "__module__", ""), getattr(cls, "__qualname__", ""))
        if key in _CONTENT_TYPES:
            return CONTENT
        if key in _TRANSIENT_TYPES:
            return TRANSIENT
    return None


def _exception_chain(exc: BaseException) -> list[BaseException]:
    """Return the exception chain from outermost to root cause (cycle-safe)."""
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        cause = getattr(current, "__cause__", None)
        if cause is not None:
            current = cause
            continue
        context = getattr(current, "__context__", None)
        if context is not None and not getattr(current, "__suppress_context__", False):
            current = context
            continue
        current = None
    return chain


def classify_exception(exc: BaseException) -> str:
    """Return ``TRANSIENT`` or ``CONTENT`` for an exception.

    Chained exceptions are walked to the root cause so a generic wrapper
    around a timeout/connection error is classified by that root cause.
    Unknown exceptions default to ``TRANSIENT`` so one-off failures retry.
    """
    chain = _exception_chain(exc)
    # Root cause first; fall back outward if the root itself is unrecognised.
    for item in reversed(chain):
        result = _classify_single(item)
        if result is not None:
            return result
    return TRANSIENT


def retry_delay(failures: int, kind: str | None = None, scope: str = "url") -> int:
    """Return the retry delay in seconds for the given failure count.

    ``failures`` is 1-based: the first failure maps to the first rung.
    ``scope == "source"`` selects the source ladder; anything else uses the
    stream URL ladder. Values beyond the ladder cap at its last rung.
    Non-positive failure counts are treated as the first rung.
    """
    ladder = SOURCE_RETRY_DELAYS if scope == "source" else URL_RETRY_DELAYS
    try:
        step = int(failures)
    except (TypeError, ValueError):
        step = 1
    if step < 1:
        step = 1
    index = min(step, len(ladder)) - 1
    return ladder[index]
