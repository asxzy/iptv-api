"""Streaming subscribe-source discovery.

Wave 1b of the scanner work: decouple *fetching/parsing* a subscribe source
from speed testing so a central scheduler can start scanning discovered URLs
while other sources are still arriving.

Public API
----------
``FetchedEntry`` / ``SourceFetchOutcome``
    Frozen, serialisable records.  An outcome is one source's fetch result:
    either ``ok=True`` with zero or more entries, or ``ok=False`` with a
    classified ``error_class`` (a ``utils.scan.contracts.ErrorClass`` value
    string) and a human readable ``error``.

``fetch_source_entries(...)``
    Fetch + parse ONE source and return a ``SourceFetchOutcome``.  Never
    raises for fetch/parse problems (cancellation still propagates) and never
    runs speed tests or blacklist filtering.

``stream_source_entries(...)``
    Bounded-concurrency async iterator over many sources, yielding each
    outcome as soon as it completes.

``stream_available_sources(...)``
    Source-health-aware wrapper around ``stream_source_entries``: skips
    quarantined sources, claims half-open probes through the
    ``SourceHealthManager``, records each outcome (yield + quarantine) and
    optionally reuses fresh successful snapshots.

``save_source_snapshot`` / ``read_source_snapshot`` / ``load_source_snapshot``
/ ``snapshot_is_fresh``
    Atomic JSON (optionally gzip) persistence of one outcome per file so a
    restart inside the TTL can reuse recently fetched sources.  The scheduler
    owns the file naming (e.g. one file per source hash).

Semantics (documented choices)
------------------------------
* ``ok`` describes **source fetch health**, not channel yield:
  - transport/parse failure  -> ``ok=False`` with a real ``error_class``;
  - empty content            -> ``ok=False``, ``EMPTY_PLAYLIST``, and
    ``counts_toward_source_health == False`` so a legitimately empty (but
    reachable) source is never quarantined;
  - parse failure            -> ``ok=False``, ``INVALID_CONTENT``, also
    ``counts_toward_source_health == False`` (content shape is a content
    problem, and quarantine decisions need yield statistics);
  - no matching channels / zero parsed entries -> ``ok=True`` with an empty
    ``entries`` tuple (the source worked; ``SourceHealth.yield_*`` governs).
* Unmatched channel names mirror ``main.py``: with ``open_unmatch_category``
  they are categorised under ``t("content.unmatch_channel")``, otherwise they
  are dropped.  Without a ``channel_items`` template every entry lands in
  ``DEFAULT_CATEGORY`` ("default") because no template category can be
  inferred.
* ``mark_disabled`` is forwarded unchanged (legacy callback); this module
  never edits the subscribe file itself (``disable_urls_in_file`` stays with
  the caller).

The module is dependency-light: only stdlib plus the existing request helpers
(imported lazily so tests can inject ``fetch_fn`` without config/network).
"""
from __future__ import annotations

import asyncio
import gzip
import inspect
import json
import os
import tempfile
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Iterable, Mapping

from utils.scan.contracts import ErrorClass

__all__ = [
    "DEFAULT_CATEGORY",
    "SNAPSHOT_VERSION",
    "FetchedEntry",
    "SourceFetchOutcome",
    "classify_fetch_exception",
    "fetch_source_entries",
    "stream_source_entries",
    "stream_available_sources",
    "save_source_snapshot",
    "read_source_snapshot",
    "load_source_snapshot",
    "snapshot_is_fresh",
]

#: Category used when no ``channel_items`` template is supplied.
DEFAULT_CATEGORY = "default"

#: Snapshot file format version (bumped on incompatible field changes).
SNAPSHOT_VERSION = 1


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FetchedEntry:
    """One discovered station URL, already categorised."""

    category: str | None
    name: str
    url: str
    headers: dict | None = None
    origin: str = "subscribe"
    extra_info: str = ""
    source: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "name": self.name,
            "url": self.url,
            "headers": dict(self.headers) if self.headers else None,
            "origin": self.origin,
            "extra_info": self.extra_info,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "FetchedEntry":
        headers = data.get("headers")
        return cls(
            category=data.get("category"),
            name=data.get("name") or "",
            url=data.get("url") or "",
            headers=dict(headers) if headers else None,
            origin=data.get("origin") or "subscribe",
            extra_info=data.get("extra_info") or "",
            source=data.get("source") or "",
        )


@dataclass(frozen=True)
class SourceFetchOutcome:
    """Structured result of fetching/parsing one subscribe source."""

    source: str
    ok: bool
    entries: tuple[FetchedEntry, ...] = ()
    error_class: str | None = None
    error: str | None = None
    fetched_at: float = 0.0
    duration_ms: float | None = None

    @property
    def entry_count(self) -> int:
        return len(self.entries)

    @property
    def counts_toward_source_health(self) -> bool:
        """True when this failure should feed source health / quarantine.

        Only transport-level failures qualify.  Empty content, unparsable
        content and zero-yield successes are reported through yield stats
        instead, so a reachable-but-empty source is never quarantined.
        """
        if self.ok:
            return False
        return self.error_class in (
            ErrorClass.CONNECT_TIMEOUT.value,
            ErrorClass.CONNECT_REFUSED.value,
            ErrorClass.DNS_NXDOMAIN.value,
            ErrorClass.DNS_TRANSIENT.value,
            ErrorClass.TLS_ERROR.value,
            ErrorClass.CONNECTION_RESET.value,
            ErrorClass.REQUEST_TIMEOUT.value,
            ErrorClass.HTTP_AUTH.value,
            ErrorClass.HTTP_NOT_FOUND.value,
            ErrorClass.HTTP_RATE_LIMIT.value,
            ErrorClass.HTTP_SERVER.value,
            ErrorClass.HTTP_ERROR.value,
            ErrorClass.REDIRECT_LOOP.value,
            ErrorClass.UNKNOWN.value,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "ok": self.ok,
            "entries": [entry.to_dict() for entry in self.entries],
            "error_class": self.error_class,
            "error": self.error,
            "fetched_at": self.fetched_at,
            "duration_ms": self.duration_ms,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SourceFetchOutcome":
        entries = tuple(
            FetchedEntry.from_dict(entry) for entry in data.get("entries") or ()
        )
        return cls(
            source=data.get("source") or "",
            ok=bool(data.get("ok")),
            entries=entries,
            error_class=data.get("error_class"),
            error=data.get("error"),
            fetched_at=float(data.get("fetched_at") or 0.0),
            duration_ms=data.get("duration_ms"),
        )


# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------

_CONNECT_TIMEOUT_NAMES = {"connecttimeout", "connecttimeouterror", "timeouterror"}
_REQUEST_TIMEOUT_NAMES = {"readtimeout", "requesttimeout"}
_CONNECTION_RESET_NAMES = {
    "connectionreseterror",
    "connectionabortederror",
    "brokenpipeerror",
    "remotedisconnected",
    "incompleteread",
}
_DNS_NAMES = {"gaierror", "herror", "socketgaierror", "nameresolutionerror"}
_TLS_NAMES = {"sslerror", "tlserror", "certificateverifyerror", "certificateerror"}


def _name_chain(exc: BaseException) -> list[str]:
    """Lower-cased class names of ``exc`` and its bases (best effort)."""
    names: list[str] = []
    for klass in type(exc).__mro__:
        names.append(klass.__name__.lower())
    return names


def _http_status(exc: BaseException) -> int | None:
    response = getattr(exc, "response", None)
    if response is None:
        return None
    status = getattr(response, "status_code", None)
    try:
        return int(status) if status is not None else None
    except (TypeError, ValueError):
        return None


def classify_fetch_exception(exc: BaseException | None) -> ErrorClass:
    """Map a fetch/parse exception to a shared ``ErrorClass``.

    Deliberately name/shape based (no ``requests``/``aiohttp`` import) so the
    module stays importable without the network stack.
    """
    if exc is None:
        return ErrorClass.UNKNOWN
    if isinstance(exc, asyncio.CancelledError):
        return ErrorClass.CANCELLED
    if isinstance(exc, (TimeoutError,)):
        return ErrorClass.CONNECT_TIMEOUT

    names = _name_chain(exc)
    message = str(exc).lower()

    status = _http_status(exc)
    if status is not None:
        if status in (401, 403, 407):
            return ErrorClass.HTTP_AUTH
        if status == 404:
            return ErrorClass.HTTP_NOT_FOUND
        if status == 429:
            return ErrorClass.HTTP_RATE_LIMIT
        if status >= 500:
            return ErrorClass.HTTP_SERVER
        if status >= 400:
            return ErrorClass.HTTP_ERROR
        if 300 <= status < 400:
            return ErrorClass.REDIRECT_LOOP

    if any(name in _DNS_NAMES for name in names):
        return ErrorClass.DNS_NXDOMAIN
    if any(name in _TLS_NAMES for name in names) or "ssl" in message:
        return ErrorClass.TLS_ERROR
    if any(name in _CONNECT_TIMEOUT_NAMES for name in names):
        return ErrorClass.CONNECT_TIMEOUT
    if any(name in _REQUEST_TIMEOUT_NAMES for name in names):
        return ErrorClass.REQUEST_TIMEOUT
    if "timed out" in message or "timeout" in message:
        return ErrorClass.CONNECT_TIMEOUT
    if any(name in _CONNECTION_RESET_NAMES for name in names):
        return ErrorClass.CONNECTION_RESET
    if "refused" in message:
        return ErrorClass.CONNECT_REFUSED
    if "nodename nor servname" in message or "name or service not known" in message:
        return ErrorClass.DNS_NXDOMAIN
    if "invalid" in message and "content" in message:
        return ErrorClass.INVALID_CONTENT
    return ErrorClass.UNKNOWN


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _source_url(source_entry: Any) -> str:
    if isinstance(source_entry, Mapping):
        return str(
            source_entry.get("source_url")
            or source_entry.get("url")
            or ""
        )
    return str(source_entry or "")


def _now(now: float | None) -> float:
    return time.time() if now is None else float(now)


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _resolve_category(
    raw_name: str,
    channel_items: Mapping[str, Any] | None,
    open_unmatch_category: bool,
) -> str | None:
    """Mirror ``main.py`` ``_run_one_source`` category resolution."""
    if channel_items is None:
        return DEFAULT_CATEGORY
    for cate, ch_obj in channel_items.items():
        if raw_name in ch_obj:
            return cate
    if open_unmatch_category:
        from utils.i18n import t

        return t("content.unmatch_channel")
    return None


def _iter_source_pairs(raw: Mapping[str, Any]):
    """Yield ``(raw_name, info_list)`` from a fetched channel mapping."""
    for raw_name, info_list in raw.items():
        yield raw_name, info_list or ()


def _build_entries(
    raw: Mapping[str, Any],
    *,
    source: str,
    channel_items: Mapping[str, Any] | None,
    open_unmatch_category: bool,
) -> tuple[FetchedEntry, ...]:
    entries: list[FetchedEntry] = []
    for raw_name, info_list in _iter_source_pairs(raw):
        category = _resolve_category(raw_name, channel_items, open_unmatch_category)
        if category is None:
            continue
        for info in info_list:
            if not isinstance(info, Mapping):
                continue
            url = (info.get("url") or "").strip()
            if not url:
                continue
            headers = info.get("headers") or None
            entries.append(
                FetchedEntry(
                    category=category,
                    name=raw_name,
                    url=url,
                    headers=dict(headers) if headers else None,
                    origin=info.get("origin") or "subscribe",
                    extra_info=info.get("extra_info") or "",
                    source=source,
                )
            )
    return tuple(entries)


def _default_fetch_kwargs(
    *,
    normalized_names: set[str] | None,
    whitelist: list[str] | None,
    mark_disabled: Callable[[str, str], None] | None,
    diagnostics: dict[str, Any],
    open_unmatch_category: bool | None,
) -> dict[str, Any]:
    return {
        "normalized_names": normalized_names or set(),
        "whitelist": whitelist or [],
        "mark_disabled": mark_disabled,
        "diagnostics": diagnostics,
        "open_unmatch_category": open_unmatch_category,
    }


async def _call_fetch_fn(fetch_fn: Callable, source_entry: Any) -> Any:
    """Call an injected fetcher (async or sync) with the source entry."""
    try:
        params = inspect.signature(fetch_fn).parameters
    except (TypeError, ValueError):  # builtins / C callables
        params = {"source_entry": None}
    positional = [
        p
        for p in params.values()
        if p.kind
        in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if params and not positional:
        return await _maybe_await(fetch_fn())
    return await _maybe_await(fetch_fn(source_entry))


# ---------------------------------------------------------------------------
# fetch_source_entries
# ---------------------------------------------------------------------------


async def fetch_source_entries(
    source_entry: Any,
    *,
    normalized_names: set[str] | None = None,
    whitelist: list[str] | None = None,
    channel_items: Mapping[str, Any] | None = None,
    open_unmatch_category: bool | None = None,
    fetch_fn: Callable | None = None,
    mark_disabled: Callable[[str, str], None] | None = None,
    now: float | None = None,
) -> SourceFetchOutcome:
    """Fetch and parse one subscribe source into a ``SourceFetchOutcome``.

    ``fetch_fn`` (tests) is awaited if async and must return the parsed
    subscribe mapping ``{channel_name: [{url, headers?, extra_info?, origin?}]}``.

    Without ``fetch_fn`` the legacy machinery is used
    (``fetch_single_subscribe_async``, itself ``_fetch_single_subscribe_sync``
    in a thread) with a ``diagnostics`` dict so failures can be classified
    instead of only producing a localised ``disable_reason``.

    ``open_unmatch_category=None`` means "use ``config.open_unmatch_category``"
    (only read when a template is supplied).  The config import is optional so
    an injected ``fetch_fn`` keeps working in a config-less environment.
    """
    try:
        from utils.config import config as _config
    except Exception:  # pragma: no cover - config-less standalone use
        _config = None

    source = _source_url(source_entry)
    started = time.perf_counter()
    fetched_at = _now(now)
    if open_unmatch_category is None:
        open_unmatch_category = bool(
            getattr(_config, "open_unmatch_category", False)
        )

    def _finish(
        *,
        ok: bool,
        entries: tuple[FetchedEntry, ...] = (),
        error_class: ErrorClass | str | None = None,
        error: str | None = None,
    ) -> SourceFetchOutcome:
        duration_ms = (time.perf_counter() - started) * 1000.0
        return SourceFetchOutcome(
            source=source,
            ok=ok,
            entries=entries,
            error_class=(
                error_class.value if isinstance(error_class, ErrorClass) else error_class
            ),
            error=error,
            fetched_at=fetched_at,
            duration_ms=duration_ms,
        )

    diagnostics: dict[str, Any] = {}
    try:
        if fetch_fn is not None:
            raw = await _call_fetch_fn(fetch_fn, source_entry)
        else:
            from updates.subscribe.request import fetch_single_subscribe_async

            raw = await fetch_single_subscribe_async(
                source_entry,
                **_default_fetch_kwargs(
                    normalized_names=normalized_names,
                    whitelist=whitelist,
                    mark_disabled=mark_disabled,
                    diagnostics=diagnostics,
                    open_unmatch_category=open_unmatch_category,
                ),
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # transport/parse failure of the fetch call itself
        error_class = classify_fetch_exception(exc)
        if fetch_fn is not None and mark_disabled is not None:
            # Injected fetchers cannot report through the legacy diagnostics
            # dict, so surface the failure the same way the sync path does.
            from utils.i18n import t

            mark_disabled(source, t("msg.auto_disable_request_failed"))
        return _finish(ok=False, error_class=error_class, error=str(exc) or type(exc).__name__)

    entries = _build_entries(
        raw or {},
        source=source,
        channel_items=channel_items,
        open_unmatch_category=bool(open_unmatch_category),
    )

    if entries:
        return _finish(ok=True, entries=entries)

    # No entries: distinguish "source worked, yielded nothing" from failures.
    request_error = diagnostics.get("request_error")
    if request_error is not None:
        error_class = classify_fetch_exception(request_error)
        return _finish(
            ok=False,
            error_class=error_class,
            error=str(request_error) or type(request_error).__name__,
        )
    parse_error = diagnostics.get("parse_error")
    if parse_error is not None:
        return _finish(
            ok=False,
            error_class=ErrorClass.INVALID_CONTENT,
            error=str(parse_error) or type(parse_error).__name__,
        )
    if diagnostics and not diagnostics.get("content_present", False):
        return _finish(
            ok=False,
            error_class=ErrorClass.EMPTY_PLAYLIST,
            error=diagnostics.get("disable_reason") or "empty content",
        )
    return _finish(ok=True)


# ---------------------------------------------------------------------------
# stream_source_entries
# ---------------------------------------------------------------------------


async def stream_source_entries(
    sources: Iterable[Any],
    *,
    max_concurrency: int = 5,
    normalized_names: set[str] | None = None,
    whitelist: list[str] | None = None,
    channel_items: Mapping[str, Any] | None = None,
    open_unmatch_category: bool | None = None,
    fetch_fn: Callable | None = None,
    mark_disabled: Callable[[str, str], None] | None = None,
    on_outcome: Callable[[SourceFetchOutcome], Any] | None = None,
    now: float | Callable[[], float] | None = None,
) -> AsyncIterator[SourceFetchOutcome]:
    """Yield one ``SourceFetchOutcome`` per source as soon as it completes.

    Concurrency is bounded by ``max_concurrency``; results are yielded in
    completion order, so a slow source never blocks already-finished ones.
    ``sources`` items may be strings or dicts (``url`` / ``headers`` /
    ``source_url``), exactly like ``fetch_single_subscribe_async``.
    ``now`` may be a fixed timestamp or a zero-arg callable (evaluated per
    source) so deterministic tests can pin ``fetched_at``.

    Cancellation cancels every in-flight child fetch and re-raises
    ``CancelledError`` without leaving pending tasks behind.
    """
    # Deduplicate source URLs before claiming: duplicate entries for the same
    # active source would otherwise let a direct caller (or repeated config
    # line) claim a probe twice, bypassing single-flight/yield accounting.
    source_list = []
    seen_sources: set[str] = set()
    for entry in sources:
        source = _source_url(entry)
        if source in seen_sources:
            continue
        seen_sources.add(source)
        source_list.append(entry)
    if not source_list:
        return

    def _current_time() -> float | None:
        if now is None:
            return None
        return float(now() if callable(now) else now)

    concurrency = max(1, int(max_concurrency))
    semaphore = asyncio.Semaphore(concurrency)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    completed = 0
    total = len(source_list)

    async def _run(entry: Any) -> None:
        nonlocal completed
        try:
            async with semaphore:
                outcome = await fetch_source_entries(
                    entry,
                    normalized_names=normalized_names,
                    whitelist=whitelist,
                    channel_items=channel_items,
                    open_unmatch_category=open_unmatch_category,
                    fetch_fn=fetch_fn,
                    mark_disabled=mark_disabled,
                    now=_current_time(),
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # defensive: fetch_source_entries should not raise
            outcome = SourceFetchOutcome(
                source=_source_url(entry),
                ok=False,
                error_class=classify_fetch_exception(exc).value,
                error=str(exc) or type(exc).__name__,
            )
        completed += 1
        queue.put_nowait((completed >= total, outcome))

    tasks: list[asyncio.Task] = []
    try:
        tasks = [asyncio.create_task(_run(entry)) for entry in source_list]
        while True:
            is_last, outcome = await queue.get()
            if on_outcome is not None:
                await _maybe_await(on_outcome(outcome))
            yield outcome
            if is_last:
                break
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


# ---------------------------------------------------------------------------
# stream_available_sources
# ---------------------------------------------------------------------------


async def stream_available_sources(
    sources: Iterable[Any],
    health_manager: Any,
    *,
    max_concurrency: int = 5,
    normalized_names: set[str] | None = None,
    whitelist: list[str] | None = None,
    channel_items: Mapping[str, Any] | None = None,
    open_unmatch_category: bool | None = None,
    fetch_fn: Callable | None = None,
    mark_disabled: Callable[[str, str], None] | None = None,
    use_snapshots: bool = False,
    on_skip: Callable[[Any], Any] | None = None,
    now: float | Callable[[], float] | None = None,
) -> AsyncIterator[SourceFetchOutcome]:
    """Yield one ``SourceFetchOutcome`` per due source, health-managed.

    Wraps :func:`stream_source_entries` with a
    :class:`utils.scan.source_health.SourceHealthManager`:

    * Sources that are quarantined with a live cooldown are skipped (and
      reported through ``on_skip`` when given).  Skipped sources consume no
      yield attempt.
    * A quarantined source whose cooldown expired is admitted only when
      ``health_manager.claim_probe(source)`` succeeds, so at most one
      half-open probe runs at a time.
    * Every completed fetch is recorded through
      ``health_manager.record_outcome(outcome, now=...)`` before it is yielded,
      so store yield/quarantine state is already current for the consumer.
    * With ``use_snapshots=True`` a fresh successful cached snapshot is yielded
      directly (re-fetches nothing, counts no new attempt).
    * Cancellation releases only the in-flight probe claims without recording
      an outcome (no penalty) and re-raises ``CancelledError``.
    """
    # Deduplicate source URLs before claiming: duplicate entries for the same
    # active source would otherwise let a direct caller (or repeated config
    # line) claim a probe twice, bypassing single-flight/yield accounting.
    source_list = []
    seen_sources: set[str] = set()
    for entry in sources:
        source = _source_url(entry)
        if source in seen_sources:
            continue
        seen_sources.add(source)
        source_list.append(entry)
    if not source_list:
        return

    def _current_time() -> float | None:
        if now is None:
            return None
        return float(now() if callable(now) else now)

    def _source_of(entry: Any) -> str:
        return _source_url(entry)

    claimed: list[str] = []
    snapshots: list[tuple[str, SourceFetchOutcome]] = []
    due: list[tuple[str, Any]] = []

    for entry in source_list:
        source = _source_of(entry)
        at = _current_time()
        if not health_manager.is_available(source, now=at):
            if on_skip is not None:
                await _maybe_await(on_skip(entry))
            continue
        if not health_manager.claim_probe(source, now=at):
            if on_skip is not None:
                await _maybe_await(on_skip(entry))
            continue
        claimed.append(source)
        if use_snapshots:
            cached = health_manager.cached_outcome(source, now=at)
            if cached is not None:
                snapshots.append((source, cached))
                continue
        due.append((source, entry))

    def _release(source: str) -> None:
        if source in claimed:
            claimed.remove(source)
        health_manager.release_probe(source)

    try:
        for source, cached in snapshots:
            _release(source)
            yield cached

        if not due:
            return

        stream = stream_source_entries(
            [entry for _, entry in due],
            max_concurrency=max_concurrency,
            normalized_names=normalized_names,
            whitelist=whitelist,
            channel_items=channel_items,
            open_unmatch_category=open_unmatch_category,
            fetch_fn=fetch_fn,
            mark_disabled=mark_disabled,
            now=now,
        )
        try:
            async for outcome in stream:
                _release(outcome.source)
                health_manager.record_outcome(outcome, now=_current_time())
                yield outcome
        finally:
            await stream.aclose()
    finally:
        # Any claim still held belongs to a fetch that was cancelled or whose
        # consumer stopped early: release it without penalising the source.
        for source in list(claimed):
            _release(source)


# ---------------------------------------------------------------------------
# Snapshot persistence
# ---------------------------------------------------------------------------


def _snapshot_path(path: str | os.PathLike[str]) -> str:
    return os.fspath(path)


def _is_gzip_path(path: str) -> bool:
    return path.endswith(".gz") or path.endswith(".gzip")


def _write_atomic(path: str, data: bytes) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".snapshot-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def save_source_snapshot(
    path: str | os.PathLike[str],
    outcome: SourceFetchOutcome,
    *,
    now: float | None = None,
) -> None:
    """Atomically persist one outcome to ``path`` (JSON, gzip if ``*.gz``).

    ``fetched_at`` is set to ``now`` when it is unset (0.0), so a snapshot
    written without an explicit timestamp still has a usable TTL anchor.
    """
    target = _snapshot_path(path)
    if not outcome.fetched_at:
        outcome = SourceFetchOutcome(
            source=outcome.source,
            ok=outcome.ok,
            entries=outcome.entries,
            error_class=outcome.error_class,
            error=outcome.error,
            fetched_at=_now(now),
            duration_ms=outcome.duration_ms,
        )
    payload = {
        "version": SNAPSHOT_VERSION,
        "saved_at": _now(now),
        "outcome": outcome.to_dict(),
    }
    data = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    if _is_gzip_path(target):
        data = gzip.compress(data)
    _write_atomic(target, data)


def read_source_snapshot(
    path: str | os.PathLike[str],
) -> SourceFetchOutcome | None:
    """Read a snapshot outcome, or ``None`` when missing/corrupt/unsupported."""
    target = _snapshot_path(path)
    try:
        with open(target, "rb") as handle:
            data = handle.read()
    except OSError:
        return None
    try:
        if data[:2] == b"\x1f\x8b":
            data = gzip.decompress(data)
        payload = json.loads(data.decode("utf-8"))
    except (OSError, ValueError, EOFError):
        return None
    if not isinstance(payload, Mapping):
        return None
    if payload.get("version") != SNAPSHOT_VERSION:
        return None
    raw_outcome = payload.get("outcome")
    if not isinstance(raw_outcome, Mapping):
        return None
    try:
        return SourceFetchOutcome.from_dict(raw_outcome)
    except (TypeError, ValueError):
        return None


def load_source_snapshot(
    path: str | os.PathLike[str],
    *,
    source: str | None = None,
    now: float | None = None,
    ttl_seconds: float = 1800.0,
) -> SourceFetchOutcome | None:
    """Return a fresh, successful snapshot for ``source`` (else ``None``).

    A snapshot is usable only when it is ``ok``, matches ``source`` (when
    given) and ``fetched_at`` is within ``ttl_seconds`` of ``now``.  Anything
    else -- missing file, corrupt JSON, failed outcome, stale timestamp -- is
    ``None`` so the caller simply re-fetches.
    """
    outcome = read_source_snapshot(path)
    if outcome is None or not outcome.ok:
        return None
    if source is not None and outcome.source != source:
        return None
    current = _now(now)
    age = current - outcome.fetched_at
    if age < 0 or age > float(ttl_seconds):
        return None
    return outcome


def snapshot_is_fresh(
    path: str | os.PathLike[str],
    *,
    source: str | None = None,
    now: float | None = None,
    ttl_seconds: float = 1800.0,
) -> bool:
    """Convenience wrapper: True when ``load_source_snapshot`` would return data."""
    return (
        load_source_snapshot(path, source=source, now=now, ttl_seconds=ttl_seconds)
        is not None
    )
