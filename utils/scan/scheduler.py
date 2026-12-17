"""Central non-blocking scan scheduler.

Owns all URL probes for one scan run:

* **Dedup + fan-out** -- :meth:`ScanScheduler.add_refs` turns channel refs into
  deduplicated :class:`ScanUnit` work items (via
  :func:`utils.scan.priority.build_units`) and registers them in the durable
  :class:`ScanStateStore`.  One unit is probed once, then announced once to the
  result callback with *all* its channel refs in ``item.result["refs"]``.
* **Leases** -- every probe runs under a store lease.  A background heartbeat
  renews the lease while the probe is in flight; cancellation, shutdown or a
  local failure releases the lease without penalising the item.
* **Breakers** -- failures are routed through :mod:`utils.scan.policy` into
  URL, HOST and (with resolver evidence) IP circuits in the store.  Open
  circuits defer affected items without probing them; an expired circuit gets
  exactly one half-open trial probe, and its success closes / failure reopens
  the circuit with a larger backoff.
* **TTL / stale** -- completed items are revalidated after ``ttl_seconds``.
  A failed revalidation keeps the last-known-good result in the store and, if
  still inside ``stale_grace_seconds``, re-announces it flagged ``stale``.
* **Early stop** -- once a channel has ``urls_limit`` valid results, its
  remaining unprobed units are skipped (a unit shared with a still-hungry
  channel keeps being scanned).
* **Streaming input** -- :meth:`ScanScheduler.run` with
  ``wait_for_input=True`` keeps the run alive while input is open: when no
  item is claimable and no probe is in flight it waits for :meth:`add_refs`
  or the stop signal instead of returning.  :meth:`close_input` ends the
  stream once all registered work is drained, and :meth:`add_refs` reopens a
  previously closed input.

Callback contract
-----------------
``result_callback(item: ScanItem, outcome: ProbeOutcome)`` -- sync or async.
It is invoked *after* the terminal state transition is committed to the store,
never before.  ``item`` is refreshed from the store after the transition (so
its ``state`` / ``result`` reflect what was persisted).  For a stale
re-announcement after a failed revalidation, ``item.result`` is a copy of the
last-known-good result with ``"stale": True`` added and ``outcome`` is the
failing outcome.  Exceptions raised by the callback are swallowed (logged to
``stderr``) so a buggy consumer can never abort a scan.

Quota accounting
----------------
A probe result counts toward a channel's ``urls_limit`` when ``outcome.ok`` is
true, ``outcome.error_class is None`` and ``outcome.quality_flags`` is empty.
Quality-rejected results are stored and announced but do not fill the quota.
``urls_limit <= 0`` means unlimited.

Reporting choices
-----------------
* ``skipped_fresh`` -- registered units whose store item was already ``done``
  and still inside a positive TTL (fresh) when the run started.  With
  ``ttl_seconds <= 0`` completed items are immediately re-due on a later run
  and never count as fresh.
* ``deferred_cooldown`` -- claimed items that were not probed because a circuit
  was open/half-open (lease released, no penalty, ``next_retry_at``/in-memory
  deferral set to the earliest moment the item may retry).
* ``cancelled`` -- local failures / stop-before-probe / in-flight cancellation
  (no attempt or failure is recorded for these).
* ``stale_served`` -- failed revalidations whose last-known-good result was
  re-announced because it is still inside the stale grace window.
* ``total_items`` -- number of units registered with the scheduler.
* ``open_circuits`` -- ``{scope: sorted keys}`` from the store snapshot.
* ``next_retry_at`` -- earliest future retry from the store snapshot.
"""
from __future__ import annotations

import asyncio
import inspect
import sys
import time
from typing import Any, Callable, Iterable
from urllib.parse import urlsplit

from utils.scan import errors as _errors
from utils.scan import policy as _policy
from utils.scan.contracts import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_LEASED,
    ITEM_PENDING,
    ErrorClass,
    ProbeOutcome,
    RunReport,
    ScanItem,
    Scope,
    ScopeHealth,
    is_local_error,
    is_quality_error,
)
from utils.scan.priority import ChannelRef, ScanUnit, build_units, normalize_url
from utils.scan.resolver import AsyncResolver
from utils.scan.store import ScanStateStore

__all__ = ["ScanScheduler", "host_for_url"]


def host_for_url(url: str) -> str | None:
    """Return the lowercased hostname of ``url`` (no port), or ``None``."""
    if not url:
        return None
    try:
        host = urlsplit(str(url).strip()).hostname
    except ValueError:
        return None
    if not host:
        return None
    return host.lower().rstrip(".") or None


def _as_error_class(value: ErrorClass | str | None) -> ErrorClass | None:
    if value is None:
        return None
    if isinstance(value, ErrorClass):
        return value
    try:
        return ErrorClass(value)
    except (ValueError, TypeError):
        return ErrorClass.UNKNOWN


def _config_value(config: Any, name: str, fallback: Any) -> Any:
    if config is None:
        return fallback
    try:
        value = getattr(config, name)
    except Exception:
        return fallback
    if value is None:
        return fallback
    return value


_PROBER_KWARGS = (
    "timeout",
    "session",
    "http_semaphore",
    "probe_semaphore",
    "filter_resolution",
)


def _supported_prober_kwargs(func: Callable) -> set[str]:
    """Return the subset of rich prober kwargs ``func`` accepts."""
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return set()
    parameters = signature.parameters
    if any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    ):
        return set(_PROBER_KWARGS)
    return {
        name
        for name in _PROBER_KWARGS
        if name in parameters
        and parameters[name].kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }


class ScanScheduler:
    """Non-blocking scan scheduler and breaker owner.

    See the module docstring for the callback and reporting contracts.
    """

    def __init__(
        self,
        store: ScanStateStore,
        prober,
        policy=None,
        config=None,
        *,
        clock: Callable[[], float] = time.time,
        result_callback: Callable | None = None,
        stop_event: asyncio.Event | None = None,
        resolver: AsyncResolver | None = None,
        session=None,
        max_concurrency: int | None = None,
        http_semaphore: asyncio.Semaphore | None = None,
        probe_semaphore: asyncio.Semaphore | None = None,
        owner: str = "scheduler",
        lease_seconds: float | None = None,
        heartbeat_seconds: float | None = None,
        ttl_seconds: float | None = None,
        stale_grace_seconds: float | None = None,
        urls_limit: int | None = None,
        half_open_limit: int | None = None,
        backoff_base: float | None = None,
        backoff_max: float | None = None,
        sleep: Callable[[float], Any] | None = None,
    ) -> None:
        self.store = store
        self.prober = prober
        self.policy = policy or _policy
        self._config = config
        self._config_explicit = config is not None
        self.clock = clock
        self.result_callback = result_callback
        self.stop_event = stop_event
        self.resolver = resolver
        self._session = session
        self.owner = owner
        self._http_semaphore = http_semaphore
        self._probe_semaphore = probe_semaphore
        self._sleep = sleep or asyncio.sleep
        self._prober_kwargs = _supported_prober_kwargs(prober)

        cfg = self._get_config()
        self.lease_seconds = float(
            lease_seconds
            if lease_seconds is not None
            else _config_value(cfg, "scan_lease_seconds", 60.0)
        )
        if heartbeat_seconds is not None:
            hb = float(heartbeat_seconds)
        else:
            hb = float(_config_value(cfg, "scan_heartbeat_seconds", 15.0))
        # Never let the heartbeat interval exceed half the lease.
        self.heartbeat_seconds = max(0.001, min(hb, self.lease_seconds / 2.0)) if self.lease_seconds > 0 else hb
        if ttl_seconds is not None:
            self.ttl_seconds = max(0.0, float(ttl_seconds))
        else:
            self.ttl_seconds = max(
                0.0, float(_config_value(cfg, "scan_ttl_seconds", 0.0))
            )
        if stale_grace_seconds is not None:
            self.stale_grace_seconds = max(0.0, float(stale_grace_seconds))
        else:
            self.stale_grace_seconds = max(
                0.0, float(_config_value(cfg, "scan_stale_grace_seconds", 86400.0))
            )
        if urls_limit is not None:
            self.urls_limit = int(urls_limit)
        else:
            self.urls_limit = int(_config_value(cfg, "urls_limit", 10))
        if max_concurrency is not None:
            self.max_concurrency = max(1, int(max_concurrency))
        else:
            explicit_max = _config_value(cfg, "scan_max_concurrency", 0) if cfg is not None else 0
            try:
                explicit_max = int(explicit_max or 0)
            except (TypeError, ValueError):
                explicit_max = 0
            if explicit_max > 0:
                self.max_concurrency = explicit_max
            else:
                try:
                    self.max_concurrency = max(
                        1, int(_config_value(cfg, "speed_test_limit", 10))
                    )
                except (TypeError, ValueError):
                    self.max_concurrency = 10
        self.host_promote_after = max(
            1, int(_config_value(cfg, "scan_host_promote_after", 2))
        )
        self.ip_promote_after = max(
            1, int(_config_value(cfg, "scan_ip_promote_after", 3))
        )
        if half_open_limit is not None:
            self.half_open_limit = max(1, int(half_open_limit))
        else:
            self.half_open_limit = max(
                1, int(_config_value(cfg, "scan_half_open_limit", 1))
            )
        if backoff_base is not None:
            self.backoff_base = max(0.0, float(backoff_base))
        else:
            self.backoff_base = max(
                0.0,
                float(_config_value(cfg, "scan_backoff_base", 0.0) or 0.0),
            )
        if backoff_max is not None:
            self.backoff_max = max(0.0, float(backoff_max))
        else:
            self.backoff_max = max(
                0.0,
                float(_config_value(cfg, "scan_backoff_max", 0.0) or 0.0),
            )
        self.timeout = _config_value(cfg, "speed_test_timeout", 10)
        self._filter_resolution = None
        # Local/scheduler failures (queue wait, cancellation, local timeout) are
        # not health failures; defer re-claiming the item briefly so a following
        # run at the same instant does not spin on it, without recording a
        # failure or attempt in the store.
        self.local_error_defer_seconds = 5.0

        # In-memory registration state.
        self._units: dict[str, ScanUnit] = {}
        self._unit_refs: dict[str, list[ChannelRef]] = {}
        self._exhausted_units: set[str] = set()
        self._deferred_until: dict[str, float] = {}
        self._observed_host_ips: dict[str, str] = {}
        self._failed_host_urls: dict[str, set[str]] = {}
        # IP evidence tracks distinct failing hosts (config describes the IP
        # threshold as a number of failed hosts under one IP).
        self._failed_ip_hosts: dict[str, set[str]] = {}
        # Per-worker half-open slots: token -> [(scope, scope_key), ...]
        self._half_open_held: dict[str, list[tuple[str, str]]] = {}
        self._worker_seq = 0
        self._quota_counts: dict[tuple[str, str], int] = {}
        self._wake = asyncio.Event()
        self._deferred_this_run: set[str] = set()
        self._completed_this_run: set[str] = set()
        # Completed units whose stored result needs re-announcement because a
        # late-discovered channel ref joined them after the probe finished.
        self._pending_reannounce: set[str] = set()
        self._closed = False
        self._stopped_reason: str | None = None
        self._run_semaphore: asyncio.Semaphore | None = None
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------
    # Config
    # ------------------------------------------------------------------

    def _get_config(self):
        if self._config_explicit:
            return self._config
        if self._config is None:
            try:
                from utils.config import config as _global_config

                self._config = _global_config
            except Exception:
                self._config = None
        return self._config

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    @property
    def units(self) -> dict[str, ScanUnit]:
        """Registered units keyed by ``unit_key`` (read-only view by convention)."""
        return self._units

    def add_refs(self, refs: Iterable[ChannelRef]) -> list[ScanUnit]:
        """Register channel refs and return the affected units (priority order).

        Duplicate refs for the same normalized URL + headers are deduplicated
        into one unit; refs for an already-registered unit are appended to it.
        Each unit's item is upserted into the store (existing progress and
        results are preserved).

        Adding refs reopens the input stream (clears the flag set by
        :meth:`close_input`), waking a :meth:`run` that is waiting for input.
        """
        refs = list(refs)
        if not refs:
            return []
        self._closed = False
        built = build_units(refs, now=self.clock())
        affected: list[ScanUnit] = []
        for unit in built:
            existing = self._units.get(unit.unit_key)
            if existing is None:
                self._units[unit.unit_key] = unit
                self._unit_refs[unit.unit_key] = list(unit.refs)
                affected.append(unit)
            else:
                merged = list(self._unit_refs.get(unit.unit_key, existing.refs))
                added_refs = False
                for ref in unit.refs:
                    if ref not in merged:
                        merged.append(ref)
                        added_refs = True
                existing.refs = merged
                self._unit_refs[unit.unit_key] = list(merged)
                existing.priority = max(existing.priority, unit.priority)
                affected.append(existing)
                if added_refs:
                    # A late-discovered channel joined an already-finished
                    # unit: its stored result must be fanned out to the new
                    # ref(s) without re-probing the URL.
                    stored = self.store.get_item(unit.unit_key)
                    if stored is not None and stored.state == ITEM_DONE:
                        self._pending_reannounce.add(unit.unit_key)
            item = ScanItem(
                unit_key=unit.unit_key,
                url=unit.url,
                headers=unit.headers,
                host=host_for_url(unit.url),
                source=unit.source,
                created_at=self.clock(),
                updated_at=self.clock(),
            )
            self.store.upsert_item(item)
            # A newly added ref may un-exhaust a previously skipped unit.
            if unit.unit_key in self._exhausted_units and self._has_unmet_ref(unit):
                self._exhausted_units.discard(unit.unit_key)
        self._wake.set()
        affected.sort(key=lambda u: (-u.priority, u.unit_key))
        return affected

    # Backwards-friendly alias.
    add_unit_refs = add_refs

    # ------------------------------------------------------------------
    # Introspection helpers (used by tests / integration)
    # ------------------------------------------------------------------

    def deferred_until(self, unit_key: str) -> float | None:
        """Earliest time a deferred/skipped unit may be retried, if known."""
        return self._deferred_until.get(unit_key)

    def is_exhausted(self, unit_key: str) -> bool:
        return unit_key in self._exhausted_units

    # ------------------------------------------------------------------
    # Stop / wake
    # ------------------------------------------------------------------

    async def stop(self, reason: str = "stopped") -> None:
        """Request a graceful stop; in-flight probes are cancelled and leases released."""
        self._stopped_reason = reason
        if self.stop_event is not None:
            self.stop_event.set()
        self._closed = True
        self._wake.set()
        for task in list(self._tasks):
            if not task.done():
                task.cancel()

    def close_input(self) -> None:
        """Signal that no further refs will be added (used by streaming callers).

        A :meth:`run` started with ``wait_for_input=True`` returns once the
        input is closed and all registered work has been drained.  A later
        :meth:`add_refs` reopens the input.
        """
        self._closed = True
        self._wake.set()

    def _should_stop(self) -> bool:
        if self._stopped_reason is not None:
            return True
        return self.stop_event is not None and self.stop_event.is_set()

    # ------------------------------------------------------------------
    # Main run loop
    # ------------------------------------------------------------------

    async def run(
        self,
        *,
        max_items: int | None = None,
        duration: float | None = None,
        until_idle: bool = True,
        wait_for_input: bool = False,
    ) -> RunReport:
        """Process due scan items and return a :class:`RunReport`.

        ``until_idle=True`` keeps claiming until no due item remains (respecting
        open-circuit deferrals and quota skips without busy-looping).
        ``max_items`` caps how many items are probed in this run; ``duration``
        caps wall-clock elapsed time measured on the injected clock.  Cancelling
        the task releases all leases and re-raises ``CancelledError``.

        ``wait_for_input=True`` (only with ``until_idle=True``) turns the call
        into a streaming runner: when nothing is claimable and no probe is in
        flight while the input is still open (see :meth:`close_input` /
        :meth:`add_refs`), it awaits new refs or a stop request without
        polling, then continues.  It returns once :meth:`close_input` has been
        called and all work is drained, or when stopped via :meth:`stop` /
        ``stop_event``.  The default ``wait_for_input=False`` returns as soon
        as the due work is done.
        """
        report = RunReport(total_items=len(self._units))
        started_at = self.clock()
        self._run_semaphore = asyncio.Semaphore(self.max_concurrency)
        batch_limit = max(self.max_concurrency, 1)
        probed_this_run = 0
        report.skipped_fresh = self._count_fresh_units()
        deferred_this_run = self._deferred_this_run = set()
        completed_this_run = self._completed_this_run = set()
        skipped_quota_this_run: set[str] = set()
        unregistered_this_run: set[str] = set()
        try:
            while True:
                if self._should_stop():
                    break
                now = self.clock()
                # Fan out finished results to late-joined refs first; this
                # never probes and must not be blocked by max_items/duration.
                if self._pending_reannounce:
                    await self._drain_pending_reannounce(report, now=now)
                if max_items is not None and probed_this_run >= max_items:
                    break
                if duration is not None and (self.clock() - started_at) >= duration:
                    break
                self._wake.clear()
                # Claim enough rows to see past items deferred earlier in this
                # run (they stay due in the store; we never touch their health).
                claim_limit = (
                    batch_limit
                    + len(deferred_this_run)
                    + len(skipped_quota_this_run)
                    + len(completed_this_run)
                    + len(unregistered_this_run)
                )
                claimed = self.store.claim_due(
                    self.owner,
                    now=now,
                    limit=claim_limit,
                    lease_seconds=self.lease_seconds,
                )
                if not claimed:
                    if self._tasks:
                        await self._drain_one_batch()
                        continue
                    if not until_idle:
                        break
                    if self._should_stop():
                        break
                    if self._wake.is_set():
                        continue
                    if wait_for_input and not self._closed:
                        await self._wait_for_wake_or_stop()
                        continue
                    break
                progressed = False
                for item in claimed:
                    key = item.unit_key
                    if key not in self._units:
                        # Another producer's / previous run's item not
                        # registered with this scheduler: leave it alone.
                        self._release_quietly(key)
                        unregistered_this_run.add(key)
                        continue
                    if (
                        key in deferred_this_run
                        or key in skipped_quota_this_run
                        or key in completed_this_run
                    ):
                        self._release_quietly(key)
                        continue
                    if self._should_stop():
                        self._release_quietly(key)
                        report.cancelled += 1
                        progressed = True
                        continue
                    if max_items is not None and probed_this_run >= max_items:
                        self._release_quietly(key)
                        continue
                    outcome = self._dispatch_or_defer(
                        item, report, now=self.clock(), deferred_this_run=deferred_this_run
                    )
                    if outcome == "started":
                        probed_this_run += 1
                        progressed = True
                        # Give a fast-completing probe a chance to commit its
                        # outcome (and any circuit state) before gating the
                        # next claimed item, without blocking on slow probes.
                        for _ in range(3):
                            if not self._tasks:
                                break
                            await asyncio.sleep(0)
                    elif outcome == "deferred":
                        deferred_this_run.add(key)
                        progressed = True
                    elif outcome == "quota":
                        skipped_quota_this_run.add(key)
                        progressed = True
                    # "wait" (max_items reached): just release.
                if self._tasks:
                    # Finish this batch's probes before claiming the next batch;
                    # concurrency is bounded by the batch size (= max_concurrency).
                    await self._gather_tasks()
                if not until_idle:
                    break
                if not progressed and not self._tasks:
                    # Everything claimable was already deferred/skipped in this
                    # run: nothing more can happen without the clock advancing.
                    if self._should_stop():
                        break
                    if self._wake.is_set():
                        continue
                    if wait_for_input and not self._closed:
                        await self._wait_for_wake_or_stop()
                        continue
                    break
            if self._tasks:
                await self._gather_tasks()
        except asyncio.CancelledError:
            await self._cancel_all_tasks()
            raise
        finally:
            self._finalize_report(report)
        return report

    async def _drain_one_batch(self) -> None:
        """Wait for one worker to finish (used when no new items are claimable)."""
        if not self._tasks:
            return
        done, pending = await asyncio.wait(
            self._tasks, return_when=asyncio.FIRST_COMPLETED
        )
        self._tasks = set(pending)
        for task in done:
            self._consume_task_result(task)

    async def _gather_tasks(self) -> None:
        while self._tasks:
            done, pending = await asyncio.wait(self._tasks)
            self._tasks = set(pending)
            for task in done:
                self._consume_task_result(task)

    async def _wait_for_wake_or_stop(self) -> None:
        """Await new input (:attr:`_wake`) or a stop request, then return.

        Used by streaming runs (``wait_for_input=True``) while idle.  The
        waiter tasks are always cancelled/awaited before returning so no
        stray tasks or warnings leak between loop iterations.
        """
        waiters: list[asyncio.Task] = [asyncio.ensure_future(self._wake.wait())]
        if self.stop_event is not None and not self.stop_event.is_set():
            waiters.append(asyncio.ensure_future(self.stop_event.wait()))
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in waiters:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

    def _consume_task_result(self, task: asyncio.Task) -> None:
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as exc:  # pragma: no cover - defensive
            print(f"[scan-scheduler] worker error: {exc!r}", file=sys.stderr)

    async def _cancel_all_tasks(self) -> None:
        tasks = [t for t in self._tasks if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    # ------------------------------------------------------------------
    # Dispatch / breaker gating
    # ------------------------------------------------------------------

    def _dispatch_or_defer(
        self,
        item: ScanItem,
        report: RunReport,
        *,
        now: float,
        deferred_this_run: set[str],
    ) -> str:
        """Gate a claimed item on circuits/quota; spawn a worker if allowed.

        Returns ``"started"``, ``"deferred"``, ``"quota"`` or ``"wait"``.
        """
        key = item.unit_key
        # Quota early-stop: skip when every referencing channel is satisfied.
        if self._quota_exhausted_for_unit(key):
            self._exhausted_units.add(key)
            self._release_quietly(key)
            return "quota"

        # In-memory deferral recorded by a previous deferral in this or an
        # earlier run (clock may have moved, so only block while still future).
        until = self._deferred_until.get(key)
        if until is not None:
            if until > now:
                self._release_quietly(key)
                return "deferred"
            self._deferred_until.pop(key, None)

        decision = self._check_circuits(item, now=now)
        if decision.blocked:
            self._defer_item(item, decision.retry_at, now=now)
            report.deferred_cooldown += 1
            return "deferred"

        # Half-open acquisition for any circuit in cooldown-expired state.
        # Each dispatched worker gets a unique token so its half-open slots are
        # owned and released independently of other concurrent probes.
        token: str | None = None
        if decision.half_open_scopes:
            self._worker_seq += 1
            token = f"{self.owner}:{self._worker_seq}:{item.unit_key}"
            acquired: list[tuple[str, str]] = []
            for scope, scope_key in decision.half_open_scopes:
                if self.store.acquire_half_open(
                    scope,
                    scope_key,
                    token,
                    now=now,
                    lease_seconds=self.lease_seconds,
                    limit=self.half_open_limit,
                ):
                    acquired.append((scope, scope_key))
                else:
                    for held_scope, held_key in acquired:
                        self.store.release_half_open(
                            held_scope, held_key, token, now=now
                        )
                    retry_at = self._half_open_retry_at(item, scope, scope_key, now)
                    self._defer_item(item, retry_at, now=now)
                    report.deferred_cooldown += 1
                    return "deferred"
            self._half_open_held[token] = acquired

        worker = asyncio.create_task(self._probe_worker(item, decision, report, token))
        self._tasks.add(worker)
        return "started"

    def _check_circuits(self, item: ScanItem, *, now: float) -> "_CircuitDecision":
        """Inspect URL/HOST/IP/source circuits for ``item``."""
        decision = _CircuitDecision()
        url = item.url
        host = item.host or host_for_url(url)
        ip = self._peek_ip(host) if host else None
        decision.url_key = url
        decision.host_key = host
        decision.ip_key = ip

        candidates: list[tuple[str, str | None]] = [
            (Scope.URL.value, url),
            (Scope.HOST.value, host),
            (Scope.IP.value, ip),
        ]
        if item.source:
            candidates.append((Scope.SOURCE.value, item.source))

        earliest: float | None = None
        for scope, scope_key in candidates:
            if not scope_key:
                continue
            health = self.store.get_scope_health(scope, scope_key)
            if health is None:
                continue
            if health.state == CIRCUIT_OPEN:
                open_until = health.open_until
                if open_until is not None and open_until > now:
                    decision.blocked = True
                    earliest = open_until if earliest is None else min(earliest, open_until)
                else:
                    decision.half_open_scopes.append((scope, scope_key))
            elif health.state == CIRCUIT_HALF_OPEN:
                # Let the store decide whether a trial slot is available
                # (respecting scan_half_open_limit); a refusal defers below.
                decision.half_open_scopes.append((scope, scope_key))
        if decision.blocked:
            decision.retry_at = earliest if earliest is not None else now + self._min_backoff()
        return decision

    def _peek_ip(self, host: str | None) -> str | None:
        if not host:
            return None
        if self.resolver is not None:
            try:
                ip = self.resolver.peek(host, now=self.clock())
            except Exception:
                ip = None
            if ip:
                return ip
        return self._observed_host_ips.get(host)

    def _half_open_retry_at(self, item: ScanItem, scope: str, scope_key: str, now: float) -> float:
        health = self.store.get_scope_health(scope, scope_key)
        if health is not None and health.half_open_until is not None:
            return max(now, health.half_open_until)
        return now + self._min_backoff()

    def _min_backoff(self) -> float:
        return max(1.0, self.heartbeat_seconds)

    def _defer_item(self, item: ScanItem, retry_at: float, *, now: float) -> None:
        """Release a claimed item's lease and remember when it may retry.

        A deferral is not a health event: the item keeps its prior state and
        attempt/failure counters, and the retry time is kept in memory (not
        persisted as a failure).  ``report.next_retry_at`` falls back to the
        earliest in-memory deferral when the store has no pending retry.
        """
        key = item.unit_key
        if self.store.release_lease(key, self.owner, now=now):
            self._deferred_until[key] = retry_at

    def _release_quietly(self, unit_key: str) -> None:
        try:
            self.store.release_lease(unit_key, self.owner, now=self.clock())
        except Exception:  # pragma: no cover - defensive
            pass

    def _quota_exhausted_for_unit(self, unit_key: str) -> bool:
        if self.urls_limit <= 0:
            return False
        unit = self._units.get(unit_key)
        if unit is None:
            return False
        refs = self._unit_refs.get(unit_key) or unit.refs
        if not refs:
            return False
        for ref in refs:
            if (ref.category, ref.name) not in self._quota_counts:
                return False
            if self._quota_counts[(ref.category, ref.name)] < self.urls_limit:
                return False
        return True

    def _has_unmet_ref(self, unit: ScanUnit) -> bool:
        if self.urls_limit <= 0:
            return True
        for ref in self._unit_refs.get(unit.unit_key) or unit.refs:
            if self._quota_counts.get((ref.category, ref.name), 0) < self.urls_limit:
                return True
        return False

    def _count_fresh_units(self) -> int:
        if not self._units or self.ttl_seconds <= 0:
            return 0
        now = self.clock()
        fresh = 0
        for key in self._units:
            item = self.store.get_item(key)
            if item is None or item.state != ITEM_DONE:
                continue
            if item.next_retry_at is None or item.next_retry_at > now:
                fresh += 1
        return fresh

    # ------------------------------------------------------------------
    # Worker: heartbeat + probe + outcome handling
    # ------------------------------------------------------------------

    async def _probe_worker(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        report: RunReport,
        token: str | None = None,
    ) -> None:
        key = item.unit_key
        heartbeat = asyncio.create_task(self._heartbeat(key))
        outcome: ProbeOutcome | None = None
        try:
            async with self._run_semaphore:  # type: ignore[union-attr]
                if self._should_stop():
                    self._release_quietly(key)
                    report.cancelled += 1
                    self._release_half_open_held(token, now=self.clock())
                    return
                outcome = await self._call_prober(item)
        except asyncio.CancelledError:
            self._release_quietly(key)
            report.cancelled += 1
            self._release_half_open_held(token, now=self.clock())
            raise
        finally:
            heartbeat.cancel()
            try:
                await heartbeat
            except (asyncio.CancelledError, Exception):
                pass
        if outcome is None:
            self._release_quietly(key)
            self._release_half_open_held(token, now=self.clock())
            return
        await self._handle_outcome(item, decision, outcome, report, token=token)

    async def _heartbeat(self, unit_key: str) -> None:
        """Renew ``unit_key``'s lease every ``heartbeat_seconds`` while probing."""
        while True:
            await self._sleep(self.heartbeat_seconds)
            try:
                renewed = self.store.renew_lease(
                    unit_key,
                    self.owner,
                    now=self.clock(),
                    lease_seconds=self.lease_seconds,
                )
            except Exception:  # pragma: no cover - defensive
                renewed = False
            if not renewed:
                return

    async def _call_prober(self, item: ScanItem) -> ProbeOutcome:
        url = item.url
        headers = item.headers
        try:
            kwargs: dict[str, Any] = {}
            if self._prober_kwargs:
                available = {
                    "timeout": self.timeout,
                    "session": self._session,
                    "http_semaphore": self._http_semaphore,
                    "probe_semaphore": self._probe_semaphore,
                    "filter_resolution": self._filter_resolution,
                }
                for name in self._prober_kwargs:
                    kwargs[name] = available[name]
            if kwargs:
                result = self.prober(url, headers, **kwargs)
            else:
                result = self.prober(url, headers)
            outcome = await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_class = _errors.classify_exception(exc)
            outcome = ProbeOutcome(
                url=url,
                ok=False,
                error_class=error_class,
                stage="prober",
            )
        if isinstance(outcome, ProbeOutcome):
            return outcome
        if isinstance(outcome, dict):
            return ProbeOutcome(
                url=outcome.get("url", url),
                ok=bool(outcome.get("ok", True)),
                result=dict(outcome.get("result") or {}),
                error_class=_as_error_class(outcome.get("error_class")),
                stage=str(outcome.get("stage") or ""),
                resolved_ip=outcome.get("resolved_ip"),
                retry_after=outcome.get("retry_after"),
                quality_flags=tuple(
                    _as_error_class(f) for f in (outcome.get("quality_flags") or ())
                    if _as_error_class(f) is not None
                ),
                latency_ms=outcome.get("latency_ms"),
            )
        return ProbeOutcome(url=url, ok=bool(outcome))

    # ------------------------------------------------------------------
    # Outcome handling
    # ------------------------------------------------------------------

    async def _handle_outcome(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        outcome: ProbeOutcome,
        report: RunReport,
        *,
        token: str | None = None,
    ) -> None:
        key = item.unit_key
        now = self.clock()
        outcome = self._normalize_outcome(item, outcome)
        error_class = outcome.error_class
        if error_class is None and not outcome.ok and outcome.quality_flags:
            error_class = outcome.quality_flags[0]

        # Local failure: release the lease, never penalise.
        if is_local_error(error_class):
            self._release_quietly(key)
            report.cancelled += 1
            self._release_half_open_held(token, now=now)
            # Do not immediately re-claim and re-probe the same item in this run
            # nor on a following run at the same clock instant.
            self._deferred_this_run.add(key)
            if self.local_error_defer_seconds > 0:
                self._deferred_until[key] = now + self.local_error_defer_seconds
            return

        # Success or quality rejection with ok=True.
        if outcome.ok:
            await self._handle_success(item, decision, outcome, report, now=now, token=token)
            return

        # Quality rejection reported with ok=False and a quality error class.
        if is_quality_error(error_class) or outcome.is_quality_failure:
            # Still a completed attempt with a stored result; no health impact.
            await self._store_quality_failure(
                item, decision, outcome, report, now=now, token=token
            )
            return

        # Remote health failure.  ``report.probed`` is incremented by the
        # handler only after the item transition commits, so an unowned
        # (lease-lost) outcome is never counted.
        await self._handle_health_failure(item, decision, outcome, report, now=now, token=token)

    def _normalize_outcome(self, item: ScanItem, outcome: ProbeOutcome) -> ProbeOutcome:
        if outcome.url == item.url:
            return outcome
        return ProbeOutcome(
            url=item.url,
            ok=outcome.ok,
            result=dict(outcome.result or {}),
            error_class=_as_error_class(outcome.error_class) if outcome.error_class is not None else None,
            stage=outcome.stage,
            resolved_ip=outcome.resolved_ip,
            retry_after=outcome.retry_after,
            quality_flags=tuple(
                _as_error_class(f) for f in (outcome.quality_flags or ())
                if _as_error_class(f) is not None
            ),
            latency_ms=outcome.latency_ms,
        )

    async def _drain_pending_reannounce(
        self, report: RunReport, *, now: float
    ) -> None:
        """Fan already-completed results out to refs that joined later.

        A late-discovered channel ref shares an already-probed URL unit; its
        stored result is refreshed with all refs and re-announced (without
        re-probing) so the new channel/category receives the result.  Quality
        flags are preserved so a rejected result stays invalid for ranking.
        """
        pending = list(self._pending_reannounce)
        self._pending_reannounce.clear()
        for key in pending:
            if self._should_stop():
                self._pending_reannounce.add(key)
                continue
            if key not in self._units:
                continue
            item = self.store.get_item(key)
            if item is None or item.state != ITEM_DONE:
                continue
            result = dict(item.result or {})
            self._refresh_result_refs(item, result)
            if not self.store.update_result(key, result, now=now):
                continue
            stored = self.store.get_item(key) or item
            flags = tuple(
                ec
                for ec in (
                    _as_error_class(f)
                    for f in (result.get("quality_flags") or ())
                )
                if ec is not None
            )
            outcome = ProbeOutcome(
                url=stored.url,
                ok=not flags,
                result=dict(result),
                error_class=(flags[0] if flags else None),
                resolved_ip=result.get("resolved_ip"),
                quality_flags=flags,
                latency_ms=result.get("latency_ms"),
            )
            await self._invoke_callback(stored, outcome)

    def _refresh_result_refs(self, item: ScanItem, result: dict) -> None:
        unit = self._units.get(item.unit_key)
        refs = self._unit_refs.get(item.unit_key) or (unit.refs if unit else [])
        payload = [
            {
                "category": ref.category,
                "name": ref.name,
                "source": ref.source,
            }
            for ref in refs
        ]
        result["refs"] = payload
        if len(payload) == 1:
            result["cate"] = payload[0]["category"]
            result["name"] = payload[0]["name"]
            if payload[0]["source"] is not None:
                result.setdefault("source", payload[0]["source"])
        else:
            result.pop("cate", None)
            result.pop("name", None)

    def _build_result(self, item: ScanItem, outcome: ProbeOutcome, *, stale: bool = False) -> dict:
        """Merge probe metrics, quality flags, refs and convenience keys."""
        result: dict[str, Any] = dict(outcome.result or {})
        flags = [
            f.value if isinstance(f, ErrorClass) else str(f)
            for f in (outcome.quality_flags or ())
        ]
        if flags or is_quality_error(outcome.error_class):
            # Preserve existing flags; include an error_class quality reject.
            if not flags and outcome.error_class is not None:
                flags = [
                    outcome.error_class.value
                    if isinstance(outcome.error_class, ErrorClass)
                    else str(outcome.error_class)
                ]
            existing = result.get("quality_flags")
            merged: list[str] = []
            if isinstance(existing, list):
                for entry in existing:
                    text = entry.value if isinstance(entry, ErrorClass) else str(entry)
                    if text not in merged:
                        merged.append(text)
            for text in flags:
                if text not in merged:
                    merged.append(text)
            result["quality_flags"] = merged
        elif "quality_flags" in result and result["quality_flags"] is None:
            result.pop("quality_flags", None)
        if outcome.latency_ms is not None:
            result.setdefault("latency_ms", outcome.latency_ms)

        unit = self._units.get(item.unit_key)
        refs = self._unit_refs.get(item.unit_key) or (unit.refs if unit else [])
        ref_payload = [
            {
                "category": ref.category,
                "name": ref.name,
                "source": ref.source,
            }
            for ref in refs
        ]
        result["refs"] = ref_payload
        if len(ref_payload) == 1:
            result["cate"] = ref_payload[0]["category"]
            result["name"] = ref_payload[0]["name"]
            if ref_payload[0]["source"] is not None:
                result.setdefault("source", ref_payload[0]["source"])
        if outcome.resolved_ip:
            result.setdefault("resolved_ip", outcome.resolved_ip)
        if stale:
            result["stale"] = True
        return result

    async def _handle_success(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        outcome: ProbeOutcome,
        report: RunReport,
        *,
        now: float,
        token: str | None = None,
    ) -> None:
        key = item.unit_key
        result = self._build_result(item, outcome)
        committed = self.store.complete_item(
            key,
            self.owner,
            result,
            now=now,
            ttl_seconds=self.ttl_seconds,
        )
        if not committed:
            # Lease lost/reclaimed: do not announce or change counters, but
            # release any half-open slot this worker still holds.
            self._release_half_open_held(token, now=now)
            return
        report.probed += 1
        self._completed_this_run.add(key)
        report.succeeded += 1
        if not outcome.is_quality_failure:
            # Quality rejections are completed results, but must never close
            # or reset breaker health (they are not availability evidence).
            self._record_quota_success(item, outcome)
            self._close_circuits_on_success(item, decision, outcome, now=now, token=token)
        self._release_half_open_held(token, now=now)
        stored = self.store.get_item(key) or item
        await self._invoke_callback(stored, outcome)

    async def _store_quality_failure(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        outcome: ProbeOutcome,
        report: RunReport,
        *,
        now: float,
        token: str | None = None,
    ) -> None:
        # A quality rejection with ok=False is still a completed result for the
        # item (result metrics stored) but never touches breaker health and
        # never fills a channel's valid quota.
        key = item.unit_key
        result = self._build_result(item, outcome)
        committed = self.store.complete_item(
            key, self.owner, result, now=now, ttl_seconds=self.ttl_seconds
        )
        if not committed:
            self._release_half_open_held(token, now=now)
            return
        report.probed += 1
        self._completed_this_run.add(key)
        report.failed += 1
        self._bump_error(report, outcome.error_class)
        # Quality never updates or closes breakers; just release the held
        # half-open trial slot so another probe may try later.
        self._release_half_open_held(token, now=now)
        stored = self.store.get_item(key) or item
        await self._invoke_callback(stored, outcome)

    def _close_circuits_on_success(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        outcome: ProbeOutcome,
        *,
        now: float,
        token: str | None = None,
    ) -> None:
        url = item.url
        host = item.host or host_for_url(url)
        ip = outcome.resolved_ip or decision.ip_key or self._peek_ip(host)
        for scope, scope_key in (
            (Scope.URL.value, url),
            (Scope.HOST.value, host),
            (Scope.IP.value, ip),
        ):
            if not scope_key:
                continue
            existing = self.store.get_scope_health(scope, scope_key)
            if existing is None:
                continue
            if existing.state == CIRCUIT_HALF_OPEN and not self._owns_half_open(
                existing, scope, scope_key, token
            ):
                # Another worker owns this half-open trial; its outcome decides.
                continue
            if existing.state != CIRCUIT_CLOSED or existing.failures:
                self.store.close_circuit(scope, scope_key, now=now)
        # A success clears only this URL's host evidence and its host from the
        # IP evidence, keeping failures recorded for other URLs/hosts.
        if host:
            failed = self._failed_host_urls.get(host)
            if failed is not None:
                failed.discard(url)
                if not failed:
                    self._failed_host_urls.pop(host, None)
        if ip:
            failed_hosts = self._failed_ip_hosts.get(ip)
            if failed_hosts is not None:
                failed_hosts.discard(host or url)
                if not failed_hosts:
                    self._failed_ip_hosts.pop(ip, None)
        self._deferred_until.pop(item.unit_key, None)

    def _owns_half_open(
        self,
        health: ScopeHealth,
        scope: str,
        scope_key: str,
        token: str | None,
    ) -> bool:
        """True when ``token`` legitimately holds a trial slot on this circuit.

        Checked against this worker's own held-slot list, so a worker can never
        close a circuit owned by another (or an unrelated None-owned) trial.
        """
        if token is None:
            return False
        if health.half_open_owner == token:
            return True
        # With half_open_limit > 1, store.half_open_owner points at the latest
        # slot; this worker owns the trial if it actually holds a slot.
        return (scope, scope_key) in self._half_open_held.get(token, ())

    def _close_half_open_trials(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        *,
        now: float,
        token: str | None = None,
    ) -> None:
        url = item.url
        host = item.host or host_for_url(url)
        ip = decision.ip_key
        for scope, scope_key in (
            (Scope.URL.value, url),
            (Scope.HOST.value, host),
            (Scope.IP.value, ip),
        ):
            if not scope_key:
                continue
            existing = self.store.get_scope_health(scope, scope_key)
            if existing is None:
                continue
            if existing.state == CIRCUIT_HALF_OPEN and self._owns_half_open(
                existing, scope, scope_key, token
            ):
                self.store.close_circuit(scope, scope_key, now=now)

    def _release_half_open_held(self, token: str | None, *, now: float) -> None:
        """Release only the half-open slots held by ``token`` (one worker)."""
        if token is None:
            return
        pairs = self._half_open_held.pop(token, None)
        if not pairs:
            return
        for scope, scope_key in pairs:
            try:
                # Remove just this worker's slot row; ``release_half_open``
                # keeps another worker's representative owner fields intact
                # when slots remain, and clears them when none do.
                self.store.release_half_open(scope, scope_key, token, now=now)
            except Exception:  # pragma: no cover - defensive (store closed)
                pass

    def _record_quota_success(self, item: ScanItem, outcome: ProbeOutcome) -> None:
        valid = (
            outcome.ok
            and outcome.error_class is None
            and not outcome.quality_flags
        )
        if not valid or self.urls_limit <= 0:
            return
        unit = self._units.get(item.unit_key)
        refs = self._unit_refs.get(item.unit_key) or (unit.refs if unit else [])
        channels = {(ref.category, ref.name) for ref in refs}
        for channel in channels:
            self._quota_counts[channel] = self._quota_counts.get(channel, 0) + 1
        # Mark any other registered-but-unclaimed units for now-exhausted
        # channels lazily; gating happens at dispatch time.

    async def _handle_health_failure(
        self,
        item: ScanItem,
        decision: "_CircuitDecision",
        outcome: ProbeOutcome,
        report: RunReport,
        *,
        now: float,
        token: str | None = None,
    ) -> None:
        key = item.unit_key
        error_class = outcome.error_class or ErrorClass.UNKNOWN
        ec = error_class if isinstance(error_class, ErrorClass) else _as_error_class(error_class) or ErrorClass.UNKNOWN
        policy = self.policy.policy_for(ec)
        url = item.url
        host = item.host or host_for_url(url)

        # Resolve IP evidence lazily when transport failures lack an explicit IP.
        ip = outcome.resolved_ip or decision.ip_key
        if ip is None and host and self.resolver is not None and self._is_transport_error(ec):
            try:
                ip = await self.resolver.resolve(host, now=self.clock())
            except Exception:
                ip = None

        # --- Read-only computation of every transition -----------------
        # Nothing (store health, evidence maps, report counters, callbacks)
        # is mutated until ``mark_failed`` commits ownership of the item.
        url_health = self.store.get_scope_health(Scope.URL.value, url)
        url_failures = (url_health.failures if url_health is not None else 0) + 1
        url_delay = self._delay(ec, url_failures, Scope.URL, url, outcome.retry_after, now)
        url_open_until: float | None = None

        url_policy_scope = self._resolve_scope(policy.scope)
        promote_single = bool(getattr(policy, "promote_on_single", False))
        if url_policy_scope is Scope.HOST and promote_single:
            # Host-immediate failure: URL failure is evidence but the URL
            # circuit itself need not open; the host opens below.
            url_open_until = None
        elif not policy.retryable:
            url_open_until = now + max(float(policy.max_backoff or 0.0), url_delay)
        else:
            url_open_until = now + url_delay

        # HOST scope promotion.  The built-in per-error-class policy sets the
        # floor (content/HTTP errors need several distinct failing URLs,
        # host-level errors promote from one); the config threshold can only
        # raise that floor, never undercut the policy.
        host_open_until: float | None = None
        host_health = (
            self.store.get_scope_health(Scope.HOST.value, host) if host else None
        )
        host_failures = (host_health.failures if host_health is not None else 0) + 1
        host_urls_after = set(self._failed_host_urls.get(host or "", set()))
        if url_open_until is not None:
            host_urls_after.add(url)
        host_promoted = False
        if host:
            distinct_host_urls = len(host_urls_after)
            promoted_scope = self._should_promote(ec, distinct_host_urls, Scope.HOST)
            if promoted_scope is Scope.HOST and (
                promote_single
                or distinct_host_urls >= max(1, int(self.host_promote_after))
            ):
                host_promoted = True
                host_delay = self._delay(
                    ec, host_failures, Scope.HOST, host, outcome.retry_after, now
                )
                host_open_until = now + host_delay

        # IP scope promotion (transport evidence only, keyed by distinct
        # failing hosts rather than URLs: several dead paths on one hostname
        # under one IP are a host problem, not an edge-IP problem).
        ip_open_until: float | None = None
        ip_hosts_after = set(self._failed_ip_hosts.get(ip, set())) if ip else set()
        if ip and self._is_transport_error(ec):
            ip_hosts_after.add(host or url)
            ip_distinct_hosts = len(ip_hosts_after)
            if (
                ip_distinct_hosts >= self.ip_promote_after
                and self._should_promote(ec, ip_distinct_hosts, Scope.IP) is Scope.IP
            ):
                ip_health = self.store.get_scope_health(Scope.IP.value, ip)
                ip_failures = (ip_health.failures if ip_health is not None else 0) + 1
                ip_delay = self._delay(ec, ip_failures, Scope.IP, ip, outcome.retry_after, now)
                ip_open_until = now + ip_delay

        item_failures = item.failures + 1
        item_delay_key = host if (host_promoted and host) else url
        item_delay_scope = Scope.HOST if (host_promoted and host) else Scope.URL
        item_delay = self._delay(
            ec, item_failures, item_delay_scope, item_delay_key, outcome.retry_after, now
        )
        if not policy.retryable:
            non_retry_wait = max(float(policy.max_backoff or 0.0), item_delay)
            if outcome.retry_after is not None:
                non_retry_wait = max(non_retry_wait, float(outcome.retry_after))
            item_delay = max(item_delay, non_retry_wait)
        next_retry_at = now + item_delay
        for candidate in (url_open_until, host_open_until, ip_open_until):
            if candidate is not None and candidate > next_retry_at:
                next_retry_at = candidate
        next_retry_at = max(next_retry_at, now + 1e-6)

        # --- Commit the item failure; only act if we still own the lease ---
        committed = self.store.mark_failed(
            key, self.owner, ec.value, next_retry_at, now=now
        )
        if not committed:
            # Lease was lost/expired/reclaimed: do not touch breaker health,
            # evidence, report counts, or invoke the callback on unowned state.
            self._release_half_open_held(token, now=now)
            return

        prior_result = item.result if isinstance(item.result, dict) else None
        prior_result_at = item.result_at
        stored_now = self.store.get_item(key)
        if stored_now is not None:
            # ``mark_failed`` preserves the last-known-good result.
            prior_result = stored_now.result if isinstance(stored_now.result, dict) else None
            prior_result_at = stored_now.result_at
            item = stored_now

        # --- Apply breaker/evidence transitions (only after commit) ----
        if outcome.resolved_ip and host:
            self._observed_host_ips[host] = outcome.resolved_ip
        if ip and host and outcome.resolved_ip is None and self._is_transport_error(ec):
            self._observed_host_ips.setdefault(host, ip)

        if url_open_until is not None:
            self.store.open_circuit(
                Scope.URL.value,
                url,
                open_until=url_open_until,
                error_class=ec.value,
                now=now,
            )
            if host:
                self._failed_host_urls.setdefault(host, set()).add(url)
        else:
            self._record_url_failure_evidence(url, ec, url_failures, now)

        if host_promoted and host_open_until is not None and host:
            self.store.open_circuit(
                Scope.HOST.value,
                host,
                open_until=host_open_until,
                error_class=ec.value,
                now=now,
            )

        if ip and self._is_transport_error(ec):
            self._failed_ip_hosts[ip] = ip_hosts_after
            if ip_open_until is not None:
                self.store.open_circuit(
                    Scope.IP.value,
                    ip,
                    open_until=ip_open_until,
                    error_class=ec.value,
                    now=now,
                )

        report.probed += 1
        self._completed_this_run.add(key)
        report.failed += 1
        self._bump_error(report, ec)
        if host:
            self._failed_host_urls.setdefault(host, set()).add(url)

        # Re-open clears half-open ownership; release any remaining held slots
        # for this worker only.
        self._release_half_open_held(token, now=now)

        # Stale retention: a failed revalidation keeps last-known-good and
        # re-announces it flagged stale while inside stale_grace_seconds.
        if prior_result is not None:
            reference_time = prior_result_at if prior_result_at is not None else now
            age = now - reference_time
            if self.stale_grace_seconds <= 0 or age <= self.stale_grace_seconds:
                report.stale_served += 1
                stale_item = self.store.get_item(key) or item
                stale_result = dict(prior_result)
                stale_result["stale"] = True
                # Announce a copy carrying the stale last-known-good result;
                # the store keeps the original intact.
                announced = ScanItem(**{**stale_item.__dict__})
                announced.result = stale_result
                await self._invoke_callback(announced, outcome)
                return
        stored = self.store.get_item(key) or item
        await self._invoke_callback(stored, outcome)

    def _record_url_failure_evidence(self, url: str, ec: ErrorClass, failures: int, now: float) -> None:
        # Used when policy promotes immediately to HOST: still persist URL
        # failure evidence so escalation and observability see it, without
        # opening a URL circuit (the host circuit covers it).
        health = self.store.get_scope_health(Scope.URL.value, url)
        if health is None:
            health = ScopeHealth(scope=Scope.URL.value, key=url, failures=0)
        health.failures = failures
        health.last_error_class = ec.value
        health.updated_at = now
        self.store.save_scope_health(health)

    async def _invoke_callback(self, item: ScanItem, outcome: ProbeOutcome) -> None:
        callback = self.result_callback
        if callback is None:
            return
        try:
            result = callback(item, outcome)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[scan-scheduler] result_callback failed: {exc!r}", file=sys.stderr)

    # ------------------------------------------------------------------
    # Policy helpers
    # ------------------------------------------------------------------

    def _delay(
        self,
        ec: ErrorClass,
        failures: int,
        scope: Scope,
        key: str,
        retry_after: float | None,
        now: float,
    ) -> float:
        try:
            delay = self.policy.backoff_delay(
                ec,
                max(1, int(failures)),
                scope=scope,
                key=key,
                retry_after=retry_after,
                now=now,
                base_backoff=self.backoff_base or None,
                max_backoff=self.backoff_max or None,
            )
        except TypeError:
            # Custom policy objects with the legacy signature (no bounds).
            try:
                delay = self.policy.backoff_delay(
                    ec,
                    max(1, int(failures)),
                    scope=scope,
                    key=key,
                    retry_after=retry_after,
                    now=now,
                )
            except Exception:
                delay = 60.0
        except Exception:
            delay = 60.0
        return max(0.0, float(delay or 0.0))

    def _should_promote(self, ec: ErrorClass, distinct: int, evidence_scope: Scope) -> Scope | None:
        """Ask the policy module whether ``ec`` promotes at ``distinct`` evidence.

        Falls back to the policy object's own ``should_promote`` when a custom
        policy object is injected, and returns ``None`` for policy objects that
        expose neither (so a minimal custom policy cannot open breakers).
        """
        checker = getattr(self.policy, "should_promote", None)
        if checker is None:
            checker = _policy.should_promote
        try:
            return checker(ec, distinct_urls=max(1, int(distinct)), scope=evidence_scope)
        except TypeError:
            try:
                return checker(ec, distinct_urls=max(1, int(distinct)))
            except Exception:
                return None
        except Exception:
            return None

    @staticmethod
    def _resolve_scope(scope) -> Scope | None:
        if scope is None:
            return None
        if isinstance(scope, Scope):
            return scope
        try:
            return Scope(scope)
        except ValueError:
            return None

    @staticmethod
    def _is_transport_error(ec: ErrorClass) -> bool:
        return ec in (
            ErrorClass.DNS_NXDOMAIN,
            ErrorClass.DNS_TRANSIENT,
            ErrorClass.CONNECT_TIMEOUT,
            ErrorClass.CONNECT_REFUSED,
            ErrorClass.TLS_ERROR,
            ErrorClass.CONNECTION_RESET,
            ErrorClass.REQUEST_TIMEOUT,
        )

    @staticmethod
    def _bump_error(report: RunReport, error_class) -> None:
        if error_class is None:
            key = "unknown"
        elif isinstance(error_class, ErrorClass):
            key = error_class.value
        else:
            key = str(error_class)
        report.errors_by_class[key] = report.errors_by_class.get(key, 0) + 1

    # ------------------------------------------------------------------
    # Report finalization
    # ------------------------------------------------------------------

    def _finalize_report(self, report: RunReport) -> None:
        report.total_items = len(self._units)
        try:
            stats = self.store.snapshot_stats(now=self.clock())
        except Exception:  # pragma: no cover - defensive
            stats = {}
        report.open_circuits = {
            scope: list(keys) for scope, keys in (stats.get("open_circuits") or {}).items()
        }
        report.quarantined_sources = int(stats.get("quarantined_sources") or 0)
        report.next_retry_at = stats.get("next_retry_at")
        if report.next_retry_at is None:
            deferred = [t for t in self._deferred_until.values() if t > self.clock()]
            if deferred:
                report.next_retry_at = min(deferred)


class _CircuitDecision:
    """Result of inspecting circuits for one claimed item."""

    __slots__ = ("blocked", "retry_at", "half_open_scopes", "url_key", "host_key", "ip_key")

    def __init__(self) -> None:
        self.blocked = False
        self.retry_at: float | None = None
        self.half_open_scopes: list[tuple[str, str]] = []
        self.url_key: str | None = None
        self.host_key: str | None = None
        self.ip_key: str | None = None
