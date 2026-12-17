"""Source health manager: quarantine, exponential backoff and half-open recovery.

Bridges :class:`updates.subscribe.source_fetcher.SourceFetchOutcome` and the
durable ``sources`` table in :class:`utils.scan.store.ScanStateStore`.

Semantics (documented choices)
------------------------------
* Every :meth:`SourceHealthManager.record_outcome` call is exactly one fetch
  attempt and increments ``yield_total`` once through the store.  A successful
  outcome also increments ``yield_success``; a zero-entry success still counts
  as a success (the source worked, it simply yielded nothing).
* Health-relevant failures (``outcome.counts_toward_source_health`` is True)
  increment ``failures`` and quarantine the source until ``now + cooldown``.
  The cooldown is policy-driven, source-scoped::

      cooldown = min(max_quarantine,
                     max(base_quarantine,
                         backoff_delay(error_class, failures,
                                       scope=Scope.SOURCE, key=source,
                                       now=now)))

  ``backoff_delay`` is pure and deterministic for a given
  ``(error_class, failures, source)``; the floor keeps short policy bases (e.g.
  ``http_rate_limit`` at 30s) at ``base_quarantine`` while larger bases (e.g.
  ``dns_nxdomain``) still win.  ``SourceFetchOutcome`` carries no
  ``retry_after`` field, so HTTP 429 falls back to the policy backoff.
* Non-health failures (``counts_toward_source_health`` False: empty/invalid
  content) are delegated to the store with ``quarantined_until=None``: they
  count as one attempt (``yield_total + 1``, ``failures + 1``,
  ``last_error_class`` updated) but never start or extend a quarantine and
  leave the source state untouched, so a reachable-but-empty source remains
  available.  ``failures`` therefore counts all failure outcomes; only
  health-relevant failures compute and apply a cooldown.
* Half-open recovery: once an expired quarantine is reached, ``is_available``
  becomes True and :meth:`claim_probe` admits exactly ONE probe at a time.
  Claims are tracked in memory per manager instance with a lease
  (``probe_lease_seconds``, defaulting to the store lease) so a crashed probe
  cannot block forever.  A restart loses only the transient in-flight claim,
  never the durable quarantine/failure/yield state.  ``record_outcome`` and
  :meth:`release_probe` clear the claim; releasing never penalises the source.
* Snapshots: only successful outcomes are saved (failed outcomes are never
  reused).  One deterministic JSON file per source lives under
  ``snapshot_dir`` (``sha256(source)[:16] + ".json"``); :meth:`cached_outcome`
  returns a fresh successful snapshot or ``None``.
* This module NEVER edits ``config/subscribe.txt`` or any file outside
  ``snapshot_dir``; source failures are handled solely through quarantine.
"""
from __future__ import annotations

import hashlib
import os
import threading
import time
from typing import Any, Callable, Iterable

from utils.scan.contracts import (
    SOURCE_ACTIVE,
    SOURCE_QUARANTINED,
    Scope,
    SourceHealth,
)
from utils.scan.policy import backoff_delay
from utils.scan.store import ScanStateStore

__all__ = ["SourceHealthManager"]


def _config_max_quarantine(default: float) -> float:
    """Best-effort read of the optional ``scan_source_quarantine_seconds``."""
    try:
        from utils.config import config as _config
    except Exception:  # pragma: no cover - config-less standalone use
        return default
    raw = getattr(_config, "scan_source_quarantine_seconds", None)
    if raw is None:
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return default
    # A configured 0 (or negative) explicitly disables quarantine; only a
    # missing/unparseable value falls back to the default.
    return value if value > 0 else 0.0


class SourceHealthManager:
    """Quarantine/backoff and yield accounting for subscribe/local sources."""

    def __init__(
        self,
        store: ScanStateStore,
        *,
        clock: Callable[[], float] = time.time,
        base_quarantine: float = 60.0,
        max_quarantine: float | None = None,
        snapshot_dir: str | os.PathLike[str] | None = None,
        snapshot_ttl_seconds: float = 1800.0,
        probe_lease_seconds: float | None = None,
    ) -> None:
        self.store = store
        self._clock = clock
        self.base_quarantine = float(base_quarantine)
        if max_quarantine is None:
            default_max = max(self.base_quarantine, 1800.0)
            max_quarantine = _config_max_quarantine(default_max)
        self.max_quarantine = max(0.0, float(max_quarantine))
        self.snapshot_dir = os.fspath(snapshot_dir) if snapshot_dir is not None else None
        self.snapshot_ttl_seconds = float(snapshot_ttl_seconds)
        self.probe_lease_seconds = float(
            probe_lease_seconds
            if probe_lease_seconds is not None
            else getattr(store, "lease_seconds", 60.0)
        )
        # source -> expiry timestamp of the in-flight half-open probe claim.
        self._probes: dict[str, float] = {}
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Time / clock helpers
    # ------------------------------------------------------------------

    def _now(self, now: float | None) -> float:
        return float(self._clock() if now is None else now)

    # ------------------------------------------------------------------
    # Availability
    # ------------------------------------------------------------------

    def is_available(self, source: str, *, now: float | None = None) -> bool:
        """True when ``source`` may be fetched now.

        Active/unknown sources are always available; a quarantined source is
        available once its cooldown expired (eligible for a half-open probe).
        A quarantined source with no deadline is unavailable.
        """
        at = self._now(now)
        health = self.store.get_source(source)
        if health is None or health.state != SOURCE_QUARANTINED:
            return True
        until = health.quarantined_until
        return until is not None and until <= at

    def next_retry_at(self, source: str, *, now: float | None = None) -> float | None:
        """Quarantine deadline for a still-cooling-down source, else ``None``."""
        at = self._now(now)
        health = self.store.get_source(source)
        if health is None or health.state != SOURCE_QUARANTINED:
            return None
        until = health.quarantined_until
        if until is not None and until > at:
            return until
        return None

    def filter_available(
        self, sources: Iterable[str], *, now: float | None = None
    ) -> list[str]:
        """Return the subset of ``sources`` that :meth:`is_available` now."""
        at = self._now(now)
        return [s for s in sources if self.is_available(s, now=at)]

    def select_due_sources(
        self, sources: Iterable[str], *, now: float | None = None
    ) -> tuple[list[str], list[str]]:
        """Split ``sources`` into ``(available, quarantined)``."""
        at = self._now(now)
        available: list[str] = []
        quarantined: list[str] = []
        for source in sources:
            if self.is_available(source, now=at):
                available.append(source)
            else:
                quarantined.append(source)
        return available, quarantined

    # ------------------------------------------------------------------
    # Half-open probe claims
    # ------------------------------------------------------------------

    def _claim_live(self, source: str, at: float) -> bool:
        with self._lock:
            expires = self._probes.get(source)
            if expires is None:
                return False
            if expires <= at:
                self._probes.pop(source, None)
                return False
            return True

    def claim_probe(self, source: str, *, now: float | None = None) -> bool:
        """Claim the right to fetch ``source`` now.

        Active/unknown sources are always claimable.  A quarantined source is
        claimable only when its cooldown has expired AND no other live probe
        claim is held; the successful claim records an in-memory lease of
        ``probe_lease_seconds``.
        """
        at = self._now(now)
        if not self.is_available(source, now=at):
            return False
        health = self.store.get_source(source)
        if health is not None and health.state == SOURCE_QUARANTINED:
            with self._lock:
                if self._claim_live(source, at):
                    return False
                self._probes[source] = at + self.probe_lease_seconds
            return True
        return True

    def release_probe(self, source: str) -> None:
        """Drop any in-flight probe claim without penalising the source."""
        with self._lock:
            self._probes.pop(source, None)

    def probe_in_flight(self, source: str, *, now: float | None = None) -> bool:
        return self._claim_live(source, self._now(now))

    # ------------------------------------------------------------------
    # Cooldown
    # ------------------------------------------------------------------

    def cooldown_for(
        self,
        source: str,
        failures: int,
        error_class: str | None,
        *,
        now: float | None = None,
    ) -> float:
        """Deterministic quarantine cooldown for the ``failures``-th failure."""
        ceiling = float(self.max_quarantine)
        if ceiling <= 0.0:
            # Quarantine disabled (``scan_source_quarantine_seconds = 0``).
            return 0.0
        policy_scope_delay = backoff_delay(
            error_class,
            failures,
            scope=Scope.SOURCE,
            key=source,
            now=now,
        )
        floor = max(0.0, self.base_quarantine)
        ceiling = max(floor, ceiling)
        return min(ceiling, max(floor, policy_scope_delay))

    # ------------------------------------------------------------------
    # Outcomes
    # ------------------------------------------------------------------

    def record_outcome(
        self, outcome: Any, *, now: float | None = None
    ) -> SourceHealth:
        """Apply one fetch attempt to durable source health and yield stats."""
        at = self._now(now)
        source = outcome.source
        self.release_probe(source)

        if outcome.ok:
            health = self.store.record_source_success(source, now=at)
            if self.snapshot_dir is not None:
                self._save_snapshot(source, outcome, now=at)
            return health

        existing = self.store.get_source(source)
        prior_failures = existing.failures if existing is not None else 0

        if not outcome.counts_toward_source_health:
            # Content-level problem: count the attempt and the error, but do
            # not quarantine or extend the cooldown.
            return self.store.record_source_failure(
                source,
                outcome.error_class or "unknown",
                quarantined_until=None,
                now=at,
            )

        failures = prior_failures + 1
        cooldown = self.cooldown_for(
            source, failures, outcome.error_class, now=at
        )
        return self.store.record_source_failure(
            source,
            outcome.error_class or "unknown",
            quarantined_until=at + cooldown if cooldown > 0.0 else None,
            now=at,
        )

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------

    def snapshot_path(self, source: str) -> str | None:
        """Deterministic snapshot file for ``source`` (``None`` if disabled)."""
        if self.snapshot_dir is None:
            return None
        digest = hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]
        return os.path.join(self.snapshot_dir, f"{digest}.json")

    def _save_snapshot(self, source: str, outcome: Any, *, now: float) -> None:
        path = self.snapshot_path(source)
        if path is None:
            return
        from updates.subscribe.source_fetcher import save_source_snapshot

        try:
            save_source_snapshot(path, outcome, now=now)
        except Exception:
            # Caching is best-effort; a read-only snapshot dir or an
            # unserializable payload must never turn a successful fetch into
            # a failure.
            pass

    def cached_outcome(
        self, source: str, *, now: float | None = None
    ) -> Any | None:
        """Return a fresh successful cached outcome for ``source``, else None."""
        path = self.snapshot_path(source)
        if path is None:
            return None
        from updates.subscribe.source_fetcher import load_source_snapshot

        return load_source_snapshot(
            path,
            source=source,
            now=self._now(now),
            ttl_seconds=self.snapshot_ttl_seconds,
        )
