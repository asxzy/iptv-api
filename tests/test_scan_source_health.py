"""Tests for source health quarantine/backoff and yield accounting.

Run with the project's working interpreter (local broken certifi shim):

    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_scan_source_health.py -q

No network and no sleeps: a fake clock drives every cooldown/half-open
decision and the durable store lives in ``tmp_path``.
"""
from __future__ import annotations

import asyncio
import builtins
import os

import pytest

import utils.scan.source_health as source_health_module
from utils.scan.contracts import (
    SOURCE_ACTIVE,
    SOURCE_QUARANTINED,
    ErrorClass,
    Scope,
    SourceHealth,
)
from utils.scan.policy import backoff_delay
from utils.scan.source_health import SourceHealthManager
from utils.scan.store import ScanStateStore
from updates.subscribe.source_fetcher import (
    FetchedEntry,
    SourceFetchOutcome,
    stream_available_sources,
)

CHANNEL_ITEMS = {"News": {"CCTV1": [{"url": "http://tpl/1"}]}}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class FakeClock:
    """Deterministic, manually advanced clock."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock):
    st = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=30.0)
    try:
        yield st
    finally:
        st.close()


@pytest.fixture
def manager(store, clock, tmp_path):
    return SourceHealthManager(
        store,
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=600.0,
        snapshot_dir=str(tmp_path / "snapshots"),
        snapshot_ttl_seconds=300.0,
    )


def failure(source: str, error_class: str = "connect_timeout", **kwargs) -> SourceFetchOutcome:
    return SourceFetchOutcome(
        source=source, ok=False, error_class=error_class, error="boom", **kwargs
    )


def success(source: str, entries: int = 1, fetched_at: float = 0.0) -> SourceFetchOutcome:
    return SourceFetchOutcome(
        source=source,
        ok=True,
        entries=tuple(
            FetchedEntry(category="News", name="CCTV1", url=f"http://{i}.example/1.ts")
            for i in range(entries)
        ),
        fetched_at=fetched_at,
    )


# ---------------------------------------------------------------------------
# 1. Quarantine, backoff growth and the cap
# ---------------------------------------------------------------------------


def test_failure_quarantines_until_backoff_deadline(manager, store, clock):
    source = "http://src.example/list.txt"
    at = clock()

    health = manager.record_outcome(failure(source), now=at)

    assert health.state == SOURCE_QUARANTINED
    assert health.failures == 1
    assert health.last_error_class == ErrorClass.CONNECT_TIMEOUT.value
    assert health.quarantined_until == at + manager.base_quarantine
    assert manager.is_available(source) is False
    assert manager.next_retry_at(source) == health.quarantined_until

    clock.advance(manager.base_quarantine - 1)
    assert manager.is_available(source) is False
    assert manager.next_retry_at(source) == health.quarantined_until

    clock.advance(2)
    assert manager.is_available(source) is True
    assert manager.next_retry_at(source) is None
    # The durable row is still quarantined; only the deadline has elapsed.
    assert store.get_source(source).state == SOURCE_QUARANTINED


def test_unknown_source_is_available_and_has_no_retry(manager):
    assert manager.is_available("http://never-seen.example/list.txt") is True
    assert manager.next_retry_at("http://never-seen.example/list.txt") is None


def test_repeated_failures_grow_cooldown_exponentially_and_cap(manager, store, clock):
    source = "http://src.example/list.txt"
    cooldowns: list[float] = []

    for _ in range(6):
        manager.record_outcome(failure(source), now=clock())
        health = store.get_source(source)
        cooldown = health.quarantined_until - clock()
        cooldowns.append(cooldown)
        assert manager.is_available(source) is False
        assert cooldown <= manager.max_quarantine
        clock.advance(cooldown + 1)

    assert cooldowns[0] == pytest.approx(manager.base_quarantine)
    assert cooldowns[1] > cooldowns[0]
    assert cooldowns == sorted(cooldowns)
    assert cooldowns[-1] == pytest.approx(manager.max_quarantine)
    assert store.get_source(source).failures == 6


def test_cooldown_uses_source_scoped_policy_with_base_floor(manager, store, clock):
    source = "http://src.example/list.txt"
    at = clock()

    manager.record_outcome(failure(source, "http_rate_limit"), now=at)
    health = store.get_source(source)

    # Policy base for http_rate_limit is 30s (below the 60s floor), so the
    # floor wins: the cooldown is policy-driven, never a hardcoded constant.
    policy_delay = backoff_delay(
        "http_rate_limit", 1, scope=Scope.SOURCE, key=source, now=at
    )
    assert policy_delay < manager.base_quarantine
    assert health.quarantined_until == at + manager.base_quarantine
    assert manager.cooldown_for(source, 1, "http_rate_limit", now=at) == pytest.approx(
        manager.base_quarantine
    )

    # DNS failures carry a larger policy base than the floor, so it wins.
    other = "http://dns.example/list.txt"
    manager.record_outcome(failure(other, "dns_nxdomain"), now=at)
    expected = min(
        manager.max_quarantine,
        max(
            manager.base_quarantine,
            backoff_delay("dns_nxdomain", 1, scope=Scope.SOURCE, key=other, now=at),
        ),
    )
    assert expected > manager.base_quarantine
    assert store.get_source(other).quarantined_until == at + expected


def test_default_max_quarantine_is_thirty_minutes(store, clock):
    manager = SourceHealthManager(store, clock=clock)
    assert manager.base_quarantine == 60.0
    assert manager.max_quarantine == 1800.0


def test_explicit_zero_max_quarantine_disables_quarantine(store, clock):
    manager = SourceHealthManager(
        store,
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=0,
    )
    source = "http://src.example/list.txt"
    at = clock()

    assert manager.max_quarantine == 0.0
    assert manager.cooldown_for(source, 1, "connect_timeout", now=at) == 0.0

    health = manager.record_outcome(failure(source, "connect_timeout"), now=at)

    assert health.state == SOURCE_ACTIVE
    assert health.quarantined_until is None
    assert health.failures == 1
    assert health.last_error_class == "connect_timeout"
    assert health.yield_total == 1
    assert health.yield_success == 0
    assert manager.is_available(source) is True
    assert manager.next_retry_at(source) is None


def test_config_zero_quarantine_seconds_disables_quarantine(
    store, clock, monkeypatch
):
    import utils.config as config_mod

    monkeypatch.setattr(
        config_mod,
        "config",
        type("Cfg", (), {"scan_source_quarantine_seconds": 0})(),
    )
    manager = SourceHealthManager(store, clock=clock, base_quarantine=60.0)
    source = "http://src.example/list.txt"

    assert manager.max_quarantine == 0.0
    assert manager.cooldown_for(source, 1, "connect_timeout", now=clock()) == 0.0
    health = manager.record_outcome(failure(source), now=clock())
    assert health.state == SOURCE_ACTIVE
    assert health.quarantined_until is None
    assert health.failures == 1
    assert manager.is_available(source) is True


def test_negative_config_quarantine_seconds_is_treated_as_zero(
    store, clock, monkeypatch
):
    import utils.config as config_mod

    monkeypatch.setattr(
        config_mod,
        "config",
        type("Cfg", (), {"scan_source_quarantine_seconds": -30})(),
    )
    manager = SourceHealthManager(store, clock=clock, base_quarantine=60.0)
    assert manager.max_quarantine == 0.0
    assert manager.cooldown_for("http://x.example/list.txt", 1, "connect_timeout") == 0.0


def test_unparseable_config_quarantine_seconds_uses_default(
    store, clock, monkeypatch
):
    import utils.config as config_mod

    monkeypatch.setattr(
        config_mod,
        "config",
        type("Cfg", (), {"scan_source_quarantine_seconds": "not-a-number"})(),
    )
    manager = SourceHealthManager(store, clock=clock, base_quarantine=60.0)
    assert manager.max_quarantine == 1800.0


def test_positive_max_quarantine_still_quarantines(store, clock):
    manager = SourceHealthManager(
        store,
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=600.0,
    )
    source = "http://src.example/list.txt"
    at = clock()

    health = manager.record_outcome(failure(source, "connect_timeout"), now=at)

    assert health.state == SOURCE_QUARANTINED
    assert health.quarantined_until == at + 60.0
    assert health.failures == 1
    assert manager.is_available(source) is False


# ---------------------------------------------------------------------------
# 2. Half-open recovery
# ---------------------------------------------------------------------------


def test_half_open_allows_one_probe_and_success_recovers(manager, store, clock):
    source = "http://src.example/list.txt"
    manager.record_outcome(failure(source), now=clock())

    clock.advance(manager.base_quarantine + 1)
    assert manager.is_available(source) is True
    assert manager.next_retry_at(source) is None

    assert manager.claim_probe(source) is True
    assert manager.claim_probe(source) is False

    manager.release_probe(source)
    assert manager.claim_probe(source) is True

    health = manager.record_outcome(success(source), now=clock())
    assert health.state == SOURCE_ACTIVE
    assert health.failures == 0
    assert health.quarantined_until is None
    assert health.yield_success == 1
    assert health.yield_total == 2
    assert manager.is_available(source) is True
    # Recording the outcome consumes the probe claim.
    assert manager.claim_probe(source) is True

    # A fresh failure after recovery starts again at the base cooldown.
    at = clock()
    health = manager.record_outcome(failure(source), now=at)
    assert health.failures == 1
    assert health.quarantined_until == at + manager.base_quarantine


def test_claim_lease_expires_so_a_dead_probe_cannot_block_forever(manager, clock):
    source = "http://src.example/list.txt"
    manager.record_outcome(failure(source), now=clock())
    clock.advance(manager.base_quarantine + 1)

    assert manager.claim_probe(source) is True
    assert manager.claim_probe(source) is False

    clock.advance(manager.probe_lease_seconds + 1)
    assert manager.claim_probe(source) is True


def test_active_source_is_always_claimable(manager):
    assert manager.claim_probe("http://fresh.example/list.txt") is True
    assert manager.claim_probe("http://fresh.example/list.txt") is True


def test_quarantined_source_without_deadline_needs_manual_release(manager, store, clock):
    source = "http://manual.example/list.txt"
    store.save_source(
        SourceHealth(source=source, state=SOURCE_QUARANTINED, quarantined_until=None)
    )

    assert manager.is_available(source) is False
    assert manager.next_retry_at(source) is None
    assert manager.claim_probe(source) is False


# ---------------------------------------------------------------------------
# 3. Non-health failures never quarantine
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("error_class", ["empty_playlist", "invalid_content", "malformed_playlist"])
def test_non_health_failure_counts_attempt_but_does_not_quarantine(
    manager, store, clock, error_class
):
    source = f"http://{error_class}.example/list.txt"

    outcome = failure(source, error_class)
    assert outcome.counts_toward_source_health is False
    health = manager.record_outcome(outcome, now=clock())

    assert health.state == SOURCE_ACTIVE
    assert health.failures == 1
    assert health.quarantined_until is None
    assert health.yield_success == 0
    assert health.yield_total == 1
    assert health.last_error_class == error_class
    assert manager.is_available(source) is True
    assert manager.next_retry_at(source) is None


def test_non_health_failure_keeps_existing_failure_streak(manager, store, clock):
    source = "http://src.example/list.txt"
    start = clock()
    manager.record_outcome(failure(source), now=start)
    clock.advance(manager.base_quarantine + 1)

    health = manager.record_outcome(failure(source, "empty_playlist"), now=clock())

    # Empty content during a half-open probe is not a health failure: it counts
    # the attempt and updates last_error_class, but the expired quarantine
    # deadline is not extended, so the source stays available.
    assert health.failures == 2
    assert health.yield_total == 2
    assert health.state == SOURCE_QUARANTINED
    assert health.quarantined_until == start + manager.base_quarantine
    assert manager.is_available(source) is True


# ---------------------------------------------------------------------------
# 4. Yield accounting
# ---------------------------------------------------------------------------


def test_yield_counts_successes_and_attempts(manager, store, clock):
    source = "http://src.example/list.txt"

    manager.record_outcome(success(source), now=clock())
    clock.advance(1)
    manager.record_outcome(failure(source), now=clock())
    clock.advance(manager.base_quarantine + 1)
    health = manager.record_outcome(success(source), now=clock())

    assert health.yield_success == 2
    assert health.yield_total == 3
    assert health.failures == 0
    assert health.state == SOURCE_ACTIVE


def test_zero_yield_success_still_counts_as_success(manager, store, clock):
    source = "http://empty.example/list.txt"
    health = manager.record_outcome(success(source, entries=0), now=clock())

    assert health.state == SOURCE_ACTIVE
    assert health.yield_success == 1
    assert health.yield_total == 1
    assert health.failures == 0


# ---------------------------------------------------------------------------
# 5. Persistence across restart
# ---------------------------------------------------------------------------


def test_health_survives_store_reopen(tmp_path, clock):
    db_path = str(tmp_path / "scan.db")
    source = "http://src.example/list.txt"

    store = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        manager = SourceHealthManager(
            store, clock=clock, base_quarantine=60.0, max_quarantine=600.0
        )
        manager.record_outcome(success(source), now=clock())
        clock.advance(5)
        manager.record_outcome(failure(source), now=clock())
        clock.advance(manager.base_quarantine + 1)
        manager.record_outcome(failure(source), now=clock())
        until = store.get_source(source).quarantined_until
        failures = store.get_source(source).failures
    finally:
        store.close()

    reopened = ScanStateStore(db_path, clock=clock, lease_seconds=30.0)
    try:
        manager = SourceHealthManager(
            reopened, clock=clock, base_quarantine=60.0, max_quarantine=600.0
        )
        health = reopened.get_source(source)
        assert health.state == SOURCE_QUARANTINED
        assert health.failures == failures == 2
        assert health.quarantined_until == until
        assert health.yield_success == 1
        assert health.yield_total == 3
        assert manager.is_available(source) is False
        assert manager.next_retry_at(source) == until

        clock.advance(until - clock() + 1)
        assert manager.is_available(source) is True
        assert manager.claim_probe(source) is True
    finally:
        reopened.close()


# ---------------------------------------------------------------------------
# 6. Snapshot cache
# ---------------------------------------------------------------------------


def test_cached_outcome_serves_fresh_success_and_expires(manager, clock):
    source = "http://src.example/list.txt"
    at = clock()
    manager.record_outcome(success(source, fetched_at=at), now=at)

    path = manager.snapshot_path(source)
    assert path is not None and os.path.exists(path)

    cached = manager.cached_outcome(source, now=at + 10)
    assert cached is not None
    assert cached.ok is True
    assert cached.source == source
    assert [entry.url for entry in cached.entries] == ["http://0.example/1.ts"]

    assert manager.cached_outcome(source, now=at + manager.snapshot_ttl_seconds + 1) is None


def test_cached_outcome_handles_missing_corrupt_and_failed(manager, clock):
    source = "http://src.example/list.txt"
    assert manager.cached_outcome(source, now=clock()) is None

    at = clock()
    manager.record_outcome(success(source, fetched_at=at), now=at)
    path = manager.snapshot_path(source)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("{not json")
    assert manager.cached_outcome(source, now=at) is None

    failed_source = "http://failed.example/list.txt"
    manager.record_outcome(failure(failed_source), now=clock())
    assert manager.snapshot_path(failed_source) is not None
    assert os.path.exists(manager.snapshot_path(failed_source)) is False
    assert manager.cached_outcome(failed_source, now=clock()) is None


def test_snapshot_disabled_by_default(store, clock):
    manager = SourceHealthManager(store, clock=clock)
    assert manager.snapshot_path("http://src.example/list.txt") is None
    assert manager.cached_outcome("http://src.example/list.txt", now=clock()) is None
    manager.record_outcome(success("http://src.example/list.txt"), now=clock())


def test_snapshot_serialization_error_does_not_fail_successful_fetch(
    store, clock, tmp_path
):
    source = "http://unserializable.example/list.txt"
    manager = SourceHealthManager(
        store,
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=600.0,
        snapshot_dir=str(tmp_path / "snapshots"),
    )
    at = clock()
    bad_entry = FetchedEntry(
        category="News",
        name="CCTV1",
        url="http://bad.example/1.ts",
        headers={"x": {1, 2, 3}},  # set is not JSON-serializable
    )
    outcome = SourceFetchOutcome(
        source=source,
        ok=True,
        entries=(bad_entry,),
        fetched_at=at,
    )

    health = manager.record_outcome(outcome, now=at)

    assert health.state == SOURCE_ACTIVE
    assert health.yield_success == 1
    assert health.yield_total == 1
    assert manager.cached_outcome(source, now=at) is None


# ---------------------------------------------------------------------------
# 7. Source failures never edit the subscribe file
# ---------------------------------------------------------------------------


def test_failure_never_writes_outside_snapshot_dir(tmp_path, monkeypatch, clock, store):
    subscribe = tmp_path / "subscribe.txt"
    subscribe.write_text("http://a.example/list.txt\n", encoding="utf-8")
    original = subscribe.read_text(encoding="utf-8")
    snapshot_dir = tmp_path / "snapshots"

    opened: list[str] = []
    real_open = builtins.open

    def guarded_open(file, mode="r", *args, **kwargs):
        path = os.fspath(file) if not isinstance(file, int) else ""
        if path:
            opened.append(path)
            if os.path.basename(path) == "subscribe.txt" and any(
                flag in mode for flag in "wxa+"
            ):
                raise AssertionError("source health must never edit subscribe.txt")
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded_open)

    manager = SourceHealthManager(
        store,
        clock=clock,
        base_quarantine=60.0,
        max_quarantine=600.0,
        snapshot_dir=str(snapshot_dir),
    )
    manager.record_outcome(failure("http://a.example/list.txt"), now=clock())

    assert subscribe.read_text(encoding="utf-8") == original
    for path in opened:
        assert os.path.abspath(path).startswith(os.path.abspath(snapshot_dir))

    assert not hasattr(source_health_module, "disable_urls_in_file")


# ---------------------------------------------------------------------------
# 8. stream_available_sources adapter
# ---------------------------------------------------------------------------


def make_fetch_fn(calls: list[str]):
    async def fetch_fn(entry):
        source = entry["url"] if isinstance(entry, dict) else entry
        calls.append(source)
        return {"CCTV1": [{"url": f"http://{len(calls)}.example/1.ts"}]}

    return fetch_fn


@pytest.mark.asyncio
async def test_stream_skips_quarantined_and_records_outcomes(manager, store, clock):
    quarantined = "http://b.example/list.txt"
    manager.record_outcome(failure(quarantined), now=clock())

    calls: list[str] = []
    skipped: list[str] = []
    outcomes = [
        outcome
        async for outcome in stream_available_sources(
            ["http://a.example/list.txt", quarantined, "http://c.example/list.txt"],
            manager,
            channel_items=CHANNEL_ITEMS,
            open_unmatch_category=False,
            fetch_fn=make_fetch_fn(calls),
            on_skip=lambda entry: skipped.append(entry),
            now=clock,
        )
    ]

    assert [outcome.source for outcome in outcomes] == [
        "http://a.example/list.txt",
        "http://c.example/list.txt",
    ]
    assert skipped == [quarantined]
    assert calls == ["http://a.example/list.txt", "http://c.example/list.txt"]
    assert store.get_source(quarantined).yield_total == 1

    for source in ("http://a.example/list.txt", "http://c.example/list.txt"):
        health = store.get_source(source)
        assert health.state == SOURCE_ACTIVE
        assert health.yield_success == 1
        assert health.yield_total == 1


@pytest.mark.asyncio
async def test_stream_probes_expired_quarantine_and_recovers(manager, store, clock):
    source = "http://b.example/list.txt"
    manager.record_outcome(failure(source), now=clock())
    clock.advance(manager.base_quarantine + 1)

    calls: list[str] = []
    outcomes = [
        outcome
        async for outcome in stream_available_sources(
            [source],
            manager,
            fetch_fn=make_fetch_fn(calls),
            now=clock,
        )
    ]

    assert [outcome.ok for outcome in outcomes] == [True]
    assert calls == [source]
    health = store.get_source(source)
    assert health.state == SOURCE_ACTIVE
    assert health.failures == 0
    assert health.yield_success == 1
    assert health.yield_total == 2


@pytest.mark.asyncio
async def test_stream_records_fetch_failures_as_quarantine(manager, store, clock):
    source = "http://bad.example/list.txt"

    async def failing_fetch(entry):
        raise TimeoutError("connect timed out")

    outcomes = [
        outcome
        async for outcome in stream_available_sources(
            [source], manager, fetch_fn=failing_fetch, now=clock
        )
    ]

    assert len(outcomes) == 1
    assert outcomes[0].ok is False
    assert outcomes[0].error_class == ErrorClass.CONNECT_TIMEOUT.value
    health = store.get_source(source)
    assert health.state == SOURCE_QUARANTINED
    assert health.failures == 1
    assert manager.is_available(source) is False


@pytest.mark.asyncio
async def test_stream_cancellation_releases_claim_without_penalty(manager, store, clock):
    source = "http://b.example/list.txt"
    manager.record_outcome(failure(source), now=clock())
    clock.advance(manager.base_quarantine + 1)
    before = store.get_source(source)

    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_fetch(entry):
        started.set()
        await release.wait()
        return {"CCTV1": [{"url": "http://slow.example/1.ts"}]}

    collected: list[SourceFetchOutcome] = []

    async def consume():
        async for outcome in stream_available_sources(
            [source], manager, fetch_fn=slow_fetch, now=clock
        ):
            collected.append(outcome)

    task = asyncio.create_task(consume())
    await started.wait()
    assert manager.claim_probe(source) is False  # in-flight claim is held
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert collected == []
    after = store.get_source(source)
    assert after.failures == before.failures
    assert after.yield_total == before.yield_total
    assert manager.claim_probe(source) is True


@pytest.mark.asyncio
async def test_stream_reuses_cached_snapshot_without_counting_an_attempt(manager, store, clock):
    source = "http://cached.example/list.txt"
    at = clock()
    manager.record_outcome(success(source, fetched_at=at), now=at)
    before = store.get_source(source)

    calls: list[str] = []

    async def must_not_fetch(entry):
        calls.append(entry)
        raise AssertionError("fresh snapshot should be reused")

    outcomes = [
        outcome
        async for outcome in stream_available_sources(
            [source],
            manager,
            use_snapshots=True,
            fetch_fn=must_not_fetch,
            now=clock,
        )
    ]

    assert calls == []
    assert [outcome.source for outcome in outcomes] == [source]
    assert outcomes[0].ok is True
    after = store.get_source(source)
    assert after.yield_total == before.yield_total
    assert after.yield_success == before.yield_success


@pytest.mark.asyncio
async def test_stream_bounds_concurrency(manager, store, clock):
    active = 0
    peak = 0

    async def fetch_fn(entry):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0)
            return {"CCTV1": [{"url": "http://x.example/1.ts"}]}
        finally:
            active -= 1

    sources = [f"http://src{i}.example/list.txt" for i in range(6)]
    outcomes = [
        outcome
        async for outcome in stream_available_sources(
            sources, manager, max_concurrency=2, fetch_fn=fetch_fn, now=clock
        )
    ]

    assert len(outcomes) == 6
    assert peak <= 2
    assert all(outcome.ok for outcome in outcomes)


# ---------------------------------------------------------------------------
# 9. Available/due helpers
# ---------------------------------------------------------------------------


def test_filter_available_and_select_due_sources(manager, clock):
    ok = "http://ok.example/list.txt"
    bad = "http://bad.example/list.txt"
    manager.record_outcome(success(ok), now=clock())
    manager.record_outcome(failure(bad), now=clock())

    sources = [ok, bad, "http://unknown.example/list.txt"]
    assert manager.filter_available(sources) == [ok, "http://unknown.example/list.txt"]

    available, quarantined = manager.select_due_sources(sources)
    assert available == [ok, "http://unknown.example/list.txt"]
    assert quarantined == [bad]

    clock.advance(manager.base_quarantine + 1)
    available, quarantined = manager.select_due_sources(sources)
    assert available == sources
    assert quarantined == []
