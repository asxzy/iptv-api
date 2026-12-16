"""Tests for the central scan scheduler (``utils.scan.scheduler``) and the
async host resolver (``utils.scan.resolver``).

Run with the project's working interpreter (local broken certifi shim):

    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_scan_scheduler.py -q

No network and no real sleeps: a fake clock drives every lease/TTL/backoff
decision, probes are fake async callables, and ``asyncio.Event`` barriers
coordinate concurrency.  The only ``asyncio.sleep`` calls are ``sleep(0)``
yield points used to let already-scheduled coroutines run.
"""
from __future__ import annotations

import asyncio
import json
import socket
from types import SimpleNamespace

import pytest

from utils.scan.contracts import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_PENDING,
    ErrorClass,
    ProbeOutcome,
    Scope,
)
from utils.scan.priority import ChannelRef, unit_key
from utils.scan.resolver import AsyncResolver
from utils.scan.scheduler import ScanScheduler
from utils.scan.store import ScanStateStore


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


class FakeConfig:
    """Config-like object exposing only the scheduler knobs."""

    DEFAULTS = {
        "urls_limit": 10,
        "speed_test_timeout": 10,
        "speed_test_limit": 10,
        "scan_max_concurrency": 10,
        "scan_lease_seconds": 60.0,
        "scan_heartbeat_seconds": 15.0,
        "scan_ttl_seconds": 0.0,
        "scan_stale_grace_seconds": 86400.0,
        "scan_host_promote_after": 2,
        "scan_ip_promote_after": 3,
        "scan_half_open_limit": 1,
    }

    def __init__(self, **overrides) -> None:
        values = dict(self.DEFAULTS)
        values.update(overrides)
        for key, value in values.items():
            setattr(self, key, value)


def ok(url: str, **kwargs) -> ProbeOutcome:
    payload = {"speed": 2.0, "delay": 10, "resolution": "1920x1080"}
    payload.update(kwargs.pop("result", {}) or {})
    return ProbeOutcome(url=url, ok=True, result=payload, **kwargs)


def fail(url: str, error_class: ErrorClass, **kwargs) -> ProbeOutcome:
    return ProbeOutcome(
        url=url,
        ok=False,
        error_class=error_class,
        stage=kwargs.pop("stage", "headers"),
        **kwargs,
    )


def make_prober(behaviour=None):
    """Rich-signature recording prober (accepts the full keyword contract)."""

    calls: list[dict] = []
    state = {"active": 0, "max_active": 0}

    async def prober(
        url,
        headers=None,
        *,
        timeout=None,
        session=None,
        http_semaphore=None,
        probe_semaphore=None,
        filter_resolution=None,
    ):
        calls.append(
            {
                "url": url,
                "headers": headers,
                "timeout": timeout,
                "session": session,
                "http_semaphore": http_semaphore,
                "probe_semaphore": probe_semaphore,
                "filter_resolution": filter_resolution,
            }
        )
        state["active"] += 1
        state["max_active"] = max(state["max_active"], state["active"])
        try:
            if behaviour is not None:
                return await behaviour(url, headers)
            return ok(url)
        finally:
            state["active"] -= 1

    return prober, calls, state


def ref(category, name, url, **kwargs) -> ChannelRef:
    return ChannelRef(category=category, name=name, url=url, **kwargs)


def make_scheduler(store, prober, clock, **kwargs) -> ScanScheduler:
    kwargs.setdefault("config", FakeConfig())
    kwargs.setdefault("clock", clock)
    return ScanScheduler(store, prober, **kwargs)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path, clock) -> ScanStateStore:
    s = ScanStateStore(str(tmp_path / "scan.db"), clock=clock, lease_seconds=60.0)
    try:
        yield s
    finally:
        s.close()


def seed_done(store, clock, key, result, ttl_seconds, owner="seed"):
    """Complete exactly one existing item with a TTL, leaving others untouched."""
    claimed = store.claim_due(owner, now=clock(), limit=100)
    assert any(item.unit_key == key for item in claimed), f"item {key!r} not claimable"
    for item in claimed:
        if item.unit_key == key:
            assert store.complete_item(
                key, owner, result, now=clock(), ttl_seconds=ttl_seconds
            )
        else:
            store.release_lease(item.unit_key, owner, now=clock())


# ---------------------------------------------------------------------------
# AsyncResolver
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_resolver_cache_hit_avoids_second_call():
    clock = FakeClock()
    calls = []

    async def resolve_func(host):
        calls.append(host)
        return ["1.2.3.4"]

    resolver = AsyncResolver(clock=clock, resolve_func=resolve_func)
    assert await resolver.resolve("Example.COM") == "1.2.3.4"
    assert await resolver.resolve("example.com") == "1.2.3.4"
    assert calls == ["example.com"]
    assert resolver.peek("example.com") == "1.2.3.4"


@pytest.mark.asyncio
async def test_resolver_ttl_expiry_re_resolves():
    clock = FakeClock()
    calls = []

    async def resolve_func(host):
        calls.append(host)
        return ["1.2.3.4"]

    resolver = AsyncResolver(clock=clock, ttl_seconds=10.0, resolve_func=resolve_func)
    assert await resolver.resolve("a.test") == "1.2.3.4"
    clock.advance(11)
    assert resolver.peek("a.test") is None
    assert await resolver.resolve("a.test") == "1.2.3.4"
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_resolver_single_flight_dedupes_concurrent_calls():
    clock = FakeClock()
    calls = []
    gate = asyncio.Event()
    entered = asyncio.Event()

    async def resolve_func(host):
        calls.append(host)
        entered.set()
        await gate.wait()
        return ["9.9.9.9"]

    resolver = AsyncResolver(clock=clock, resolve_func=resolve_func)
    tasks = [asyncio.create_task(resolver.resolve("dup.test")) for _ in range(3)]
    await entered.wait()
    await asyncio.sleep(0)
    assert len(calls) == 1
    gate.set()
    results = await asyncio.gather(*tasks)
    assert results == ["9.9.9.9", "9.9.9.9", "9.9.9.9"]
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_resolver_error_returns_none_and_is_not_cached():
    clock = FakeClock()
    calls = []

    async def resolve_func(host):
        calls.append(host)
        if len(calls) == 1:
            raise socket.gaierror(socket.EAI_NONAME, "no such host")
        return ["5.6.7.8"]

    resolver = AsyncResolver(clock=clock, resolve_func=resolve_func)
    assert await resolver.resolve("flaky.test") is None
    assert resolver.peek("flaky.test") is None
    assert await resolver.resolve("flaky.test") == "5.6.7.8"
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_resolver_normalizes_string_and_list_returns():
    clock = FakeClock()
    replies = {"str.test": "1.1.1.1", "list.test": ["2.2.2.2", "3.3.3.3"], "empty.test": []}

    async def resolve_func(host):
        return replies[host]

    resolver = AsyncResolver(clock=clock, resolve_func=resolve_func)
    assert await resolver.resolve("str.test") == "1.1.1.1"
    assert await resolver.resolve("list.test") == "2.2.2.2"
    assert await resolver.resolve("empty.test") is None


@pytest.mark.asyncio
async def test_resolver_invalidate_and_bounded_concurrency():
    clock = FakeClock()
    calls = []
    active = {"n": 0, "max": 0}

    async def resolve_func(host):
        calls.append(host)
        active["n"] += 1
        active["max"] = max(active["max"], active["n"])
        try:
            await asyncio.sleep(0)
            return ["10.0.0.1"]
        finally:
            active["n"] -= 1

    resolver = AsyncResolver(clock=clock, max_concurrent=2, resolve_func=resolve_func)
    await asyncio.gather(*(resolver.resolve(f"h{i}.test") for i in range(6)))
    assert active["max"] <= 2
    resolver.invalidate("h0.test")
    assert resolver.peek("h0.test") is None
    await resolver.resolve("h0.test")
    assert calls.count("h0.test") == 2
    resolver.invalidate()
    assert resolver.peek("h1.test") is None


# ---------------------------------------------------------------------------
# Registration / dedup / fan-out
# ---------------------------------------------------------------------------

def test_add_refs_dedupes_normalized_urls_and_merges_refs(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs(
        [
            ref("news", "A", "HTTP://Host.test:80/a"),
            ref("news", "B", "http://host.test/a", source="other"),
        ]
    )
    assert len(units) == 1
    unit = units[0]
    assert unit.url == "http://host.test/a"
    assert len(unit.refs) == 2
    assert store.get_item(unit.unit_key) is not None
    assert store.get_item(unit.unit_key).host == "host.test"

    # A later ref for the same unit appends without losing earlier refs.
    units2 = scheduler.add_refs([ref("sports", "C", "http://host.test/a")])
    assert [u.unit_key for u in units2] == [unit.unit_key]
    assert len(units2[0].refs) == 3
    assert len(scheduler.units[unit.unit_key].refs) == 3


def test_add_refs_separates_same_url_with_different_headers(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/a"),
            ref("news", "B", "http://host.test/a", headers={"User-Agent": "X"}),
        ]
    )
    assert len(units) == 2
    keys = {u.unit_key for u in units}
    assert unit_key("http://host.test/a") in keys
    assert unit_key("http://host.test/a", {"User-Agent": "X"}) in keys


@pytest.mark.asyncio
async def test_dedup_fanout_probes_once_and_reports_all_refs(store, clock):
    prober, calls, _ = make_prober()
    seen = []

    def callback(item, outcome):
        seen.append((item, outcome))

    scheduler = make_scheduler(store, prober, clock, result_callback=callback)
    scheduler.add_refs(
        [
            ref("news", "A", "HTTP://Host.test:80/a", source="s1"),
            ref("news", "B", "http://host.test/a", source="s2"),
        ]
    )
    report = await scheduler.run()
    assert len(calls) == 1
    assert report.probed == 1 and report.succeeded == 1
    assert len(seen) == 1
    item, outcome = seen[0]
    assert outcome.ok
    refs = item.result["refs"]
    assert {(r["category"], r["name"], r["source"]) for r in refs} == {
        ("news", "A", "s1"),
        ("news", "B", "s2"),
    }
    # Convenience single-ref keys are present only for single-ref units.
    assert "cate" not in item.result


@pytest.mark.asyncio
async def test_same_url_different_headers_probed_separately(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/a"),
            ref("news", "B", "http://host.test/a", headers={"X": "1"}),
        ]
    )
    report = await scheduler.run()
    assert len(calls) == 2
    assert report.probed == 2
    assert sorted(c["headers"] is None for c in calls) == [False, True]


# ---------------------------------------------------------------------------
# Success path / commit-before-announce invariant
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_success_commits_before_callback_and_counts(store, clock):
    prober, calls, _ = make_prober()
    observed = {}

    def callback(item, outcome):
        stored = store.get_item(item.unit_key)
        observed["state"] = stored.state
        observed["result"] = stored.result
        observed["attempts"] = stored.attempts
        observed["same_item"] = (stored.state == item.state)

    scheduler = make_scheduler(store, prober, clock, result_callback=callback)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()

    assert observed["state"] == ITEM_DONE
    assert observed["result"]["speed"] == 2.0
    assert observed["attempts"] == 1
    assert observed["same_item"] is True
    assert report.probed == 1
    assert report.succeeded == 1
    assert report.failed == 0
    assert report.total_items == 1
    assert report.errors_by_class == {}
    assert report.to_dict() == json.loads(json.dumps(report.to_dict()))


@pytest.mark.asyncio
async def test_callback_exception_does_not_crash_and_state_stays_committed(store, clock):
    prober, calls, _ = make_prober()
    calls_after = []

    def callback(item, outcome):
        calls_after.append(item.unit_key)
        raise RuntimeError("boom")

    scheduler = make_scheduler(store, prober, clock, result_callback=callback)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert calls_after
    item = store.list_items()[0]
    assert item.state == ITEM_DONE
    assert report.succeeded == 1


@pytest.mark.asyncio
async def test_async_callback_is_awaited(store, clock):
    prober, calls, _ = make_prober()
    seen = []

    async def callback(item, outcome):
        await asyncio.sleep(0)
        seen.append((item.unit_key, outcome.ok))

    scheduler = make_scheduler(store, prober, clock, result_callback=callback)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    await scheduler.run()
    assert seen and seen[0][1] is True


@pytest.mark.asyncio
async def test_two_arg_prober_is_supported(store, clock):
    calls = []

    async def simple_prober(url, headers=None):
        calls.append((url, headers))
        return ok(url)

    scheduler = make_scheduler(store, simple_prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.succeeded == 1
    assert calls == [("http://host.test/a", None)]


@pytest.mark.asyncio
async def test_prober_exception_becomes_classified_failure(store, clock):
    async def behaviour(url, headers):
        raise ConnectionRefusedError("nope")

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.failed == 1
    assert report.errors_by_class["connect_refused"] == 1
    item = store.list_items()[0]
    assert item.state == ITEM_FAILED
    assert item.last_error_class == "connect_refused"
    assert item.attempts == 1 and item.failures == 1


@pytest.mark.asyncio
async def test_quality_outcome_completes_item_without_opening_circuits(store, clock):
    async def behaviour(url, headers):
        return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.succeeded == 1 and report.failed == 0
    item = store.list_items()[0]
    assert item.state == ITEM_DONE
    assert item.result["quality_flags"] == ["low_speed"]
    assert store.list_scope_health() == []


# ---------------------------------------------------------------------------
# TTL: fresh skip, stale revalidation, stale grace
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_ttl_fresh_item_is_skipped_and_counted(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=100.0)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    seed_done(store, clock, units[0].unit_key, {"speed": 1.0}, ttl_seconds=100.0)
    clock.advance(10)

    report = await scheduler.run()
    assert calls == []
    assert report.skipped_fresh == 1
    assert report.probed == 0
    assert report.total_items == 1


@pytest.mark.asyncio
async def test_ttl_expired_revalidation_success_replaces_result(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=100.0)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    seed_done(store, clock, units[0].unit_key, {"speed": 1.0}, ttl_seconds=100.0)
    clock.advance(200)

    report = await scheduler.run()
    assert len(calls) == 1
    assert report.probed == 1 and report.succeeded == 1
    item = store.get_item(units[0].unit_key)
    assert item.state == ITEM_DONE
    assert item.result["speed"] == 2.0
    assert item.attempts == 2
    assert item.next_retry_at == pytest.approx(clock() + 100.0)


@pytest.mark.asyncio
async def test_ttl_expired_revalidation_failure_keeps_last_known_good(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_NOT_FOUND)

    prober, calls, _ = make_prober(behaviour)
    announced = []

    def callback(item, outcome):
        announced.append(item)

    scheduler = make_scheduler(
        store, prober, clock, ttl_seconds=100.0, result_callback=callback
    )
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    seed_done(store, clock, units[0].unit_key, {"speed": 1.0}, ttl_seconds=100.0)
    clock.advance(200)

    report = await scheduler.run()
    item = store.get_item(units[0].unit_key)
    assert item.state == ITEM_FAILED
    assert item.result == {"speed": 1.0}  # last-known-good preserved
    assert item.last_error_class == "http_not_found"
    assert item.next_retry_at > clock()
    assert report.failed == 1
    assert report.stale_served == 1
    assert announced and announced[0].result["speed"] == 1.0
    assert announced[0].result.get("stale") is True


@pytest.mark.asyncio
async def test_stale_beyond_grace_is_not_served(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_NOT_FOUND)

    prober, calls, _ = make_prober(behaviour)
    announced = []
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        ttl_seconds=100.0,
        stale_grace_seconds=50.0,
        result_callback=lambda item, outcome: announced.append(item),
    )
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    seed_done(store, clock, units[0].unit_key, {"speed": 1.0}, ttl_seconds=100.0)
    clock.advance(1000)  # last result is far older than the stale grace

    report = await scheduler.run()
    assert report.failed == 1
    assert report.stale_served == 0
    assert store.get_item(units[0].unit_key).result == {"speed": 1.0}


# ---------------------------------------------------------------------------
# Policy routing / circuit breakers
# ---------------------------------------------------------------------------

def _host_health(store, host):
    return store.get_scope_health(Scope.HOST, host)


def _url_health(store, url):
    return store.get_scope_health(Scope.URL, url)


@pytest.mark.asyncio
async def test_single_http_not_found_does_not_open_host_circuit(store, clock):
    async def behaviour(url, headers):
        if url.endswith("/bad"):
            return fail(url, ErrorClass.HTTP_NOT_FOUND)
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/bad"),
            ref("news", "B", "http://host.test/good"),
        ]
    )
    report = await scheduler.run()
    assert report.probed == 2
    assert report.succeeded == 1 and report.failed == 1
    assert _url_health(store, "http://host.test/bad").state == CIRCUIT_OPEN
    assert _host_health(store, "host.test") is None
    assert store.get_item(unit_key("http://host.test/good")).state == ITEM_DONE


@pytest.mark.asyncio
async def test_two_distinct_url_failures_escalate_to_host_circuit(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_NOT_FOUND)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, config=FakeConfig(scan_host_promote_after=2))
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/one"),
            ref("news", "B", "http://host.test/two"),
            ref("news", "C", "http://host.test/three"),
        ]
    )
    report = await scheduler.run()
    # The third URL is deferred by the newly opened host circuit.
    assert report.probed == 2
    assert report.failed == 2
    assert report.deferred_cooldown == 1
    host = _host_health(store, "host.test")
    assert host.state == CIRCUIT_OPEN
    assert host.open_until > clock()
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_connect_refused_promotes_host_immediately_and_defers_peer(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/one"),
            ref("news", "B", "http://host.test/two"),
        ]
    )
    report = await scheduler.run()
    assert report.probed == 1
    assert report.failed == 1
    assert report.deferred_cooldown == 1
    assert _host_health(store, "host.test").state == CIRCUIT_OPEN
    deferred = store.get_item(unit_key("http://host.test/two"))
    # Deferred items keep their prior state: no attempt, no failure.
    assert deferred.state == ITEM_PENDING
    assert deferred.attempts == 0 and deferred.failures == 0
    assert scheduler.deferred_until(deferred.unit_key) > clock()


@pytest.mark.asyncio
async def test_connect_timeout_escalates_host_after_two_distinct_urls(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [ref("news", f"C{i}", f"http://host.test/{i}") for i in range(3)]
    )
    report = await scheduler.run()
    assert report.probed == 2
    assert report.failed == 2
    assert report.deferred_cooldown == 1
    assert _host_health(store, "host.test").state == CIRCUIT_OPEN
    assert _url_health(store, "http://host.test/0").state == CIRCUIT_OPEN


@pytest.mark.asyncio
async def test_dns_failure_opens_host_and_never_marks_url_alone(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.DNS_NXDOMAIN)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://dead.test/a")])
    report = await scheduler.run()
    assert report.failed == 1
    host = _host_health(store, "dead.test")
    assert host.state == CIRCUIT_OPEN
    assert host.last_error_class == "dns_nxdomain"
    item = store.get_item(unit_key("http://dead.test/a"))
    assert item.next_retry_at == pytest.approx(host.open_until)


@pytest.mark.asyncio
async def test_rate_limit_respects_retry_after(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_RATE_LIMIT, retry_after=123.0)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    await scheduler.run()
    host = _host_health(store, "host.test")
    assert host.state == CIRCUIT_OPEN
    assert host.open_until == pytest.approx(clock() + 123.0)


@pytest.mark.asyncio
async def test_local_failure_releases_lease_without_penalty(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.LOCAL_TIMEOUT)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    item = store.get_item(units[0].unit_key)
    assert item.state == ITEM_PENDING
    assert item.attempts == 0 and item.failures == 0
    assert item.lease_owner is None
    assert report.failed == 0 and report.cancelled == 1
    assert store.list_scope_health() == []


# ---------------------------------------------------------------------------
# Half-open single probe
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_half_open_allows_exactly_one_probe_and_closes_on_success(store, clock):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)

    gate = asyncio.Event()
    started = []

    async def behaviour(url, headers):
        started.append(url)
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/one"),
            ref("news", "B", "http://host.test/two"),
        ]
    )
    task = asyncio.create_task(scheduler.run())
    for _ in range(50):
        await asyncio.sleep(0)
        if started:
            break
    assert len(started) == 1, "only one half-open probe may run"
    gate.set()
    report = await task
    assert report.probed == 1
    assert report.deferred_cooldown >= 1
    assert _host_health(store, "host.test").state == CIRCUIT_CLOSED


@pytest.mark.asyncio
async def test_half_open_failure_reopens_with_greater_backoff(store, clock):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    before = _host_health(store, "host.test")
    clock.advance(11)

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/one")])
    report = await scheduler.run()
    assert report.failed == 1
    after = _host_health(store, "host.test")
    assert after.state == CIRCUIT_OPEN
    assert after.failures == before.failures + 1
    assert (after.open_until - clock()) > (before.open_until - (clock() - 11))


# ---------------------------------------------------------------------------
# IP breaker
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_ip_circuit_opens_after_threshold_and_defers_peer(store, clock):
    ip = "203.0.113.7"
    resolved = []

    async def resolve_func(host):
        resolved.append(host)
        return [ip]

    resolver = AsyncResolver(clock=clock, resolve_func=resolve_func)
    for h in ("a.test", "b.test", "c.test"):
        assert await resolver.resolve(h) == ip

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT, resolved_ip=ip)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        resolver=resolver,
        config=FakeConfig(scan_ip_promote_after=2, scan_host_promote_after=99),
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://a.test/u"),
            ref("news", "B", "http://b.test/u"),
            ref("news", "C", "http://c.test/u"),
        ]
    )
    report = await scheduler.run()
    ip_health = store.get_scope_health(Scope.IP, ip)
    assert ip_health is not None and ip_health.state == CIRCUIT_OPEN
    assert report.probed == 2
    assert report.deferred_cooldown >= 1
    deferred = store.get_item(unit_key("http://c.test/u"))
    assert deferred.state == ITEM_PENDING and deferred.attempts == 0


# ---------------------------------------------------------------------------
# Concurrency
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_global_concurrency_bound_is_enforced(store, clock):
    gate = asyncio.Event()
    started = []

    async def behaviour(url, headers):
        started.append(url)
        await gate.wait()
        return ok(url)

    prober, calls, state = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=2)
    scheduler.add_refs(
        [ref("news", f"C{i}", f"http://host{i}.test/a") for i in range(5)]
    )
    task = asyncio.create_task(scheduler.run())
    for _ in range(100):
        await asyncio.sleep(0)
        if len(started) >= 2:
            break
    assert state["max_active"] <= 2
    assert len(started) == 2
    gate.set()
    report = await task
    assert report.probed == 5
    assert state["max_active"] == 2


@pytest.mark.asyncio
async def test_queued_probe_receives_full_timeout(store, clock):
    gate = asyncio.Event()
    started = []

    async def behaviour(url, headers):
        started.append(url)
        if len(started) == 1:
            await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store, prober, clock, max_concurrency=1, config=FakeConfig(speed_test_timeout=7)
    )
    scheduler.add_refs(
        [ref("news", "A", "http://a.test/x"), ref("news", "B", "http://b.test/x")]
    )
    task = asyncio.create_task(scheduler.run())
    for _ in range(50):
        await asyncio.sleep(0)
        if started:
            break
    clock.advance(3600)  # queue wait must not consume the attempt budget
    gate.set()
    await task
    assert [c["timeout"] for c in calls] == [7, 7]


# ---------------------------------------------------------------------------
# Early stop at urls_limit
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_early_stop_at_urls_limit_skips_remaining_channel_units(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, urls_limit=2)
    scheduler.add_refs(
        [ref("news", "A", f"http://host{i}.test/a") for i in range(4)]
    )
    report = await scheduler.run()
    assert len(calls) == 2
    assert report.probed == 2
    assert report.succeeded == 2


@pytest.mark.asyncio
async def test_quality_rejections_do_not_count_toward_quota(store, clock):
    async def behaviour(url, headers):
        if url.endswith("/q"):
            return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, urls_limit=2)
    scheduler.add_refs(
        [
            ref("news", "A", "http://aq1.test/q"),
            ref("news", "A", "http://aq2.test/q"),
            ref("news", "A", "http://zok1.test/a"),
            ref("news", "A", "http://zok2.test/a"),
            ref("news", "A", "http://zok3.test/a"),
        ]
    )
    report = await scheduler.run()
    assert report.probed == 4  # two quality rejections + two valid results
    assert report.succeeded == 4
    assert len(calls) == 4


@pytest.mark.asyncio
async def test_shared_url_still_probed_while_another_channel_needs_it(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, urls_limit=1)
    scheduler.add_refs(
        [
            ref("news", "A", "http://a1.test/x"),
            ref("news", "A", "http://shared.test/x"),
            ref("sports", "B", "http://shared.test/x"),
        ]
    )
    report = await scheduler.run()
    # news is satisfied by a1; the shared URL is still probed for sports.
    assert {c["url"] for c in calls} == {
        "http://a1.test/x",
        "http://shared.test/x",
    }
    assert report.probed == 2
    assert report.succeeded == 2


# ---------------------------------------------------------------------------
# Cancellation / stop_event
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stop_event_before_probe_releases_lease_without_penalty(store, clock):
    prober, calls, _ = make_prober()
    stop_event = asyncio.Event()
    stop_event.set()
    scheduler = make_scheduler(store, prober, clock, stop_event=stop_event)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert calls == []
    item = store.get_item(units[0].unit_key)
    assert item.state == ITEM_PENDING
    assert item.lease_owner is None
    assert item.attempts == 0
    assert report.probed == 0


@pytest.mark.asyncio
async def test_task_cancel_releases_lease_and_propagates(store, clock):
    started = asyncio.Event()
    gate = asyncio.Event()

    async def behaviour(url, headers):
        started.set()
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    task = asyncio.create_task(scheduler.run())
    await started.wait()
    item = store.get_item(units[0].unit_key)
    assert item.state == "leased"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    after = store.get_item(units[0].unit_key)
    assert after.state == ITEM_PENDING
    assert after.lease_owner is None
    assert after.attempts == 0 and after.failures == 0


@pytest.mark.asyncio
async def test_no_probe_after_stop_event_is_set(store, clock):
    gate = asyncio.Event()
    started = asyncio.Event()

    async def behaviour(url, headers):
        started.set()
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=1)
    scheduler.add_refs(
        [ref("news", "A", "http://a.test/x"), ref("news", "B", "http://b.test/x")]
    )
    task = asyncio.create_task(scheduler.run())
    await started.wait()
    await scheduler.stop("shutdown")
    gate.set()
    report = await task
    assert len(calls) == 1
    assert report.probed == 0
    assert report.cancelled >= 1
    remaining = store.get_item(unit_key("http://b.test/x"))
    assert remaining.state == ITEM_PENDING
    assert remaining.attempts == 0


# ---------------------------------------------------------------------------
# Lease heartbeat / expiry
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_heartbeat_renews_lease_during_slow_probe(store, clock):
    renewals = []
    original = store.renew_lease

    def counting_renew(unit_key, owner, *, now=None, lease_seconds=None):
        renewals.append((unit_key, owner, now))
        return original(unit_key, owner, now=now, lease_seconds=lease_seconds)

    store.renew_lease = counting_renew  # type: ignore[assignment]

    ticks = {"n": 0}
    tick_event = asyncio.Event()

    async def fake_sleep(seconds):
        ticks["n"] += 1
        clock.advance(seconds)
        if ticks["n"] >= 3:
            tick_event.set()
        await asyncio.sleep(0)

    async def behaviour(url, headers):
        for _ in range(200):
            if tick_event.is_set():
                break
            await asyncio.sleep(0)
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        lease_seconds=30.0,
        heartbeat_seconds=5.0,
        sleep=fake_sleep,
    )
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.succeeded == 1
    assert renewals, "heartbeat must renew the lease at least once"
    assert all(owner == "scheduler" for _, owner, _ in renewals)
    assert store.get_item(units[0].unit_key).state == ITEM_DONE


@pytest.mark.asyncio
async def test_expired_foreign_lease_is_requeued_and_probed(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    claimed = store.claim_due("other-worker", now=clock(), limit=1, lease_seconds=5.0)
    assert claimed and claimed[0].unit_key == units[0].unit_key
    clock.advance(6)
    report = await scheduler.run()
    assert report.probed == 1
    item = store.get_item(units[0].unit_key)
    assert item.state == ITEM_DONE
    assert item.attempts == 1  # claim never counts as an attempt


# ---------------------------------------------------------------------------
# Report fields / limits / dynamic additions
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_report_fields_are_populated_and_serializable(store, clock):
    async def behaviour(url, headers):
        if url.endswith("/bad"):
            return fail(url, ErrorClass.HTTP_AUTH)
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    from utils.scan.contracts import SourceHealth, SOURCE_QUARANTINED

    store.save_source(
        SourceHealth(
            source="s1",
            state=SOURCE_QUARANTINED,
            quarantined_until=clock() + 100.0,
            updated_at=clock(),
        )
    )
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/bad"),
            ref("news", "B", "http://ok.test/a"),
        ]
    )
    report = await scheduler.run()
    assert report.total_items == 2
    assert report.probed == 2
    assert report.errors_by_class == {"http_auth": 1}
    assert report.open_circuits["url"] == ["http://host.test/bad"]
    assert report.quarantined_sources == 1
    assert report.next_retry_at is not None and report.next_retry_at > clock()
    assert report.stale_served == 0
    payload = json.loads(json.dumps(report.to_dict()))
    assert payload["probed"] == 2


@pytest.mark.asyncio
async def test_max_items_caps_probes_and_leaves_rest_pending(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [ref("news", f"C{i}", f"http://h{i}.test/a") for i in range(4)]
    )
    report = await scheduler.run(max_items=2)
    assert report.probed == 2
    assert len(calls) == 2
    assert len(store.list_items(ITEM_PENDING)) == 2


@pytest.mark.asyncio
async def test_add_refs_while_running_are_picked_up(store, clock):
    gate = asyncio.Event()
    started = asyncio.Event()

    async def behaviour(url, headers):
        started.set()
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=1)
    scheduler.add_refs([ref("news", "A", "http://a.test/x")])
    task = asyncio.create_task(scheduler.run())
    await started.wait()
    scheduler.add_refs([ref("news", "B", "http://b.test/x")])
    gate.set()
    report = await task
    assert report.probed == 2
    assert {c["url"] for c in calls} == {"http://a.test/x", "http://b.test/x"}


@pytest.mark.asyncio
async def test_open_source_circuit_defers_item_without_probe(store, clock):
    prober, calls, _ = make_prober()
    store.open_circuit(Scope.SOURCE.value, "src1", open_until=clock() + 30.0)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [ref("news", "A", "http://host.test/a", source="src1")]
    )
    report = await scheduler.run()
    assert calls == []
    assert report.probed == 0
    assert report.deferred_cooldown == 1
    item = store.get_item(unit_key("http://host.test/a"))
    assert item.state == ITEM_PENDING
    assert item.attempts == 0 and item.failures == 0


@pytest.mark.asyncio
async def test_until_idle_false_processes_one_batch(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, max_concurrency=2)
    scheduler.add_refs(
        [ref("news", f"C{i}", f"http://h{i}.test/a") for i in range(4)]
    )
    report = await scheduler.run(until_idle=False)
    assert report.probed == 2
    assert len(calls) == 2
    assert len(store.list_items(ITEM_PENDING)) == 2


@pytest.mark.asyncio
async def test_urls_limit_zero_means_unlimited(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, urls_limit=0)
    scheduler.add_refs([ref("news", "A", f"http://h{i}.test/a") for i in range(5)])
    report = await scheduler.run()
    assert report.probed == 5





# ---------------------------------------------------------------------------
# Additional robustness cases
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_duration_cap_stops_claiming(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs(
        [ref("news", f"C{i}", f"http://h{i}.test/a") for i in range(5)]
    )
    # max_concurrency=1 and duration=0 => no item can start because
    # clock() - started_at >= duration immediately.
    scheduler2 = make_scheduler(store, prober, clock, max_concurrency=1)
    report = await scheduler2.run(duration=0.0)
    assert report.probed == 0
    assert calls == []
    assert len(store.list_items(ITEM_PENDING)) == 5


@pytest.mark.asyncio
async def test_cancelled_half_open_probe_releases_trial_slot(store, clock):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)
    started = asyncio.Event()
    gate = asyncio.Event()

    async def behaviour(url, headers):
        started.set()
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    task = asyncio.create_task(scheduler.run())
    await started.wait()
    health = store.get_scope_health(Scope.HOST, "host.test")
    assert health.state == CIRCUIT_HALF_OPEN
    assert health.half_open_owner == "scheduler"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    health_after = store.get_scope_health(Scope.HOST, "host.test")
    assert health_after.state == CIRCUIT_HALF_OPEN
    assert health_after.half_open_owner is None
