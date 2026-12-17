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
    for _ in range(1000):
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
    for _ in range(1000):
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
    assert health.half_open_owner.startswith("scheduler:")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    health_after = store.get_scope_health(Scope.HOST, "host.test")
    assert health_after.state == CIRCUIT_HALF_OPEN
    assert health_after.half_open_owner is None


# ---------------------------------------------------------------------------
# Zero-TTL completion: each unit probed once per run, revalidated next run
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_zero_ttl_probes_each_unit_once_within_a_run(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=0.0)
    scheduler.add_refs(
        [ref("news", "A", f"http://h{i}.test/a") for i in range(3)]
    )
    report = await scheduler.run()
    assert len(calls) == 3
    assert sorted(c["url"] for c in calls) == [f"http://h{i}.test/a" for i in range(3)]
    assert report.probed == 3
    assert report.succeeded == 3
    assert report.skipped_fresh == 0
    # Completed without TTL -> due immediately in the store.
    for unit in scheduler.units.values():
        item = store.get_item(unit.unit_key)
        assert item.state == ITEM_DONE
        assert item.next_retry_at == clock()


@pytest.mark.asyncio
async def test_zero_ttl_completed_items_are_reprobed_on_next_run(store, clock):
    refs = [ref("news", "A", f"http://a{i}.test/a") for i in range(3)]
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=0.0)
    scheduler.add_refs(refs)
    first = await scheduler.run()
    assert first.probed == 3
    assert first.skipped_fresh == 0
    assert len(calls) == 3

    # Fresh scheduler + add_refs on the same store and same fake clock.
    prober2, calls2, _ = make_prober()
    scheduler2 = make_scheduler(store, prober2, clock, ttl_seconds=0.0)
    scheduler2.add_refs(refs)
    second = await scheduler2.run()
    assert second.probed == 3
    assert second.skipped_fresh == 0
    assert len(calls2) == 3


@pytest.mark.asyncio
async def test_zero_ttl_same_scheduler_run_again_reprobes(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=0.0)
    scheduler.add_refs([ref("news", "A", "http://a.test/a")])
    first = await scheduler.run()
    assert first.probed == 1
    second = await scheduler.run()
    assert second.probed == 1
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_zero_ttl_completed_units_do_not_consume_max_items(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock, ttl_seconds=0.0, urls_limit=0)
    scheduler.add_refs(
        [ref("news", "A", f"http://h{i}.test/a") for i in range(4)]
    )
    report = await scheduler.run(max_items=2)
    assert report.probed == 2
    assert len(calls) == 2
    assert len({c["url"] for c in calls}) == 2


# ---------------------------------------------------------------------------
# Quality rejections during half-open probes must not close circuits
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["ok_with_flag", "not_ok_with_error_class"])
async def test_quality_failure_half_open_probe_leaves_circuits_unclosed_and_releases_slot(
    store, clock, mode
):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    store.open_circuit(Scope.URL, "http://host.test/a", open_until=clock() + 10.0)
    failures_before = (
        store.get_scope_health(Scope.HOST, "host.test").failures,
        store.get_scope_health(Scope.URL, "http://host.test/a").failures,
    )
    clock.advance(11)

    async def behaviour(url, headers):
        if mode == "ok_with_flag":
            return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))
        return ProbeOutcome(
            url=url,
            ok=False,
            error_class=ErrorClass.LOW_SPEED,
            stage="headers",
        )

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert len(calls) == 1
    assert store.get_item(scheduler.units[next(iter(scheduler.units))].unit_key).state == ITEM_DONE
    # Neither circuit is closed by a quality rejection.
    host = store.get_scope_health(Scope.HOST, "host.test")
    url_health = store.get_scope_health(Scope.URL, "http://host.test/a")
    assert host.state == CIRCUIT_HALF_OPEN
    assert url_health.state == CIRCUIT_HALF_OPEN
    # Failure counters are unchanged (no failure evidence was recorded).
    assert host.failures == failures_before[0]
    assert url_health.failures == failures_before[1]
    # The half-open trial slot was released so another probe can acquire it.
    assert host.half_open_owner is None
    assert url_health.half_open_owner is None
    assert store.acquire_half_open(
        Scope.HOST.value, "host.test", "other", now=clock(), lease_seconds=30.0
    ) is True
    assert report.probed >= 1


@pytest.mark.asyncio
async def test_quality_flag_half_open_probe_leaves_host_open_to_retry(store, clock):
    """A quality rejection never closes the circuit; it stays half-open with
    the trial slot released so another probe can retry."""
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)

    async def behaviour(url, headers):
        return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=1)
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/a"),
            ref("news", "A", "http://host.test/b"),
        ]
    )
    await scheduler.run()
    host = store.get_scope_health(Scope.HOST, "host.test")
    assert host.state == CIRCUIT_HALF_OPEN
    assert host.half_open_owner is None
    assert len(calls) >= 1


@pytest.mark.asyncio
async def test_normal_success_still_closes_breakers(store, clock):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)

    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.probed == 1 and report.succeeded == 1
    host = store.get_scope_health(Scope.HOST, "host.test")
    assert host.state == CIRCUIT_CLOSED
    assert host.failures == 0


@pytest.mark.asyncio
async def test_quality_failure_half_open_probe_commits_result_and_calls_callback_once(
    store, clock
):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)
    announced = []

    async def callback(item, outcome):
        stored = store.get_item(item.unit_key)
        announced.append((stored.state, dict(stored.result or {}), item, outcome))

    async def behaviour(url, headers):
        return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, result_callback=callback)
    units = scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.succeeded == 1
    assert len(announced) == 1
    state, result, item, outcome = announced[0]
    assert state == ITEM_DONE
    assert result["quality_flags"] == ["low_speed"]
    assert item.unit_key == units[0].unit_key
    health = store.get_scope_health(Scope.HOST, "host.test")
    assert health.state == CIRCUIT_HALF_OPEN
    assert health.half_open_owner is None
    assert health.half_open_until is None


# ---------------------------------------------------------------------------
# scan_half_open_limit: configurable number of concurrent half-open trials
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("half_open_limit,expected_started", [(2, 2), (1, 1)])
async def test_half_open_limit_controls_concurrent_trial_probes(
    store, clock, half_open_limit, expected_started
):
    store.open_circuit(Scope.HOST, "host.test", open_until=clock() + 10.0)
    clock.advance(11)
    gate = asyncio.Event()
    started: list[str] = []

    async def behaviour(url, headers):
        started.append(url)
        await gate.wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store, prober, clock, half_open_limit=half_open_limit, max_concurrency=2
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/one"),
            ref("news", "B", "http://host.test/two"),
        ]
    )
    task = asyncio.create_task(scheduler.run())
    for _ in range(80):
        await asyncio.sleep(0)
        if len(started) >= expected_started:
            break
    assert len(started) == expected_started
    gate.set()
    report = await task
    assert report.succeeded == expected_started
    if half_open_limit == 1:
        assert report.deferred_cooldown >= 1
    assert _host_health(store, "host.test").state == CIRCUIT_CLOSED




# ---------------------------------------------------------------------------
# Configurable backoff bounds (scan_backoff_base / scan_backoff_max)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_zero_backoff_config_matches_builtin_policy(store, clock, tmp_path):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT)

    prober, calls, _ = make_prober(behaviour)
    default_sched = make_scheduler(store, prober, clock)
    default_sched.add_refs([ref("news", "A", "http://a.test/x")])
    await default_sched.run()
    default_item = store.get_item(next(iter(default_sched.units)))
    default_retry = default_item.next_retry_at

    # Fresh isolated store for explicit 0/0 config (built-in table).
    store2 = ScanStateStore(str(tmp_path / "zero.db"), clock=clock, lease_seconds=30.0)
    try:
        prober2, _, _ = make_prober(behaviour)
        cfg = FakeConfig(scan_backoff_base=0.0, scan_backoff_max=0.0)
        sched2 = make_scheduler(store2, prober2, clock, config=cfg)
        sched2.add_refs([ref("news", "A", "http://a.test/x")])
        await sched2.run()
        item2 = store2.get_item(next(iter(sched2.units)))
        assert item2.next_retry_at == default_retry
        assert default_item.next_retry_at is not None
    finally:
        store2.close()


@pytest.mark.asyncio
async def test_backoff_max_config_caps_large_backoff_class(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    # CONNECT_REFUSED built-in base is 5 minutes; cap at 30s via config.
    capture = []
    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store, prober, clock, config=FakeConfig(scan_backoff_base=0.0, scan_backoff_max=30.0)
    )
    scheduler.add_refs([ref("news", "A", "http://dead.test/x")])
    await scheduler.run()
    item = store.get_item(next(iter(scheduler.units)))
    now = clock()
    # Jittered delay is capped at 30s (and above 0); next_retry_at never exceeds now+30.
    assert item.state == ITEM_FAILED
    assert 0.0 < item.next_retry_at - now <= 30.0 + 1e-6
    # The opened host circuit is capped too.
    host = store.get_scope_health(Scope.HOST, "dead.test")
    assert host.state == CIRCUIT_OPEN
    assert 0.0 < host.open_until - now <= 30.0 + 1e-6


@pytest.mark.asyncio
async def test_backoff_base_config_raises_floor(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_SERVER)

    # HTTP_SERVER built-in base is 60s; configured base=120 raises the floor.
    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store, prober, clock, config=FakeConfig(scan_backoff_base=120.0, scan_backoff_max=0.0)
    )
    scheduler.add_refs([ref("news", "A", "http://srv.test/x")])
    await scheduler.run()
    item = store.get_item(next(iter(scheduler.units)))
    now = clock()
    assert 0.75 * 120.0 <= item.next_retry_at - now <= 120.0


# ---------------------------------------------------------------------------
# Streaming input: wait_for_input / close_input / add_refs reopen
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_wait_for_input_waits_for_add_refs_then_closes(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    reports = []

    async def runner():
        reports.append(await scheduler.run(wait_for_input=True))

    task = asyncio.create_task(runner())
    # Let the runner reach its idle wait.
    for _ in range(200):
        await asyncio.sleep(0)
    assert len(calls) == 0
    assert not task.done(), "streaming run must wait for input, not return when idle"

    scheduler.add_refs([ref("news", "A", "http://stream.test/a")])
    for _ in range(1000):
        await asyncio.sleep(0)
        if calls:
            break
    assert len(calls) == 1
    assert not task.done(), "input is still open, scheduler should keep waiting"

    # Add another ref in the same waiting run, then close input.
    scheduler.add_refs([ref("news", "A", "http://stream.test/b")])
    for _ in range(1000):
        await asyncio.sleep(0)
        if len(calls) == 2:
            break
    scheduler.close_input()
    await asyncio.wait_for(task, timeout=2.0)
    assert reports, "run returned a report"
    report = reports[0]
    assert sorted(c["url"] for c in calls) == [
        "http://stream.test/a",
        "http://stream.test/b",
    ]
    assert report.probed == 2
    assert report.succeeded == 2
    assert report.total_items == 2


@pytest.mark.asyncio
async def test_wait_for_input_returns_promptly_on_stop(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    task = asyncio.create_task(scheduler.run(wait_for_input=True))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not task.done()
    await scheduler.stop("bye")
    report = await asyncio.wait_for(task, timeout=2.0)
    assert report.probed == 0
    assert calls == []


@pytest.mark.asyncio
async def test_wait_for_input_returns_promptly_on_stop_event(store, clock):
    prober, calls, _ = make_prober()
    stop_event = asyncio.Event()
    scheduler = make_scheduler(store, prober, clock, stop_event=stop_event)
    task = asyncio.create_task(scheduler.run(wait_for_input=True))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not task.done()
    stop_event.set()
    report = await asyncio.wait_for(task, timeout=2.0)
    assert report.probed == 0
    assert calls == []


@pytest.mark.asyncio
async def test_wait_for_input_returns_immediately_when_already_closed(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.close_input()
    report = await asyncio.wait_for(scheduler.run(wait_for_input=True), timeout=2.0)
    assert report.probed == 0


@pytest.mark.asyncio
async def test_add_refs_reopens_closed_input(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.close_input()
    second = await asyncio.wait_for(scheduler.run(wait_for_input=True), timeout=2.0)
    assert second.probed == 0

    # add_refs clears the closed flag, so a new streaming run waits again.
    scheduler.add_refs([ref("news", "A", "http://reopen.test/a")])
    calls.clear()
    task = asyncio.create_task(scheduler.run(wait_for_input=True))
    for _ in range(1000):
        await asyncio.sleep(0)
        if calls:
            break
    assert len(calls) == 1
    assert not task.done()
    scheduler.close_input()
    report = await asyncio.wait_for(task, timeout=2.0)
    assert report.probed == 1 and report.succeeded == 1


@pytest.mark.asyncio
async def test_default_run_returns_immediately_when_idle(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    report = await asyncio.wait_for(scheduler.run(), timeout=2.0)
    assert report.probed == 0
    assert calls == []


# ---------------------------------------------------------------------------
# mark_failed commit-before-callback (lease lost)
# ---------------------------------------------------------------------------

class _StoreProxy:
    """Forwards to a real store but lets a test override selected methods."""

    def __init__(self, real):
        self._real = real

    def __getattr__(self, name):
        return getattr(self._real, name)

    def mark_failed(self, *args, **kwargs):
        return False


@pytest.mark.asyncio
async def test_health_failure_not_committed_skips_callback_and_counts(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    prober, calls, _ = make_prober(behaviour)
    seen = []
    proxy = _StoreProxy(store)
    scheduler = make_scheduler(
        proxy, prober, clock, result_callback=lambda item, outcome: seen.append(item)
    )
    units = scheduler.add_refs([ref("news", "A", "http://lost.test/a")])
    report = await scheduler.run()
    assert len(calls) == 1
    assert seen == []
    assert report.failed == 0
    assert report.probed == 0
    assert report.errors_by_class == {}
    assert report.stale_served == 0
    # No circuit or failure evidence mutated on the unowned item.
    assert store.list_scope_health() == []
    assert scheduler._failed_host_urls == {}
    item = store.get_item(units[0].unit_key)
    assert item.state == "leased"
    assert item.failures == 0 and item.attempts == 0
    assert item.lease_owner == "scheduler"


@pytest.mark.asyncio
async def test_health_failure_not_committed_releases_own_half_open_slot(store, clock):
    store.open_circuit(Scope.HOST, "lost.test", open_until=clock() + 10.0)
    clock.advance(11)

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    prober, calls, _ = make_prober(behaviour)
    proxy = _StoreProxy(store)
    scheduler = make_scheduler(proxy, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://lost.test/a")])
    report = await scheduler.run()
    assert report.failed == 0
    health = store.get_scope_health(Scope.HOST, "lost.test")
    assert health.state == CIRCUIT_HALF_OPEN
    assert health.half_open_owner is None
    assert scheduler._half_open_held == {}


# ---------------------------------------------------------------------------
# Per-worker half-open ownership
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_two_concurrent_half_open_probes_cancel_one_keeps_other_slot(store, clock):
    store.open_circuit(Scope.HOST, "h1.test", open_until=clock() + 10.0)
    store.open_circuit(Scope.HOST, "h2.test", open_until=clock() + 10.0)
    clock.advance(11)

    gates = {"h1.test": asyncio.Event(), "h2.test": asyncio.Event()}
    started: dict[str, asyncio.Task] = {}
    both = asyncio.Event()

    async def behaviour(url, headers):
        host = url.split("//")[1].split("/")[0]
        started[host] = asyncio.current_task()
        if len(started) == 2:
            both.set()
        await gates[host].wait()
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=2)
    u1 = scheduler.add_refs([ref("news", "A", "http://h1.test/a")])[0]
    u2 = scheduler.add_refs([ref("news", "B", "http://h2.test/a")])[0]
    task = asyncio.create_task(scheduler.run())
    await asyncio.wait_for(both.wait(), timeout=2.0)

    h1 = store.get_scope_health(Scope.HOST, "h1.test")
    h2 = store.get_scope_health(Scope.HOST, "h2.test")
    assert h1.state == CIRCUIT_HALF_OPEN and h2.state == CIRCUIT_HALF_OPEN
    assert h1.half_open_owner and h2.half_open_owner
    assert h1.half_open_owner != h2.half_open_owner
    h2_owner = h2.half_open_owner

    # Cancel only the h1 worker.
    started["h1.test"].cancel()
    for _ in range(20):
        await asyncio.sleep(0)
        if store.get_scope_health(Scope.HOST, "h1.test").half_open_owner is None:
            break
    h1 = store.get_scope_health(Scope.HOST, "h1.test")
    h2 = store.get_scope_health(Scope.HOST, "h2.test")
    assert h1.state == CIRCUIT_HALF_OPEN and h1.half_open_owner is None
    assert h2.state == CIRCUIT_HALF_OPEN
    assert h2.half_open_owner == h2_owner
    # h2's slot is still held: a new probe for that host is refused (deferred).
    assert store.acquire_half_open(
        Scope.HOST.value, "h2.test", "new-owner", now=clock(),
        lease_seconds=30.0, limit=1,
    ) is False
    # The cancelled h1 unit is pending without penalty.
    h1_item = store.get_item(u1.unit_key)
    assert h1_item.state == ITEM_PENDING and h1_item.attempts == 0

    gates["h1.test"].set()
    gates["h2.test"].set()
    await asyncio.wait_for(task, timeout=2.0)
    assert store.get_scope_health(Scope.HOST, "h2.test").state == CIRCUIT_CLOSED
    assert store.get_item(u2.unit_key).state == ITEM_DONE


@pytest.mark.asyncio
async def test_success_closes_only_its_own_half_open_circuit(store, clock):
    store.open_circuit(Scope.HOST, "h1.test", open_until=clock() + 10.0)
    store.open_circuit(Scope.HOST, "h2.test", open_until=clock() + 10.0)
    clock.advance(11)

    h2_gate = asyncio.Event()
    h2_started = asyncio.Event()
    started_urls: list[str] = []

    async def behaviour(url, headers):
        started_urls.append(url)
        if "h2.test" in url:
            h2_started.set()
            await h2_gate.wait()
            return ok(url)
        return ok(url)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=2)
    u1 = scheduler.add_refs([ref("news", "A", "http://h1.test/a")])[0]
    u2 = scheduler.add_refs([ref("news", "B", "http://h2.test/a")])[0]
    task = asyncio.create_task(scheduler.run())
    await asyncio.wait_for(h2_started.wait(), timeout=2.0)
    # Let the fast h1 worker finish and apply its success.
    for _ in range(40):
        await asyncio.sleep(0)
        if store.get_item(u1.unit_key).state == ITEM_DONE:
            break
    assert store.get_item(u1.unit_key).state == ITEM_DONE
    assert store.get_scope_health(Scope.HOST, "h1.test").state == CIRCUIT_CLOSED
    # h2's half-open circuit is owned by another in-flight worker: untouched.
    h2 = store.get_scope_health(Scope.HOST, "h2.test")
    assert h2.state == CIRCUIT_HALF_OPEN
    assert h2.half_open_owner is not None
    h2_gate.set()
    await asyncio.wait_for(task, timeout=2.0)
    assert store.get_scope_health(Scope.HOST, "h2.test").state == CIRCUIT_CLOSED
    assert store.get_item(u2.unit_key).state == ITEM_DONE


@pytest.mark.asyncio
async def test_local_error_releases_only_its_own_half_open_slot(store, clock):
    store.open_circuit(Scope.HOST, "h1.test", open_until=clock() + 10.0)
    store.open_circuit(Scope.HOST, "h2.test", open_until=clock() + 10.0)
    clock.advance(11)
    gate = asyncio.Event()
    started = asyncio.Event()
    started_urls = []

    async def behaviour(url, headers):
        started_urls.append(url)
        if "h2.test" in url:
            started.set()
            await gate.wait()
            return ok(url)
        return fail(url, ErrorClass.LOCAL_TIMEOUT)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, max_concurrency=2)
    scheduler.add_refs(
        [
            ref("news", "A", "http://h1.test/a"),
            ref("news", "B", "http://h2.test/a"),
        ]
    )
    task = asyncio.create_task(scheduler.run())
    await asyncio.wait_for(started.wait(), timeout=2.0)
    for _ in range(40):
        await asyncio.sleep(0)
        h1 = store.get_scope_health(Scope.HOST, "h1.test")
        if h1.half_open_owner is None:
            break
    h1 = store.get_scope_health(Scope.HOST, "h1.test")
    h2 = store.get_scope_health(Scope.HOST, "h2.test")
    assert h1.state == CIRCUIT_HALF_OPEN and h1.half_open_owner is None
    assert h2.state == CIRCUIT_HALF_OPEN
    assert h2.half_open_owner is not None
    gate.set()
    report = await asyncio.wait_for(task, timeout=2.0)
    assert report.cancelled == 1
    assert store.get_scope_health(Scope.HOST, "h2.test").state == CIRCUIT_CLOSED


@pytest.mark.asyncio
async def test_success_on_one_url_keeps_other_failed_url_evidence(store, clock):
    async def behaviour(url, headers):
        if url.endswith("/a"):
            return ok(url)
        return fail(url, ErrorClass.HTTP_SERVER)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock, urls_limit=0)
    # Make /b fail first so its URL failure evidence is recorded.
    scheduler.add_refs([ref("news", "B", "http://host.test/b")])
    first = await scheduler.run()
    assert first.failed == 1
    assert scheduler._failed_host_urls.get("host.test") == {"http://host.test/b"}

    # Now add /a and run again at the same clock: /b is still backing off, so
    # only /a is claimed and succeeds.
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    second = await scheduler.run()
    assert "http://host.test/a" in scheduler._completed_this_run
    assert scheduler._failed_host_urls.get("host.test") == {"http://host.test/b"}


@pytest.mark.asyncio
async def test_local_error_defers_next_run_at_same_instant(store, clock):
    async def behaviour(url, headers):
        return fail(url, ErrorClass.LOCAL_TIMEOUT)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(store, prober, clock)
    units = scheduler.add_refs([ref("news", "A", "http://local.test/a")])
    first = await scheduler.run()
    assert first.probed == 0 and first.cancelled == 1
    assert first.next_retry_at is not None and first.next_retry_at > clock()
    assert len(calls) == 1

    # Same clock instant: local error must not immediately re-probe.
    second = await scheduler.run()
    assert second.probed == 0 and len(calls) == 1
    assert second.next_retry_at is not None and second.next_retry_at > clock()
    item = store.get_item(units[0].unit_key)
    assert item.attempts == 0 and item.failures == 0
    assert item.state == ITEM_PENDING

    # After the short deferral elapses it is probed again.
    clock.advance(60)
    third = await scheduler.run()
    assert len(calls) == 2
    assert third.probed == 0 and third.cancelled == 1


@pytest.mark.asyncio
async def test_open_circuit_without_open_until_is_eligible_half_open(store, clock):
    store.open_circuit(Scope.HOST, "host.test", open_until=None, error_class="connect_timeout")
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.probed == 1 and report.succeeded == 1
    assert len(calls) == 1
    assert store.get_scope_health(Scope.HOST, "host.test").state == CIRCUIT_CLOSED


# ---------------------------------------------------------------------------
# Shared session / semaphores forwarding
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_scheduler_forwards_shared_session_and_semaphores(store, clock):
    shared_session = SimpleNamespace(name="shared-session")
    http_sem = asyncio.Semaphore(3)
    probe_sem = asyncio.Semaphore(4)
    captured = []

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
        captured.append(
            (session, http_semaphore, probe_semaphore)
        )
        return ok(url)

    scheduler = make_scheduler(
        store,
        prober,
        clock,
        session=shared_session,
        http_semaphore=http_sem,
        probe_semaphore=probe_sem,
    )
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    await scheduler.run()
    assert captured == [(shared_session, http_sem, probe_sem)]
    # The scheduler must not close or replace a borrowed session.
    assert scheduler._session is shared_session


@pytest.mark.asyncio
async def test_two_arg_prober_supported_even_with_scheduler_session(store, clock):
    shared_session = SimpleNamespace(name="shared-session")
    calls = []

    async def simple_prober(url, headers=None):
        calls.append((url, headers))
        return ok(url)

    scheduler = make_scheduler(store, simple_prober, clock, session=shared_session)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    report = await scheduler.run()
    assert report.succeeded == 1
    assert calls == [("http://host.test/a", None)]


@pytest.mark.asyncio
async def test_scheduler_session_none_by_default(store, clock):
    prober, calls, _ = make_prober()
    scheduler = make_scheduler(store, prober, clock)
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    await scheduler.run()
    assert calls[0]["session"] is None


# ---------------------------------------------------------------------------
# Promotion thresholds honour the built-in policy floor and count distinct
# hosts for IP escalation.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_config_host_threshold_cannot_under_cut_policy_distinct_url_floor(store, clock):
    """HTTP_NOT_FOUND requires two distinct URLs per policy even if config says 1."""
    async def behaviour(url, headers):
        return fail(url, ErrorClass.HTTP_NOT_FOUND)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        config=FakeConfig(scan_host_promote_after=1),
        max_concurrency=1,
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://host.test/one"),
            ref("news", "B", "http://host.test/two"),
            ref("news", "C", "http://host.test/three"),
        ]
    )
    report = await scheduler.run()
    # First failure does not open the host circuit (policy floor is 2 distinct
    # URLs even though config says 1); the second does and defers the third.
    assert report.probed == 2, "host circuit must not open on the first failure"
    assert report.deferred_cooldown == 1
    host = store.get_scope_health(Scope.HOST, "host.test")
    assert host is not None and host.state == CIRCUIT_OPEN


@pytest.mark.asyncio
async def test_config_ip_threshold_keeps_policy_floor(store, clock):
    """scan_ip_promote_after=1 still requires the policy's two distinct URLs/hosts."""
    ip = "203.0.113.9"

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT, resolved_ip=ip)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        config=FakeConfig(scan_ip_promote_after=1, scan_host_promote_after=99),
        max_concurrency=1,
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://a.test/one"),
            ref("news", "B", "http://b.test/two"),
        ]
    )
    report = await scheduler.run()
    assert report.probed == 2
    ip_health = store.get_scope_health(Scope.IP, ip)
    assert ip_health is not None and ip_health.state == CIRCUIT_OPEN


@pytest.mark.asyncio
async def test_ip_circuit_counts_distinct_hosts_not_urls(store, clock):
    """Two failing URLs on one host under one IP are one failed host, not two."""
    ip = "203.0.113.11"

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT, resolved_ip=ip)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        config=FakeConfig(scan_ip_promote_after=2, scan_host_promote_after=99),
        max_concurrency=1,
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://one.test/a"),
            ref("news", "B", "http://one.test/b"),
            ref("news", "C", "http://one.test/c"),
        ]
    )
    report = await scheduler.run()
    assert report.probed == 3
    ip_health = store.get_scope_health(Scope.IP, ip)
    assert ip_health is None or ip_health.state != CIRCUIT_OPEN


@pytest.mark.asyncio
async def test_ip_circuit_opens_after_two_distinct_hosts_on_same_ip(store, clock):
    ip = "203.0.113.12"

    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_TIMEOUT, resolved_ip=ip)

    prober, calls, _ = make_prober(behaviour)
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        config=FakeConfig(scan_ip_promote_after=2, scan_host_promote_after=99),
        max_concurrency=1,
    )
    scheduler.add_refs(
        [
            ref("news", "A", "http://first.test/a"),
            ref("news", "B", "http://second.test/b"),
            ref("news", "C", "http://third.test/c"),
        ]
    )
    report = await scheduler.run()
    # Without a resolver the third host cannot be mapped to the IP yet, so it
    # is still probed; the IP circuit itself opened at the second failed host.
    assert report.probed == 3
    ip_health = store.get_scope_health(Scope.IP, ip)
    assert ip_health is not None and ip_health.state == CIRCUIT_OPEN


# ---------------------------------------------------------------------------
# Late-discovered refs joining an already-completed unit
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_late_ref_joining_fresh_done_unit_reannounces_without_reprobe(store, clock):
    """A new channel sharing a fresh done URL gets the stored result without
    re-probing (one probe per (url, headers) unit, fanned out to all refs)."""
    prober, calls, _ = make_prober()
    announced = []

    def callback(item, outcome):
        announced.append((item, outcome))

    scheduler = make_scheduler(
        store, prober, clock, ttl_seconds=100.0, result_callback=callback
    )
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    first = await scheduler.run()
    assert first.probed == 1 and len(calls) == 1
    assert len(announced) == 1
    assert [r["name"] for r in announced[0][0].result["refs"]] == ["A"]

    clock.advance(10)
    scheduler.add_refs([ref("sports", "B", "http://host.test/a")])
    second = await scheduler.run()

    assert len(calls) == 1, "fresh completed unit must not be re-probed for a new ref"
    assert second.probed == 0
    assert len(announced) == 2, "the new channel must receive the stored result"
    item, outcome = announced[1]
    assert outcome.ok is True
    assert [(r["category"], r["name"]) for r in item.result["refs"]] == [
        ("news", "A"),
        ("sports", "B"),
    ]
    stored = store.get_item(unit_key("http://host.test/a"))
    assert stored.state == ITEM_DONE
    assert [(r["category"], r["name"]) for r in stored.result["refs"]] == [
        ("news", "A"),
        ("sports", "B"),
    ]


@pytest.mark.asyncio
async def test_late_ref_joining_completed_unit_in_streaming_run_is_fanned_out(store, clock):
    """Within one streaming run (TTL=0) a late ref joining a unit already
    completed this run is announced to the new channel without re-probing."""
    prober, calls, _ = make_prober()
    announced = []

    def callback(item, outcome):
        announced.append(item)

    scheduler = make_scheduler(
        store, prober, clock, ttl_seconds=0.0, result_callback=callback
    )
    task = asyncio.create_task(scheduler.run(until_idle=True, wait_for_input=True))
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    for _ in range(200):
        await asyncio.sleep(0)
        if announced:
            break
    assert len(calls) == 1 and len(announced) == 1

    scheduler.add_refs([ref("sports", "B", "http://host.test/a")])
    for _ in range(200):
        await asyncio.sleep(0)
        if len(announced) >= 2:
            break
    assert len(announced) == 2, "late ref must be announced for the new channel"
    assert [(r["category"], r["name"]) for r in announced[1].result["refs"]] == [
        ("news", "A"),
        ("sports", "B"),
    ]
    assert len(calls) == 1, "completed unit must not be re-probed in the same run"

    scheduler.close_input()
    report = await asyncio.wait_for(task, timeout=2.0)
    assert report.probed == 1


@pytest.mark.asyncio
async def test_late_ref_does_not_bypass_failed_unit_backoff_or_circuit(store, clock):
    """Adding a ref to a failed unit must keep its state/backoff; the ref is
    included when the unit eventually retries."""
    async def behaviour(url, headers):
        return fail(url, ErrorClass.CONNECT_REFUSED)

    prober, calls, _ = make_prober(behaviour)
    announced = []
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        ttl_seconds=0.0,
        result_callback=lambda item, outcome: announced.append(item),
    )
    units = scheduler.add_refs([ref("news", "A", "http://dead.test/a")])
    first = await scheduler.run()
    assert first.failed == 1 and len(calls) == 1
    key = units[0].unit_key
    failed_item = store.get_item(key)
    assert failed_item.state == ITEM_FAILED
    assert failed_item.next_retry_at > clock()

    clock.advance(1)  # still inside backoff
    scheduler.add_refs([ref("sports", "B", "http://dead.test/a")])
    second = await scheduler.run()
    assert len(calls) == 1, "failed unit must not be re-probed inside its backoff"
    assert second.failed == 0
    after = store.get_item(key)
    assert after.state == ITEM_FAILED
    assert after.attempts == failed_item.attempts


@pytest.mark.asyncio
async def test_late_ref_on_fresh_done_unit_with_quality_flags_reannounces_invalid(store, clock):
    """Re-announcement preserves quality flags so a rejected result is not
    promoted as newly valid."""
    async def behaviour(url, headers):
        return ok(url, quality_flags=(ErrorClass.LOW_SPEED,))

    prober, calls, _ = make_prober(behaviour)
    announced = []
    scheduler = make_scheduler(
        store,
        prober,
        clock,
        ttl_seconds=100.0,
        result_callback=lambda item, outcome: announced.append((item, outcome)),
    )
    scheduler.add_refs([ref("news", "A", "http://host.test/a")])
    await scheduler.run()
    assert len(announced) == 1

    clock.advance(5)
    scheduler.add_refs([ref("sports", "B", "http://host.test/a")])
    await scheduler.run()
    assert len(calls) == 1
    assert len(announced) == 2
    item, outcome = announced[1]
    assert outcome.is_quality_failure is True
    assert ErrorClass.LOW_SPEED in outcome.quality_flags
    assert item.result["quality_flags"] == ["low_speed"]
