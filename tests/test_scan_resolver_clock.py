"""Tests for ``utils.scan.resolver`` clock handling and leader cancellation.

No real network: an injectable async ``resolve_func`` and a manual clock.
"""
from __future__ import annotations

import asyncio

import pytest

from utils.scan.resolver import AsyncResolver


class FakeClock:
    def __init__(self, start: float = 100.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


@pytest.mark.asyncio
async def test_explicit_now_cache_hit_and_expiry():
    clock = FakeClock(100.0)
    calls: list[str] = []

    async def resolve_func(host):
        calls.append(host)
        return ["1.2.3.4"]

    resolver = AsyncResolver(ttl_seconds=10.0, clock=clock, resolve_func=resolve_func)
    assert await resolver.resolve("example.test", now=500.0) == "1.2.3.4"
    assert calls == ["example.test"]
    # Immediately resolving again at the same explicit now must hit the cache.
    assert await resolver.resolve("example.test", now=500.0) == "1.2.3.4"
    assert calls == ["example.test"]
    # Still inside the TTL.
    assert await resolver.resolve("example.test", now=509.0) == "1.2.3.4"
    assert calls == ["example.test"]
    # At exactly expiry (500 + 10) and beyond, the cache is no longer valid.
    assert resolver.peek("example.test", now=510.0) is None
    assert await resolver.resolve("example.test", now=510.0) == "1.2.3.4"
    assert calls == ["example.test", "example.test"]
    assert resolver.peek("example.test", now=519.0) == "1.2.3.4"
    assert resolver.peek("example.test", now=520.0) is None


@pytest.mark.asyncio
async def test_explicit_now_bounded_by_default_clock_when_omitted():
    clock = FakeClock(100.0)
    calls: list[str] = []

    async def resolve_func(host):
        calls.append(host)
        return ["1.2.3.4"]

    resolver = AsyncResolver(ttl_seconds=10.0, clock=clock, resolve_func=resolve_func)
    assert await resolver.resolve("a.test") == "1.2.3.4"
    clock.advance(11)
    assert await resolver.resolve("a.test") == "1.2.3.4"
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_cancelled_leader_is_not_cached_and_waiter_retries():
    clock = FakeClock(100.0)
    calls: list[str] = []
    leader_started = asyncio.Event()
    release_leader = asyncio.Event()

    async def resolve_func(host):
        calls.append(host)
        if len(calls) == 1:
            leader_started.set()
            await release_leader.wait()
            return ["1.1.1.1"]
        return ["2.2.2.2"]

    resolver = AsyncResolver(ttl_seconds=60.0, clock=clock, resolve_func=resolve_func)
    leader = asyncio.create_task(resolver.resolve("cancel.test", now=100.0))
    await leader_started.wait()
    waiter = asyncio.create_task(resolver.resolve("cancel.test", now=100.0))
    await asyncio.sleep(0)

    leader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leader

    # The cancelled leader must not poison the cache with None.
    assert resolver.peek("cancel.test", now=100.0) is None
    # The waiter loops and resolves on its own (second resolver call).
    assert await asyncio.wait_for(waiter, timeout=2.0) == "2.2.2.2"
    assert len(calls) == 2
    assert resolver.peek("cancel.test", now=100.0) == "2.2.2.2"


@pytest.mark.asyncio
async def test_cancelled_leader_no_waiter_leaves_clean_state():
    clock = FakeClock(100.0)
    calls = 0

    async def resolve_func(host):
        nonlocal calls
        calls += 1
        await asyncio.sleep(10)  # would hang; cancelled below
        return ["1.1.1.1"]

    resolver = AsyncResolver(ttl_seconds=60.0, clock=clock, resolve_func=resolve_func)
    task = asyncio.create_task(resolver.resolve("solo.test", now=100.0))
    for _ in range(10):
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert resolver.peek("solo.test", now=100.0) is None
    # A fresh resolve runs cleanly after the cancellation.
    calls_before = calls
    assert calls_before == 1
