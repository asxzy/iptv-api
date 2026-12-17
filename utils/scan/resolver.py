"""Async host -> IP resolution with caching and single-flight deduplication.

The scheduler needs an IP address for host-scoped failures so that a flapping
CDN edge can be broken out as its own circuit (``Scope.IP``) without blaming
the hostname.  Resolution must never block the event loop, must never raise for
ordinary DNS problems, and must not stampede a resolver with the same lookup
from many concurrent probes.

Design notes
------------
* One cache entry per normalized (lowercased, dot-trimmed) host, with a TTL
  measured on an injectable ``clock``.
* Single-flight: concurrent ``resolve()`` calls for one host share one
  in-flight future, so N callers produce exactly one resolver invocation.
* Failures (``None``) are *not* cached, so a transient DNS outage does not
  poison the cache until the TTL expires; the next call retries.
* ``max_concurrent`` bounds the number of simultaneous resolver calls with an
  ``asyncio.Semaphore``; queueing happens here, never inside the resolver.
* The default resolver runs ``loop.getaddrinfo`` in the loop's default
  executor (non-blocking for the event loop) and is IPv4/IPv6 aware.
"""
from __future__ import annotations

import asyncio
import socket
import time
from typing import Any, Awaitable, Callable

__all__ = ["AsyncResolver"]


class _LeaderCancelled(Exception):
    """Internal sentinel: the in-flight leader was cancelled."""


class AsyncResolver:
    """Caching, single-flight async host resolver.

    Parameters
    ----------
    ttl_seconds:
        How long a positive result stays valid.  ``0`` disables caching of
        results (every call resolves again).
    max_concurrent:
        Maximum simultaneous resolver calls.  ``<= 0`` is treated as 1.
    resolve_func:
        Optional injectable async callable ``(host) -> list[str] | str``.  It
        may raise; the resolver converts exceptions into ``None``.
    clock:
        Injectable time source; defaults to :func:`time.time`.
    """

    def __init__(
        self,
        *,
        ttl_seconds: float = 300.0,
        max_concurrent: int = 4,
        resolve_func: Callable[[str], Awaitable[Any]] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self.max_concurrent = max(1, int(max_concurrent))
        self._clock = clock
        self._resolve_func = resolve_func
        self._cache: dict[str, tuple[str, float]] = {}
        self._inflight: dict[str, asyncio.Future] = {}
        self._semaphore: asyncio.Semaphore | None = None
        self._semaphore_loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def resolve(self, host: str, *, now: float | None = None) -> str | None:
        """Resolve ``host`` to its first IP, or return ``None`` on failure.

        DNS errors never propagate: any exception from the resolver (or an
        empty answer) yields ``None``.  Concurrent calls for one host share a
        single resolver invocation.  Cache expiry is measured against ``now``
        (an explicit time or the injected clock).

        Cancellation semantics: if the in-flight leader is cancelled, nothing
        is cached (no sentinel ``None``) and the leader re-raises
        ``asyncio.CancelledError``.  Waiters that were sharing its flight
        re-loop and perform (or join) their own resolution, so they are never
        handed a fake authoritative ``None``; a waiter whose own task is
        cancelled raises ``asyncio.CancelledError`` as usual.
        """
        key = self._normalize(host)
        if not key:
            return None
        at = self._now(now)

        while True:
            cached = self._cache.get(key)
            if cached is not None and self.ttl_seconds > 0.0:
                ip, expires_at = cached
                if expires_at > at:
                    return ip

            pending = self._inflight.get(key)
            if pending is not None:
                try:
                    return await asyncio.shield(pending)
                except asyncio.CancelledError:
                    raise
                except _LeaderCancelled:
                    # Leader was cancelled: retry as (possibly a new) leader.
                    continue
                except Exception:
                    return None

            loop = asyncio.get_running_loop()
            future: asyncio.Future = loop.create_future()
            self._inflight[key] = future
            try:
                ip = await self._lookup(key)
            except asyncio.CancelledError:
                self._settle(key, future, None, exception=_LeaderCancelled())
                raise
            except Exception:
                ip = None
            if ip is not None and self.ttl_seconds > 0.0:
                self._cache[key] = (ip, at + self.ttl_seconds)
            self._settle(key, future, ip)
            return ip

    def peek(self, host: str, *, now: float | None = None) -> str | None:
        """Return a cached, non-expired IP for ``host`` without resolving."""
        key = self._normalize(host)
        if not key:
            return None
        cached = self._cache.get(key)
        if cached is None:
            return None
        ip, expires_at = cached
        if expires_at <= self._now(now):
            return None
        return ip

    def invalidate(self, host: str | None = None) -> None:
        """Drop one host's cached IP, or the whole cache when ``host`` is None."""
        if host is None:
            self._cache.clear()
            return
        self._cache.pop(self._normalize(host), None)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize(host: str) -> str:
        if not host:
            return ""
        try:
            return str(host).strip().strip(".").lower()
        except Exception:
            return ""

    def _now(self, now: float | None) -> float:
        return float(self._clock() if now is None else now)

    def _settle(
        self,
        key: str,
        future: asyncio.Future,
        value: str | None,
        *,
        exception: BaseException | None = None,
    ) -> None:
        """Publish a result (or sentinel exception) to waiters and clear the slot."""
        if self._inflight.get(key) is future:
            self._inflight.pop(key, None)
        if future.done():
            return
        if exception is not None:
            future.set_exception(exception)
            # Mark retrieved so an unawaited cancelled-leader future does not
            # emit "exception was never retrieved" warnings.
            try:
                future.exception()
            except BaseException:  # pragma: no cover - defensive
                pass
        else:
            future.set_result(value)

    def _get_semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if self._semaphore is None or self._semaphore_loop is not loop:
            self._semaphore = asyncio.Semaphore(self.max_concurrent)
            self._semaphore_loop = loop
        return self._semaphore

    async def _lookup(self, host: str) -> str | None:
        semaphore = self._get_semaphore()
        async with semaphore:
            resolver = self._resolve_func or self._default_resolve
            try:
                answer = await resolver(host)
            except asyncio.CancelledError:
                raise
            except Exception:
                return None
        return self._first_ip(answer)

    @staticmethod
    def _first_ip(answer: Any) -> str | None:
        """Normalize a resolver answer to its first usable IP string."""
        if answer is None:
            return None
        if isinstance(answer, str):
            text = answer.strip()
            return text or None
        try:
            iterator = iter(answer)
        except TypeError:
            return None
        for entry in iterator:
            if isinstance(entry, str):
                text = entry.strip()
                if text:
                    return text
                continue
            if isinstance(entry, (tuple, list)) and entry:
                text = str(entry[0]).strip()
                if text:
                    return text
        return None

    async def _default_resolve(self, host: str) -> list[str]:
        """Resolve via ``loop.getaddrinfo`` (executor-backed, IPv4/IPv6)."""
        loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo(host, None, type=socket.SOCK_STREAM)
        addresses: list[str] = []
        for info in infos or ():
            try:
                sockaddr = info[4]
            except (IndexError, TypeError):
                continue
            if not sockaddr:
                continue
            address = sockaddr[0]
            if isinstance(address, str) and address not in addresses:
                addresses.append(address)
        return addresses
