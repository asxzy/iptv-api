"""Graceful shutdown primitives for the scanner subsystem.

The scanner runs long, cancellable probe pipelines.  A container stop
(SIGTERM) must let an in-flight cycle checkpoint its durable state instead of
killing the process mid-write; a second stop, or a drain that overruns its
budget, must still terminate promptly.

This module is intentionally dependency-free: it imports neither
``utils.config`` nor the network stack, so the lifecycle layer can be used by
the scheduler, the CLI entry point and tests alike.

Typical use::

    async def run_pipeline(controller):
        while not controller.should_stop():
            ...

    await run_with_graceful_shutdown(run_pipeline, drain_timeout=10.0)

Or, for a scheduler that already owns an event loop::

    controller = ShutdownController(stop_event=asyncio.Event())
    registrations = install_signal_handlers(controller)
    ...
    remove_signal_handlers(registrations)
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Iterable, Sequence

logger = logging.getLogger(__name__)

__all__ = [
    "ShutdownController",
    "install_signal_handlers",
    "remove_signal_handlers",
    "run_with_graceful_shutdown",
    "kill_process_group",
]

StopCallback = Callable[[str], None]


def _safe_call(callback: StopCallback | None, reason: str) -> None:
    """Invoke a user callback without letting it break shutdown."""
    if callback is None:
        return
    try:
        callback(reason)
    except Exception:  # pragma: no cover - defensive
        logger.exception("shutdown callback raised; continuing shutdown")


@dataclass
class ShutdownController:
    """Two-stage stop state machine.

    * First :meth:`request_stop` is *graceful*: the stop event is set so the
      pipeline can checkpoint and exit on its own.  Returns ``True``.
    * A second call *forces*: the force event is set so the caller can cancel
      in-flight work immediately.  Returns ``False``.

    Both stages are idempotent; callbacks fire at most once each.
    """

    stop_event: asyncio.Event
    drain_timeout: float = 10.0
    force_event: asyncio.Event | None = None
    on_stop: StopCallback | None = None
    on_force: StopCallback | None = None
    _stopped: bool = field(default=False, init=False, repr=False)
    _forced: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.force_event is None:
            self.force_event = asyncio.Event()

    # -- state ---------------------------------------------------------
    def should_stop(self) -> bool:
        """True once a graceful stop has been requested."""
        return self.stop_event.is_set()

    def request_stop(self, reason: str = "") -> bool:
        """Request shutdown; return ``True`` only for the first (graceful) call."""
        if not self._stopped:
            self._stopped = True
            self.stop_event.set()
            _safe_call(self.on_stop, reason)
            return True

        if not self._forced:
            self._forced = True
            assert self.force_event is not None
            self.force_event.set()
            _safe_call(self.on_force, reason)
        return False

    # -- draining ------------------------------------------------------
    async def wait_drained(
        self,
        tasks: Iterable[asyncio.Task],
        *,
        timeout: float | None = None,
    ) -> list[asyncio.Task]:
        """Wait for ``tasks`` to finish, cancelling stragglers.

        Waits at most ``timeout`` seconds (defaults to ``drain_timeout``).
        Any task still running afterwards is cancelled and awaited; those
        tasks are returned.  A task that finishes on its own is never
        returned.  Exceptions raised by finished tasks are consumed so a
        failure in one probe cannot mask the drain.

        If *this* coroutine is cancelled, all pending tasks are cancelled
        before ``CancelledError`` is re-raised.
        """
        all_tasks: list[asyncio.Future] = []
        for task in tasks:
            if isinstance(task, asyncio.Future):
                all_tasks.append(task)
                continue
            try:
                all_tasks.append(asyncio.ensure_future(task))
            except TypeError:
                logger.debug("Ignoring non-awaitable in wait_drained: %r", task)
        if not all_tasks:
            return []

        wait_timeout = self.drain_timeout if timeout is None else timeout
        if wait_timeout is None:
            wait_timeout = self.drain_timeout
        try:
            wait_timeout = float(wait_timeout)
        except (TypeError, ValueError):
            wait_timeout = self.drain_timeout
        if wait_timeout < 0:
            wait_timeout = 0.0

        pending = [task for task in all_tasks if not task.done()]
        if pending:
            try:
                await asyncio.wait(pending, timeout=wait_timeout)
            except asyncio.CancelledError:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                raise

        stragglers = [task for task in pending if not task.done()]
        for task in stragglers:
            task.cancel()
        if stragglers:
            await asyncio.gather(*stragglers, return_exceptions=True)

        # Retrieve exceptions so asyncio does not log "never retrieved".
        for task in all_tasks:
            if task.done() and not task.cancelled():
                try:
                    task.exception()
                except (asyncio.CancelledError, asyncio.InvalidStateError):
                    pass
        return stragglers


# ---------------------------------------------------------------------------
# Signal handling
# ---------------------------------------------------------------------------

def _current_loop(loop: asyncio.AbstractEventLoop | None):
    """Return the given/running loop, or ``None`` when no loop is available."""
    if loop is not None:
        return loop
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        # No loop is running (e.g. a plain sync caller): registration falls
        # back to signal.signal and removal is best-effort.
        return None


def _signal_number(name: str | int) -> int | None:
    if isinstance(name, int):
        return name
    value = getattr(signal, str(name), None)
    return value if isinstance(value, int) else None


def _default_register(loop, signum: int, handler: Callable[[], None]):
    """Register ``handler`` on ``loop``; fall back to ``signal.signal``."""
    add_handler = getattr(loop, "add_signal_handler", None) if loop is not None else None
    if add_handler is not None:
        try:
            add_handler(signum, handler)
            return handler
        except (AttributeError, NotImplementedError, RuntimeError, ValueError):
            # Windows event loops and non-main threads cannot use
            # add_signal_handler; fall through to signal.signal.
            pass

    def _safe_handler(_signum, _frame):
        try:
            handler()
        except Exception:  # pragma: no cover - defensive
            logger.exception("signal handler raised; ignoring")

    previous = signal.getsignal(signum)
    signal.signal(signum, _safe_handler)
    # Remember what to restore so removal does not clobber the app's handler.
    _safe_handler._lifecycle_previous = previous  # type: ignore[attr-defined]
    return _safe_handler


def _signal_label(signum: int) -> str:
    try:
        return f"signal {signal.Signals(signum).name}"
    except ValueError:
        return f"signal {signum}"


def install_signal_handlers(
    controller: ShutdownController,
    loop: asyncio.AbstractEventLoop | None = None,
    *,
    signals: Sequence[str | int] = ("SIGTERM", "SIGINT"),
    register: Callable[[int, Callable[[], None]], Any] | None = None,
) -> list[tuple[int, Callable[..., None]]]:
    """Install SIGTERM/SIGINT handlers driving ``controller``.

    ``register`` is injectable for tests: it receives ``(signum, callback)``
    and returns whatever it likes.  Without it the running loop is used with
    a ``signal.signal`` fallback (Windows / non-main threads).

    Returns the ``(signum, handler)`` registrations for
    :func:`remove_signal_handlers`.
    """
    target_loop = _current_loop(loop)
    registrations: list[tuple[int, Callable[..., None]]] = []

    for raw_name in signals:
        signum = _signal_number(raw_name)
        if signum is None:
            logger.debug("Skipping unknown signal %r", raw_name)
            continue

        def _handler(*_args, _signum=signum, _name=raw_name):
            reason = _signal_label(_signum)
            first = controller.request_stop(reason)
            if first:
                logger.info(
                    "Received %s: draining in-flight work (timeout %.1fs)",
                    reason,
                    controller.drain_timeout,
                )
            else:
                logger.warning("Received %s again: forcing immediate shutdown", reason)

        try:
            if register is not None:
                register(signum, _handler)
                registered: Callable[..., None] = _handler
            else:
                registered = _default_register(target_loop, signum, _handler)
        except Exception:
            logger.warning("Could not install handler for %s", raw_name, exc_info=True)
            continue

        registrations.append((signum, registered))

    return registrations


def remove_signal_handlers(
    registrations: Iterable[tuple[int, Any]],
    loop: asyncio.AbstractEventLoop | None = None,
) -> None:
    """Best-effort removal of handlers from :func:`install_signal_handlers`."""
    registrations = list(registrations or [])
    if not registrations:
        return

    target_loop = None
    try:
        target_loop = _current_loop(loop)
    except Exception:
        target_loop = None

    for signum, handler in registrations:
        removed = False
        remove = getattr(target_loop, "remove_signal_handler", None)
        if remove is not None:
            try:
                removed = bool(remove(signum))
            except Exception:
                removed = False
        if not removed:
            previous = getattr(handler, "_lifecycle_previous", None)
            try:
                signal.signal(
                    signum, previous if previous is not None else signal.SIG_DFL
                )
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Top-level runner
# ---------------------------------------------------------------------------

async def _cancel_and_await(task: asyncio.Future) -> None:
    if task.done():
        return
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def run_with_graceful_shutdown(
    main_coro_factory: Callable[[ShutdownController], Awaitable[Any]],
    *,
    drain_timeout: float = 10.0,
    signals_enabled: bool = True,
    on_force: StopCallback | None = None,
) -> Any:
    """Run ``main_coro_factory(controller)`` with two-stage shutdown.

    * On a graceful stop the main task gets ``drain_timeout`` seconds to
      checkpoint and return; its return value is passed through.
    * If the drain budget expires the main task is cancelled and ``None`` is
      returned.
    * On a forced stop (second signal) the main task is cancelled immediately
      and ``None`` is returned.
    * Exceptions from the main task propagate unchanged; cancellation of this
      coroutine propagates ``asyncio.CancelledError`` after cancelling the
      main task.
    * Handlers are always removed and the stop event is left set.
    """
    loop = _current_loop(None)
    stop_event = asyncio.Event()
    controller = ShutdownController(
        stop_event=stop_event,
        drain_timeout=drain_timeout,
        on_force=on_force,
    )

    registrations: list[tuple[int, Any]] = []
    if signals_enabled:
        registrations = install_signal_handlers(controller, loop=loop)

    main_task = asyncio.ensure_future(main_coro_factory(controller))
    stop_waiter = asyncio.ensure_future(stop_event.wait())
    force_event = controller.force_event
    assert force_event is not None
    force_waiter = asyncio.ensure_future(force_event.wait())

    try:
        done, _ = await asyncio.wait(
            {main_task, stop_waiter, force_waiter},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if main_task in done:
            return main_task.result()

        if force_waiter in done:
            logger.warning("Forced shutdown: cancelling in-flight work")
            await _cancel_and_await(main_task)
            return None

        # Graceful stop: give the pipeline its drain budget, but still allow a
        # second signal to escalate while we wait.
        logger.info("Draining pipeline (timeout %.1fs)", drain_timeout)
        done, _ = await asyncio.wait(
            {main_task, force_waiter},
            return_when=asyncio.FIRST_COMPLETED,
            timeout=max(0.0, float(drain_timeout)),
        )

        if main_task in done:
            return main_task.result()

        if force_waiter in done:
            logger.warning("Forced shutdown during drain: cancelling in-flight work")
        else:
            logger.warning(
                "Drain timeout (%.1fs) expired: cancelling in-flight work",
                drain_timeout,
            )
        await _cancel_and_await(main_task)
        return None
    finally:
        for waiter in (stop_waiter, force_waiter):
            if not waiter.done():
                waiter.cancel()
        # External cancellation must not leave the pipeline running.  Cleanup
        # itself must be uninterruptible enough that handler removal always
        # happens, even if this coroutine is cancelled again mid-teardown.
        try:
            await _cancel_and_await(main_task)
        finally:
            remove_signal_handlers(registrations, loop=loop)
            stop_event.set()


# ---------------------------------------------------------------------------
# Subprocess helpers
# ---------------------------------------------------------------------------

def kill_process_group(proc) -> None:
    """Terminate a subprocess and its group on POSIX; never raises.

    A finished process (``returncode is not None``) is left alone.  If the
    process group cannot be resolved (already reaped), fall back to
    ``proc.kill()`` so a bare child still dies.
    """
    if proc is None:
        return
    if getattr(proc, "returncode", None) is not None:
        return

    pid = getattr(proc, "pid", None)
    if pid is not None and os.name == "posix":
        try:
            pgid = os.getpgid(pid)
        except Exception:
            pgid = None
        if pgid is not None:
            try:
                os.killpg(pgid, signal.SIGKILL)
                return
            except Exception:
                pass

    try:
        proc.kill()
    except Exception:
        pass
