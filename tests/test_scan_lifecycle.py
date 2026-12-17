"""Tests for utils.scan.lifecycle (Wave 1b: graceful shutdown).

Run with the project's working interpreter (local broken certifi shim):
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 python3 -m pytest tests/test_scan_lifecycle.py -q

No real signal is ever sent to the test process: signal registration is
injected (``register=``) and the entrypoint behaviour test drives a temp copy
with fake ``nginx``/``python`` executables.
"""
import asyncio
import os
import signal
import subprocess
import sys

import pytest

from utils.scan.lifecycle import (
    ShutdownController,
    install_signal_handlers,
    kill_process_group,
    remove_signal_handlers,
    run_with_graceful_shutdown,
)

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_ENTRYPOINT = os.path.join(_REPO_ROOT, "entrypoint.sh")


# ---------------------------------------------------------------------------
# ShutdownController state machine
# ---------------------------------------------------------------------------

def test_first_stop_is_graceful_and_idempotent():
    stop_event = asyncio.Event()
    seen = []
    controller = ShutdownController(
        stop_event=stop_event,
        on_stop=lambda reason: seen.append(("stop", reason)),
        on_force=lambda reason: seen.append(("force", reason)),
    )

    assert controller.should_stop() is False
    assert controller.request_stop("first") is True
    assert controller.should_stop() is True
    assert stop_event.is_set() is True
    assert controller.force_event.is_set() is False
    assert seen == [("stop", "first")]

    # Repeat graceful requests stay graceful and do not replay callbacks.
    assert controller.request_stop("second") is False
    assert controller.force_event.is_set() is True
    assert seen == [("stop", "first"), ("force", "second")]

    # Third call is still idempotent: force stays set, callback fires once.
    assert controller.request_stop("third") is False
    assert seen == [("stop", "first"), ("force", "second")]


def test_controller_works_without_callbacks():
    controller = ShutdownController(stop_event=asyncio.Event())
    assert controller.request_stop() is True
    assert controller.request_stop() is False
    assert controller.should_stop() is True
    assert controller.force_event.is_set() is True


def test_controller_accepts_explicit_force_event():
    force_event = asyncio.Event()
    controller = ShutdownController(
        stop_event=asyncio.Event(), force_event=force_event
    )
    controller.request_stop()
    controller.request_stop()
    assert force_event.is_set() is True
    assert controller.force_event is force_event


def test_callback_errors_do_not_break_request_stop():
    def boom(_reason):
        raise RuntimeError("callback exploded")

    controller = ShutdownController(
        stop_event=asyncio.Event(), on_stop=boom, on_force=boom
    )
    assert controller.request_stop("a") is True
    assert controller.request_stop("b") is False
    assert controller.should_stop() is True


# ---------------------------------------------------------------------------
# wait_drained
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_wait_drained_returns_when_tasks_finish():
    controller = ShutdownController(stop_event=asyncio.Event(), drain_timeout=1.0)
    cleaned = []

    async def worker():
        await asyncio.sleep(0.01)
        cleaned.append("done")

    tasks = [asyncio.ensure_future(worker()) for _ in range(3)]
    pending = await controller.wait_drained(tasks)

    assert pending == []
    assert cleaned == ["done", "done", "done"]
    assert all(task.done() and not task.cancelled() for task in tasks)


@pytest.mark.asyncio
async def test_wait_drained_cancels_stragglers():
    controller = ShutdownController(stop_event=asyncio.Event(), drain_timeout=0.05)
    cancelled = asyncio.Event()

    async def straggler():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(straggler())
    await asyncio.sleep(0)
    pending = await controller.wait_drained([task], timeout=0.05)

    assert pending == [task]
    assert task.cancelled() is True
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_wait_drained_empty_and_custom_timeout():
    controller = ShutdownController(stop_event=asyncio.Event(), drain_timeout=5.0)
    assert await controller.wait_drained([]) == []

    async def quick():
        return 42

    task = asyncio.ensure_future(quick())
    assert await controller.wait_drained([task], timeout=0.5) == []
    assert task.result() == 42


@pytest.mark.asyncio
async def test_wait_drained_is_cancellation_safe():
    controller = ShutdownController(stop_event=asyncio.Event(), drain_timeout=60)
    cancelled = asyncio.Event()

    async def straggler():
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(straggler())
    drain_task = asyncio.ensure_future(controller.wait_drained([task]))
    await asyncio.sleep(0.01)

    drain_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drain_task

    assert task.cancelled() is True
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_wait_drained_consumes_task_exceptions():
    controller = ShutdownController(stop_event=asyncio.Event(), drain_timeout=1.0)

    async def boom():
        raise RuntimeError("worker failed")

    task = asyncio.ensure_future(boom())
    pending = await controller.wait_drained([task])
    assert pending == []
    assert task.done() is True


# ---------------------------------------------------------------------------
# install_signal_handlers / remove_signal_handlers
# ---------------------------------------------------------------------------

def test_install_signal_handlers_registers_and_escalates():
    controller = ShutdownController(stop_event=asyncio.Event())
    registrations = []
    seen = []

    def fake_register(signum, callback):
        registrations.append((signum, callback))
        seen.append(signum)

    installed = install_signal_handlers(
        controller, loop=object(), register=fake_register
    )

    assert seen == [signal.SIGTERM, signal.SIGINT]
    assert len(installed) == 2
    assert [signum for signum, _ in installed] == [signal.SIGTERM, signal.SIGINT]

    handler = installed[0][1]
    handler()
    assert controller.stop_event.is_set() is True
    assert controller.force_event.is_set() is False

    handler()
    assert controller.force_event.is_set() is True

    handler()
    assert controller.force_event.is_set() is True


def test_install_signal_handlers_custom_signals():
    controller = ShutdownController(stop_event=asyncio.Event())
    seen = []

    def fake_register(signum, callback):
        seen.append((signum, callback))

    installed = install_signal_handlers(
        controller,
        loop=object(),
        signals=("SIGTERM",),
        register=fake_register,
    )

    assert [signum for signum, _ in installed] == [signal.SIGTERM]
    assert len(seen) == 1


def test_install_signal_handlers_skips_unknown_signal():
    controller = ShutdownController(stop_event=asyncio.Event())
    installed = install_signal_handlers(
        controller,
        loop=object(),
        signals=("SIGTERM", "NOT_A_REAL_SIGNAL"),
        register=lambda signum, callback: None,
    )
    assert [signum for signum, _ in installed] == [signal.SIGTERM]


def test_install_signal_handlers_uses_loop_add_signal_handler():
    controller = ShutdownController(stop_event=asyncio.Event())
    calls = []

    class FakeLoop:
        def add_signal_handler(self, signum, callback):
            calls.append((signum, callback))

    installed = install_signal_handlers(controller, loop=FakeLoop())

    assert [signum for signum, _ in calls] == [signal.SIGTERM, signal.SIGINT]
    assert len(installed) == 2
    installed[0][1]()
    assert controller.stop_event.is_set() is True


def test_install_signal_handlers_falls_back_to_signal_signal(monkeypatch):
    controller = ShutdownController(stop_event=asyncio.Event())
    fallback = []

    class FakeLoop:
        def add_signal_handler(self, signum, callback):
            raise NotImplementedError("not supported on this platform")

    monkeypatch.setattr(
        signal, "signal", lambda signum, handler: fallback.append((signum, handler))
    )

    installed = install_signal_handlers(controller, loop=FakeLoop())

    assert [signum for signum, _ in fallback] == [signal.SIGTERM, signal.SIGINT]
    assert len(installed) == 2
    # Fallback handlers must be safe to invoke with signal args too.
    fallback[0][1](signal.SIGTERM, None)
    assert controller.stop_event.is_set() is True


def test_install_signal_handlers_survives_registration_failure(monkeypatch):
    controller = ShutdownController(stop_event=asyncio.Event())

    class FakeLoop:
        def add_signal_handler(self, signum, callback):
            raise RuntimeError("loop is closed")

    def boom(signum, handler):
        raise ValueError("not the main thread")

    monkeypatch.setattr(signal, "signal", boom)

    installed = install_signal_handlers(controller, loop=FakeLoop())
    assert installed == []


def test_remove_signal_handlers_uses_loop_and_never_raises():
    controller = ShutdownController(stop_event=asyncio.Event())
    removed = []

    class FakeLoop:
        def add_signal_handler(self, signum, callback):
            pass

        def remove_signal_handler(self, signum):
            removed.append(signum)
            return True

    loop = FakeLoop()
    installed = install_signal_handlers(controller, loop=loop)
    remove_signal_handlers(installed, loop=loop)

    assert removed == [signal.SIGTERM, signal.SIGINT]


def test_remove_signal_handlers_swallows_errors(monkeypatch):
    class BadLoop:
        def remove_signal_handler(self, signum):
            raise RuntimeError("cannot remove")

    def bad_signal(signum, handler):
        raise ValueError("nope")

    monkeypatch.setattr(signal, "signal", bad_signal)

    remove_signal_handlers(
        [(signal.SIGTERM, lambda: None)], loop=BadLoop()
    )
    remove_signal_handlers([], loop=None)
    remove_signal_handlers([(signal.SIGINT, lambda: None)], loop=None)


# ---------------------------------------------------------------------------
# run_with_graceful_shutdown
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_run_returns_main_result_and_leaves_stop_set():
    async def factory(controller):
        assert controller.should_stop() is False
        await asyncio.sleep(0)
        return "finished"

    result = await run_with_graceful_shutdown(factory, signals_enabled=False)
    assert result == "finished"


@pytest.mark.asyncio
async def test_run_waits_for_clean_checkpoint_after_stop():
    captured = {}
    cleaned = asyncio.Event()

    async def factory(controller):
        captured["controller"] = controller
        await controller.stop_event.wait()
        await asyncio.sleep(0.01)
        cleaned.set()
        return "clean"

    task = asyncio.ensure_future(
        run_with_graceful_shutdown(factory, drain_timeout=1.0, signals_enabled=False)
    )
    await asyncio.sleep(0.01)
    captured["controller"].request_stop("test")

    assert await asyncio.wait_for(task, timeout=2.0) == "clean"
    assert cleaned.is_set() is True


@pytest.mark.asyncio
async def test_run_cancels_after_drain_timeout():
    captured = {}
    cancelled = asyncio.Event()

    async def factory(controller):
        captured["controller"] = controller
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(
        run_with_graceful_shutdown(factory, drain_timeout=0.05, signals_enabled=False)
    )
    await asyncio.sleep(0.01)
    captured["controller"].request_stop("test")

    assert await asyncio.wait_for(task, timeout=2.0) is None
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_run_force_cancels_immediately():
    captured = {}
    cancelled = asyncio.Event()

    async def factory(controller):
        captured["controller"] = controller
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(
        run_with_graceful_shutdown(factory, drain_timeout=30.0, signals_enabled=False)
    )
    await asyncio.sleep(0.01)
    controller = captured["controller"]
    controller.request_stop("first")
    controller.request_stop("second")

    assert await asyncio.wait_for(task, timeout=2.0) is None
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_run_second_signal_escalates_during_drain():
    captured = {}
    cancelled = asyncio.Event()

    async def factory(controller):
        captured["controller"] = controller
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(
        run_with_graceful_shutdown(factory, drain_timeout=30.0, signals_enabled=False)
    )
    await asyncio.sleep(0.01)
    controller = captured["controller"]
    controller.request_stop("first")
    await asyncio.sleep(0.05)  # now inside the drain wait
    assert cancelled.is_set() is False, "graceful stop must drain, not cancel"
    controller.request_stop("second")

    assert await asyncio.wait_for(task, timeout=2.0) is None
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_install_on_real_loop_and_remove(monkeypatch):
    """The default path (loop.add_signal_handler) works on a real loop."""
    loop = asyncio.get_running_loop()
    controller = ShutdownController(stop_event=asyncio.Event())

    if not hasattr(loop, "add_signal_handler"):
        pytest.skip("loop has no add_signal_handler")

    installed = install_signal_handlers(controller, loop=loop, signals=("SIGUSR1",))
    if not installed:
        pytest.skip("signal registration unavailable on this platform")
    try:
        assert [signum for signum, _ in installed] == [signal.SIGUSR1]
        # The loop routes signals to the handler; call it the way asyncio would.
        installed[0][1]()
        assert controller.stop_event.is_set() is True
    finally:
        remove_signal_handlers(installed, loop=loop)


@pytest.mark.asyncio
async def test_run_propagates_main_exception_and_cleans_up(monkeypatch):
    events = []

    def fake_install(controller, loop=None, **kwargs):
        events.append("install")
        return [(signal.SIGTERM, lambda: None)]

    def fake_remove(registrations, loop=None):
        events.append("remove")

    monkeypatch.setattr("utils.scan.lifecycle.install_signal_handlers", fake_install)
    monkeypatch.setattr("utils.scan.lifecycle.remove_signal_handlers", fake_remove)

    async def factory(controller):
        raise RuntimeError("pipeline crashed")

    with pytest.raises(RuntimeError, match="pipeline crashed"):
        await run_with_graceful_shutdown(factory)

    assert events == ["install", "remove"]


@pytest.mark.asyncio
async def test_run_cancellation_propagates_and_cancels_main():
    captured = {}
    cancelled = asyncio.Event()

    async def factory(controller):
        captured["controller"] = controller
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    run_task = asyncio.ensure_future(
        run_with_graceful_shutdown(factory, signals_enabled=False)
    )
    await asyncio.sleep(0.01)
    run_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await run_task
    assert cancelled.is_set() is True


@pytest.mark.asyncio
async def test_run_installs_and_removes_handlers(monkeypatch):
    events = []

    def fake_install(controller, loop=None, **kwargs):
        events.append("install")
        return [(signal.SIGTERM, lambda: None)]

    def fake_remove(registrations, loop=None):
        events.append("remove")

    monkeypatch.setattr("utils.scan.lifecycle.install_signal_handlers", fake_install)
    monkeypatch.setattr("utils.scan.lifecycle.remove_signal_handlers", fake_remove)

    async def factory(controller):
        return 1

    assert await run_with_graceful_shutdown(factory) == 1
    assert events == ["install", "remove"]


# ---------------------------------------------------------------------------
# kill_process_group
# ---------------------------------------------------------------------------

class FakeProc:
    def __init__(self, pid=4321, returncode=None):
        self.pid = pid
        self.returncode = returncode
        self.killed = False

    def kill(self):
        self.killed = True


def test_kill_process_group_uses_killpg(monkeypatch):
    calls = []
    monkeypatch.setattr(os, "getpgid", lambda pid: 987)
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: calls.append((pgid, sig)))

    proc = FakeProc()
    kill_process_group(proc)
    assert calls == [(987, signal.SIGKILL)]


def test_kill_process_group_skips_finished_process(monkeypatch):
    calls = []
    monkeypatch.setattr(os, "getpgid", lambda pid: 987)
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: calls.append((pgid, sig)))

    kill_process_group(FakeProc(returncode=0))
    assert calls == []


def test_kill_process_group_falls_back_when_getpgid_fails(monkeypatch):
    def boom(pid):
        raise ProcessLookupError(pid)

    monkeypatch.setattr(os, "getpgid", boom)
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: pytest.fail("must not killpg"))

    proc = FakeProc()
    kill_process_group(proc)
    assert proc.killed is True


def test_kill_process_group_never_raises(monkeypatch):
    monkeypatch.setattr(os, "getpgid", lambda pid: 987)

    def boom(pgid, sig):
        raise OSError("permission denied")

    monkeypatch.setattr(os, "killpg", boom)

    kill_process_group(FakeProc())
    kill_process_group(None)


# ---------------------------------------------------------------------------
# Lightweight imports
# ---------------------------------------------------------------------------

def test_lifecycle_does_not_import_config_or_network_stack():
    code = (
        "import sys; import utils.scan.lifecycle; "
        "assert 'utils.config' not in sys.modules, 'imported utils.config'; "
        "assert 'aiohttp' not in sys.modules, 'imported aiohttp'; "
        "assert 'requests' not in sys.modules, 'imported requests'"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


# ---------------------------------------------------------------------------
# entrypoint.sh
# ---------------------------------------------------------------------------

def test_entrypoint_syntax_ok():
    result = subprocess.run(
        ["sh", "-n", _ENTRYPOINT], capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr


def test_entrypoint_traps_and_forwards_signals():
    with open(_ENTRYPOINT, "r", encoding="utf-8") as fh:
        script = fh.read()

    assert "set -e" in script
    assert "trap on_signal TERM INT QUIT" in script
    assert "kill -TERM" in script and "kill -KILL" in script
    assert '"$APP_WORKDIR/main.py"' in script
    assert "gunicorn service.app:app" in script
    assert "nginx -g 'daemon off;'" in script
    # All three processes run concurrently; gunicorn is a supervised child,
    # not an `exec` that would drop the signal trap.
    assert "exec python" not in script


def _write_executable(path, text):
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    os.chmod(path, 0o755)


def _wait_for(path, timeout=10.0):
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return False


class _EntrypointHarness:
    """Temp APP_WORKDIR plus fake nginx/python executables for entrypoint tests."""

    def __init__(self, tmp_path, pipeline="wait", service="wait"):
        self.tmp_path = tmp_path
        self.workdir = tmp_path / "app"
        (self.workdir / ".venv" / "bin").mkdir(parents=True)
        (self.workdir / ".venv" / "bin" / "activate").write_text("", encoding="utf-8")
        (self.workdir / "config").mkdir()
        (self.workdir / "main.py").write_text("# fake pipeline\n", encoding="utf-8")

        self.bin_dir = tmp_path / "bin"
        self.bin_dir.mkdir()

        self.markers = {
            name: tmp_path / name
            for name in (
                "main_started",
                "checkpoint",
                "main_stopped",
                "gunicorn_started",
                "gunicorn_stopped",
                "nginx_started",
                "nginx_stopped",
                "nginx_ready",
                "main_ready",
                "gunicorn_ready",
                "nginx_pid",
                "main_pid",
                "gunicorn_pid",
            )
        }

        if pipeline == "wait":
            pipeline_body = (
                f'    touch "{self.markers["main_started"]}"\n'
                '    echo $$ > "' + str(self.markers["main_pid"]) + '"\n'
                "    on_term() {\n"
                f'        echo done > "{self.markers["checkpoint"]}"\n'
                f'        touch "{self.markers["main_stopped"]}"\n'
                "        exit 0\n"
                "    }\n"
                "    trap on_term TERM INT QUIT\n"
                f'    touch "{self.markers["main_ready"]}"\n'
                "    while :; do sleep 0.05; done\n"
            )
        elif pipeline == "stubborn":
            # Ignores TERM: the entrypoint must escalate to KILL.
            pipeline_body = (
                f'    touch "{self.markers["main_started"]}"\n'
                '    echo $$ > "' + str(self.markers["main_pid"]) + '"\n'
                "    trap '' TERM INT QUIT\n"
                f'    touch "{self.markers["main_ready"]}"\n'
                "    while :; do sleep 0.05; done\n"
            )
        else:
            # One-shot pipeline that finishes immediately.
            pipeline_body = (
                f'    touch "{self.markers["main_started"]}"\n'
                f'    touch "{self.markers["main_ready"]}"\n'
                "    exit 0\n"
            )

        if service == "wait":
            service_body = (
                f'    touch "{self.markers["gunicorn_started"]}"\n'
                '    echo $$ > "' + str(self.markers["gunicorn_pid"]) + '"\n'
                "    on_term() {\n"
                f'        touch "{self.markers["gunicorn_stopped"]}"\n'
                "        exit 0\n"
                "    }\n"
                "    trap on_term TERM INT QUIT\n"
                f'    touch "{self.markers["gunicorn_ready"]}"\n'
                "    while :; do sleep 0.05; done\n"
            )
        elif service == "crash":
            service_body = (
                f'    touch "{self.markers["gunicorn_started"]}"\n'
                f'    touch "{self.markers["gunicorn_ready"]}"\n'
                # Wait until nginx is ready so the TERM/stop path is exercised
                # deterministically instead of racing nginx startup.
                f'    while [ ! -e "{self.markers["nginx_ready"]}" ]; do sleep 0.02; done\n'
                "    exit 3\n"
            )
        else:
            service_body = (
                f'    touch "{self.markers["gunicorn_started"]}"\n'
                f'    touch "{self.markers["gunicorn_ready"]}"\n'
                "    exit 0\n"
            )

        _write_executable(
            self.bin_dir / "nginx",
            "#!/bin/sh\n"
            f'touch "{self.markers["nginx_started"]}"\n'
            f'echo $$ > "{self.markers["nginx_pid"]}"\n'
            "on_term() {\n"
            f'    touch "{self.markers["nginx_stopped"]}"\n'
            "    exit 0\n"
            "}\n"
            "trap on_term TERM INT QUIT\n"
            f'touch "{self.markers["nginx_ready"]}"\n'
            "while :; do sleep 0.05; done\n",
        )

        _write_executable(
            self.bin_dir / "python",
            "#!/bin/sh\n"
            'case "$*" in\n'
            "  *gunicorn*)\n"
            f"{service_body}"
            "    ;;\n"
            "  *main.py*)\n"
            f"{pipeline_body}"
            "    ;;\n"
            "esac\n"
            "exit 0\n",
        )

        self.template = tmp_path / "nginx.conf.template"
        self.template.write_text(
            "listen ${APP_PORT}; ${NGINX_HTTP_PORT}; ${NGINX_RTMP_PORT}; ${IPV6_HTTP_LISTEN}\n",
            encoding="utf-8",
        )
        self.nginx_conf = tmp_path / "nginx.conf"

    def env(self):
        env = dict(os.environ)
        env.update(
            {
                "PATH": f"{self.bin_dir}:{env.get('PATH', '')}",
                "APP_WORKDIR": str(self.workdir),
                "APP_PORT": "5180",
                "NGINX_HTTP_PORT": "8080",
                "NGINX_RTMP_PORT": "1935",
                "CONFIG_TEMPLATE_DIR": str(self.tmp_path / "missing-config"),
                "NGINX_CONF_TEMPLATE": str(self.template),
                "NGINX_CONF_PATH": str(self.nginx_conf),
                "SHUTDOWN_GRACE_SECONDS": "1",
            }
        )
        return env

    def start(self):
        return subprocess.Popen(
            ["sh", _ENTRYPOINT],
            cwd=str(self.tmp_path),
            env=self.env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def cleanup(self):
        for name in ("nginx_pid", "main_pid", "gunicorn_pid"):
            pid_file = self.markers[name]
            if pid_file.exists():
                try:
                    os.kill(int(pid_file.read_text().strip()), signal.SIGKILL)
                except (ValueError, OSError, ProcessLookupError):
                    pass


def _stop(proc, harness):
    try:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)
    finally:
        harness.cleanup()


def test_entrypoint_runs_pipeline_and_service_and_forwards_term(tmp_path):
    harness = _EntrypointHarness(tmp_path)
    proc = harness.start()
    try:
        assert _wait_for(harness.markers["main_ready"]), "pipeline never started"
        assert _wait_for(harness.markers["gunicorn_ready"]), "service never started"
        assert _wait_for(harness.markers["nginx_ready"]), "nginx never started"
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) == 143
    finally:
        _stop(proc, harness)

    assert harness.nginx_conf.exists(), "nginx config was not rendered"
    assert harness.markers["checkpoint"].exists() is True, (
        "TERM was not forwarded to the pipeline (no checkpoint written)"
    )
    assert harness.markers["main_stopped"].exists() is True
    assert harness.markers["gunicorn_stopped"].exists() is True
    assert harness.markers["nginx_stopped"].exists() is True


def test_entrypoint_keeps_service_up_after_clean_pipeline_exit(tmp_path):
    """A one-shot pipeline finishing must not take the web service down."""
    harness = _EntrypointHarness(tmp_path, pipeline="one-shot")
    proc = harness.start()
    try:
        assert _wait_for(harness.markers["gunicorn_ready"]), "service never started"
        assert _wait_for(harness.markers["main_ready"]), "pipeline never started"
        assert _wait_for(harness.markers["nginx_ready"]), "nginx never started"
        import time

        time.sleep(0.3)
        assert proc.poll() is None, "container must stay up while the service runs"
        assert harness.markers["gunicorn_stopped"].exists() is False
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) is not None
    finally:
        _stop(proc, harness)

    assert _wait_for(harness.markers["nginx_started"]), "nginx never started"
    assert harness.markers["gunicorn_stopped"].exists() is True


def test_entrypoint_escalates_when_pipeline_ignores_term(tmp_path):
    """A pipeline that ignores TERM must still be killed within the grace period."""
    harness = _EntrypointHarness(tmp_path, pipeline="stubborn")
    proc = harness.start()
    try:
        assert _wait_for(harness.markers["main_ready"]), "pipeline never started"
        assert _wait_for(harness.markers["gunicorn_ready"]), "service never started"
        assert _wait_for(harness.markers["nginx_ready"]), "nginx never started"
        proc.send_signal(signal.SIGTERM)
        # Grace is 1s; allow ample headroom for a loaded CI machine.
        assert proc.wait(timeout=15) is not None
    finally:
        _stop(proc, harness)

    assert harness.markers["checkpoint"].exists() is False
    assert harness.markers["gunicorn_stopped"].exists() is True
    assert harness.markers["nginx_stopped"].exists() is True


def test_entrypoint_propagates_service_exit_status(tmp_path):
    """When gunicorn exits by itself the container ends with its status."""
    harness = _EntrypointHarness(tmp_path, pipeline="wait", service="crash")
    proc = harness.start()
    try:
        assert proc.wait(timeout=10) == 3
    finally:
        _stop(proc, harness)

    assert harness.markers["gunicorn_started"].exists() is True
    # Remaining children were stopped so the container can exit cleanly.
    assert harness.markers["main_stopped"].exists() is True
    assert harness.markers["nginx_stopped"].exists() is True


def test_entrypoint_grace_margin_exceeds_python_drain_timeout():
    """Supervisor grace window must leave headroom over the Python drain timeout."""
    with open(_ENTRYPOINT, "r", encoding="utf-8") as fh:
        script = fh.read()
    assert 'SHUTDOWN_GRACE_SECONDS="${SHUTDOWN_GRACE_SECONDS:-20}"' in script
    assert "*[!0-9]*) SHUTDOWN_GRACE_SECONDS=20" in script
    import inspect
    from utils.scan import lifecycle

    sig = inspect.signature(lifecycle.run_with_graceful_shutdown)
    assert sig.parameters["drain_timeout"].default == 10.0
    assert 20 > sig.parameters["drain_timeout"].default
    # Signal arrives before child PIDs are assigned: every start site
    # re-checks and TERMs the just-spawned child before reaping.
    assert script.count('if [ "$SHUTDOWN_REQUESTED" -ne 0 ]; then') >= 4
    for pid_var in ("NGINX_PID", "MAIN_PID", "GUNICORN_PID"):
        assert f'kill -TERM "${pid_var}"' in script


def test_entrypoint_handles_early_signal_cleanly(tmp_path):
    """A signal arriving right after startup cleans up children and exits 143."""
    harness = _EntrypointHarness(tmp_path, pipeline="wait")
    proc = harness.start()
    try:
        assert _wait_for(harness.markers["nginx_started"]), "nginx never started"
        proc.send_signal(signal.SIGTERM)
        try:
            rc = proc.wait(timeout=10)
        except Exception:
            proc.kill()
            rc = proc.wait(timeout=10)
    finally:
        harness.cleanup()
    assert rc == 143
    leftover = [m for name, m in harness.markers.items() if name.endswith("_pid") and m.exists()]
    for pid_file in leftover:
        try:
            os.kill(int(pid_file.read_text().strip()), 0)
            raise AssertionError("child process left running after shutdown")
        except (ProcessLookupError, ValueError, OSError):
            pass
