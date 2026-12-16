"""
Tests for the ffmpeg/ffprobe memory safeguards (fixes #1 + #2):

  #1  Every spawn carries INPUT_BOUND_ARGS (probesize / analyzeduration /
      rw_timeout) so a single process can't balloon while opening a stream.
  #2  All async spawns share one process-wide semaphore, so concurrent native
      processes (and their memory) stay bounded under load.

Run via:
    python -m pytest tests/test_ffmpeg_limits.py
"""
import asyncio
import os
import re
import sys

import pytest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from utils.ffmpeg import limits
from utils.ffmpeg import probe as probe_mod
from utils.ffmpeg import ffmpeg as ffmpeg_mod
from utils.ffmpeg import deep_probe as deep_mod
from utils.ffmpeg.limits import INPUT_BOUND_ARGS


@pytest.fixture(autouse=True)
def _reset_semaphore():
    """Each test gets a fresh, known semaphore; never leak one across tests."""
    limits._ffmpeg_semaphore = None
    yield
    limits._ffmpeg_semaphore = None


def _has_subsequence(args, sub):
    """True if `sub` appears as a contiguous run inside `args`."""
    n, m = len(args), len(sub)
    return any(list(args[i:i + m]) == list(sub) for i in range(n - m + 1))


class _FakeProc:
    """Minimal stand-in for an asyncio subprocess that exits immediately."""

    def __init__(self, stdout=b"", stderr=b""):
        self._stdout = stdout
        self._stderr = stderr
        self.returncode = 0

        class _Stream:
            async def readline(_self):
                return b""

        self.stderr = _Stream()

    async def communicate(self):
        return self._stdout, self._stderr

    def kill(self):
        pass

    async def wait(self):
        self.returncode = 0
        return 0


def _capture_exec(captured, **proc_kwargs):
    async def fake_exec(*args, **kwargs):
        captured["args"] = list(args)
        return _FakeProc(**proc_kwargs)

    return fake_exec


# --- #1: bound args are present on every spawn -----------------------------

def test_probe_url_includes_input_bound_args(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec",
        _capture_exec(captured, stdout=b'{"streams": [], "format": {}}'),
    )
    asyncio.run(probe_mod.probe_url("http://example.test/stream.m3u8"))
    assert _has_subsequence(captured["args"], INPUT_BOUND_ARGS)


def test_resolution_ffprobe_includes_input_bound_args(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec",
        _capture_exec(captured, stdout=b'{"streams": []}'),
    )
    asyncio.run(probe_mod.get_resolution_ffprobe("http://example.test/stream.m3u8"))
    assert _has_subsequence(captured["args"], INPUT_BOUND_ARGS)


def test_ffmpeg_url_includes_input_bound_args(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", _capture_exec(captured),
    )
    asyncio.run(ffmpeg_mod.ffmpeg_url("http://example.test/stream.m3u8", timeout=1))
    assert _has_subsequence(captured["args"], INPUT_BOUND_ARGS)


def test_keep_ratio_includes_input_bound_args(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", _capture_exec(captured),
    )
    asyncio.run(deep_mod.measure_keep_ratio("http://example.test/stream.m3u8"))
    assert _has_subsequence(captured["args"], INPUT_BOUND_ARGS)


def test_upscale_ssim_includes_input_bound_args(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", _capture_exec(captured),
    )
    asyncio.run(deep_mod.measure_upscale_ssim(
        "http://example.test/stream.m3u8", "1920x1080", "1280x720"
    ))
    assert _has_subsequence(captured["args"], INPUT_BOUND_ARGS)


# --- #2: the shared semaphore caps concurrent spawns -----------------------

def test_ffmpeg_semaphore_bounds_concurrency(monkeypatch):
    limits._ffmpeg_semaphore = asyncio.Semaphore(2)
    state = {"cur": 0, "max": 0}

    class _SlowProc:
        def __init__(self):
            self.returncode = None

        async def communicate(self):
            state["cur"] += 1
            state["max"] = max(state["max"], state["cur"])
            await asyncio.sleep(0.02)
            state["cur"] -= 1
            self.returncode = 0
            return b"", b""

        def kill(self):
            pass

        async def wait(self):
            return 0

    async def fake_exec(*args, **kwargs):
        return _SlowProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def run_many():
        await asyncio.gather(*[deep_mod._run(["ffmpeg"], 5) for _ in range(6)])

    asyncio.run(run_many())
    assert state["max"] <= 2, f"observed {state['max']} concurrent spawns, expected <= 2"


# --- #3: probing is bounded by frames, not wall-clock, and by one spawn -----

def test_measure_signals_counts_spawns_and_bounds_frames(monkeypatch):
    """
    Both detectors must come from ONE spawn, and sampling must be bounded by a
    frame count inside the filtergraph (`trim=end_frame=N`), never by `-t`.

    This asserts argument *shape* only (the stub never decodes anything); the
    behavioural proof that the graph actually bounds decode is
    test_combined_graph_bounds_decoded_frames_end_to_end below.
    """
    calls = []

    async def fake_exec(*args, **kwargs):
        calls.append(list(args))
        return _FakeProc(
            stderr=b"[Parsed_mpdecimate_0 @ 0x1] keep pts:1\n"
                   b"[Parsed_mpdecimate_0 @ 0x1] drop pts:2\n"
                   b"[Parsed_ssim_2 @ 0x1] SSIM All:0.990 (20.1)\n"
        )

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    signals = asyncio.run(deep_mod.measure_signals(
        "http://example.test/s.m3u8", "1920x1080", "1280x720", frames=25
    ))

    assert len(calls) == 1, f"expected a single spawn for both detectors, got {len(calls)}"
    args = calls[0]
    assert "-t" not in args, "probing must not be bounded by wall-clock duration"
    # The decode bound must be a trim INSIDE the graph, not -frames:v: the latter
    # counts output frames, so on a static card (every frame dropped) it never
    # fires and the process decodes until EOF.
    graph = args[args.index("-vf") + 1]
    assert "trim=end_frame=25" in graph
    assert "-frames:v" not in args
    assert signals["keep_ratio"] == 0.5
    assert abs(signals["ssim"] - 0.99) < 1e-9


def test_single_spawn_args_pin_threads(monkeypatch):
    """Every probe spawn is pinned to one decode thread and one filter thread."""
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", _capture_exec(captured, stderr=b""),
    )
    asyncio.run(deep_mod.measure_signals(
        "http://example.test/s.m3u8", "1920x1080", "1280x720"
    ))
    args = captured["args"]
    assert _has_subsequence(args, ["-threads", "1"])
    assert _has_subsequence(args, ["-filter_threads", "1"])


def test_probe_url_pins_threads(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec",
        _capture_exec(captured, stdout=b'{"streams": [], "format": {}}'),
    )
    asyncio.run(probe_mod.probe_url("http://example.test/stream.m3u8"))
    assert _has_subsequence(captured["args"], ["-threads", "1"])


def test_combined_graph_scales_reference_to_declared_resolution():
    """
    The reference branch must be scaled to the declared resolution. Otherwise a
    stream whose real size differs from its declared size makes the ssim inputs
    mismatch and ffmpeg aborts the whole graph, losing BOTH signals.
    """
    graph = deep_mod._combined_filtergraph("1920x1080", "1280x720")
    assert graph is not None
    assert "mpdecimate" in graph
    assert "[a]scale=1920:1080[d]" in graph
    assert "[d][c]ssim" in graph


def test_combined_graph_none_when_resolution_unparseable():
    assert deep_mod._combined_filtergraph(None, "1280x720") is None
    assert deep_mod._combined_filtergraph("1920x1080", None) is None
    assert deep_mod._combined_filtergraph("unknown", "1280x720") is None


def test_measure_signals_falls_back_to_fps_only_without_resolutions(monkeypatch):
    """With no usable resolution pair the fps signal must still be measured."""
    captured = {}
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec",
        _capture_exec(captured, stderr=b"[Parsed_mpdecimate_0 @ 0x1] keep pts:1\n"),
    )
    signals = asyncio.run(deep_mod.measure_signals("http://e.test/s", None, None))
    assert "-vf" in captured["args"]
    graph = captured["args"][captured["args"].index("-vf") + 1]
    assert graph.endswith("mpdecimate")
    assert "trim=end_frame=" in graph
    assert signals["ssim"] is None
    assert signals["keep_ratio"] == 1.0


def test_measure_signals_returns_nones_on_failure(monkeypatch):
    async def boom(*a, **k):
        raise FileNotFoundError("ffmpeg missing")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", boom)
    signals = asyncio.run(deep_mod.measure_signals(
        "http://e.test/s", "1920x1080", "1280x720"
    ))
    assert signals == {"keep_ratio": None, "ssim": None}


# --- #5: ffmpeg_url argument validity -------------------------------------
# `-http_persistent` is declared by the HLS demuxer only. ffmpeg rejects it
# outright for mp4-over-http / mpegts / plain files, and an unknown option is an
# argument-parse error: ffmpeg exits BEFORE opening the input, so the probe
# returned nothing but the version banner. `-multiple_requests` is the same knob
# at the http *protocol* layer and is safe for any http(s) input.

def test_ffmpeg_url_never_uses_the_removed_http_persistent_flag(monkeypatch):
    captured = {}
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
    asyncio.run(ffmpeg_mod.ffmpeg_url("http://example.test/live.m3u8", timeout=1))
    assert "-http_persistent" not in captured["args"], (
        "the removed flag is an argument-parse error; ffmpeg exits before opening "
        "the input and the probe returns only the banner"
    )


def test_ffmpeg_url_pins_multiple_requests_for_http(monkeypatch):
    for url in ("http://example.test/live.m3u8",
                "http://example.test/movie.mp4",
                "https://example.test/stream.ts?token=abc"):
        captured = {}
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
        asyncio.run(ffmpeg_mod.ffmpeg_url(url, timeout=1))
        assert _has_subsequence(captured["args"], ["-multiple_requests", "0"]), (
            f"{url} should bound persistent connections at the http layer"
        )


def test_ffmpeg_url_omits_multiple_requests_for_non_http(monkeypatch):
    """
    `-multiple_requests` lives in the http protocol layer; handing it to a
    non-http transport is a parse error that kills the whole probe.
    """
    for url in ("rtmp://example.test/live/key",
                "rtsp://example.test/live/key",
                "/tmp/local.mp4"):
        captured = {}
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
        asyncio.run(ffmpeg_mod.ffmpeg_url(url, timeout=1))
        assert "-multiple_requests" not in captured["args"], (
            f"{url} would be probed with an http-only option"
        )


def test_is_http_url_detection():
    assert ffmpeg_mod._is_http_url("http://x/a.m3u8")
    assert ffmpeg_mod._is_http_url("https://x/a.mp4")
    assert ffmpeg_mod._is_http_url("HTTPS://X/A.M3U8")
    assert not ffmpeg_mod._is_http_url("rtmp://h/live/s")
    assert not ffmpeg_mod._is_http_url("rtsp://h/live/s")
    assert not ffmpeg_mod._is_http_url("/tmp/a.mp4")
    assert not ffmpeg_mod._is_http_url(None)


def test_ffmpeg_url_never_emits_the_hls_only_http_persistent_flag(monkeypatch):
    """
    `-http_persistent` is HLS-demuxer only; for any other demuxer it is an
    argument-parse error, so it must not appear at all.
    """
    for url in ("http://x/movie.mp4", "http://x/live.m3u8", "rtmp://h/l"):
        captured = {}
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
        asyncio.run(ffmpeg_mod.ffmpeg_url(url, timeout=1))
        assert "-http_persistent" not in captured["args"]


def test_measure_signals_never_raises_on_bad_frames(monkeypatch):
    """
    measure_signals documents "never raises". A malformed config value must not
    break that contract, since _deep_probe_one feeds it straight from config.
    """
    captured = {}
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured, stderr=b""))

    for bad in (None, 0, -5, "abc", ""):
        signals = asyncio.run(deep_mod.measure_signals(
            "http://e.test/s", "1920x1080", "1280x720", frames=bad
        ))
        assert signals == {"keep_ratio": None, "ssim": None}, f"frames={bad!r}"
        graph = captured["args"][captured["args"].index("-vf") + 1]
        assert f"trim=end_frame={deep_mod.DEEP_PROBE_FRAMES}" in graph


def test_coerce_frames():
    assert deep_mod._coerce_frames(None) == deep_mod.DEEP_PROBE_FRAMES
    assert deep_mod._coerce_frames(0) == deep_mod.DEEP_PROBE_FRAMES
    assert deep_mod._coerce_frames(-5) == deep_mod.DEEP_PROBE_FRAMES
    assert deep_mod._coerce_frames("abc") == deep_mod.DEEP_PROBE_FRAMES
    assert deep_mod._coerce_frames("40") == 40
    assert deep_mod._coerce_frames(25) == 25


# --- behavioural check against real ffmpeg (skipped if ffmpeg is absent) ----

def _ffmpeg_available():
    import shutil
    return shutil.which("ffmpeg") is not None


@pytest.mark.skipif(not _ffmpeg_available(), reason="ffmpeg not installed")
def test_combined_graph_bounds_decoded_frames_end_to_end(tmp_path):
    """
    Proves the bound actually works, which the mocked tests cannot.

    A static slate is the adversarial case: mpdecimate drops every frame, so with
    the bound applied *after* decoding (`-frames:v`, which counts OUTPUT frames)
    ffmpeg would never reach the target and would keep decoding to EOF. Measured
    previously: 300 frames / ~5.5s on a 6s slate, worse than the `-t 4` budget it
    replaced. `trim=end_frame` truncates the stream, so decode stops regardless.
    """
    import subprocess

    clip = tmp_path / "slate.mp4"
    subprocess.run(
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
         "-f", "lavfi", "-i", "color=c=navy:size=320x240:rate=25", "-t", "6",
         "-c:v", "libx264", "-pix_fmt", "yuv420p", str(clip)],
        check=True, capture_output=True,
    )

    graph = deep_mod._combined_filtergraph("320x240", "256x144", frames=25)
    proc = subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "debug", "-i", str(clip),
         "-an", "-vf", graph, "-f", "null", "-"],
        capture_output=True, text=True, timeout=60,
    )
    decoded = re.search(r"(\d+) frames decoded", proc.stderr)
    assert decoded, proc.stderr[-500:]
    # 6s at 25fps is 150 frames; the bound must stop us far short of that.
    assert int(decoded.group(1)) <= 40, (
        f"decoded {decoded.group(1)} frames -- the frame bound did not apply"
    )


@pytest.mark.skipif(not _ffmpeg_available(), reason="ffmpeg not installed")
def test_measure_signals_returns_real_signals_on_real_video(tmp_path):
    """End-to-end: a genuine strip must yield a keep-ratio near 1.0 and an SSIM."""
    import subprocess

    clip = tmp_path / "moving.mp4"
    # testsrc2 changes on every frame, so mpdecimate keeps them all. Plain
    # `testsrc` cycles its frame counter slowly enough that mpdecimate drops
    # ~44% of frames (measured keep_ratio 0.56), which would look like a
    # duplicate-frame source rather than a genuine one.
    subprocess.run(
        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
         "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=25", "-t", "3",
         "-c:v", "libx264", "-pix_fmt", "yuv420p", str(clip)],
        check=True, capture_output=True,
    )
    signals = asyncio.run(deep_mod.measure_signals(
        str(clip), "640x360", "426x240", frames=25
    ))
    assert signals["keep_ratio"] is not None, "no keep-ratio evidence produced"
    assert signals["keep_ratio"] > 0.8
    assert signals["ssim"] is not None and signals["ssim"] < 0.999


def test_ffprobe_spawns_never_get_filter_threads(monkeypatch):
    """
    `-filter_threads` is an ffmpeg filtergraph option; ffprobe rejects it with
    "Failed to set value '1' for option 'filter_threads': Option not found" and
    exits non-zero, which would turn every probe into a silent failure. Only
    ffmpeg spawns may carry FILTER_THREAD_ARGS.
    """
    calls = []

    async def fake_exec(*args, **kwargs):
        calls.append(list(args))
        return _FakeProc(stdout=b'{"streams": []}', stderr=b"")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def run_all():
        for fn in (probe_mod.probe_url, probe_mod.get_resolution_ffprobe):
            try:
                await fn("http://e.test/s.m3u8", timeout=1)
            except Exception:
                pass

    asyncio.run(run_all())

    assert calls, "no ffprobe spawn was captured"
    for args in calls:
        assert "-filter_threads" not in args, f"ffprobe got -filter_threads: {args}"
        assert "-threads" in args, f"ffprobe spawn lost its thread pin: {args}"


# --- stream copy, not decode ----------------------------------------------
# ffmpeg_url exists to read metadata, which ffmpeg prints while opening the
# container -- before a single frame is decoded. Decoding anyway costs ~29x the
# CPU (1.72s vs 0.06s on a realtime-throttled feed) and, worse, makes the
# "video:NkKiB" summary describe synthesised raw frames instead of the real
# compressed payload, so the speed derived from it is meaningless.

def test_ffmpeg_url_stream_copies_instead_of_decoding(monkeypatch):
    captured = {}
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
    asyncio.run(ffmpeg_mod.ffmpeg_url("http://example.test/live.m3u8", timeout=1))
    args = captured["args"]
    assert _has_subsequence(args, ["-c", "copy"]), (
        "without -c copy ffmpeg decodes every frame: ~29x the CPU, and the "
        "muxing summary then sizes raw frames rather than real payload bytes"
    )


def test_ffmpeg_url_uses_copy_for_every_transport(monkeypatch):
    """Stream copy must be transport-independent (rtmp/rtsp/file included)."""
    for url in ("http://example.test/live.m3u8",
                "https://example.test/stream.ts",
                "rtmp://example.test/live/key",
                "rtsp://example.test/stream",
                "/tmp/local.mp4"):
        captured = {}
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
        asyncio.run(ffmpeg_mod.ffmpeg_url(url, timeout=1))
        assert _has_subsequence(captured["args"], ["-c", "copy"]), f"{url} missing -c copy"


def test_ffmpeg_url_sends_headers_only_over_http(monkeypatch):
    """
    `-headers` is an http-protocol option. For rtmp/rtsp ffmpeg exits 8 with
    "Option headers not found" before opening the input, so the probe returns
    only the version banner -- which is what silently made the rtmp branch of
    get_speed unable to produce any metadata (it always passes a browser UA).
    """
    headers = {"User-Agent": "Mozilla/5.0"}

    captured = {}
    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
    asyncio.run(ffmpeg_mod.ffmpeg_url("http://example.test/live.m3u8",
                                      headers=headers, timeout=1))
    assert "-headers" in captured["args"], "http input must still send headers"

    for url in ("rtmp://example.test/live/key", "rtsp://example.test/s",
                "/tmp/local.mp4"):
        captured = {}
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec(captured))
        asyncio.run(ffmpeg_mod.ffmpeg_url(url, headers=headers, timeout=1))
        assert "-headers" not in captured["args"], (
            f"{url} must not receive -headers: ffmpeg exits on an unknown option "
            "before opening the input"
        )


def test_probe_url_sends_headers_only_over_http(monkeypatch):
    """`-headers` is http-protocol only, in ffprobe as well as ffmpeg.

    ffprobe tolerates the option on rtmp (exit 0), unlike ffmpeg which exits 8, so
    this pins argument-list consistency rather than a live failure.
    """
    headers = {"User-Agent": "Mozilla/5.0"}

    calls = []

    async def fake_exec(*args, **kwargs):
        calls.append(list(args))
        return _FakeProc(stdout=b'{"streams": []}', stderr=b"")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    asyncio.run(probe_mod.probe_url("http://example.test/s.m3u8", headers=headers))
    assert calls and "-headers" in calls[0], "http probe must still send headers"

    calls.clear()
    asyncio.run(probe_mod.probe_url("rtmp://example.test/live/k", headers=headers))
    assert calls and "-headers" not in calls[0], (
        "ffprobe exits on unknown option -headers for rtmp"
    )
