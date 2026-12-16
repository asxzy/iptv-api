"""Regression tests for ffmpeg stderr parsing and the ffmpeg metadata fallback.

These pin three behaviours:

1. `audio_codec` must not come back as "0KiB". ffmpeg writes per-stream lines as
   "Audio: aac (...)" but its trailing muxing summary as "video:41KiB audio:0KiB
   ...". The codec regexes were case-INSENSITIVE, so the summary's byte count
   matched and was reported as a codec name.

2. `ffmpeg_url` decodes no video (`-c copy`), so its summary describes the real
   compressed payload rather than synthesised raw frames. That is what makes the
   `speed` it reports usable, and the fallback in get_result now adopts it.
   (The figure is payload / stream presentation time, i.e. average bitrate --
   not wall-clock transfer throughput; see get_video_info's docstring.)

3. A probe that yields no muxing summary (dead input, banner-only output) must
   leave `speed` at 0 -- "unmeasured" -- rather than inventing a figure.
"""
import asyncio

from utils.speed import get_video_info

# Verbatim tail of `ffmpeg -c copy -f null -` on a 1080p25 HLS source
# (ffmpeg 9.x). `video:2123KiB` is real compressed payload over 4s of stream.
_FFMPEG_TAIL = """\
Input #0, hls, from 'http://x/live.m3u8':
  Duration: 00:00:06.00, start: 1.480000, bitrate: 0 kb/s
  Stream #0:0[0x0]: Video: h264 (High) ([27][0][0][0] / 0x001B), yuv420p, 1920x1080 [SAR 1:1 DAR 16:9], 25 fps, 25 tbr, 90k tbn
Stream mapping:
  Stream #0:0 -> #0:0 (copy)
Output #0, null, to 'pipe:':
  Stream #0:0: Video: h264 (High) ([27][0][0][0] / 0x001B), yuv420p, 1920x1080 [SAR 1:1 DAR 16:9], q=2-31, 25 fps, 25 tbr, 90k tbn
[out#0/null @ 0xb41074300] video:2123KiB audio:0KiB subtitle:0KiB other streams:0KiB global headers:0KiB muxing overhead: unknown
frame=  102 fps=0.0 q=-1.0 Lsize=N/A time=00:00:04.00 bitrate=N/A speed=3.16e+03x elapsed=0:00:00.00
"""

# Same, but the source actually carries an audio track.
_FFMPEG_TAIL_WITH_AUDIO = """\
  Stream #0:0[0x1](und): Video: h264 (High) (avc1), yuv420p, 640x360, 48 kb/s, 25 fps
  Stream #0:1[0x2](und): Audio: aac (LC) (mp4a / 0x6134706D), 44100 Hz, mono, fltp, 69 kb/s
[out#0/null @ 0x1] video:15KiB audio:17KiB subtitle:0KiB other streams:0KiB muxing overhead: unknown
frame=  100 fps=0.0 q=-1.0 Lsize=N/A time=00:00:04.00 bitrate=N/A speed=7.5e+03x elapsed=0:00:00.00
"""


def test_audio_codec_does_not_parse_the_muxing_summary():
    """
    The summary's `audio:0KiB` must not become the reported codec.
    """
    info = get_video_info(_FFMPEG_TAIL)
    assert info["audio_codec"] != "0KiB", (
        "the muxing summary byte count was parsed as a codec name"
    )
    assert info["audio_codec"] is None
    assert info["video_codec"] == "h264"


def test_audio_codec_still_parses_a_real_audio_stream():
    """Case-sensitivity must not lose genuine audio codecs."""
    info = get_video_info(_FFMPEG_TAIL_WITH_AUDIO)
    assert info["audio_codec"] == "aac"
    assert info["video_codec"] == "h264"


def test_video_codec_does_not_parse_the_muxing_summary():
    """
    `video:41KiB audio:0KiB` must not be read as codec "41KiB" either.
    """
    info = get_video_info("[out#0/null] video:41KiB audio:0KiB muxing overhead: unknown")
    assert info["video_codec"] != "41KiB"


def test_resolution_and_fps_still_parse():
    info = get_video_info(_FFMPEG_TAIL)
    assert info["resolution"] == "1920x1080"
    assert info["fps"] == 25.0


def test_banner_only_output_yields_no_fields():
    """When ffmpeg dies at argument parsing it emits only the banner."""
    banner = (
        "ffmpeg version 8.1.1 Copyright (c) 2000-2026 the FFmpeg developers\n"
        "  built with Apple clang version 21.0.0\n"
        "Option http_persistent not found.\n"
        "Error opening input file x.\n"
    )
    info = get_video_info(banner)
    assert info["resolution"] is None
    assert info["fps"] is None
    assert info["video_codec"] is None
    assert info["audio_codec"] is None


# --- the get_result fallback must not adopt a null-muxer "speed" ------------

def _patch_speed_module(monkeypatch, ffmpeg_stderr, speed_module):
    """Force get_result down the m3u8 path and stub out network + ffmpeg."""

    async def fake_headers(url, headers, session, semaphore=None):
        return {}

    async def fake_content(url, headers, session, timeout, semaphore=None):
        return None

    async def fake_ffmpeg_url(url, headers=None, timeout=10):
        return ffmpeg_stderr

    monkeypatch.setattr(speed_module, "get_headers", fake_headers)
    monkeypatch.setattr(speed_module, "get_url_content", fake_content)
    monkeypatch.setattr(speed_module, "ffmpeg_url", fake_ffmpeg_url)
    monkeypatch.setattr(speed_module, "check_m3u8_valid", lambda h: True)


def test_fallback_adopts_real_copy_mode_speed(monkeypatch):
    """
    A stream the segment download could not measure must be rescued by the
    probe's *real* throughput, not left at 0.

    Before `-c copy`, the probe sized null-muxer output and reported ~0.01 MB/s,
    which the speed floor then rejected -- so "rescuing" the URL guaranteed it
    was filtered out. With stream copy the figure derives from the real payload
    (~0.518 MB/s here), so the URL genuinely passes is_valid_speed_result.
    """
    import utils.speed as speed_module

    _patch_speed_module(monkeypatch, _FFMPEG_TAIL, speed_module)

    # A playlist with segments, but the downloads report no usable bytes: this is
    # the exact state the fallback exists for.
    class _Seg:
        def __init__(self, uri):
            self.uri = uri
            self.duration = 2.0

    class _Playlist:
        playlists = []
        segments = [_Seg("seg0.ts")]

    monkeypatch.setattr(speed_module.m3u8, "loads", lambda content: _Playlist())

    async def fake_content_with_body(url, headers, session, timeout, semaphore=None):
        return "#EXTM3U\n#EXTINF:2,\nseg0.ts\n"

    monkeypatch.setattr(speed_module, "get_url_content", fake_content_with_body)

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        # Downloaded *something* (so delay and size are valid) but so little that
        # speed rounds to 0.00 -- the exact state the fallback exists for.
        return {"speed": 0.000004, "delay": 120, "size": 1, "time": 250.0}

    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)

    result = asyncio.run(speed_module.get_result("http://x/live.m3u8", {}, None))
    speed = result.get("speed") or 0
    assert 0.4 < speed < 0.7, (
        f"expected the payload-derived speed (~0.518 MB/s), got {speed!r}"
    )


def test_fallback_leaves_speed_unmeasured_when_probe_has_no_summary(monkeypatch):
    """
    Banner-only output (ffmpeg died before muxing anything) must not invent a
    speed. The probe simply produced no muxing summary.
    """
    import utils.speed as speed_module

    banner = (
        "ffmpeg version 8.1.1 Copyright (c) 2000-2026 the FFmpeg developers\n"
        "Error opening input file x.\n"
    )
    _patch_speed_module(monkeypatch, banner, speed_module)

    class _Seg:
        def __init__(self, uri):
            self.uri = uri
            self.duration = 2.0

    class _Playlist:
        playlists = []
        segments = [_Seg("seg0.ts")]

    monkeypatch.setattr(speed_module.m3u8, "loads", lambda content: _Playlist())

    async def fake_content(url, headers, session, timeout, semaphore=None):
        return "#EXTM3U\n#EXTINF:2,\nseg0.ts\n"

    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        return {"speed": 0.000004, "delay": 120, "size": 1, "time": 250.0}

    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)

    result = asyncio.run(speed_module.get_result("http://x/live.m3u8", {}, None))
    speed = result.get("speed") or 0
    assert speed < 1e-6, f"invented a speed from banner-only output: {speed!r}"


def test_fallback_still_supplies_metadata(monkeypatch):
    """Speed must be ignored, but resolution/codecs are genuinely useful."""
    import utils.speed as speed_module

    _patch_speed_module(monkeypatch, _FFMPEG_TAIL, speed_module)

    async def fake_content(url, headers, session, timeout, semaphore=None):
        return "#EXTM3U\n#EXTINF:2,\nseg0.ts\n"

    monkeypatch.setattr(speed_module, "get_url_content", fake_content)

    class _Seg:
        def __init__(self, uri):
            self.uri = uri
            self.duration = 2.0

    class _Playlist:
        playlists = []
        segments = [_Seg("seg0.ts")]

    monkeypatch.setattr(speed_module.m3u8, "loads", lambda content: _Playlist())

    async def fake_download(url, headers=None, session=None, timeout=None,
                            semaphore=None):
        return {"speed": 0.000004, "delay": 120, "size": 1, "time": 250.0}

    monkeypatch.setattr(speed_module, "get_speed_with_download", fake_download)

    result = asyncio.run(speed_module.get_result("http://x/live.m3u8", {}, None))
    assert result.get("fps") == 25.0, "metadata fallback stopped working"
    assert result.get("video_codec") == "h264"


# --- the RTMP/RTSP path adopts the same measured speed ----------------------
# get_speed's rt_url_pattern branch probes with ffmpeg_url directly. It used to
# adopt the decode probe's null-muxer figure (~0.01 MB/s, never above the floor).
# With -c copy that same code path yields real payload-derived speed, so a live
# rtmp:// source can finally survive is_valid_speed_result.

def _run_rtmp_probe(monkeypatch, stderr, url="rtmp://example.test/live/key"):
    import utils.speed as speed_module
    import utils.channel as channel

    # get_speed memoises into a module-level dict; a previous test in the same
    # process would otherwise serve its result instead of running our stub.
    speed_module.cache.clear()

    async def fake_ffmpeg_url(u, headers=None, timeout=10):
        return stderr

    monkeypatch.setattr(speed_module, "ffmpeg_url", fake_ffmpeg_url)

    result = asyncio.run(speed_module.get_speed(
        {"url": url, "resolution": None, "ipv_type": "ipv4"},
        headers={}, probe_semaphore=asyncio.Semaphore(1),
    ))
    return result, channel


def test_rtmp_adopts_measured_copy_mode_speed(monkeypatch):
    result, channel = _run_rtmp_probe(monkeypatch, _FFMPEG_TAIL)
    assert result["speed"] and 0.4 < result["speed"] < 0.7, (
        f"rtmp speed not taken from the copy-mode payload: {result['speed']!r}"
    )
    assert channel.is_valid_speed_result(result) is True, (
        "a live rtmp source with real measured throughput should pass the filter"
    )


def test_rtmp_keeps_zero_when_probe_yields_no_summary(monkeypatch):
    banner = "ffmpeg version 8.1.1 Copyright (c) 2000-2026 the FFmpeg developers\n"
    result, _ = _run_rtmp_probe(monkeypatch, banner)
    assert (result.get("speed") or 0) == 0, (
        "must not invent a speed when ffmpeg produced no muxing summary"
    )


def test_rtmp_adoption_guards_against_non_finite_speed(monkeypatch):
    """
    get_video_info normally yields None rather than inf, but the adoption step
    must not trust that: an inf/NaN speed reaching a TestResult would poison
    ranking (`compute_score`) and `is_valid_speed_result`. Drive the guard
    directly by making the parser return a non-finite figure.
    """
    import math
    result, _ = _run_rtmp_probe(monkeypatch, "irrelevant")
    # Replace the parser's verdict with a non-finite value.
    import utils.speed as speed_module
    speed_module.cache.clear()

    def fake_parse(_):
        return {"resolution": "1920x1080", "fps": 25.0, "video_codec": "h264",
                "audio_codec": "aac", "speed": float("inf")}

    async def fake_ffmpeg_url(u, headers=None, timeout=10):
        return "x"

    monkeypatch.setattr(speed_module, "get_video_info", fake_parse)
    monkeypatch.setattr(speed_module, "ffmpeg_url", fake_ffmpeg_url)

    out = asyncio.run(speed_module.get_speed(
        {"url": "rtmp://example.test/live/nan", "resolution": None, "ipv_type": "ipv4"},
        headers={}, probe_semaphore=asyncio.Semaphore(1),
    ))
    sp = out.get("speed") or 0
    assert not (isinstance(sp, float) and not math.isfinite(sp)), (
        f"a non-finite speed leaked into the result: {sp!r}"
    )
    assert sp == 0, f"expected the unmeasured default, got {sp!r}"


# --- the denominator must be the FINAL progress tick -----------------------
# `-stats` prints a progress line every ~0.5s, while the muxing summary reports
# cumulative final bytes. Pairing those bytes with the FIRST tick inflated the
# measured speed ~3x on a live rtmp feed (7446KiB/3.12s = 1.56 MB/s instead of
# 7446KiB/15.00s = 0.485 MB/s, which matches the source's true 4.04 Mbit/s).

_MULTI_TICK_TAIL = """\
[out#0/null @ 0x1] video:7446KiB audio:0KiB subtitle:0KiB other streams:0KiB global headers:0KiB muxing overhead: unknown
frame=  170 fps=0.0 q=-1.0 size=N/A time=00:00:03.12 bitrate=N/A speed=6.59x elapsed=0:00:00.51
frame=  345 fps=145 q=-1.0 size=N/A time=00:00:03.64 bitrate=N/A speed=3.82x elapsed=0:00:01.01
frame=  752 fps=62 q=-1.0 Lsize=N/A time=00:00:15.00 bitrate=N/A speed=1.23x elapsed=0:00:12.16
"""


def test_speed_uses_the_final_progress_time_not_the_first():
    info = get_video_info(_MULTI_TICK_TAIL)
    speed = info["speed"]
    assert speed is not None
    # 7446 KiB / 15.00 s = 0.4848 MB/s; the buggy first-tick pairing gave 1.56.
    assert 0.45 < speed < 0.52, (
        f"expected ~0.485 MB/s from the final tick, got {speed!r}; a first-tick "
        "denominator inflates this ~3.2x"
    )


def test_speed_unchanged_when_only_one_progress_line_exists():
    """First == last for a single tick; nothing must shift."""
    single = (
        "[out#0/null @ 0x1] video:1024KiB audio:0KiB muxing overhead: unknown\n"
        "frame=   25 fps=0.0 q=-1.0 size=N/A time=00:00:04.00 bitrate=N/A speed=1x\n"
    )
    info = get_video_info(single)
    assert info["speed"] is not None
    assert abs(info["speed"] - 1024.0 / 1024.0 / 4.0) < 1e-6
