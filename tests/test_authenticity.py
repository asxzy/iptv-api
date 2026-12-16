"""
Tests for anti-fake authenticity detection.

Run via:
    python -m pytest tests/test_authenticity.py
"""
import sys
import os

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from utils.authenticity import lower_resolution_tier


def test_lower_resolution_tier_steps_down_one_tier():
    assert lower_resolution_tier("1920x1080") == "1280x720"
    assert lower_resolution_tier("1280x720") == "854x480"
    assert lower_resolution_tier("3840x2160") == "2560x1440"
    assert lower_resolution_tier("854x480") == "640x360"


def test_lower_resolution_tier_lowest_and_unknown_return_none():
    assert lower_resolution_tier("640x360") is None
    assert lower_resolution_tier(None) is None
    assert lower_resolution_tier("garbage") is None


def test_bpp_prior_bounds():
    from utils.scoring import bpp_prior, DEFAULT_WEIGHTS
    assert bpp_prior(0.5, DEFAULT_WEIGHTS) == 1.0
    assert bpp_prior(0.3, DEFAULT_WEIGHTS) == 1.0
    assert abs(bpp_prior(0.0, DEFAULT_WEIGHTS) - 0.7) < 1e-9
    assert abs(bpp_prior(0.15, DEFAULT_WEIGHTS) - 0.85) < 1e-9


def test_bpp_prior_neutral_adequacy_is_one():
    from utils.scoring import bpp_prior, DEFAULT_WEIGHTS, NEUTRAL
    assert bpp_prior(NEUTRAL, DEFAULT_WEIGHTS) == 1.0


def test_quality_score_uses_explicit_authenticity_factors():
    from utils.scoring import quality_score, DEFAULT_WEIGHTS
    base = {"resolution": "1920x1080", "bitrate": 5_000_000, "fps": 50,
            "video_codec": "h264"}
    honest = quality_score(base, DEFAULT_WEIGHTS)
    faked = quality_score({**base, "a_res": 0.71, "a_fps": 0.55}, DEFAULT_WEIGHTS)
    assert faked < honest


def test_quality_score_fake_1080p_ranks_below_honest_720p():
    from utils.scoring import quality_score, DEFAULT_WEIGHTS
    fake = quality_score({"resolution": "1920x1080", "bitrate": 2_500_000,
                          "fps": 25, "video_codec": "h264", "a_res": 0.714,
                          "a_fps": 1.0}, DEFAULT_WEIGHTS)
    honest_720 = quality_score({"resolution": "1280x720", "bitrate": 3_000_000,
                                "fps": 25, "video_codec": "h264"}, DEFAULT_WEIGHTS)
    assert honest_720 > fake


def test_quality_score_cheap_prior_applies_when_no_deep_signal():
    from utils.scoring import quality_score, DEFAULT_WEIGHTS
    starved = quality_score({"resolution": "1920x1080", "bitrate": 200_000,
                             "fps": 25, "video_codec": "h264"}, DEFAULT_WEIGHTS)
    rich = quality_score({"resolution": "1920x1080", "bitrate": 5_000_000,
                          "fps": 25, "video_codec": "h264"}, DEFAULT_WEIGHTS)
    assert starved < rich


def test_quality_score_no_signals_unchanged_factors_are_one():
    from utils.scoring import quality_score, resolution_score, fps_score, encoding_adequacy, DEFAULT_WEIGHTS
    r = {"resolution": "1280x720", "fps": 25, "video_codec": "h264"}
    w = DEFAULT_WEIGHTS
    expected = (w["w_res"] * resolution_score("1280x720")
                + w["w_enc"] * encoding_adequacy("1280x720", None, 25, "h264", w)
                + w["w_fps"] * fps_score(25))
    assert abs(quality_score(r, w) - expected) < 1e-9


def test_fps_authenticity_frame_dup_collapses_credit():
    from utils.authenticity import fps_authenticity
    from utils.scoring import fps_score
    a = fps_authenticity(50, 0.5)
    assert abs(a - fps_score(25) / fps_score(50)) < 1e-9


def test_fps_authenticity_genuine_and_unknown():
    from utils.authenticity import fps_authenticity
    assert fps_authenticity(50, 1.0) == 1.0
    assert fps_authenticity(None, 0.5) == 1.0
    assert fps_authenticity(50, None) == 1.0
    assert 0.0 <= fps_authenticity(50, 0.1) <= 1.0


def test_resolution_authenticity_upscale_high_ssim_collapses_credit():
    from utils.authenticity import resolution_authenticity, lower_resolution_tier
    from utils.scoring import resolution_score
    a = resolution_authenticity("1920x1080", 0.99, 0.96, 0.985)
    ratio = resolution_score(lower_resolution_tier("1920x1080")) / resolution_score("1920x1080")
    assert abs(a - ratio) < 1e-9


def test_resolution_authenticity_genuine_low_ssim_is_one():
    from utils.authenticity import resolution_authenticity
    assert resolution_authenticity("1920x1080", 0.95, 0.96, 0.985) == 1.0


def test_resolution_authenticity_unknown_or_lowest_tier_is_one():
    from utils.authenticity import resolution_authenticity
    assert resolution_authenticity(None, 0.99, 0.96, 0.985) == 1.0
    assert resolution_authenticity("640x360", 0.99, 0.96, 0.985) == 1.0
    assert resolution_authenticity("1920x1080", None, 0.96, 0.985) == 1.0


def test_config_has_authenticity_settings():
    from utils.config import config
    w = config.ranking_weights
    assert "bpp_prior_floor" in w and "bpp_prior_knee" in w
    a = config.authenticity_config
    assert set(a.keys()) == {"ssim_low", "ssim_high"}
    assert isinstance(config.open_deep_probe, bool)
    assert isinstance(config.deep_probe_top_n, int)
    assert isinstance(config.deep_probe_sample_seconds, int)
    assert isinstance(config.deep_probe_timeout, int)


def test_parse_mpdecimate_keep_ratio():
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    stderr = (
        "[Parsed_mpdecimate_0 @ 0x55] keep pts:1 pts_time:0.04 drop_count:-1\n"
        "[Parsed_mpdecimate_0 @ 0x55] drop pts:2 pts_time:0.08 drop_count:1\n"
        "[Parsed_mpdecimate_0 @ 0x55] keep pts:3 pts_time:0.12 drop_count:-1\n"
        "[Parsed_mpdecimate_0 @ 0x55] drop pts:4 pts_time:0.16 drop_count:1\n"
        "frame=    2 fps=0.0 q=-0.0 Lsize=N/A time=00:00:00.16 bitrate=N/A\n"
    )
    assert abs(_parse_mpdecimate_keep_ratio(stderr) - 0.5) < 1e-9


def test_parse_mpdecimate_keep_ratio_no_frames_returns_none():
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    assert _parse_mpdecimate_keep_ratio("no decision lines here") is None


def test_parse_ssim_all():
    from utils.ffmpeg.deep_probe import _parse_ssim_all
    stderr = (
        "[Parsed_ssim_2 @ 0x55] SSIM Y:0.990 U:0.992 V:0.991 All:0.990 (20.1)\n"
        "[Parsed_ssim_2 @ 0x55] SSIM All:0.987 (18.9)\n"
    )
    assert abs(_parse_ssim_all(stderr) - 0.987) < 1e-9


def test_parse_ssim_all_missing_returns_none():
    from utils.ffmpeg.deep_probe import _parse_ssim_all
    assert _parse_ssim_all("no ssim here") is None


def test_deep_probe_pass_mutates_top_n(monkeypatch):
    import asyncio
    import utils.channel as channel

    async def fake_signals(url, declared_resolution=None, lower_resolution=None,
                           headers=None, frames=None, timeout=15):
        return {
            "keep_ratio": 0.5 if "dup" in url else 1.0,
            "ssim": 0.99 if "upscale" in url else 0.95,
        }

    # measure_signals is a module-level name in channel (imported), so patchable here.
    # config.open_deep_probe / deep_probe_top_n are properties — do NOT setattr them;
    # rely on the defaults written to config.ini (open_deep_probe=True, top_n=5).
    monkeypatch.setattr(channel, "measure_signals", fake_signals)
    # Force the warm-mode gate to pass deterministically (open_history defaults
    # True; cache.gz may be absent in the test environment).
    monkeypatch.setattr(channel.os.path, "exists", lambda p: True)

    grouped = {"cat": {"ch": [
        {"url": "http://upscale/1", "delay": 100, "speed": 5.0,
         "resolution": "1920x1080", "fps": 25, "bitrate": 5_000_000},
        {"url": "http://dup/2", "delay": 100, "speed": 5.0,
         "resolution": "1920x1080", "fps": 50, "bitrate": 5_000_000},
        {"url": "http://honest/3", "delay": 100, "speed": 5.0,
         "resolution": "1280x720", "fps": 25, "bitrate": 3_000_000},
    ]}}
    asyncio.run(channel.deep_probe_pass(grouped))

    from utils.scoring import fps_score
    up = grouped["cat"]["ch"][0]
    dup = grouped["cat"]["ch"][1]
    honest = grouped["cat"]["ch"][2]
    assert up["a_res"] < 1.0
    assert abs(dup["a_fps"] - fps_score(25) / fps_score(50)) < 1e-9
    assert honest.get("a_res", 1.0) == 1.0


# --- regression: real ffmpeg output format for mpdecimate decisions ---------
# ffmpeg prefixes decision lines with its similarity counters, so the decision
# word is not directly after the bracket. The original regex only matched clean
# lines, so every real "drop" was missed, keep-ratio was always 1.0, and the fps
# anti-fake never penalised anything.

_REAL_KEEP = (
    "[Parsed_mpdecimate_0 @ 0x93b048cc0] keep pts:0 pts_time:0 "
    "drop_count:-1 keep_count:0\n"
)
_REAL_DROP = (
    "[Parsed_mpdecimate_0 @ 0x93b048cc0] lo:6<1188 lo:0<290 lo:3<290 "
    "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
)


def test_keep_ratio_parses_prefixed_ffmpeg_output():
    """Drops must be counted even when ffmpeg prefixes the line."""
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    stderr = _REAL_KEEP + _REAL_DROP + _REAL_KEEP + _REAL_DROP
    ratio = _parse_mpdecimate_keep_ratio(stderr)
    assert ratio is not None
    assert abs(ratio - 2 / 4) < 1e-9, f"expected 0.5, got {ratio}"


def test_keep_ratio_declines_static_content():
    """
    A static card is dropped wholesale by mpdecimate for a legitimate reason
    (nothing moved), which is indistinguishable from duplicated frames. The ratio
    must be declined rather than reported as an fps fake.
    """
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    static = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:0<1188 lo:0<290 lo:0<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    ) * 10
    assert _parse_mpdecimate_keep_ratio(static) is None


def test_keep_ratio_declines_frozen_stretch():
    """
    A genuine channel whose sampled window is dominated by one unbroken freeze (a
    still opening shot, a paused feed) must not read as an fps fake.

    This is the case the static guard alone misses: the picture is *changing*
    slightly, so mpdecimate does not report zero changed blocks, yet if enough of
    the sample is one contiguous block there is no duplication evidence at all.
    Before this guard such a feed scored 0.26 and was penalised, while the same
    feed read clean in a window that happened to catch motion -- a coin flip on
    which second got sampled.
    """
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    # Non-zero change counters, so this is NOT flagged static; the shape measured
    # on a live 25-frame window dominated by a still: 1 keep, then a run of 24
    # drops. Excluding the freeze leaves one frame -- no evidence, so decline.
    keep = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:7<1188 lo:4<290 lo:5<290 "
        "keep pts:0 pts_time:0 drop_count:-1 keep_count:0\n"
    )
    freeze = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:7<1188 lo:4<290 lo:5<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    ) * 24
    assert _parse_mpdecimate_keep_ratio(keep + freeze) is None


def test_keep_ratio_excludes_a_short_freeze_instead_of_penalising():
    """
    A freeze that leaves enough sample behind must be subtracted, not charged as
    duplication. A genuine channel with a 9-frame still burst scores 1.00, where
    counting the burst as drops would have scored it 0.64 and flagged it.
    """
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    keep = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:40<1188 lo:12<290 lo:9<290 "
        "keep pts:0 pts_time:0 drop_count:-1 keep_count:0\n"
    )
    freeze = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:7<1188 lo:4<290 lo:5<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    ) * 9
    # 16 keeps + one 9-frame freeze: the freeze is excluded, so every judged
    # frame was a keep.
    assert _parse_mpdecimate_keep_ratio(keep * 16 + freeze) == 1.0


def test_keep_ratio_scores_interleaved_duplication():
    """
    Real frame duplication drops frames ISOLATED among keeps: a duplicated 25->50
    fps feed reports runs of exactly 1. The freeze handling must not swallow those,
    or the fps anti-fake would decline every genuine fake.
    """
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    keep = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:40<1188 lo:12<290 lo:9<290 "
        "keep pts:0 pts_time:0 drop_count:-1 keep_count:0\n"
    )
    drop = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:7<1188 lo:4<290 lo:5<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    )
    ratio = _parse_mpdecimate_keep_ratio((keep + drop) * 12)
    assert ratio is not None
    assert abs(ratio - 0.5) < 1e-9, f"expected 0.5, got {ratio}"


def test_keep_ratio_does_not_exclude_periodic_duplication():
    """
    A 4x fake leaves drops in runs of 3, which look like freezes individually. The
    difference is that duplication recurs: when long runs repeat through the
    sample they are systematic and must be counted, or the fake scores clean.
    """
    from utils.ffmpeg.deep_probe import _parse_mpdecimate_keep_ratio
    keep = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:40<1188 lo:12<290 lo:9<290 "
        "keep pts:0 pts_time:0 drop_count:-1 keep_count:0\n"
    )
    drop = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:7<1188 lo:4<290 lo:5<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    )
    # keep, drop x3, repeated -- 4 runs of 3, 4 keeps.
    ratio = _parse_mpdecimate_keep_ratio((keep + drop * 3) * 4)
    assert ratio is not None
    assert abs(ratio - 0.25) < 1e-9, f"expected 0.25, got {ratio}"


def test_is_static_content_detection():
    from utils.ffmpeg.deep_probe import _is_static_content
    static = (
        "[Parsed_mpdecimate_0 @ 0x1] lo:0<1188 lo:0<290 lo:0<290 "
        "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
    ) * 10
    moving = (_REAL_KEEP + _REAL_DROP) * 5
    assert _is_static_content(static) is True
    assert _is_static_content(moving) is False
    assert _is_static_content("") is False


def test_measure_signals_declines_both_signals_for_static(monkeypatch):
    """
    Static content must yield NO evidence for either signal. SSIM is ~1.0 on a
    flat frame regardless of scaling, so leaving it unset would flag an honest
    slate as an upscale.
    """
    import asyncio
    from utils.ffmpeg import deep_probe as dp

    async def fake_run(args, timeout):
        return (
            "[Parsed_mpdecimate_0 @ 0x1] lo:0<1188 lo:0<290 lo:0<290 "
            "drop pts:256 pts_time:0.02 drop_count:1 keep_count:-1\n"
        ) * 10 + "[Parsed_ssim_2 @ 0x1] SSIM All:0.999 (30.0)\n"

    monkeypatch.setattr(dp, "_run", fake_run)
    monkeypatch.setattr(dp, "get_ffmpeg_semaphore", lambda: __import__("contextlib").nullcontext(None))
    signals = asyncio.run(dp.measure_signals("http://e.test/s", "1920x1080", "1280x720"))
    assert signals["keep_ratio"] is None
    assert signals["ssim"] is None
    assert signals.get("static") is True


# --- #4: deep-probe deduplication across per-source pipelines --------------
# deep_probe_pass runs at the end of every per-source test_speed(), and sources
# are fanned out concurrently (source_sem = Semaphore(5)). The same finalist URL
# was therefore deep-probed once per source carrying it. A naive "already
# probed?" cache does NOT fix this: all five look before any writes, miss, and
# all spawn. These tests pin the single-flight behaviour that does.

def _fake_measure_counter(monkeypatch, delay=0.0):
    """Patch channel.measure_signals with a deliberately slow counting fake."""
    import asyncio
    import utils.channel as channel

    calls = []

    async def fake_signals(url, declared_resolution=None, lower_resolution=None,
                           headers=None, frames=None, timeout=15):
        calls.append((url, declared_resolution, lower_resolution))
        if delay:
            await asyncio.sleep(delay)
        return {"keep_ratio": 1.0, "ssim": 0.95}

    monkeypatch.setattr(channel, "measure_signals", fake_signals)
    monkeypatch.setattr(channel.os.path, "exists", lambda p: True)
    channel.reset_deep_probe_cache()
    return calls


def _item(url, res="1920x1080", fps="25"):
    return {"url": url, "delay": 100, "speed": 5.0, "resolution": res,
            "fps": fps, "bitrate": 5_000_000}


def test_deep_probe_memoises_within_a_run(monkeypatch):
    """Re-running the pass over the same finalist must not spawn again."""
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch)
    grouped = {"cat": {"ch": [_item("http://x/1")]}}

    asyncio.run(channel.deep_probe_pass(grouped))
    asyncio.run(channel.deep_probe_pass(grouped))
    asyncio.run(channel.deep_probe_pass(grouped))

    assert len(calls) == 1, f"expected 1 spawn across 3 passes, got {len(calls)}"


def test_deep_probe_single_flights_concurrent_sources(monkeypatch):
    """
    The regression that matters: sources probe concurrently, so the cache is
    cold for all of them at once. Only one spawn may result.
    """
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch, delay=0.05)

    async def main():
        # Five sources, same finalist URL, awaited together -- the real shape.
        await asyncio.gather(*[
            channel.deep_probe_pass({"cat": {"ch": [_item("http://shared/1")]}})
            for _ in range(5)
        ])

    asyncio.run(main())
    assert len(calls) == 1, f"expected 1 shared spawn, got {len(calls)}"


def test_deep_probe_keyed_on_declared_resolution(monkeypatch):
    """Different declared resolutions need different comparisons -> 2 spawns."""
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch)

    async def main():
        await asyncio.gather(
            channel.deep_probe_pass({"cat": {"ch": [_item("http://same/1", "1920x1080")]}}),
            channel.deep_probe_pass({"cat": {"ch": [_item("http://same/1", "1280x720")]}}),
        )

    asyncio.run(main())
    assert len(calls) == 2, f"expected 2 spawns for 2 resolutions, got {len(calls)}"


def test_deep_probe_skips_items_already_carrying_factors(monkeypatch):
    """A dict with both factors attached is not re-probed."""
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch)
    done = _item("http://done/1")
    done.update({"a_res": 1.0, "a_fps": 1.0})

    asyncio.run(channel.deep_probe_pass({"cat": {"ch": [done]}}))
    assert calls == [], "already-scored item must not spawn a probe"


def test_deep_probe_follower_cancellation_does_not_kill_shared_spawn(monkeypatch):
    """Cancelling one waiter must not abort the probe the others depend on."""
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch, delay=0.05)
    item_a = _item("http://cancel/1")
    item_b = _item("http://cancel/1")
    sem = asyncio.Semaphore(2)
    auth = {"ssim_low": 0.96, "ssim_high": 0.985}

    async def main():
        leader = asyncio.ensure_future(
            channel._deep_probe_one(item_a, {}, auth, sem)
        )
        await asyncio.sleep(0.01)          # let the leader register the spawn
        follower = asyncio.ensure_future(
            channel._deep_probe_one(item_b, {}, auth, sem)
        )
        await asyncio.sleep(0.01)
        follower.cancel()                   # abandon one waiter
        await leader                        # the shared spawn must still finish
        return item_a

    result = asyncio.run(main())
    assert len(calls) == 1
    assert "a_res" in result, "leader lost its result to follower cancellation"


def test_deep_probe_result_from_previous_run_is_not_served(monkeypatch):
    """A probe that finishes after a reset belongs to a dead run -- discard it."""
    import asyncio
    import utils.channel as channel

    calls = _fake_measure_counter(monkeypatch, delay=0.05)

    async def main():
        first = asyncio.ensure_future(
            channel.deep_probe_pass({"cat": {"ch": [_item("http://stale/1")]}})
        )
        await asyncio.sleep(0.01)      # probe is in flight
        channel.reset_deep_probe_cache()   # new run starts mid-probe
        await asyncio.gather(first, return_exceptions=True)
        # A fresh pass for the same URL must spawn again rather than reuse it.
        await channel.deep_probe_pass({"cat": {"ch": [_item("http://stale/1")]}})

    asyncio.run(main())
    assert len(calls) == 2, f"stale result was reused; spawns={len(calls)}"


def test_stale_leader_callback_does_not_evict_a_new_leader(monkeypatch):
    """
    Regression: the done-callback must only evict its OWN entry.

    Sequence that broke single-flight: leader A registers under key K -> reset()
    cancels A and clears the dict -> leader B registers under the same K -> A's
    done-callback fires and popped K unconditionally, evicting B. A third caller
    then saw an empty slot and spawned a duplicate probe.
    """
    import asyncio
    import utils.channel as channel

    calls = []

    async def fake_leader(url, **kwargs):
        calls.append(url)
        await asyncio.sleep(0.2)
        return {"keep_ratio": 1.0, "ssim": 0.95}

    monkeypatch.setattr(channel, "measure_signals", fake_leader)

    async def main():
        channel.reset_deep_probe_cache()
        key = ("k",)
        sem = asyncio.Semaphore(2)

        old = asyncio.ensure_future(
            channel._probe_signals_cached(key, "http://x/1", "1920x1080", "1280x720",
                                          None, 25, 5, sem)
        )
        await asyncio.sleep(0.02)

        channel.reset_deep_probe_cache()          # cancels `old`, clears dict

        new = asyncio.ensure_future(
            channel._probe_signals_cached(key, "http://x/1", "1920x1080", "1280x720",
                                          None, 25, 5, sem)
        )
        await asyncio.sleep(0.02)
        assert key in channel._deep_probe_inflight

        # Let the cancelled leader's done-callback run.
        await asyncio.sleep(0.05)
        assert key in channel._deep_probe_inflight, (
            "a stale leader's callback evicted the live leader"
        )

        follower = asyncio.ensure_future(
            channel._probe_signals_cached(key, "http://x/1", "1920x1080", "1280x720",
                                          None, 25, 5, sem)
        )
        await asyncio.gather(new, follower, return_exceptions=True)

    asyncio.run(main())
    assert len(calls) == 2, (
        f"expected one spawn per run (2), got {len(calls)} -- single-flight broke"
    )
