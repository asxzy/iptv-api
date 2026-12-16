# utils/ffmpeg/deep_probe.py
"""
ffmpeg-based deep-probe detectors for fake quality.

measure_keep_ratio  -> fraction of non-duplicate frames (mpdecimate), exposes
                       frame-duplication fps fakery.
measure_upscale_ssim -> mean SSIM of a downscale-then-upscale round-trip, exposes
                        resolution upscaling.

Both fail open: on timeout / decode error / non-zero exit / missing ffmpeg they
return None, and the caller leaves the corresponding authenticity factor at 1.0.

Cost note
---------
Decode dominates probing; the filters themselves are nearly free (measured:
`-c:v copy` 0.04s, `mpdecimate` 0.14s, bare decode-no-filter 0.15s). So the two
detectors are served by ONE ffmpeg spawn over a bounded frame count rather than
two spawns over a bounded duration:

  * one process instead of two (halves decode work outright)
  * `trim=end_frame=N` instead of `-t S` -- `-t` is stream time, so on a live HLS
    feed it always burns the full wall-clock budget, while a frame bound returns
    as soon as N frames are decoded. The signal is saturated well before N
    frames: measured keep-ratio is identical at 5 and at 100 frames, and SSIM
    moves by <0.0003.

  Note that the bound must be a trim on the input, not `-frames:v`: the latter
  counts output frames, and mpdecimate drops nearly all of a static feed, so it
  never fires. See _frame_bound.
"""
import asyncio
import re

from .limits import FILTER_THREAD_ARGS, INPUT_BOUND_ARGS, THREAD_ARGS, get_ffmpeg_semaphore

_MPDECIMATE_DECISION = re.compile(r"\b(keep|drop)\s+pts:")

# mpdecimate classifies a frame as "drop" on a similarity heuristic that counts
# how many sub-blocks changed. A stream whose *scene* barely changes -- a static
# card, a slate, a paused feed -- legitimately produces identical consecutive
# frames, so mpdecimate drops them and the keep-ratio collapses toward 0 exactly
# as a duplicated-frame fake would. Without a minimum-activity check that reads
# as an fps fake and penalises honest still channels, so the ratio is only
# trusted when enough motion is present to judge it.
_MPDECIMATE_LO_BLOCK = re.compile(r"lo:(\d+)<\d+")

# Fraction of decision lines that must report *zero* changed sub-blocks in every
# sampled region before the content is treated as static and the ratio declined.
# Measured separation on synthetic fixtures: a frozen/slate stream sits at 1.00,
# a duplicated-frame stream at 0.38, and genuine motion at 0.00 -- so 0.8 sits in
# the gap. Static content is declined rather than scored because there mpdecimate
# drops identical frames for a legitimate reason, which is indistinguishable from
# duplication and would otherwise flag an honest channel as an fps fake.
STATIC_FRAME_RATIO = 0.8

# A run of drops this long *may* be a freeze rather than duplication.
#
# mpdecimate drops a frame when too few blocks changed, which has two causes that
# look identical in the aggregate keep-ratio but differ completely in structure:
#
#   duplication -> frame N+1 is an exact copy of N, so the drops repeat
#                  periodically. Duplicating a feed k times leaves runs of exactly
#                  (k-1): 1 for 2x, 2 for 3x, 3 for 4x -- measured on synthetic
#                  pulldown fixtures.
#   freeze      -> nothing changes for a stretch (a slate, a paused feed, or a
#                  genuine channel's still opening shot), so the drops arrive as
#                  one CONTIGUOUS block: measured 9-75 frames.
#
# So a run of 3+ cannot be explained by duplication up to 4x and is a freeze
# candidate. Frames in such a run are excluded from the ratio instead of being
# counted as duplication, because a frozen stretch would have been dropped whether
# or not the stream is faking its frame rate -- it carries no evidence either way.
FREEZE_MIN_RUN = 3

# Duplication is periodic, so long runs recur throughout the sample; a freeze is a
# one-off interruption. Measured: a 4x fake yields 6 runs of 3, while a genuine
# feed with still bursts yields 1-3 runs of 4. More long runs than this are read
# as systematic duplication and are NOT excluded.
FREEZE_MAX_RUNS = 3

# Frames that must remain after excluding freezes before the ratio means anything.
# Below this the sample is dominated by the freeze and there is no evidence.
FREEZE_MIN_REMAINDER = 4


def _count_mpdecimate_decisions(stderr: str):
    """mpdecimate decision stats from ffmpeg debug output.

    Returns a dict: `keep`, `drop`, `total`, `static` (frames where no sampled
    sub-block changed), `longest_run` (longest unbroken sequence of drops) and
    `long_runs` (lengths of the runs that are freeze candidates).
    """
    text = stderr or ""
    keep = 0
    drop = 0
    static = 0
    run = 0
    longest_run = 0
    long_runs = []
    for line in text.splitlines():
        m = _MPDECIMATE_DECISION.search(line)
        if not m:
            continue
        if m.group(1) == "keep":
            keep += 1
            if run >= FREEZE_MIN_RUN:
                long_runs.append(run)
            run = 0
        else:
            drop += 1
            run += 1
            if run > longest_run:
                longest_run = run
        changed = [int(v) for v in _MPDECIMATE_LO_BLOCK.findall(line)]
        if changed and all(v == 0 for v in changed):
            static += 1
    if run >= FREEZE_MIN_RUN:
        long_runs.append(run)
    return {
        "keep": keep,
        "drop": drop,
        "total": keep + drop,
        "static": static,
        "longest_run": longest_run,
        "long_runs": long_runs,
    }


def _parse_mpdecimate_keep_ratio(stderr: str):
    """
    kept / (kept + dropped) from mpdecimate debug output, or None if unusable.

    ffmpeg prefixes decision lines with its similarity counters, e.g.

        [Parsed_mpdecimate_0 @ ..] lo:6<1188 lo:0<290 lo:3<290 drop pts:256 ...

    so the decision word is NOT directly after the bracket and must be matched
    anywhere in the line.

    Returns None when no decisions were emitted, or when the drops are explained
    by something other than duplication -- static content (see
    STATIC_FRAME_RATIO) or a freeze (see FREEZE_MIN_RUN). Callers treat None as
    "no evidence" and leave the authenticity factor at 1.0 rather than penalising
    an honest channel.
    """
    stats = _count_mpdecimate_decisions(stderr)
    total = stats["total"]
    if total == 0:
        return None
    if stats["static"] / total > STATIC_FRAME_RATIO:
        return None
    long_runs = stats["long_runs"]
    # A frozen stretch is dropped either way, so it says nothing about whether the
    # stream is duplicating frames. Exclude it and judge what is left; only treat
    # the long runs as a freeze when they are a one-off (duplication recurs).
    frozen = sum(long_runs) if len(long_runs) <= FREEZE_MAX_RUNS else 0
    judged = total - frozen
    # Only a sample that lost most of itself to a freeze is unjudgeable; a short
    # sample with nothing excluded still carries evidence.
    if frozen and judged < FREEZE_MIN_REMAINDER:
        return None
    return stats["keep"] / judged


def _is_static_content(stderr: str) -> bool:
    """
    True when the sampled frames are dominated by zero-motion frames.

    Both deep-probe signals are meaningless for such content and must be
    declined together:
      * keep-ratio collapses because mpdecimate drops identical frames;
      * SSIM rises to ~1.0 because a flat frame survives any resample untouched,
        which otherwise reads as "upscaled".
    A static card / slate / paused feed is neither an fps fake nor an upscale.
    """
    stats = _count_mpdecimate_decisions(stderr)
    total = stats["total"]
    if total == 0:
        return False
    return stats["static"] / total > STATIC_FRAME_RATIO


# Frames sampled by the combined probe. Bounded by frame count, not seconds, so
# a live feed returns promptly instead of blocking for the full timeout.
DEEP_PROBE_FRAMES = 25


def _header_args(headers: dict) -> list:
    if not headers:
        return []
    header_str = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
    return ["-headers", header_str]


async def _run(args: list, timeout: int):
    """Run ffmpeg, return combined stderr text, or None on any failure."""
    async with get_ffmpeg_semaphore():
        try:
            proc = await asyncio.create_subprocess_exec(
                *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
        except (FileNotFoundError, Exception):
            return None
        try:
            _, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
            return (err or b"").decode("utf-8", "replace")
        except (asyncio.TimeoutError, Exception):
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
            return None


_SSIM_ALL = re.compile(r"All:([0-9]*\.?[0-9]+)")


def _parse_ssim_all(stderr: str):
    """Last SSIM All:<value> from ffmpeg ssim filter output, or None."""
    matches = _SSIM_ALL.findall(stderr or "")
    if not matches:
        return None
    try:
        return float(matches[-1])
    except (TypeError, ValueError):
        return None


def _split_resolution(resolution):
    """'1920x1080' -> (1920, 1080), or None when unparseable."""
    m = re.search(r"(\d+)[xX*](\d+)", resolution or "")
    if not m:
        return None
    return int(m.group(1)), int(m.group(2))


def _frame_bound(frames):
    """
    Filter prefix capping how many INPUT frames are decoded.

    `-frames:v` counts *output* frames, so putting it after mpdecimate does not
    bound decode at all: on a static card every frame is dropped, 25 output
    frames are never reached, and the process keeps decoding until the input
    ends -- measured 300 frames / 5.5s on a live 6s slate, worse than the 4s
    budget this replaced. `trim=end_frame` truncates the stream itself, so
    decode stops after `frames` regardless of what mpdecimate then drops
    (measured 25-29 frames decoded, ~0.2s, for both static and moving input).

    setpts resets the timeline the trim leaves behind so downstream ssim sees a
    contiguous stream.
    """
    return f"trim=end_frame={max(1, int(frames))},setpts=PTS-STARTPTS"


def _combined_filtergraph(declared_resolution, lower_resolution, frames=DEEP_PROBE_FRAMES):
    """
    One graph emitting BOTH signals:

        trim=end_frame=N,setpts  -> bound decoded frames (see _frame_bound)
        mpdecimate               -> keep/drop decisions (fps fakery)
        split=2
          [a] -> scale to declared res      --+
          [b] -> scale to lower, back up    --+-> ssim  (upscale fakery)

    `[a]` is explicitly scaled to the declared resolution before the comparison.
    Without that, a stream whose real resolution differs from its declared one
    (mislabeled source, or a master playlist lying about RESOLUTION) makes the
    two ssim inputs mismatch in size and ffmpeg aborts the whole graph with
    "Width and height of input videos must be same" -- losing both signals.
    Returns None when either resolution is unparseable.
    """
    declared = _split_resolution(declared_resolution)
    lower = _split_resolution(lower_resolution)
    if not declared or not lower:
        return None
    w, h = declared
    lw, lh = lower
    return (
        f"{_frame_bound(frames)},mpdecimate,split=2[a][b];"
        f"[a]scale={w}:{h}[d];"
        f"[b]scale={lw}:{lh},scale={w}:{h}[c];"
        f"[d][c]ssim"
    )


def _coerce_frames(frames):
    """Best-effort positive int for the decode bound; falls back to the default.

    A malformed config value (None, "", a non-numeric string) must not take down
    the probe -- the contract is that measure_signals never raises.
    """
    try:
        value = int(frames)
    except (TypeError, ValueError):
        return DEEP_PROBE_FRAMES
    return value if value > 0 else DEEP_PROBE_FRAMES


async def measure_signals(url, declared_resolution=None, lower_resolution=None,
                          headers=None, frames=DEEP_PROBE_FRAMES, timeout=15):
    """
    Single-spawn deep probe returning both authenticity signals.

    Returns {"keep_ratio": float|None, "ssim": float|None}. A key is None when
    that signal could not be measured (no decisions emitted, unparseable
    resolution, decode failure). Never raises.
    """
    frames = _coerce_frames(frames)
    graph = _combined_filtergraph(declared_resolution, lower_resolution, frames)
    args = [
        "ffmpeg", "-hide_banner", "-loglevel", "debug",
        *THREAD_ARGS, *FILTER_THREAD_ARGS, *INPUT_BOUND_ARGS,
        *_header_args(headers),
        "-i", url,
        "-an",
    ]
    if graph:
        args += ["-vf", graph]
    else:
        # No usable resolution pair: still measure the fps signal on its own.
        args += ["-vf", f"{_frame_bound(frames)},mpdecimate"]
    args += ["-f", "null", "-"]

    out = await _run(args, timeout)
    if out is None:
        return {"keep_ratio": None, "ssim": None}
    if _is_static_content(out):
        # A static card/slate/paused feed makes both signals meaningless (see
        # _is_static_content). Decline both so the caller leaves the
        # authenticity factors at 1.0 instead of flagging an honest channel
        # as an fps fake and an upscale at the same time.
        return {"keep_ratio": None, "ssim": None, "static": True}
    return {
        "keep_ratio": _parse_mpdecimate_keep_ratio(out),
        "ssim": _parse_ssim_all(out) if graph else None,
    }


async def measure_keep_ratio(url, headers=None, sample_seconds=4, timeout=15, frames=DEEP_PROBE_FRAMES):
    """
    Fraction of non-duplicate frames in the first `frames` decoded frames.
    None on failure.

    `sample_seconds` is accepted for backwards compatibility only; sampling is
    now bounded by frame count so live feeds return promptly (see module docstring).
    """
    signals = await measure_signals(url, headers=headers, frames=frames, timeout=timeout)
    return signals["keep_ratio"]


async def measure_upscale_ssim(url, declared_resolution, lower_resolution,
                               headers=None, sample_seconds=4, timeout=15,
                               frames=DEEP_PROBE_FRAMES):
    """
    Mean SSIM between native frames and their downscale-to-`lower_resolution`-then-
    upscale-back round-trip. High SSIM => no real detail beyond the lower tier =>
    upscaled. Returns None on failure or when resolutions are unparseable.

    `sample_seconds` is accepted for backwards compatibility only.
    """
    signals = await measure_signals(
        url,
        declared_resolution=declared_resolution,
        lower_resolution=lower_resolution,
        headers=headers,
        frames=frames,
        timeout=timeout,
    )
    return signals["ssim"]
