import asyncio
import re
import subprocess
from time import time

from utils.i18n import t
from .limits import INPUT_BOUND_ARGS, THREAD_ARGS, get_ffmpeg_semaphore

min_measure_time = 1.0
stability_window = 4
stability_threshold = 0.12


def check_ffmpeg_installed_status():
    """
    Check ffmpeg is installed
    """
    status = False
    try:
        result = subprocess.run(
            ["ffmpeg", "-version"], stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        status = result.returncode == 0
    except FileNotFoundError:
        status = False
    except Exception as e:
        print(e)
    finally:
        if status:
            print(t("msg.ffmpeg_installed"))
        else:
            print(t("msg.ffmpeg_not_installed"))
    return status


def _is_http_url(url: str) -> bool:
    """True when `url` is served over HTTP(S).

    The persistent-connection option below lives in ffmpeg's *http protocol*
    layer, so it only applies to http(s) inputs. Emitting it for any other
    transport (rtmp, or a plain file path) is an argument-parse error, and a
    parse error makes ffmpeg exit before it opens the input at all -- the probe
    then returns nothing but the version banner.
    """
    return (url or "").lower().startswith(("http://", "https://"))


async def ffmpeg_url(url, headers=None, timeout=10):
    """
    Async wrapper that runs ffmpeg similar to old implementation and returns stderr output as text.
    """
    headers_str = "".join(f"{k}: {v}\r\n" for k, v in (headers or {}).items())

    args = ["ffmpeg", "-nostdin", *THREAD_ARGS, "-t", str(timeout), *INPUT_BOUND_ARGS]
    # `-headers` is an **http protocol** option. For rtmp/rtsp it is not merely
    # ignored: ffmpeg exits 8 with "Option headers not found" *before* opening the
    # input, so the probe returns only the version banner. get_speed always passes
    # a browser UA here, which meant the rtmp/rtsp branch could never produce
    # metadata at all. Gate it exactly like `-multiple_requests` below.
    if headers_str and _is_http_url(url):
        args += ["-headers", headers_str]
    # `-http_persistent` is declared by the **HLS demuxer only**; ffmpeg rejects it
    # outright for mp4-over-http, mpegts and plain files, which is an
    # argument-parse error -- ffmpeg then exits before opening the input and the
    # probe returns nothing but the version banner. `-multiple_requests` is the
    # equivalent knob at the **http protocol** layer, so it is safe for any
    # http(s) input regardless of the demuxer ffmpeg picks.
    if _is_http_url(url):
        args += ["-multiple_requests", "0"]
    # `-c copy` (stream copy) is load-bearing, not an optimisation detail.
    #
    # Without it ffmpeg decodes every frame and hands raw video/audio to the null
    # muxer, so the "video:NkKiB audio:NkKiB" summary describes *synthesised raw
    # frames*, not the bytes pulled off the network -- a 62 KiB mp4 reported
    # 386 KiB. With `-c copy` nothing is decoded and the summary describes the
    # real compressed payload (that same file: 58 KiB, and 2033 KiB of genuine
    # HLS segments), which is also what makes `speed` meaningful again.
    #
    # The cost difference is the point: on a realtime-throttled feed a decode
    # probe burned 1.72s CPU, stream copy burns 0.06s (~29x less), and it yields
    # identical metadata because ffmpeg prints every "Stream #0:n" line while
    # opening the container, before a single frame is decoded.
    args += ["-stats", "-i", url, "-c", "copy", "-f", "null", "-"]

    proc = None
    stderr_parts: list[bytes] = []
    speed_samples: list[float] = []
    bitrate_re = re.compile(r"bitrate=\s*([0-9\.]+)\s*k?bits/s", re.IGNORECASE)
    start = time()

    semaphore = get_ffmpeg_semaphore()
    await semaphore.acquire()
    try:
        proc = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)

        while True:
            try:
                line = await asyncio.wait_for(proc.stderr.readline(), timeout=0.5)
            except asyncio.TimeoutError:
                line = b''
            now = time()
            elapsed = now - start

            if line == b'':
                if proc.returncode is None:
                    if elapsed >= timeout:
                        proc.kill()
                        await proc.wait()
                        break
                    await asyncio.sleep(0)
                    if proc.returncode is not None:
                        break
                    continue
                else:
                    break

            stderr_parts.append(line)

            try:
                text = line.decode(errors="ignore")
            except Exception:
                text = ""

            m = bitrate_re.search(text)
            if m:
                try:
                    kbps = float(m.group(1))
                    mbps = kbps / 8.0 / 1024.0
                    speed_samples.append(mbps)
                except Exception:
                    pass

            if elapsed >= min_measure_time and len(speed_samples) >= stability_window:
                window = speed_samples[-stability_window:]
                mean = sum(window) / len(window)
                if mean > 0 and (max(window) - min(window)) / mean < stability_threshold:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                    await proc.wait()
                    break

        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=1)
            if err:
                stderr_parts.append(err)
            if out:
                stderr_parts.append(out)
        except asyncio.TimeoutError:
            try:
                proc.kill()
            except Exception:
                pass
            try:
                await proc.wait()
            except Exception:
                pass
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
            try:
                await proc.wait()
            except Exception:
                pass
    except asyncio.TimeoutError:
        if proc:
            try:
                proc.kill()
            except Exception:
                pass
            await proc.wait()
    except Exception:
        if proc:
            try:
                proc.kill()
            except Exception:
                pass
            await proc.wait()
    finally:
        if proc:
            try:
                proc.kill()
            except Exception:
                pass
            try:
                await proc.wait()
            except Exception:
                pass
        semaphore.release()
    stderr_bytes = b"".join(stderr_parts)
    try:
        return stderr_bytes.decode(errors="ignore")
    except Exception:
        return None
