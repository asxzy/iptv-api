"""Tests for streaming subscribe-source discovery (`updates.subscribe.source_fetcher`).

Run with:
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 \
        python3 -m pytest tests/test_subscribe_source_fetch.py -q
"""
import asyncio
import json
import os
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

from utils.i18n import t
from utils.scan.contracts import ErrorClass
from updates.subscribe.source_fetcher import (
    DEFAULT_CATEGORY,
    FetchedEntry,
    SourceFetchOutcome,
    classify_fetch_exception,
    fetch_source_entries,
    load_source_snapshot,
    read_source_snapshot,
    save_source_snapshot,
    snapshot_is_fresh,
    stream_available_sources,
    stream_source_entries,
)

# Template channel map (CategoryChannelData shape, values are irrelevant here).
CHANNEL_ITEMS = {
    "News": {"CCTV1": [{"url": "http://tpl/1"}], "CCTV2": [{"url": "http://tpl/2"}]},
    "Sports": {"ESPN": [{"url": "http://tpl/3"}]},
}


class FakeHTTPError(Exception):
    """Minimal stand-in for requests.HTTPError (response.status_code)."""

    def __init__(self, status):
        super().__init__(f"HTTP {status}")
        self.response = type("Response", (), {"status_code": status})()


# ---------------------------------------------------------------------------
# fetch_source_entries
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fetch_source_entries_maps_categories_and_metadata():
    async def fetch_fn(entry):
        return {
            "CCTV1": [
                {
                    "url": "http://cdn.example/1.ts",
                    "headers": {"Referer": "http://ref.example/"},
                    "extra_info": "catchup=1",
                    "origin": "subscribe",
                }
            ],
            "ESPN": [{"url": "http://cdn.example/2.m3u8"}],
        }

    outcome = await fetch_source_entries(
        {
            "url": "http://mirror.example/list.txt",
            "source_url": "http://origin.example/list.txt",
        },
        normalized_names={"CCTV1", "ESPN"},
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=False,
        fetch_fn=fetch_fn,
        now=1000.0,
    )

    assert outcome.ok is True
    assert outcome.source == "http://origin.example/list.txt"
    assert outcome.error is None
    assert outcome.error_class is None
    assert outcome.fetched_at == 1000.0
    assert outcome.duration_ms is not None and outcome.duration_ms >= 0

    by_key = {(entry.category, entry.name): entry for entry in outcome.entries}
    cctv = by_key[("News", "CCTV1")]
    assert cctv.url == "http://cdn.example/1.ts"
    assert cctv.headers == {"Referer": "http://ref.example/"}
    assert cctv.extra_info == "catchup=1"
    assert cctv.origin == "subscribe"
    assert cctv.source == "http://origin.example/list.txt"

    espn = by_key[("Sports", "ESPN")]
    assert espn.headers is None
    assert espn.extra_info == ""
    assert espn.origin == "subscribe"


@pytest.mark.asyncio
async def test_fetch_source_entries_defaults_category_without_template():
    async def fetch_fn(entry):
        return {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}

    outcome = await fetch_source_entries("http://src.example/list.txt", fetch_fn=fetch_fn)

    assert outcome.ok is True
    assert [(e.category, e.name) for e in outcome.entries] == [(DEFAULT_CATEGORY, "CCTV1")]


@pytest.mark.asyncio
@pytest.mark.parametrize("open_unmatch", [True, False])
async def test_unmatched_channel_routing_mirrors_main(open_unmatch):
    async def fetch_fn(entry):
        return {"UnknownChan": [{"url": "http://cdn.example/u.ts"}]}

    outcome = await fetch_source_entries(
        "http://src.example/list.txt",
        normalized_names={"CCTV1"},
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=open_unmatch,
        fetch_fn=fetch_fn,
    )

    assert outcome.ok is True
    if open_unmatch:
        assert [(e.category, e.name) for e in outcome.entries] == [
            (t("content.unmatch_channel"), "UnknownChan")
        ]
    else:
        assert outcome.entries == ()


@pytest.mark.asyncio
async def test_fetch_failure_is_classified_not_raised():
    async def fetch_fn(entry):
        raise ConnectionError("Connection refused")

    disabled = []
    outcome = await fetch_source_entries(
        "http://dead.example/list.txt",
        fetch_fn=fetch_fn,
        mark_disabled=lambda src, reason: disabled.append((src, reason)),
    )

    assert outcome.ok is False
    assert outcome.error_class == ErrorClass.CONNECT_REFUSED.value
    assert "refused" in (outcome.error or "").lower()
    assert outcome.entries == ()
    assert outcome.counts_toward_source_health is True
    # mark_disabled plumbing is preserved: the caller still learns the source failed.
    assert disabled == [
        ("http://dead.example/list.txt", t("msg.auto_disable_request_failed"))
    ]


def test_classify_fetch_exception_maps_common_failures():
    class ConnectTimeout(Exception):
        pass

    class ConnectTimeoutError(TimeoutError):
        pass

    assert classify_fetch_exception(ConnectTimeout("connect timeout")) is ErrorClass.CONNECT_TIMEOUT
    assert classify_fetch_exception(ConnectTimeoutError("timed out")) is ErrorClass.CONNECT_TIMEOUT
    assert classify_fetch_exception(FakeHTTPError(403)) is ErrorClass.HTTP_AUTH
    assert classify_fetch_exception(FakeHTTPError(404)) is ErrorClass.HTTP_NOT_FOUND
    assert classify_fetch_exception(FakeHTTPError(429)) is ErrorClass.HTTP_RATE_LIMIT
    assert classify_fetch_exception(FakeHTTPError(503)) is ErrorClass.HTTP_SERVER
    assert classify_fetch_exception(asyncio.CancelledError()) is ErrorClass.CANCELLED
    assert classify_fetch_exception(RuntimeError("boom")) is ErrorClass.UNKNOWN
    assert classify_fetch_exception(None) is ErrorClass.UNKNOWN


@pytest.mark.asyncio
async def test_empty_result_from_injected_fetcher_is_successful_with_no_entries():
    async def fetch_fn(entry):
        return {}

    outcome = await fetch_source_entries("http://empty.example/list.txt", fetch_fn=fetch_fn)

    assert outcome.ok is True
    assert outcome.entries == ()
    assert outcome.error is None
    assert outcome.error_class is None


@pytest.mark.asyncio
async def test_default_fetcher_no_match_is_successful(monkeypatch):
    async def fake_fetch(entry, **kwargs):
        kwargs["diagnostics"].update(
            {
                "content_present": True,
                "entry_count": 0,
                "disable_reason": "no match",
                "request_error": None,
                "parse_error": None,
            }
        )
        return {}

    monkeypatch.setattr(
        "updates.subscribe.request.fetch_single_subscribe_async", fake_fetch
    )

    outcome = await fetch_source_entries(
        "http://nomatch.example/list.txt",
        normalized_names={"CCTV1"},
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=False,
    )

    assert outcome.ok is True
    assert outcome.entries == ()
    assert outcome.error is None
    assert outcome.error_class is None


@pytest.mark.asyncio
async def test_default_fetcher_transport_failure_is_unhealthy(monkeypatch):
    class ConnectTimeout(Exception):
        pass

    async def fake_fetch(entry, **kwargs):
        kwargs["diagnostics"].update(
            {"content_present": False, "request_error": ConnectTimeout("connect timed out")}
        )
        return {}

    monkeypatch.setattr(
        "updates.subscribe.request.fetch_single_subscribe_async", fake_fetch
    )

    outcome = await fetch_source_entries("http://slow.example/list.txt")

    assert outcome.ok is False
    assert outcome.error_class == ErrorClass.CONNECT_TIMEOUT.value
    assert outcome.error
    assert outcome.counts_toward_source_health is True


@pytest.mark.asyncio
async def test_default_fetcher_empty_content_is_not_a_health_failure(monkeypatch):
    async def fake_fetch(entry, **kwargs):
        kwargs["diagnostics"].update(
            {"content_present": False, "request_error": None, "parse_error": None}
        )
        return {}

    monkeypatch.setattr(
        "updates.subscribe.request.fetch_single_subscribe_async", fake_fetch
    )

    outcome = await fetch_source_entries("http://blank.example/list.txt")

    assert outcome.ok is False
    assert outcome.error_class == ErrorClass.EMPTY_PLAYLIST.value
    # Documented: empty content alone must never quarantine a source.
    assert outcome.counts_toward_source_health is False


@pytest.mark.asyncio
async def test_default_fetcher_parse_error_is_invalid_content(monkeypatch):
    async def fake_fetch(entry, **kwargs):
        kwargs["diagnostics"].update(
            {"content_present": True, "parse_error": ValueError("bad playlist")}
        )
        return {}

    monkeypatch.setattr(
        "updates.subscribe.request.fetch_single_subscribe_async", fake_fetch
    )

    outcome = await fetch_source_entries("http://bad.example/list.txt")

    assert outcome.ok is False
    assert outcome.error_class == ErrorClass.INVALID_CONTENT.value
    assert "bad playlist" in (outcome.error or "")
    assert outcome.counts_toward_source_health is False


@pytest.mark.asyncio
async def test_mark_disabled_is_forwarded_to_default_fetcher(monkeypatch):
    seen = {}

    async def fake_fetch(entry, **kwargs):
        seen["mark_disabled"] = kwargs.get("mark_disabled")
        seen["normalized_names"] = kwargs.get("normalized_names")
        seen["whitelist"] = kwargs.get("whitelist")
        kwargs["diagnostics"].update({"content_present": True})
        return {}

    monkeypatch.setattr(
        "updates.subscribe.request.fetch_single_subscribe_async", fake_fetch
    )

    def mark_disabled(source_url, reason):
        pass

    await fetch_source_entries(
        "http://src.example/list.txt",
        normalized_names={"CCTV1"},
        whitelist=["http://src.example/list.txt"],
        mark_disabled=mark_disabled,
    )

    assert seen["mark_disabled"] is mark_disabled
    assert seen["normalized_names"] == {"CCTV1"}
    assert seen["whitelist"] == ["http://src.example/list.txt"]


@pytest.mark.asyncio
async def test_default_path_parses_real_txt_content(monkeypatch):
    """End-to-end through the legacy sync parser (no network)."""
    import updates.subscribe.request as request_mod

    content = "\n".join(
        [
            "CCTV1,http://cdn.example/1.ts$catchup=1",
            "ESPN,http://cdn.example/2.m3u8",
            "Unknown,http://cdn.example/3.ts",
        ]
    )

    # format_channel_name("CCTV1") == "CCTV-1" (alias primary name), and the
    # template keys are already primary names, exactly like main.py's
    # normalized_name_set / channel_items.
    channel_items = {
        "News": {"CCTV-1": [{"url": "http://tpl/1"}]},
        "Sports": {"ESPN": [{"url": "http://tpl/2"}]},
    }

    class FakeResponse:
        encoding = "utf-8"
        text = content

    monkeypatch.setattr(request_mod, "retry_func", lambda func, **kwargs: func())
    monkeypatch.setattr(
        request_mod, "get_soup_requests", lambda *a, **k: FakeResponse()
    )
    monkeypatch.setattr(request_mod, "save_url_content", lambda *a, **k: None)

    outcome = await fetch_source_entries(
        "http://src.example/list.txt",
        normalized_names={"CCTV-1", "ESPN"},
        channel_items=channel_items,
        open_unmatch_category=False,
    )

    assert outcome.ok is True
    assert outcome.error is None
    assert [(e.category, e.name, e.url) for e in outcome.entries] == [
        ("News", "CCTV-1", "http://cdn.example/1.ts"),
        ("Sports", "ESPN", "http://cdn.example/2.m3u8"),
    ]
    assert outcome.entries[0].extra_info == "catchup=1"
    assert outcome.entries[0].source == "http://src.example/list.txt"


@pytest.mark.asyncio
async def test_default_path_unmatched_channel_routing(monkeypatch):
    """open_unmatch_category is honoured through the real parser too."""
    import updates.subscribe.request as request_mod

    class FakeResponse:
        encoding = "utf-8"
        text = "Unknown,http://cdn.example/3.ts"

    monkeypatch.setattr(request_mod, "retry_func", lambda func, **kwargs: func())
    monkeypatch.setattr(
        request_mod, "get_soup_requests", lambda *a, **k: FakeResponse()
    )
    monkeypatch.setattr(request_mod, "save_url_content", lambda *a, **k: None)

    dropped = await fetch_source_entries(
        "http://src.example/list.txt",
        normalized_names={"CCTV-1"},
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=False,
    )
    assert dropped.ok is True
    assert dropped.entries == ()

    kept = await fetch_source_entries(
        "http://src.example/list.txt",
        normalized_names={"CCTV-1"},
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=True,
    )
    assert kept.ok is True
    assert [(e.category, e.name) for e in kept.entries] == [
        (t("content.unmatch_channel"), "Unknown")
    ]


@pytest.mark.asyncio
async def test_default_path_request_failure_is_classified_and_mark_disabled_called(
    monkeypatch,
):
    import updates.subscribe.request as request_mod

    class ConnectTimeout(Exception):
        pass

    def boom(*args, **kwargs):
        raise ConnectTimeout("connect timed out")

    monkeypatch.setattr(request_mod, "retry_func", lambda func, **kwargs: func())
    monkeypatch.setattr(request_mod, "get_soup_requests", boom)

    disabled = []
    outcome = await fetch_source_entries(
        {"url": "http://mirror.example/list.txt", "source_url": "http://origin.example/"},
        mark_disabled=lambda src, reason: disabled.append((src, reason)),
    )

    assert outcome.ok is False
    assert outcome.source == "http://origin.example/"
    assert outcome.error_class == ErrorClass.CONNECT_TIMEOUT.value
    assert "timed out" in (outcome.error or "")
    assert disabled == [
        ("http://origin.example/", t("msg.auto_disable_request_failed"))
    ]


# ---------------------------------------------------------------------------
# stream_source_entries
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stream_yields_completed_sources_before_slow_source():
    release_slow = asyncio.Event()
    started = []

    async def fetch_fn(entry):
        url = entry["url"] if isinstance(entry, dict) else entry
        started.append(url)
        if url == "slow":
            await release_slow.wait()
            return {"CCTV1": [{"url": "http://slow.example/1.ts"}]}
        return {"CCTV1": [{"url": f"http://{url}.example/1.ts"}]}

    yielded = []
    async for outcome in stream_source_entries(
        ["slow", "fast1", "fast2"],
        max_concurrency=2,
        channel_items=CHANNEL_ITEMS,
        open_unmatch_category=False,
        fetch_fn=fetch_fn,
    ):
        assert outcome.ok is True
        yielded.append(outcome.source)
        if outcome.source == "fast2":
            release_slow.set()

    assert yielded == ["fast1", "fast2", "slow"]
    assert started == ["slow", "fast1", "fast2"]


@pytest.mark.asyncio
async def test_stream_bounds_concurrent_fetches():
    active = 0
    max_active = 0

    async def fetch_fn(entry):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        try:
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            return {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}
        finally:
            active -= 1

    outcomes = [
        outcome
        async for outcome in stream_source_entries(
            [f"http://src{i}.example/list.txt" for i in range(6)],
            max_concurrency=2,
            fetch_fn=fetch_fn,
        )
    ]

    assert len(outcomes) == 6
    assert max_active == 2


@pytest.mark.asyncio
async def test_stream_calls_on_outcome_callback():
    seen = []

    async def fetch_fn(entry):
        return {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}

    async def on_outcome(outcome):
        seen.append(outcome.source)

    outcomes = [
        outcome
        async for outcome in stream_source_entries(
            ["http://a.example/", "http://b.example/"],
            max_concurrency=2,
            fetch_fn=fetch_fn,
            on_outcome=on_outcome,
        )
    ]

    assert seen == [outcome.source for outcome in outcomes]
    assert len(outcomes) == 2


@pytest.mark.asyncio
async def test_stream_of_empty_source_list_yields_nothing():
    async def fetch_fn(entry):  # pragma: no cover - must never run
        raise AssertionError("fetch_fn should not be called")

    outcomes = [o async for o in stream_source_entries([], fetch_fn=fetch_fn)]
    assert outcomes == []


@pytest.mark.asyncio
async def test_stream_mixed_sources_yield_failures_without_aborting():
    async def fetch_fn(entry):
        url = entry["url"] if isinstance(entry, dict) else entry
        if url == "dead":
            raise ConnectionError("Connection refused")
        return {"CCTV1": [{"url": f"http://{url}.example/1.ts"}]}

    outcomes = [
        outcome
        async for outcome in stream_source_entries(
            [
                "http://ok.example/",
                {"url": "dead", "source_url": "http://dead.example/origin.txt"},
            ],
            max_concurrency=2,
            fetch_fn=fetch_fn,
        )
    ]

    by_source = {outcome.source: outcome for outcome in outcomes}
    assert by_source["http://ok.example/"].ok is True
    failed = by_source["http://dead.example/origin.txt"]
    assert failed.ok is False
    assert failed.error_class == ErrorClass.CONNECT_REFUSED.value


@pytest.mark.asyncio
async def test_stream_pins_fetched_at_with_now():
    async def fetch_fn(entry):
        return {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}

    outcomes = [
        outcome
        async for outcome in stream_source_entries(
            ["http://a.example/"], fetch_fn=fetch_fn, now=1234.5
        )
    ]
    assert [outcome.fetched_at for outcome in outcomes] == [1234.5]


@pytest.mark.asyncio
async def test_stream_cancellation_cancels_inflight_fetches():
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def fetch_fn(entry):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    before = set(asyncio.all_tasks())
    agen = stream_source_entries(
        ["http://a.example/", "http://b.example/"],
        max_concurrency=2,
        fetch_fn=fetch_fn,
    )
    consumer = asyncio.create_task(agen.__anext__())
    await started.wait()
    await asyncio.sleep(0)

    consumer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await consumer

    assert cancelled.is_set()
    after = set(asyncio.all_tasks())
    assert after - before - {asyncio.current_task()} == set()


# ---------------------------------------------------------------------------
# process_subscribe_source regression (legacy behaviour unchanged)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_subscribe_source_pipeline_unchanged():
    from updates.subscribe.request import process_subscribe_source

    async def fake_fetch(src):
        return {"TV": {"Chan1": [{"url": "http://cdn.example/1.ts"}]}}

    async def fake_speed(data, **kwargs):
        return {
            cate: {
                name: [{**info, "speed": 5.0} for info in infos]
                for name, infos in chans.items()
            }
            for cate, chans in data.items()
        }

    result = await process_subscribe_source(
        source_entry="http://src.example/list.txt",
        fetch_source=fake_fetch,
        test_speed_func=fake_speed,
        ipv6_support=True,
        aggregator_add=lambda *a, **k: None,
    )

    assert result == {
        "TV": {
            "Chan1": [
                {
                    "url": "http://cdn.example/1.ts",
                    "headers": None,
                    "origin": "subscribe",
                    "extra_info": "",
                    "speed": 5.0,
                }
            ]
        }
    }


# ---------------------------------------------------------------------------
# Snapshot persistence
# ---------------------------------------------------------------------------


def _sample_outcome(**overrides):
    base = dict(
        source="http://src.example/list.txt",
        ok=True,
        entries=(
            FetchedEntry(
                category="News",
                name="CCTV1",
                url="http://cdn.example/1.ts",
                headers={"Referer": "http://ref.example/"},
                origin="subscribe",
                extra_info="catchup=1",
                source="http://src.example/list.txt",
            ),
        ),
        error_class=None,
        error=None,
        fetched_at=100.0,
        duration_ms=12.5,
    )
    base.update(overrides)
    return SourceFetchOutcome(**base)


def test_snapshot_roundtrip_is_fresh_and_atomic(tmp_path):
    path = tmp_path / "snap.json"
    outcome = _sample_outcome()

    save_source_snapshot(str(path), outcome)

    assert sorted(os.listdir(tmp_path)) == ["snap.json"]
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["version"] == 1
    assert payload["outcome"]["entries"][0]["name"] == "CCTV1"

    loaded = load_source_snapshot(
        str(path), source=outcome.source, now=200.0, ttl_seconds=300.0
    )
    assert loaded == outcome
    assert snapshot_is_fresh(str(path), source=outcome.source, now=200.0, ttl_seconds=300.0)


def test_snapshot_ttl_expiry_source_mismatch_and_missing(tmp_path):
    path = tmp_path / "snap.json"
    save_source_snapshot(str(path), _sample_outcome())

    assert load_source_snapshot(str(path), source="http://other.example/", now=150.0) is None
    assert load_source_snapshot(str(path), now=100.0 + 1801.0) is None
    assert snapshot_is_fresh(str(path), now=100.0 + 1801.0) is False
    assert load_source_snapshot(str(tmp_path / "absent.json"), now=100.0) is None
    assert snapshot_is_fresh(str(tmp_path / "absent.json"), now=100.0) is False


def test_snapshot_corrupt_json_returns_none(tmp_path):
    path = tmp_path / "snap.json"
    path.write_text("not json", encoding="utf-8")

    assert read_source_snapshot(str(path)) is None
    assert load_source_snapshot(str(path), now=100.0) is None


def test_snapshot_roundtrips_error_fields_but_load_rejects_failed_outcome(tmp_path):
    path = tmp_path / "snap.json"
    failed = _sample_outcome(
        ok=False,
        entries=(),
        error_class=ErrorClass.HTTP_NOT_FOUND.value,
        error="HTTPError: 404",
        duration_ms=None,
    )
    save_source_snapshot(str(path), failed)

    raw = read_source_snapshot(str(path))
    assert raw is not None
    assert raw.ok is False
    assert raw.error_class == ErrorClass.HTTP_NOT_FOUND.value
    assert raw.error == "HTTPError: 404"
    assert raw.duration_ms is None

    assert load_source_snapshot(str(path), source=failed.source, now=110.0) is None


def test_snapshot_uses_now_when_fetched_at_is_unset(tmp_path):
    path = tmp_path / "snap.json"
    save_source_snapshot(str(path), _sample_outcome(fetched_at=0.0), now=500.0)

    loaded = load_source_snapshot(str(path), now=600.0, ttl_seconds=200.0)
    assert loaded is not None
    assert loaded.fetched_at == 500.0


def test_snapshot_gzip_roundtrip(tmp_path):
    path = tmp_path / "snap.json.gz"
    save_source_snapshot(str(path), _sample_outcome())

    assert path.read_bytes()[:2] == b"\x1f\x8b"
    loaded = load_source_snapshot(str(path), source="http://src.example/list.txt", now=120.0)
    assert loaded == _sample_outcome()


# ---------------------------------------------------------------------------
# N3: stream_available_sources dedups duplicate source URLs before claiming
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stream_available_sources_dedups_duplicate_urls_before_claim(tmp_path):
    from utils.scan.source_health import SourceHealthManager
    from utils.scan.store import ScanStateStore

    store = ScanStateStore(str(tmp_path / "scan.db"), clock=lambda: 10_000.0)
    health = SourceHealthManager(store, clock=lambda: 10_000.0)
    fetched = []

    async def fetch_fn(entry):
        url = entry["url"] if isinstance(entry, dict) else entry
        fetched.append(url)
        return {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}

    seen_sources = []
    try:
        async for outcome in stream_available_sources(
            ["http://dup.example/list.txt", "http://dup.example/list.txt",
             "http://other.example/list.txt"],
            health,
            fetch_fn=fetch_fn,
            channel_items={"News": {"CCTV1": [{"url": "http://cdn.example/1.ts"}]}},
            now=10_000.0,
        ):
            seen_sources.append(outcome.source)
    finally:
        store.close()
    assert fetched.count("http://dup.example/list.txt") == 1
    assert fetched.count("http://other.example/list.txt") == 1
    assert sorted(seen_sources) == ["http://dup.example/list.txt", "http://other.example/list.txt"]
