import asyncio
import copy
import datetime
import functools
import gzip
import inspect
import logging
import os
import pickle
import sys
from threading import Lock
from time import time
from typing import Callable, Optional, Any

import pytz
from tqdm import tqdm

import utils.constants as constants
import utils.frozen as frozen
from updates.epg import get_epg
from updates.epg.tools import write_to_xml, compress_to_gz
from updates.subscribe import get_channels_by_subscribe_urls
from updates.subscribe.request import (
    filter_channel_data_nested_blacklist,
    filter_channel_data_nested_blacklist_async,
    fetch_single_subscribe_async,
    process_subscribe_source,
)
from utils.aggregator import ResultAggregator
from utils.channel import (
    get_channel_items,
    append_total_data,
    test_speed,
    retain_origin,
    format_channel_name,
    reset_deep_probe_cache,
    deep_probe_pass,
    is_valid_speed_result,
)
from utils.ffmpeg import check_ffmpeg_installed_status
from utils.processing_status import status
from utils.requests.tools import get_redirect_chain_content
from utils.config import config
from utils.i18n import t
from utils.scan.bootstrap import apply_bootstrap
from utils.scan.priority import ChannelRef, unit_key
from utils.scan.probe import probe_url_structured
from utils.scan.resolver import AsyncResolver
from utils.scan.scheduler import ScanScheduler
from utils.scan.source_health import SourceHealthManager
from utils.scan.store import ScanStateStore
from utils.speed import clear_cache, create_speed_test_session
from updates.subscribe.source_fetcher import stream_available_sources
from utils.tools import (
    get_logger,
    get_pbar_remaining,
    process_nested_dict,
    format_interval,
    check_ipv6_support,
    get_version_info,
    get_urls_len,
    get_public_url,
    parse_times,
    to_serializable,
    get_subscribe_entries,
    count_disabled_urls,
    get_url_host,
    fast_get_ipv_type,
    check_url_by_keywords,
)
from utils.types import CategoryChannelData
from utils.whitelist import load_whitelist_maps
from utils.blacklist import get_blacklist

logger = get_logger(constants.log_path, init=True)

ProgressCallback = Callable[..., Any]


async def _maybe_await(value):
    if inspect.isawaitable(value):
        return await value
    return value


class UpdateSource:
    def __init__(self):
        self.whitelist_maps = None
        self.blacklist = None
        self._blacklist_snapshot = None
        self.nested_blacklist_cache = {}
        self.nested_blacklist_lock = Lock()
        self.nested_blacklist_async_lock = None

        self.update_progress: Optional[ProgressCallback] = None
        self.run_ui = False

        self.tasks: list[asyncio.Task] = []

        self.channel_items: CategoryChannelData = {}
        self.channel_names: list[str] = []

        self.subscribe_result = {}
        self.epg_result = {}

        self.channel_data: CategoryChannelData = {}

        self.pbar: Optional[tqdm] = None
        self.total = 0
        self.start_time = None

        self.stop_event: Optional[asyncio.Event] = None
        self.ipv6_support = False
        self.now = None

        self.aggregator: Optional[ResultAggregator] = None

        # ---- scanner integration (Wave 3) --------------------------------
        # Dependency-injection hooks so tests can replace the durable store,
        # prober, source stream and scheduler without touching the network.
        self.scan_store = None
        self.scan_prober = None
        self.scan_scheduler = None
        self.scan_scheduler_factory = None
        self.scan_health_manager = None
        self.source_fetcher = None
        self.scan_clock = time
        # Shared per-run scanner resources: one aiohttp session, one resolver
        # (so the IP circuit breaker has DNS evidence) and shared semaphores.
        # Overridable in tests; owned/closed by this instance when created here.
        self.scan_resolver = None
        self.scan_session = None
        self.scan_http_semaphore = None
        self.scan_probe_semaphore = None

        self._scan_store_owned = False
        self._scan_metadata: dict[tuple, dict] = {}
        self._scan_results: dict[str, dict[str, list]] = {}
        self._scan_channels: set[tuple[str, str]] = set()
        self._scan_registered = 0
        self._scan_completed = 0
        self._scan_probed = 0
        self._scan_total = 0
        self._refs_version = 0
        self._pipeline_cleanup_done = False
        self._last_final_result = None
        self._subscribe_whitelist_entries: list = []

    # ----------------------------
    # progress / pbar
    # ----------------------------
    def pbar_update(self, name: str = "", item_name: str = "", count: int = 1):
        if not self.pbar:
            return
        if self.pbar.n < self.total:
            self.pbar.update(min(max(1, count), self.total - self.pbar.n))
            remaining_total = self.total - self.pbar.n
            remaining_time = get_pbar_remaining(n=self.pbar.n, total=self.total, start_time=self.start_time)
            if self.update_progress:
                self.update_progress(
                    t("msg.progress_desc").format(
                        name=name,
                        remaining_total=remaining_total,
                        item_name=item_name,
                        remaining_time=remaining_time,
                    ),
                    int((self.pbar.n / self.total) * 100),
                )

    # ----------------------------
    # IO: cache
    # ----------------------------
    def _load_cache(self) -> dict:
        if not (config.open_history and os.path.exists(constants.cache_path)):
            return {}
        try:
            with gzip.open(constants.cache_path, "rb") as f:
                return pickle.load(f) or {}
        except Exception:
            return {}

    def _save_cache(self, cache_result: dict):
        """Persist the history cache atomically (gzip temp + fsync + replace).

        Any failure removes the temp file, keeps the previous cache intact
        and propagates so the caller logs it without skipping store close.
        """
        import tempfile as _tempfile
        serializable = to_serializable(cache_result or {})
        cache_dir = os.path.dirname(constants.cache_path) or "."
        os.makedirs(cache_dir, exist_ok=True)
        prefix = f"{os.path.basename(constants.cache_path)}.tmp.{os.getpid()}."
        fd, tmp_path = _tempfile.mkstemp(dir=cache_dir, prefix=prefix, suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as f:
                with gzip.GzipFile(fileobj=f, mode="wb") as gz:
                    pickle.dump(serializable, gz)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, constants.cache_path)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    # ----------------------------
    # stage 1: prepare
    # ----------------------------
    def _prepare_channel_data(self):
        logger.info("Phase: preparing channel data…")
        status.set_phase("preparing")
        self.whitelist_maps = load_whitelist_maps(constants.whitelist_path)
        self.blacklist = get_blacklist()
        # The nested cache memoizes per-URL verdicts computed against the
        # blacklist keywords; drop it when the blacklist changes so a live edit
        # isn't masked by stale "allowed" verdicts from a previous run.
        if self.blacklist != self._blacklist_snapshot:
            with self.nested_blacklist_lock:
                self.nested_blacklist_cache.clear()
            self._blacklist_snapshot = list(self.blacklist)
        self.channel_items = get_channel_items(self.whitelist_maps, self.blacklist)
        self.channel_data = {}

        self.channel_names = [
            name for channel_obj in self.channel_items.values() for name in channel_obj.keys()
        ]

        if config.open_history and os.path.exists(constants.frozen_path):
            frozen.load(constants.frozen_path)

    def _make_blacklist_fetch(self):
        """Build the make_fetch(headers) used by the nested blacklist passes.

        The first attempt uses a short timeout to keep the pass snappy on dead/slow hosts.
        But a FAILED fetch (empty chain) means we couldn't verify the url at all -- treating
        that as "clean" fails open and lets a working placeholder (e.g. a 'nosignal' stream,
        which the speed test will happily keep) slip into results. So a failed snappy fetch
        of a playlist gets one more chance with the full request_timeout before we give up."""
        primary_timeout = min(config.request_timeout, 5)
        retry_timeout = config.request_timeout
        do_retry = retry_timeout > primary_timeout

        def make_fetch(headers):
            def _fetch(u):
                chain, content = get_redirect_chain_content(
                    u, timeout=primary_timeout, headers_override=headers
                )
                if not chain and do_retry:
                    chain, content = get_redirect_chain_content(
                        u, timeout=retry_timeout, headers_override=headers
                    )
                return chain, content
            return _fetch

        return make_fetch

    def _make_blacklist_fetch_async(self):
        """Async version of _make_blacklist_fetch — wraps the sync HTTP fetch in a thread."""
        primary_timeout = min(config.request_timeout, 5)
        retry_timeout = config.request_timeout
        do_retry = retry_timeout > primary_timeout

        def make_fetch(headers):
            async def _fetch(u):
                chain, content = await asyncio.to_thread(
                    get_redirect_chain_content,
                    u, timeout=primary_timeout, headers_override=headers,
                )
                if not chain and do_retry:
                    chain, content = await asyncio.to_thread(
                        get_redirect_chain_content,
                        u, timeout=retry_timeout, headers_override=headers,
                    )
                return chain, content
            return _fetch

        return make_fetch

    def _filter_nested_blacklist(self):
        """Apply the nested m3u/m3u8 blacklist to the fully-merged channel data, BEFORE
        the speed test, so it covers all sources (subscribe, local, history). Reuses the
        per-run cache populated during subscribe parsing to avoid re-fetching."""
        if not self.blacklist:
            return
        logger.info("Applying nested blacklist before speed test (%d keyword(s))...", len(self.blacklist))

        removed = filter_channel_data_nested_blacklist(
            self.channel_data,
            self.blacklist,
            self._make_blacklist_fetch(),
            retain_origin=retain_origin,
            cache=self.nested_blacklist_cache,
            cache_lock=self.nested_blacklist_lock,
        )
        if removed:
            logger.info("Nested blacklist removed %d url(s) before speed test", removed)

    def _filter_history_nested_blacklist(self, cache):
        """Prune the loaded history/cache result through the SAME nested blacklist, reusing
        the per-run verdict cache so urls already judged in the base-data pass cost nothing.

        Without this, sort_channel_result re-emits history entries verbatim (no blacklist
        check), so a blacklisted url that ever reached a previous result would persist
        across every future run, bypassing the filter entirely."""
        if not (self.blacklist and cache):
            return
        removed = filter_channel_data_nested_blacklist(
            cache,
            self.blacklist,
            self._make_blacklist_fetch(),
            retain_origin=retain_origin,
            cache=self.nested_blacklist_cache,
            cache_lock=self.nested_blacklist_lock,
            show_progress=False,
        )
        if removed:
            logger.info("Nested blacklist removed %d url(s) from loaded history", removed)

    # ----------------------------
    # stage 2: fetch subscribe/epg (concurrent)
    # ----------------------------
    async def _fetch_subscribe(self, channel_names: list[str], epg_urls_out: set = None):
        whitelist_entries, default_entries = get_subscribe_entries(constants.subscribe_path)
        disabled_count = count_disabled_urls(constants.subscribe_path)

        seen = set()
        subscribe_entries = []
        for e in (whitelist_entries + default_entries):
            url = e['url'] if isinstance(e, dict) else e
            if url in seen:
                continue
            seen.add(url)
            subscribe_entries.append(e)

        logger.info(
            t("msg.subscribe_urls_whitelist_total").format(
                default_count=len(default_entries),
                whitelist_count=len(whitelist_entries),
                disabled_count=disabled_count,
                total=len(subscribe_entries),
            ),
        )

        if not subscribe_entries:
            logger.warning(t("msg.no_subscribe_urls").format(file=constants.subscribe_path))
            return {}

        whitelist_urls = [e['url'] for e in whitelist_entries]

        return await get_channels_by_subscribe_urls(
            subscribe_entries,
            names=channel_names,
            whitelist=whitelist_urls,
            callback=self.update_progress,
            epg_urls_out=epg_urls_out,
            allow_disable_file=False,
        )

    async def _fetch_epg(self, channel_names: list[str], extra_entries: list = None):
        return await get_epg(
            channel_names,
            callback=self.update_progress,
            extra_entries=extra_entries,
            allow_disable_file=False,
        )

    async def visit_page(self, channel_names: list[str] = None):
        """
        Visits subscribe and epg pages concurrently to fetch data.
        Legacy: still used by tests/external callers.  The new per-source
        pipeline in :meth:`main` handles subscribe via process_subscribe_source
        fan-out, so this only fetches EPG in that path.
        """
        channel_names = channel_names or []
        open_subscribe = config.open_method.get("subscribe")
        open_epg = config.open_method.get("epg")

        if open_subscribe and open_epg and config.open_subscribe_epg:
            discovered_epg_urls: set[str] = set()
            try:
                self.subscribe_result = await self._fetch_subscribe(channel_names, epg_urls_out=discovered_epg_urls)
            except Exception as e:
                print(f"subscribe_result failed: {e}", flush=True)
                self.subscribe_result = {}
            try:
                self.epg_result = await self._fetch_epg(channel_names, extra_entries=sorted(discovered_epg_urls))
            except Exception as e:
                print(f"epg_result failed: {e}", flush=True)
                self.epg_result = {}
            return

        logger.info("Phase: fetching subscribe/EPG sources (%d channel names)", len(channel_names))

        cors: list[tuple[str, asyncio.Future]] = []
        if open_subscribe:
            status.set_phase("fetching_subscribe")
            cors.append(("subscribe_result", asyncio.create_task(self._fetch_subscribe(channel_names))))
            logger.debug("Spawned subscribe fetch task")
        if open_epg:

            cors.append(("epg_result", asyncio.create_task(self._fetch_epg(channel_names))))
            status.set_phase("fetching_epg")
            logger.debug("Spawned EPG fetch task")

        if not cors:
            return

        results = await asyncio.gather(*(c for _, c in cors), return_exceptions=True)
        for (attr, _), res in zip(cors, results):
            if isinstance(res, Exception):
                logger.error("%s failed: %s", attr, res)
                setattr(self, attr, {})
            else:
                setattr(self, attr, res)

    def _write_epg_files_if_needed(self):
        if not self.epg_result:
            return
        write_to_xml(self.epg_result, constants.epg_result_path)
        compress_to_gz(constants.epg_result_path, constants.epg_gz_result_path)

    # ----------------------------
    # stage 3: aggregator lifecycle
    # ----------------------------
    async def _start_aggregator(self, cache: dict):
        self.aggregator = ResultAggregator(
            base_data=self.channel_data,
            first_channel_name=self.channel_names[0] if self.channel_names else None,
            ipv6_support=self.ipv6_support,
            write_interval=10.0,
            flush_debounce=2.0,
            min_items_before_flush=max(25, config.urls_limit),
            result=cache,
        )
        await self.aggregator.start()

    async def _stop_aggregator(self):
        if self.aggregator:
            aggregator = self.aggregator
            try:
                await aggregator.stop()
                return aggregator.result
            finally:
                self.aggregator = None
        return {}

    # ----------------------------
    # stage 3b: scanner integration (Wave 3)
    # ----------------------------
    @staticmethod
    def _scan_cfg(name: str, default):
        """Read a config knob defensively (tests may expose only some knobs)."""
        try:
            value = getattr(config, name)
        except Exception:
            return default
        return default if value is None else value

    def _effective_urls_limit(self) -> int:
        """Scheduler quota: ``0`` (unlimited) when a full scan is requested.

        ``open_full_speed_test=True`` means "probe every candidate", so the
        per-channel early-stop quota is disabled.  Otherwise the configured
        ``urls_limit`` caps how many valid URLs per channel are kept.
        """
        if bool(self._scan_cfg("open_full_speed_test", False)):
            return 0
        try:
            return int(self._scan_cfg("urls_limit", 10) or 0)
        except (TypeError, ValueError):
            return 10

    def _scan_db_path(self) -> str:
        path = self._scan_cfg("scan_state_db_path", "output/data/scan_state.db")
        path = str(path or "").strip()
        return path or "output/data/scan_state.db"

    def _create_scan_store(self):
        """Create the durable scan state store (overridable in tests)."""
        return ScanStateStore(
            self._scan_db_path(),
            clock=self.scan_clock,
            lease_seconds=float(self._scan_cfg("scan_lease_seconds", 60.0)),
        )

    def _prepare_scan_store(self):
        """Open the store (if persistence is enabled) and migrate legacy state."""
        persist = bool(self._scan_cfg("open_scan_persist", True))
        if self.scan_store is not None:
            store = self.scan_store
            self._scan_store_owned = False
        else:
            try:
                if persist:
                    store = self._create_scan_store()
                else:
                    # The scheduler needs a store even when persistence is off:
                    # an in-memory database dies with the process.
                    store = ScanStateStore(
                        ":memory:",
                        clock=self.scan_clock,
                        lease_seconds=float(self._scan_cfg("scan_lease_seconds", 60.0)),
                    )
            except Exception:
                logger.exception("Could not open the persistent scan state store; falling back to in-memory non-persistent store")
                if not persist:
                    return None
                try:
                    store = ScanStateStore(
                        ":memory:",
                        clock=self.scan_clock,
                        lease_seconds=float(self._scan_cfg("scan_lease_seconds", 60.0)),
                    )
                    logger.warning("Scan state store running without persistence (in-memory fallback)")
                except Exception:
                    logger.exception("In-memory scan state store fallback failed; continuing without scheduler")
                    return None
            self.scan_store = store
            self._scan_store_owned = True

        # Migrate legacy frozen.gz once; existing items are never clobbered.
        try:
            if persist and os.path.exists(constants.frozen_path):
                # Idempotent single-owner migration: never re-import entries
                # the store already tracks (INSERT OR IGNORE, and URLs with
                # any existing raw/normalized/fingerprinted item are skipped)
                # so newer store progress can never be clobbered on restart.
                imported = frozen.import_missing_legacy(
                    store, constants.frozen_path, now=self.scan_clock()
                )
                if imported:
                    logger.info("Migrated %d frozen URL(s) into the scan state store", imported)
        except Exception:
            logger.debug("Legacy frozen state migration failed", exc_info=True)

        try:
            frozen.bind_store(store)
        except Exception:
            logger.debug("Could not bind the frozen adapter to the scan store", exc_info=True)
        return store

    def _close_scan_store(self):
        store = self.scan_store
        if store is None:
            return
        try:
            frozen.unbind_store()
        except Exception:
            pass
        try:
            store.close()
        except Exception:
            logger.debug("Scan store close failed", exc_info=True)
        finally:
            self.scan_store = None
            self._scan_store_owned = False
            # The scheduler/health manager are bound to the store just closed
            # (and to the session closed by _close_scan_resources), so the next
            # update round must build fresh ones.
            self.scan_scheduler = None
            self.scan_health_manager = None

    def _create_health_manager(self, store):
        if self.scan_health_manager is not None:
            return self.scan_health_manager
        db_dir = os.path.dirname(self._scan_db_path())
        snapshot_dir = os.path.join(db_dir, "source_snapshots") if db_dir else "source_snapshots"
        manager = SourceHealthManager(
            store,
            clock=self.scan_clock,
            base_quarantine=float(self._scan_cfg("scan_backoff_base", 0.0)),
            max_quarantine=float(self._scan_cfg("scan_source_quarantine_seconds", 1800.0)),
            snapshot_dir=snapshot_dir,
            snapshot_ttl_seconds=float(self._scan_cfg("scan_source_snapshot_ttl_seconds", 1800.0)),
        )
        self.scan_health_manager = manager
        return manager

    def _make_prober(self):
        """Return the URL prober used by the scheduler (overridable in tests)."""
        if self.scan_prober is not None:
            return self.scan_prober

        default_timeout = self._scan_cfg("speed_test_timeout", 10)

        async def prober(
            url,
            headers=None,
            *,
            timeout=None,
            session=None,
            http_semaphore=None,
            probe_semaphore=None,
            filter_resolution=None,
        ):
            if filter_resolution is None:
                filter_resolution = bool(
                    self._scan_cfg("open_filter_resolution", True)
                    and check_ffmpeg_installed_status()
                )
            return await probe_url_structured(
                url,
                headers,
                timeout=default_timeout if timeout is None else timeout,
                session=session,
                http_semaphore=http_semaphore,
                probe_semaphore=probe_semaphore,
                filter_resolution=filter_resolution,
            )

        return prober

    def _ensure_scan_resources(self) -> None:
        """Create the shared per-run scanner resources if not injected.

        One aiohttp session avoids a TCP/TLS handshake per URL, one resolver
        gives the scheduler IP evidence (so the IP circuit breaker can open),
        and the two semaphores bound HTTP and FFmpeg probe concurrency exactly
        like the legacy ``test_speed`` path.  Injected values are kept and are
        never closed by this instance.
        """
        if self.scan_http_semaphore is None:
            self.scan_http_semaphore = asyncio.Semaphore(
                max(1, int(self._scan_cfg("speed_test_limit", 5)))
            )
        if self.scan_probe_semaphore is None:
            self.scan_probe_semaphore = asyncio.Semaphore(
                max(1, int(self._scan_cfg("ffmpeg_concurrency", 3)))
            )
        if self.scan_resolver is None:
            try:
                self.scan_resolver = AsyncResolver(clock=self.scan_clock)
            except Exception:
                logger.debug("Could not create the DNS resolver", exc_info=True)
                self.scan_resolver = None
        if self.scan_session is None:
            try:
                self.scan_session = create_speed_test_session(
                    max(1, int(self._scan_cfg("speed_test_limit", 5)))
                )
                self._scan_session_owned = True
            except Exception:
                logger.debug("Could not create the shared HTTP session", exc_info=True)
                self.scan_session = None

    async def _close_scan_resources(self) -> None:
        """Close only the shared session this instance created (idempotent)."""
        session = self.scan_session
        owned = getattr(self, "_scan_session_owned", False)
        self.scan_session = None
        self._scan_session_owned = False
        if session is None or not owned:
            return
        try:
            result = session.close()
            if inspect.isawaitable(result):
                await result
        except Exception:
            logger.debug("Closing the shared HTTP session failed", exc_info=True)

    def _create_scheduler(self, store, stop_event):
        if self.scan_scheduler is not None:
            return self.scan_scheduler
        prober = self._make_prober()
        self._ensure_scan_resources()
        kwargs = dict(
            config=config,
            clock=self.scan_clock,
            result_callback=self._on_scan_result,
            stop_event=stop_event,
            urls_limit=self._effective_urls_limit(),
            resolver=self.scan_resolver,
            session=self.scan_session,
            http_semaphore=self.scan_http_semaphore,
            probe_semaphore=self.scan_probe_semaphore,
        )
        if self.scan_scheduler_factory is not None:
            scheduler = self.scan_scheduler_factory(store, prober, **kwargs)
        else:
            scheduler = ScanScheduler(store, prober, **kwargs)
        self.scan_scheduler = scheduler
        return scheduler

    def _collect_local_refs(self) -> list:
        """Build refs for template/local/history candidates in ``channel_data``.

        Mirrors the legacy speed-test candidate prep: the unmatch category is
        not probed, duplicates are collapsed with ``process_nested_dict`` and
        whitelist/hls origins are kept out of probing (they are re-emitted by
        the aggregator from base data).
        """
        unmatch_category = t("content.unmatch_channel")
        data: dict = {}
        for cate, names in (self.channel_data or {}).items():
            if cate == unmatch_category:
                continue
            for name, items in names.items():
                copied = []
                for info in items or []:
                    if not isinstance(info, dict):
                        continue
                    entry = dict(info)
                    entry.setdefault("origin", "local")
                    entry.setdefault("ipv_type", None)
                    entry.setdefault("host", get_url_host(entry.get("url") or ""))
                    copied.append(entry)
                if copied:
                    data.setdefault(cate, {})[name] = copied
        if not data:
            return []
        # Cross-channel URL dedup is deliberately left to the scheduler:
        # ``build_units`` groups identical URLs into one probe unit with a ref
        # per channel, so the single probe result fans out to every channel.
        # (Legacy ``process_nested_dict`` dropped the later channel instead.)

        refs = []
        for cate, names in data.items():
            for name, items in names.items():
                for info in items:
                    url = info.get("url")
                    if not url:
                        continue
                    if info.get("origin") in retain_origin:
                        continue
                    headers = info.get("headers") or None
                    key = unit_key(url, headers)
                    meta = dict(info)
                    meta["url"] = url
                    meta["headers"] = headers
                    meta.setdefault("host", get_url_host(url))
                    if not meta.get("ipv_type"):
                        meta["ipv_type"] = fast_get_ipv_type(meta.get("host"))
                    self._scan_metadata[(cate, name, key)] = meta
                    self._scan_channels.add((cate, name))
                    refs.append(
                        ChannelRef(
                            category=cate,
                            name=name,
                            url=url,
                            headers=headers,
                            source=meta.get("origin") or None,
                        )
                    )
        return refs

    def _bump_refs_version(self) -> None:
        self._refs_version = getattr(self, "_refs_version", 0) + 1

    def _register_outcome_entries(self, scheduler, outcome) -> int:
        """Turn one source outcome's entries into scheduler refs.

        - Retained origins (whitelist/hls) are never probed: they are emitted
          into the aggregator as invalid (not-newly-validated) items.
        - Non-retained entries pass the blacklist (keyword + nested pass with
          the shared per-run cache) before being registered; dropped entries
          are never registered or emitted.
        """
        entries = list(getattr(outcome, "entries", ()) or ())
        if not entries:
            return 0

        # 1. Retained origins: emit without probing, no blacklist needed.
        candidates = []
        for entry in entries:
            url = getattr(entry, "url", None)
            category = getattr(entry, "category", None)
            name = getattr(entry, "name", None)
            if not url or not category or not name:
                continue
            origin = getattr(entry, "origin", None) or "subscribe"
            if origin in retain_origin:
                self._emit_retained_entry(entry, origin)
                continue
            candidates.append(entry)

        if not candidates:
            return 0

        # 2. Keyword blacklist first, then nested pass on remaining entries.
        if self.blacklist:
            keyword_ok = []
            for entry in candidates:
                url = getattr(entry, "url", None)
                if url and check_url_by_keywords(url, self.blacklist):
                    continue
                keyword_ok.append(entry)
            candidates = keyword_ok
            if not candidates:
                return 0
            candidates = self._filter_outcome_entries_nested(candidates)

        refs = []
        for entry in candidates:
            url = getattr(entry, "url", None)
            category = getattr(entry, "category", None)
            name = getattr(entry, "name", None)
            if not url or not category or not name:
                continue
            origin = getattr(entry, "origin", None) or "subscribe"
            headers = getattr(entry, "headers", None) or None
            key = unit_key(url, headers)
            host = get_url_host(url)
            meta = {
                "url": url,
                "headers": headers,
                "origin": origin,
                "extra_info": getattr(entry, "extra_info", "") or "",
                "host": host,
                "ipv_type": fast_get_ipv_type(host),
            }
            self._scan_metadata[(category, name, key)] = meta
            self._scan_channels.add((category, name))
            refs.append(
                ChannelRef(
                    category=category,
                    name=name,
                    url=url,
                    headers=headers,
                    source=getattr(entry, "source", None) or None,
                )
            )
        if not refs:
            return 0
        scheduler.add_refs(refs)
        self._scan_registered += len(refs)
        self._bump_refs_version()
        return len(refs)

    def _source_mark_disabled(self, source_url, reason):
        """Never comment a source out of ``config/subscribe.txt``.

        Source failures are handled by ``SourceHealthManager`` quarantine +
        snapshots; this callback exists only because the fetch contract takes
        it, and it records the event for the log.
        """
        logger.warning("Source fetch failed (quarantined via health state): %s (%s)", source_url, reason)

    def _source_skipped(self, entry):
        source = entry.get("url") if isinstance(entry, dict) else entry
        logger.info("Skipping quarantined subscribe source: %s", source)

    async def _iter_source_outcomes(self, entries, health_manager):
        fetcher = self.source_fetcher or stream_available_sources
        stream = fetcher(
            entries,
            health_manager,
            max_concurrency=5,
            normalized_names={format_channel_name(n) for n in self.channel_names if n},
            whitelist=[e["url"] for e in (self._subscribe_whitelist_entries or []) if isinstance(e, dict)],
            channel_items=self.channel_items,
            open_unmatch_category=bool(self._scan_cfg("open_unmatch_category", False)),
            mark_disabled=self._source_mark_disabled,
            # Reuse fresh successful fetch snapshots within their TTL so a
            # repeat run does not re-hit every healthy source (source failures
            # are still handled by SourceHealthManager quarantine).
            use_snapshots=True,
            on_skip=self._source_skipped,
            now=self.scan_clock,
        )
        if inspect.isawaitable(stream):
            stream = await stream
        if hasattr(stream, "__aiter__"):
            async for outcome in stream:
                yield outcome
        else:
            for outcome in stream:
                yield outcome

    def _on_scan_result(self, item, outcome):
        """Scheduler result callback: fan one probe result out to its channels."""
        aggregator = self.aggregator
        if aggregator is None:
            return
        result = getattr(item, "result", None)
        if not isinstance(result, dict):
            result = {}
        stale = bool(result.get("stale"))
        refs = result.get("refs")
        if not isinstance(refs, (list, tuple)) or not refs:
            cate = result.get("cate")
            name = result.get("name")
            if cate and name:
                refs = [{"category": cate, "name": name, "source": result.get("source")}]
            else:
                return

        ok = bool(getattr(outcome, "ok", False))
        quality_flags = tuple(getattr(outcome, "quality_flags", ()) or ())
        error_class = getattr(outcome, "error_class", None)

        for ref in refs:
            if not isinstance(ref, dict):
                continue
            cate = ref.get("category") or ref.get("cate")
            name = ref.get("name")
            if not cate or not name:
                continue
            url = result.get("url") or getattr(item, "url", "") or ""
            key = getattr(item, "unit_key", None) or unit_key(url, getattr(item, "headers", None))
            meta = self._scan_metadata.get((cate, name, key))
            if meta is None:
                # Headers used at registration may differ from the stored item's.
                meta = self._scan_metadata.get((cate, name, unit_key(url, None))) or {}
            host = meta.get("host") or get_url_host(url)
            merged = {**meta, **result}
            merged["url"] = url
            merged["host"] = host
            merged.setdefault("origin", ref.get("source") or meta.get("origin") or "subscribe")
            if not merged.get("ipv_type"):
                merged["ipv_type"] = fast_get_ipv_type(host)
            merged.setdefault("headers", meta.get("headers"))
            merged.setdefault("extra_info", meta.get("extra_info", ""))
            valid = (
                ok
                and not stale
                and error_class is None
                and not quality_flags
                and is_valid_speed_result(merged)
            )
            try:
                aggregator.add_item(cate, name, merged, is_valid=valid, stale=stale)
            except Exception:
                logger.debug("Aggregator add failed for %s / %s", cate, name, exc_info=True)
            self._scan_results.setdefault(cate, {}).setdefault(name, []).append(merged)

        # One scheduler result callback == one completed unit (probe
        # outcome); fan-out to several channels must not inflate this count.
        self._scan_completed += 1
        try:
            status.set_current_item(
                category=refs[0].get("category") or refs[0].get("cate") or "",
                name=refs[0].get("name") or "",
                url=result.get("url") or getattr(item, "url", "") or "",
            )
            self._update_scan_status()
        except Exception:
            pass

    def _update_scan_status(self, *, final: bool = False):
        """Publish scan progress + durable store stats to ``processing_status``."""
        store = self.scan_store
        stats = {}
        if store is not None:
            try:
                stats = store.snapshot_stats(now=self.scan_clock()) or {}
            except Exception:
                stats = {}
        if stats:
            try:
                status.update_scan_stats(stats)
            except Exception:
                pass
        total = max(self._scan_total, int(stats.get("total") or 0))
        completed = max(self._scan_completed, int(stats.get("done") or 0) + int(stats.get("failed") or 0))
        if final:
            completed = max(completed, total)
        progress = int((completed / total) * 100) if total else 0
        try:
            status.set_phase(
                "speed_testing",
                progress=min(99, max(0, progress)) if not final else 100,
                completed_items=completed,
                total_items=total,
                total_urls=total,
                tested_urls=completed,
            )
        except Exception:
            pass

    def _emit_retained_entry(self, entry, origin: str) -> None:
        """Emit a retained-origin (whitelist/hls) source entry without probing.

        Retained origins bypass the speed test but must still reach the
        aggregator/output.  Invalid (``is_valid=False``) so flush counters do
        not treat it as a newly validated result.
        """
        aggregator = self.aggregator
        if aggregator is None:
            return
        url = getattr(entry, "url", None)
        category = getattr(entry, "category", None)
        name = getattr(entry, "name", None)
        if not url or not category or not name:
            return
        headers = getattr(entry, "headers", None) or None
        host = get_url_host(url)
        extra_info = getattr(entry, "extra_info", "") or ""
        # Normalise the same fields probe outcomes carry so downstream
        # filters/sorters handle retained entries identically.
        meta = {
            "url": url,
            "headers": headers,
            "origin": origin,
            "extra_info": extra_info,
            "host": host,
            "ipv_type": fast_get_ipv_type(host),
            "speed": 0.0,
            "delay": -1,
            "resolution": "None",
            "source": getattr(entry, "source", None) or None,
        }
        try:
            aggregator.add_item(category, name, meta, is_last=False, is_valid=False)
        except Exception:
            logger.debug("Aggregator add failed for retained entry %s / %s", category, name, exc_info=True)
            return
        self._scan_channels.add((category, name))

    def _filter_outcome_entries_nested(self, entries) -> list:
        """Nested-blacklist pass over non-retained streamed entries.

        Uses a tiny temp channel-data dict per outcome with the shared
        per-run verdict cache/lock so URLs already judged are not re-fetched.
        Returns only entries still present after filtering.
        """
        if not entries:
            return []
        if not self.blacklist:
            return list(entries)
        temp = {}
        retained = []
        for idx, entry in enumerate(entries):
            url = getattr(entry, "url", None)
            category = getattr(entry, "category", None)
            name = getattr(entry, "name", None)
            if not url or not category or not name:
                continue
            origin = getattr(entry, "origin", None) or "subscribe"
            if origin in retain_origin:
                retained.append(entry)
                continue
            temp.setdefault(category, {}).setdefault(name, []).append({
                "url": url,
                "headers": getattr(entry, "headers", None) or None,
                "origin": origin,
                "__entry_index": idx,
            })
        if temp:
            try:
                filter_channel_data_nested_blacklist(
                    temp,
                    self.blacklist,
                    self._make_blacklist_fetch(),
                    retain_origin=retain_origin,
                    cache=self.nested_blacklist_cache,
                    cache_lock=self.nested_blacklist_lock,
                    show_progress=False,
                )
            except Exception:
                logger.debug("Nested blacklist pass over streamed entries failed", exc_info=True)
        kept_indices = set()
        for names in temp.values():
            for info_list in names.values():
                for info in info_list:
                    idx = info.get("__entry_index")
                    if idx is not None:
                        kept_indices.add(idx)
                    elif info.get("url") is not None:
                        # Filter may replace entries; match by url.
                        for j, entry in enumerate(entries):
                            if getattr(entry, "url", None) == info.get("url"):
                                kept_indices.add(j)
                                break
        # Retained entries keep their position without being probed/filtered.
        for j, entry in enumerate(entries):
            origin = getattr(entry, "origin", None) or "subscribe"
            if origin in retain_origin:
                kept_indices.add(j)
        return [entry for j, entry in enumerate(entries) if j in kept_indices]

    async def _scan_pipeline_fallback_no_store(self, stop_event: asyncio.Event):
        """Degraded path when no scan store/scheduler can be created.

        Pushes base/local channel data straight to the aggregator (no probing,
        no persistence) so output still renders instead of crashing.
        """
        for cate, channels in self.channel_data.items():
            for name, info_list in channels.items():
                for info in info_list:
                    if self.aggregator is not None:
                        try:
                            self.aggregator.add_item(cate, name, info, is_last=False, is_valid=False)
                        except Exception:
                            logger.debug("Fallback aggregator add failed", exc_info=True)
        if self.aggregator is not None:
            self.aggregator.is_last = True
        self._update_scan_status(final=True)
        return self._scan_results

    async def _scan_pipeline(self, subscribe_entries: list, stop_event: asyncio.Event):
        """Overlap source discovery with scanning through the central scheduler."""
        store = self.scan_store
        if store is None:
            logger.warning(
                "No scan store available (in-memory fallback unavailable); "
                "continuing with non-persistent base results only"
            )
            return await self._scan_pipeline_fallback_no_store(stop_event)
        scheduler = self._create_scheduler(store, stop_event)
        health_manager = self._create_health_manager(store) if store is not None else None

        # Reset per-run bookkeeping.
        self._scan_metadata = {}
        self._scan_results = {}
        self._scan_channels = set()
        self._scan_registered = 0
        self._scan_completed = 0
        self._scan_probed = 0
        self._refs_version = getattr(self, "_refs_version", 0) + 1

        local_refs = self._collect_local_refs()
        if local_refs:
            scheduler.add_refs(local_refs)
        self._scan_total = len(getattr(scheduler, "units", {}) or {})
        status.set_phase(
            "speed_testing",
            progress=0,
            total_urls=self._scan_total,
            total_items=self._scan_total,
            completed_items=0,
            tested_urls=0,
        )
        logger.info(
            "Scanning %d local/template candidate URL(s); %d subscribe source(s) queued",
            self._scan_total,
            len(subscribe_entries or []),
        )

        new_refs = asyncio.Event()

        async def producer():
            if not subscribe_entries or health_manager is None:
                return
            try:
                async for outcome in self._iter_source_outcomes(subscribe_entries, health_manager):
                    try:
                        added = self._register_outcome_entries(scheduler, outcome)
                    except Exception:
                        logger.debug("Registering source entries failed", exc_info=True)
                        added = 0
                    if added:
                        new_refs.set()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Subscribe source streaming failed")

        producer_task = asyncio.create_task(producer()) if subscribe_entries else None

        async def stop_watcher():
            await stop_event.wait()
            try:
                await _maybe_await(scheduler.stop("stop_event"))
            except Exception:
                logger.debug("Scheduler stop failed", exc_info=True)

        watcher_task = asyncio.create_task(stop_watcher())
        stop_wait_task = asyncio.create_task(stop_event.wait())

        try:
            while True:
                if stop_event.is_set():
                    break
                seen_version = self._refs_version
                report = await scheduler.run(until_idle=True)
                self._scan_probed += int(getattr(report, "probed", 0) or 0)
                self._scan_total = max(
                    self._scan_total, int(getattr(report, "total_items", 0) or 0)
                )
                self._update_scan_status()
                logger.debug(
                    "Scan round: probed=%d succeeded=%d failed=%d deferred=%d cancelled=%d",
                    getattr(report, "probed", 0),
                    getattr(report, "succeeded", 0),
                    getattr(report, "failed", 0),
                    getattr(report, "deferred_cooldown", 0),
                    getattr(report, "cancelled", 0),
                )
                if stop_event.is_set():
                    break
                if self._refs_version != seen_version:
                    # New refs arrived while the scheduler was running.
                    continue
                if producer_task is None:
                    break
                if producer_task.done():
                    # Producer finished and its refs were all registered and
                    # run at least once; scheduler is idle now.
                    break
                # Scheduler went idle before all sources arrived: wait for new
                # refs, producer completion or stop_event.  Clear the event
                # only after re-checking refs_version so a ref registered in
                # the gap between run() returning and clear() is never lost.
                new_refs.clear()
                if self._refs_version != seen_version:
                    continue
                wake_task = asyncio.create_task(new_refs.wait())
                try:
                    await asyncio.wait(
                        {wake_task, producer_task, stop_wait_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not wake_task.done():
                        wake_task.cancel()
                        await asyncio.gather(wake_task, return_exceptions=True)
                if stop_event.is_set():
                    break
        finally:
            for task in (watcher_task, stop_wait_task):
                task.cancel()
            await asyncio.gather(watcher_task, stop_wait_task, return_exceptions=True)
            if producer_task is not None and not producer_task.done():
                producer_task.cancel()
                await asyncio.gather(producer_task, return_exceptions=True)

        for cate, name in sorted(self._scan_channels):
            try:
                if self.aggregator is not None:
                    self.aggregator.mark_channel_complete(cate, name)
            except Exception:
                pass

        # Base results are flushed before the (low priority) deep-probe pass so
        # a slow finalist never delays publishing what is already validated.
        if self.aggregator is not None:
            try:
                await self.aggregator.flush_once(force=True)
            except Exception:
                logger.debug("Base result flush failed", exc_info=True)
        self._update_scan_status(final=True)
        return self._scan_results

    async def _deep_probe_finalists(self):
        """Final low-priority deep probe over the run's finalists."""
        if not self._scan_results:
            return
        try:
            await deep_probe_pass(self._scan_results, logger=logger)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("Deep probe pass failed", exc_info=True)

    # ----------------------------
    # stage 4: speed test
    # ----------------------------
    async def _run_speed_test(self) -> CategoryChannelData:
        """
        Run speed test on the channel data and return the test results.
        """
        logger.info("Phase: speed testing")
        test_data = {
            category: copy.deepcopy(items)
            for category, items in self.channel_data.items()
            if category != t("content.unmatch_channel")
        }
        urls_total = get_urls_len(test_data)

        process_nested_dict(
            test_data,
            seen=set(),
            filter_host=config.speed_test_filter_host,
            ipv6_support=self.ipv6_support,
        )
        self.total = get_urls_len(test_data)

        logger.info(t("msg.total_urls_need_test_speed").format(total=urls_total, speed_total=self.total))
        status.set_phase("speed_testing", progress=0, total_urls=self.total)

        if self.total <= 0:
            self.aggregator.is_last = True
            return {}
        if self.update_progress:
            self.update_progress(
                t("msg.progress_speed_test").format(total=urls_total, speed_total=self.total),
                0,
            )

        self.start_time = time()
        self.pbar = tqdm(
            total=self.total,
            desc=t("pbar.speed_test"),
            file=sys.stdout,
            mininterval=1.0,
            miniters=1,
            dynamic_ncols=False,
        )
        try:
            result = await test_speed(
                test_data,
                ipv6=self.ipv6_support,
                callback=lambda count=1: self.pbar_update(
                    name=t("pbar.speed_test"),
                    item_name=t("pbar.url"),
                    count=count,
                ),
                on_task_complete=self.aggregator.add_item,
            )
            self.aggregator.is_last = True
            return result
        finally:
            if self.pbar:
                self.pbar.close()
                self.pbar = None

    # ----------------------------
    # stage 5: ui final notify
    # ----------------------------
    def _notify_ui_finished(self, main_start_time: float):
        if not self.run_ui:
            return

        open_service = config.open_service
        service_tip = t("msg.service_tip") if open_service else ""

        tip = (
            t("msg.service_run_success").format(service_tip=service_tip)
            if open_service and config.open_update is False
            else t("msg.update_completed").format(
                time=format_interval(time() - main_start_time),
                service_tip=service_tip,
            )
        )

        if self.update_progress:
            self.update_progress(
                tip,
                100,
                finished=True,
                url=f"{get_public_url()}" if open_service else None,
                now=self.now,
            )

    # ----------------------------
    # pipeline cleanup (idempotent)
    # ----------------------------
    async def _cleanup_pipeline(self):
        """Idempotently stop the aggregator, checkpoint state and close the store.

        Safe to call from the inner finalizer and from outer cancellation /
        exception handlers: each step is independently guarded so a failure
        (e.g. ``_save_cache`` raising) never skips closing the scan store or
        cancelling a running aggregator task.  If cleanup itself is interrupted
        (e.g. a second cancellation) the done flag is reset so the outer
        handler retries the remaining steps.
        """
        if getattr(self, "_pipeline_cleanup_done", False):
            return
        self._pipeline_cleanup_done = True
        try:
            # 1. Stop/cancel the aggregator task (always, even if stop/flush fails).
            final_result = getattr(self, "_last_final_result", None) or {}
            aggregator = self.aggregator
            if aggregator is not None:
                task = getattr(aggregator, "_task", None)
                try:
                    result = await self._stop_aggregator()
                    if isinstance(result, dict) and result:
                        final_result = result
                except BaseException:
                    # Canceled while stopping or stop() failed: fall back to
                    # the last in-memory result, then always cancel/join the
                    # background task so no aggregator work outlives the store.
                    try:
                        result = getattr(aggregator, "result", {}) or {}
                        if result:
                            final_result = result
                    except Exception:
                        pass
                    self.aggregator = None
                finally:
                    self.aggregator = None
                    task = getattr(aggregator, "_task", None) or task
                    if task is not None and not task.done():
                        task.cancel()
                        try:
                            await asyncio.gather(task, return_exceptions=True)
                        except BaseException:
                            pass

            # 2. Cache/frozen persistence are independent best-effort saves;
            # the store close below always runs in ``finally``.
            try:
                if config.open_history:
                    try:
                        self._save_cache(final_result)
                    except Exception:
                        logger.exception("Saving cache failed during cleanup")
                    try:
                        frozen.save(constants.frozen_path)
                    except Exception:
                        logger.exception("Saving frozen state failed during cleanup")
            finally:
                # 3. Always prune stale terminal rows, close the shared
                # resources and the scan store last.
                try:
                    store = self.scan_store
                    if store is not None:
                        # Keep the persistent DB bounded: drop done/failed items
                        # and closed circuit rows older than the retention
                        # window (default 30 days; never open circuits/pending).
                        store.prune(now=self.scan_clock())
                except Exception:
                    logger.debug("Pruning stale scan state failed", exc_info=True)
                try:
                    await self._close_scan_resources()
                except Exception:
                    logger.exception("Closing scanner resources failed during cleanup")
                try:
                    self._close_scan_store()
                except Exception:
                    logger.exception("Closing scan store failed during cleanup")
        except BaseException:
            self._pipeline_cleanup_done = False
            raise

    # ----------------------------
    # main flow
    # ----------------------------
    async def main(self, stop_event: asyncio.Event | None = None):
        stop_event = stop_event if stop_event is not None else self.stop_event
        if stop_event is None:
            stop_event = asyncio.Event()
        self.stop_event = stop_event
        stopped_gracefully = False
        self._pipeline_cleanup_done = False
        self._last_final_result = None
        try:
            main_start_time = time()

            self._prepare_channel_data()

            # Deep-probe memoisation is per update run; a stale entry from a
            # previous run would describe a stream that may since have changed.
            reset_deep_probe_cache()

            if not self.channel_names:
                logger.warning(t("msg.no_channel_names").format(file=config.source_file))
                self._notify_ui_finished(main_start_time)
                return

            # ---- Durable scan state (store + legacy migration) ----
            store = self._prepare_scan_store()

            # ---- Base data: template + local only (no subscribe) ----
            logger.info("Phase: merging channel sources (local / history)...")
            status.set_phase("merging")
            append_total_data(
                self.channel_items.items(),
                self.channel_data,
                subscribe_result={},  # subscribe handled per-source below
                whitelist_maps=self.whitelist_maps,
                blacklist=self.blacklist,
            )
            total_urls = get_urls_len(self.channel_data)
            logger.info("Template + local base data → %d total urls", total_urls)

            # Nested blacklist on base data (template + local)
            self._filter_nested_blacklist()
            status.set_phase("blacklisting")

            # Load + filter history cache
            cache = self._load_cache()
            self._filter_history_nested_blacklist(cache)
            if cache:
                logger.info("Loaded history cache with %d categories", len(cache))

            # Start aggregator EARLY — partial results visible immediately
            await self._start_aggregator(cache)
            logger.info("Aggregator started — partial results available via service endpoints")

            # Publish previously completed results before rescanning resumes.
            if store is not None:
                try:
                    merged = apply_bootstrap(
                        self.aggregator,
                        store,
                        now=self.scan_clock(),
                        stale_grace_seconds=float(
                            self._scan_cfg("scan_stale_grace_seconds", 86400.0)
                        ),
                    )
                    if merged:
                        logger.info("Bootstrapped %d stored scan result(s) into the output", merged)
                except Exception:
                    logger.debug("Bootstrap of stored scan results failed", exc_info=True)

            # EPG fetch (no subscribe — handled per-source below)
            if config.open_method.get("epg"):
                status.set_phase("fetching_epg")
                self.epg_result = await self._fetch_epg(self.channel_names)
                self.tasks = []
            self._write_epg_files_if_needed()

            # ---- Subscribe entries (fetched/streamed into the scheduler) ----
            subscribe_entries: list = []
            self._subscribe_whitelist_entries = []
            if config.open_method.get("subscribe"):
                whitelist_entries, default_entries = get_subscribe_entries(constants.subscribe_path)
                disabled_count = count_disabled_urls(constants.subscribe_path)

                seen = set()
                for e in (whitelist_entries + default_entries):
                    url = e['url'] if isinstance(e, dict) else e
                    if url in seen:
                        continue
                    seen.add(url)
                    subscribe_entries.append(e)
                self._subscribe_whitelist_entries = list(whitelist_entries)

                logger.info(
                    t("msg.subscribe_urls_whitelist_total").format(
                        default_count=len(default_entries),
                        whitelist_count=len(whitelist_entries),
                        disabled_count=disabled_count,
                        total=len(subscribe_entries),
                    ),
                )

            # ---- Speed test / finalize ----
            try:
                if config.open_speed_test:
                    clear_cache()
                    await self._scan_pipeline(subscribe_entries, stop_event)
                else:
                    # No probing: push template/local items straight through so
                    # they appear in the output even without speed test data.
                    for cate, channels in self.channel_data.items():
                        for name, info_list in channels.items():
                            for info in info_list:
                                self.aggregator.add_item(cate, name, info, is_last=False, is_valid=False)
                    self.aggregator.is_last = True

            finally:
                if stop_event.is_set():
                    stopped_gracefully = True
                logger.info("Phase: finalizing (saving cache/frozen state)")
                status.set_phase("finalizing", progress=95)
                if self.aggregator:
                    try:
                        await self.aggregator.flush_once(force=True)
                    except Exception:
                        logger.debug("final re-sort flush failed", exc_info=True)
                # Low-priority deep probe runs only after base results have
                # already been written, so it can never delay them.
                try:
                    if config.open_speed_test and not stopped_gracefully:
                        await self._deep_probe_finalists()
                        if self.aggregator:
                            try:
                                await self.aggregator.flush_once(force=True)
                            except Exception:
                                logger.debug("post deep-probe flush failed", exc_info=True)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.debug("Deep probe finalist pass failed", exc_info=True)
                await self._cleanup_pipeline()

            total_elapsed = time() - main_start_time
            if stopped_gracefully:
                logger.warning("Update pipeline stopped early after %.1fs (state checkpointed)", total_elapsed)
                status.set_phase("complete", progress=100)
            else:
                logger.info(
                    t("msg.update_completed").format(
                        time=format_interval(total_elapsed),
                        service_tip="",
                    ),
                )
                status.set_complete()
            logger.info(
                "Update pipeline finished in %.1fs — total urls tested: %d",
                total_elapsed,
                status.get().get("tested_urls", 0),
            )
            self._notify_ui_finished(main_start_time)

        except asyncio.exceptions.CancelledError:
            logger.warning(t("msg.update_cancelled"))
            await self._cleanup_pipeline()
            status.set_error("update cancelled")
            logger.debug("CancelledError after cleanup; propagating")
            raise
        except Exception:
            logger.exception("Update pipeline crashed with unhandled exception")
            await self._cleanup_pipeline()
            status.set_error("unhandled pipeline exception")

    # ----------------------------
    # lifecycle control
    # ----------------------------
    async def start(self, callback=None, stop_event: asyncio.Event | None = None):
        def default_callback(*args, **kwargs):
            pass

        _orig = callback or default_callback

        def _progress_cb(*args, **kwargs):
            if args and isinstance(args[1], int):
                status.set_progress(args[1])
            _orig(*args, **kwargs)

        self.update_progress = _progress_cb
        self.run_ui = True if callback else False

        if not config.open_update:
            if self.run_ui:
                self.update_progress(t("msg.update_disabled"), 0, finished=True)
            return

        if self.run_ui:
            self.update_progress(t("msg.check_ipv6_support"), 0)

        self.ipv6_support = config.ipv6_support or check_ipv6_support()
        logger.debug("IPv6 support: %s", self.ipv6_support)

        if stop_event is not None:
            self.stop_event = stop_event

        if not os.getenv("GITHUB_ACTIONS") and (config.update_interval or config.update_times):
            logger.info("Starting scheduler (interval=%s, times=%s)", config.update_interval, config.update_times)
            await self.scheduler(stop_event or asyncio.Event())
        elif config.update_startup:
            logger.info("Starting one-shot update pipeline")
            await self.main(stop_event)

    def stop(self):
        for task in self.tasks:
            task.cancel()
        self.tasks = []

        if self.pbar:
            self.pbar.close()
            self.pbar = None

        if self.stop_event:
            self.stop_event.set()

    async def scheduler(self, stop_event: asyncio.Event):
        self.stop_event = stop_event
        tz = pytz.timezone(config.time_zone)
        mode = config.update_mode
        update_times = parse_times(config.update_times)

        try:
            self.now = datetime.datetime.now(tz)
            if config.update_startup:
                logger.info("Running initial update on startup")
                status.reset()
                await self.main(stop_event)
                if stop_event.is_set():
                    return

            while not stop_event.is_set():
                self.now = datetime.datetime.now(tz)
                logger.debug("Scheduler tick at %s", self.now.strftime("%Y-%m-%d %H:%M:%S"))

                if mode == "time" and update_times:
                    candidates = []
                    for h, m in update_times:
                        candidate = self.now.replace(hour=h, minute=m, second=0, microsecond=0)
                        if candidate <= self.now:
                            candidate = candidate + datetime.timedelta(days=1)
                        candidates.append(candidate)

                    next_time = min(candidates)
                    wait_seconds = (next_time - self.now).total_seconds()
                    logger.info(t("msg.schedule_update_time").format(time=next_time.strftime("%Y-%m-%d %H:%M:%S")))
                    logger.debug("Sleeping %.0f seconds until next scheduled update", wait_seconds)

                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=wait_seconds)
                        if stop_event.is_set():
                            break
                    except asyncio.TimeoutError:
                        self.now = datetime.datetime.now(tz)
                        logger.info("Scheduled time reached — starting update")
                        status.reset()
                        await self.main(stop_event)
                        if stop_event.is_set():
                            break
                else:
                    next_time = self.now + datetime.timedelta(hours=config.update_interval)
                    logger.info(t("msg.schedule_update_time").format(time=next_time.strftime("%Y-%m-%d %H:%M:%S")))
                    logger.debug("Sleeping %.1f hours until next interval update", config.update_interval)

                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=config.update_interval * 3600)
                    except asyncio.TimeoutError:
                        self.now = datetime.datetime.now(tz)
                        logger.info("Interval reached — starting update")
                        status.reset()
                        await self.main(stop_event)
                        if stop_event.is_set():
                            break

        except asyncio.CancelledError:
            logger.warning(t("msg.schedule_cancelled"))


if __name__ == "__main__":
    info = get_version_info()
    logger.info(
        t("msg.version_info").format(name=info["name"], version=info["version"], build_time=info["build_time"]),
    )
    logger.debug("Config: log_level=%s, open_update=%s, open_speed_test=%s, open_service=%s",
                 logging.getLevelName(config.log_level), config.open_update, config.open_speed_test, config.open_service)
    if not config.open_update:
        logger.warning(t("msg.update_disabled"))
    else:
        from utils.scan.lifecycle import run_with_graceful_shutdown

        def _run(loop):
            update_source = UpdateSource()

            async def _main(controller):
                # A SIGTERM/SIGINT sets the controller's stop event; the
                # pipeline releases leases, checkpoints and returns cleanly.
                return await update_source.start(stop_event=controller.stop_event)

            loop.run_until_complete(run_with_graceful_shutdown(_main))

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            _run(loop)
        finally:
            loop.close()
