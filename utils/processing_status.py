"""
Processing status tracker — module-level singleton.

Provides a shared, thread-safe view of the current update pipeline phase
so that the Flask web routes and the result-file writer can show real-time
progress to clients.

The status is also persisted to a JSON file so that it's visible across
process boundaries (e.g. the pipeline running as a background process
while gunicorn serves the web routes in a different process).

Usage from any module::

    from utils.processing_status import status
    status.set_phase("speed_testing", progress=45, current="CCTV-1,http://...")
    status.set_error("subscribe source X failed")
    p = status.get()  # dict snapshot (same-process, in-memory)

For cross-process reads use read_status_file()::

    from utils.processing_status import read_status_file
    data = read_status_file() or {"is_processing": False}

Scanner observability
---------------------
Snapshots also carry a ``scan`` dict (counts by state/error, open and
half-open circuits, quarantined sources, next retry ETA) plus a few flat
scalar aliases (``scan_pending``, ``scan_failed``,
``scan_quarantined_sources``, ``scan_next_retry_at``).  The full breakdown
lives in ``scan``; the aliases are conveniences for existing scalar-style
consumers.

* ``status.update_scan_stats(stats)`` merges a (partial) stats mapping into
  the singleton and persists it with the rest of the status file.
* ``read_scan_snapshot(db_path)`` reads the durable scanner store read-only
  (short busy timeout) and returns ``None`` when the store is missing,
  corrupt or locked; it never creates or mutates the database.
* ``get_scan_status(db_path)`` always returns a safe, JSON-serialisable stats
  dict (zeroed/empty defaults when the store is unavailable).
"""

import json
import os
import sqlite3
import threading
import urllib.parse
from time import time
from typing import Optional

from utils.scan.contracts import (
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_LEASED,
    ITEM_PENDING,
    SOURCE_QUARANTINED,
)

# Path for cross-process JSON persistence (relative to project root).
_STATUS_FILE = os.path.join("output", "data", "processing_status.json")

# Default location of the durable scanner store (overridable via config).
DEFAULT_SCAN_DB_PATH = os.path.join("output", "data", "scan_state.db")

# Keys of the nested ``scan`` observability dict.
SCAN_STAT_KEYS = (
    "total",
    "pending",
    "leased",
    "done",
    "failed",
    "retrying",
    "errors_by_class",
    "open_circuits",
    "half_open_circuits",
    "quarantined_sources",
    "next_retry_at",
)

_SCAN_COUNT_KEYS = (
    "total",
    "pending",
    "leased",
    "done",
    "failed",
    "retrying",
    "quarantined_sources",
)

# Flat scalar aliases exposed alongside ``scan`` (subset of scalar counts).
SCAN_FLAT_ALIASES = (
    ("scan_pending", "pending"),
    ("scan_failed", "failed"),
    ("scan_quarantined_sources", "quarantined_sources"),
    ("scan_next_retry_at", "next_retry_at"),
)

_SCAN_READ_TIMEOUT_SECONDS = 0.2
_SCAN_BUSY_TIMEOUT_MS = 200


def empty_scan_stats() -> dict:
    """Return a fresh zeroed/empty scanner observability dict."""
    return {
        "total": 0,
        "pending": 0,
        "leased": 0,
        "done": 0,
        "failed": 0,
        "retrying": 0,
        "errors_by_class": {},
        "open_circuits": {},
        "half_open_circuits": {},
        "quarantined_sources": 0,
        "next_retry_at": None,
    }


def _as_int(value) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _as_epoch(value) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _normalize_class_counts(value) -> dict:
    if not isinstance(value, dict):
        return {}
    out = {}
    for key, count in value.items():
        if key is None:
            continue
        out[str(key)] = _as_int(count)
    return out


def _normalize_scope_map(value) -> dict:
    if not isinstance(value, dict):
        return {}
    out = {}
    for scope, keys in value.items():
        if scope is None:
            continue
        if isinstance(keys, str):
            items = [keys]
        elif isinstance(keys, (list, tuple, set)):
            items = sorted({str(k) for k in keys if k is not None})
        else:
            continue
        out[str(scope)] = items
    return out


def normalize_scan_stats(stats) -> dict:
    """Return a complete, JSON-serialisable ``scan`` dict from any input.

    Unknown keys are dropped and missing keys fall back to safe defaults so
    old/partial status files never break consumers.  Always returns a fresh
    dict (safe to mutate without affecting the caller).
    """
    out = empty_scan_stats()
    if not isinstance(stats, dict):
        return out
    for key in _SCAN_COUNT_KEYS:
        if key in stats:
            out[key] = _as_int(stats[key])
    if "errors_by_class" in stats:
        out["errors_by_class"] = _normalize_class_counts(stats["errors_by_class"])
    if "open_circuits" in stats:
        out["open_circuits"] = _normalize_scope_map(stats["open_circuits"])
    if "half_open_circuits" in stats:
        out["half_open_circuits"] = _normalize_scope_map(stats["half_open_circuits"])
    if "next_retry_at" in stats:
        out["next_retry_at"] = _as_epoch(stats["next_retry_at"])
    return out


def resolve_scan_db_path(db_path: Optional[str] = None) -> str:
    """Resolve the scanner state DB path (explicit > config > default)."""
    if db_path:
        return str(db_path)
    try:
        from utils.config import config

        configured = getattr(config, "scan_state_db_path", None)
        if configured:
            return str(configured)
    except Exception:
        pass
    return DEFAULT_SCAN_DB_PATH


def read_scan_snapshot(
    db_path: Optional[str] = None, *, now: Optional[float] = None
) -> Optional[dict]:
    """Read scanner observability directly from the durable store, read-only.

    Returns a normalized stats dict, or ``None`` when the database file does
    not exist, is corrupt, lacks the expected tables, is locked or is not
    readable for any other reason.  Never creates, migrates or mutates the
    database and never blocks for more than the short busy timeout.
    """
    path = resolve_scan_db_path(db_path)
    try:
        if not os.path.isfile(path):
            return None
        at = time() if now is None else float(now)
        # Read-only URI + short timeout: a writer holding an EXCLUSIVE lock
        # must not stall the status endpoint (ScanStateStore uses 30s and
        # would also create/migrate the schema, so we query directly).
        uri = "file:" + urllib.parse.quote(os.path.abspath(path)) + "?mode=ro"
        conn = sqlite3.connect(
            uri, uri=True, timeout=_SCAN_READ_TIMEOUT_SECONDS, check_same_thread=False
        )
    except Exception:
        return None

    try:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={int(_SCAN_BUSY_TIMEOUT_MS)}")
        conn.execute("PRAGMA query_only=ON")

        counts = {
            ITEM_PENDING: 0,
            ITEM_LEASED: 0,
            ITEM_DONE: 0,
            ITEM_FAILED: 0,
        }
        total = 0
        for row in conn.execute(
            "SELECT state, COUNT(*) FROM scan_items GROUP BY state"
        ).fetchall():
            total += int(row[1])
            if row[0] in counts:
                counts[row[0]] = int(row[1])

        retrying_row = conn.execute(
            "SELECT COUNT(*) FROM scan_items "
            "WHERE state IN (?, ?) AND next_retry_at IS NOT NULL AND next_retry_at > ?",
            (ITEM_PENDING, ITEM_FAILED, at),
        ).fetchone()
        retrying = int(retrying_row[0]) if retrying_row is not None else 0

        errors_by_class = {
            str(row[0]): int(row[1])
            for row in conn.execute(
                "SELECT last_error_class, COUNT(*) FROM scan_items "
                "WHERE last_error_class IS NOT NULL GROUP BY last_error_class "
                "ORDER BY last_error_class"
            ).fetchall()
        }

        open_circuits: dict[str, list[str]] = {}
        half_open_circuits: dict[str, list[str]] = {}
        for row in conn.execute(
            "SELECT scope, key, state FROM scope_health "
            "WHERE state IN (?, ?) ORDER BY scope, key",
            (CIRCUIT_OPEN, CIRCUIT_HALF_OPEN),
        ).fetchall():
            bucket = (
                open_circuits
                if row["state"] == CIRCUIT_OPEN
                else half_open_circuits
            )
            bucket.setdefault(str(row["scope"]), []).append(str(row["key"]))

        quarantine_row = conn.execute(
            "SELECT COUNT(*) FROM sources WHERE state = ? "
            "AND (quarantined_until IS NULL OR quarantined_until > ?)",
            (SOURCE_QUARANTINED, at),
        ).fetchone()
        quarantined_sources = (
            int(quarantine_row[0]) if quarantine_row is not None else 0
        )

        retry_row = conn.execute(
            "SELECT MIN(next_retry_at) FROM scan_items "
            "WHERE next_retry_at IS NOT NULL AND next_retry_at > ?",
            (at,),
        ).fetchone()
        next_retry_at = (
            None
            if retry_row is None or retry_row[0] is None
            else float(retry_row[0])
        )

        return normalize_scan_stats(
            {
                "total": total,
                "pending": counts[ITEM_PENDING],
                "leased": counts[ITEM_LEASED],
                "done": counts[ITEM_DONE],
                "failed": counts[ITEM_FAILED],
                "retrying": retrying,
                "errors_by_class": errors_by_class,
                "open_circuits": open_circuits,
                "half_open_circuits": half_open_circuits,
                "quarantined_sources": quarantined_sources,
                "next_retry_at": next_retry_at,
            }
        )
    except Exception:
        # Missing tables, locked/corrupt DB, permission errors: degrade safely.
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def get_scan_status(
    db_path: Optional[str] = None, *, now: Optional[float] = None
) -> dict:
    """Return scanner observability stats; safe zeroed defaults on failure."""
    snapshot = read_scan_snapshot(db_path, now=now)
    return snapshot if snapshot is not None else empty_scan_stats()


class _ProcessingStatus:
    PHASES = (
        "idle",
        "preparing",
        "fetching_subscribe",
        "fetching_epg",
        "merging",
        "blacklisting",
        "speed_testing",
        "finalizing",
        "complete",
        "error",
    )

    def __init__(self):
        self._lock = threading.Lock()
        self.reset()

    def _snapshot(self, now: float) -> dict:
        """Build a status dict from current fields (caller must hold lock)."""
        elapsed = (now - self._start_time) if self._start_time else 0.0
        phase_elapsed = (now - self._phase_start_time) if self._phase_start_time else 0.0
        scan = normalize_scan_stats(self._scan_stats)
        snapshot = {
            "phase": self._phase,
            "progress": self._progress,
            "current_category": self._current_category,
            "current_name": self._current_name,
            "current_url": self._current_url,
            "total_items": self._total_items,
            "completed_items": self._completed_items,
            "total_urls": self._total_urls,
            "tested_urls": self._tested_urls,
            "errors": list(self._errors),
            "elapsed_seconds": round(elapsed, 1),
            "phase_elapsed_seconds": round(phase_elapsed, 1),
            "is_processing": self._phase not in ("idle", "complete", "error"),
            "scan": scan,
        }
        for alias, key in SCAN_FLAT_ALIASES:
            snapshot[alias] = scan[key]
        return snapshot

    def _save_to_disk(self, snapshot: dict):
        try:
            d = os.path.dirname(_STATUS_FILE)
            os.makedirs(d, exist_ok=True)
            tmp = _STATUS_FILE + ".tmp"
            with open(tmp, "w") as f:
                json.dump(snapshot, f)
            os.replace(tmp, _STATUS_FILE)
        except Exception:
            pass  # non-critical — in-memory state is the source of truth

    def reset(self):
        with self._lock:
            self._phase: str = "idle"
            self._progress: int = 0
            self._current_category: str = ""
            self._current_name: str = ""
            self._current_url: str = ""
            self._total_items: int = 0
            self._completed_items: int = 0
            self._total_urls: int = 0
            self._tested_urls: int = 0
            self._errors: list[str] = []
            self._scan_stats: dict = empty_scan_stats()
            self._start_time: Optional[float] = None
            self._phase_start_time: Optional[float] = None
            self._save_to_disk(self._snapshot(time()))

    def set_phase(
        self,
        phase: str,
        *,
        progress: Optional[int] = None,
        current: str = "",
        total_items: Optional[int] = None,
        completed_items: Optional[int] = None,
        total_urls: Optional[int] = None,
        tested_urls: Optional[int] = None,
    ):
        with self._lock:
            assert phase in self.PHASES, f"Unknown phase: {phase!r}"
            now = time()
            if self._start_time is None:
                self._start_time = now
            self._phase = phase
            self._phase_start_time = now
            if progress is not None:
                self._progress = progress
            if current:
                self._current_url = current
            if total_items is not None:
                self._total_items = total_items
            if completed_items is not None:
                self._completed_items = completed_items
            if total_urls is not None:
                self._total_urls = total_urls
            if tested_urls is not None:
                self._tested_urls = tested_urls
            self._save_to_disk(self._snapshot(now))

    def set_current_item(self, category: str = "", name: str = "", url: str = ""):
        with self._lock:
            if category:
                self._current_category = category
            if name:
                self._current_name = name
            if url:
                self._current_url = url
            self._save_to_disk(self._snapshot(time()))

    def set_progress(self, progress: int):
        with self._lock:
            self._progress = progress
            self._save_to_disk(self._snapshot(time()))

    def inc_tested(self, n: int = 1):
        with self._lock:
            self._tested_urls += n
            self._save_to_disk(self._snapshot(time()))

    def set_error(self, msg: str):
        with self._lock:
            self._errors.append(msg)
            self._phase = "error"
            self._save_to_disk(self._snapshot(time()))

    def set_complete(self):
        with self._lock:
            self._phase = "complete"
            self._progress = 100
            self._save_to_disk(self._snapshot(time()))

    def update_scan_stats(self, stats: dict):
        """Merge scanner observability stats and persist the status file.

        ``stats`` may be a full or partial mapping using the ``scan`` keys
        (e.g. the output of ``ScanStateStore.snapshot_stats`` or
        ``get_scan_status``).  Present keys overwrite; absent keys keep their
        current value.  Any unknown key is ignored; values are normalized so
        the snapshot is always JSON-serialisable.
        """
        incoming = normalize_scan_stats(stats)
        with self._lock:
            merged = normalize_scan_stats(self._scan_stats)
            if isinstance(stats, dict):
                for key in _SCAN_COUNT_KEYS:
                    if key in stats:
                        merged[key] = incoming[key]
                for key in (
                    "errors_by_class",
                    "open_circuits",
                    "half_open_circuits",
                ):
                    if key in stats:
                        merged[key] = incoming[key]
                if "next_retry_at" in stats:
                    merged["next_retry_at"] = incoming["next_retry_at"]
            self._scan_stats = merged
            self._save_to_disk(self._snapshot(time()))

    def set_scan_stats_from_store(
        self, db_path: str | None = None, *, now: float | None = None
    ):
        """Refresh scanner stats from the durable store (safe on failure)."""
        self.update_scan_stats(get_scan_status(db_path, now=now))

    def get(self) -> dict:
        with self._lock:
            return self._snapshot(time())

    def is_processing(self) -> bool:
        return self.get()["is_processing"]

    def phase(self) -> str:
        with self._lock:
            return self._phase


def read_status_file(path: str = "") -> Optional[dict]:
    """Return the cross-process status snapshot, or None if unavailable."""
    p = path or _STATUS_FILE
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return None


status = _ProcessingStatus()
