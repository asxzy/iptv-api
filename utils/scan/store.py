"""Durable SQLite state store for the scanner subsystem.

The store keeps three kinds of durable state:

* ``scan_items``   -- one row per scan unit (URL + headers fingerprint), with its
  lease, retry and last-known-good result.
* ``scope_health`` -- circuit-breaker state per ``(scope, key)`` pair.
* ``sources``      -- subscribe/local source health and yield accounting.

Design notes
------------
* One connection per store, ``check_same_thread=False``, guarded by a
  ``threading.RLock``.  Every mutating operation runs inside an explicit
  ``BEGIN IMMEDIATE`` transaction, so two claimers (threads *or* processes on the
  same file) can never receive the same item.
* ``PRAGMA journal_mode=WAL`` + ``busy_timeout`` + ``synchronous=NORMAL``.
* All time comes from an injectable ``clock`` callable; every method accepts an
  explicit ``now=`` override so tests never need to sleep.
* Lease bookkeeping: a claim records ``leased_from_state`` so an expired or
  cancelled lease can be restored *exactly* to where it came from.  ``attempts``
  is only incremented by a terminal transition (``complete_item`` /
  ``mark_failed``), never by a claim, so a crashed worker does not penalise the
  item.
* A corrupt database file is moved aside to ``<path>.corrupt.<timestamp>`` (with
  its ``-wal``/``-shm`` siblings) and a fresh database is created.
"""
from __future__ import annotations

import gzip
import json
import os
import pickle
import sqlite3
import threading
import time
from contextlib import contextmanager
from enum import Enum
from typing import Any, Callable, Iterator

from utils.scan.contracts import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    ITEM_LEASED,
    ITEM_PENDING,
    SOURCE_ACTIVE,
    SOURCE_QUARANTINED,
    ScanItem,
    ScopeHealth,
    SourceHealth,
)
from utils.scan.priority import normalize_url, unit_key

SCHEMA_VERSION = "1"


class UnsupportedSchemaError(RuntimeError):
    """Raised when a database was written by a newer store schema version."""


# Column definitions used to bring an older valid database up to date in
# place (``ALTER TABLE ... ADD COLUMN``).  Primary-key columns are omitted
# because they always exist on a table that predates the migration; SQLite
# cannot add a PRIMARY KEY column with ALTER TABLE.
_ITEM_MIGRATION_COLUMNS = (
    ("headers_json", "TEXT"),
    ("host", "TEXT"),
    ("source", "TEXT"),
    ("state", "TEXT NOT NULL DEFAULT 'pending'"),
    ("attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("failures", "INTEGER NOT NULL DEFAULT 0"),
    ("last_error_class", "TEXT"),
    ("next_retry_at", "REAL"),
    ("lease_owner", "TEXT"),
    ("lease_expires_at", "REAL"),
    ("leased_from_state", "TEXT"),
    ("result_json", "TEXT"),
    ("result_at", "REAL"),
    ("created_at", "REAL NOT NULL DEFAULT 0"),
    ("updated_at", "REAL NOT NULL DEFAULT 0"),
)

_SCOPE_MIGRATION_COLUMNS = (
    ("state", "TEXT NOT NULL DEFAULT 'closed'"),
    ("failures", "INTEGER NOT NULL DEFAULT 0"),
    ("open_until", "REAL"),
    ("last_error_class", "TEXT"),
    ("half_open_owner", "TEXT"),
    ("half_open_until", "REAL"),
    ("updated_at", "REAL NOT NULL DEFAULT 0"),
)

_SOURCE_MIGRATION_COLUMNS = (
    ("state", "TEXT NOT NULL DEFAULT 'active'"),
    ("failures", "INTEGER NOT NULL DEFAULT 0"),
    ("quarantined_until", "REAL"),
    ("last_error_class", "TEXT"),
    ("yield_success", "INTEGER NOT NULL DEFAULT 0"),
    ("yield_total", "INTEGER NOT NULL DEFAULT 0"),
    ("updated_at", "REAL NOT NULL DEFAULT 0"),
)

_ITEM_STATES = (ITEM_PENDING, ITEM_LEASED, ITEM_DONE, ITEM_FAILED)

_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS scan_items (
        unit_key TEXT PRIMARY KEY,
        url TEXT NOT NULL,
        headers_json TEXT,
        host TEXT,
        source TEXT,
        state TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        failures INTEGER NOT NULL DEFAULT 0,
        last_error_class TEXT,
        next_retry_at REAL,
        lease_owner TEXT,
        lease_expires_at REAL,
        leased_from_state TEXT,
        result_json TEXT,
        result_at REAL,
        created_at REAL NOT NULL DEFAULT 0,
        updated_at REAL NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS scope_health (
        scope TEXT NOT NULL,
        key TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'closed',
        failures INTEGER NOT NULL DEFAULT 0,
        open_until REAL,
        last_error_class TEXT,
        half_open_owner TEXT,
        half_open_until REAL,
        updated_at REAL NOT NULL DEFAULT 0,
        PRIMARY KEY (scope, key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS half_open_slots (
        scope TEXT NOT NULL,
        key TEXT NOT NULL,
        owner TEXT NOT NULL,
        expires_at REAL NOT NULL,
        PRIMARY KEY (scope, key, owner)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS sources (
        source TEXT PRIMARY KEY,
        state TEXT NOT NULL DEFAULT 'active',
        failures INTEGER NOT NULL DEFAULT 0,
        quarantined_until REAL,
        last_error_class TEXT,
        yield_success INTEGER NOT NULL DEFAULT 0,
        yield_total INTEGER NOT NULL DEFAULT 0,
        updated_at REAL NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT
    )
    """,
)

_INDEXES = (
    """
    CREATE INDEX IF NOT EXISTS idx_scan_items_due
        ON scan_items (state, next_retry_at)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_scan_items_lease
        ON scan_items (state, lease_expires_at)
    """,
)

_ITEM_COLUMNS = (
    "unit_key, url, headers_json, host, source, state, attempts, failures, "
    "last_error_class, next_retry_at, lease_owner, lease_expires_at, "
    "leased_from_state, result_json, result_at, created_at, updated_at"
)

_SCOPE_COLUMNS = (
    "scope, key, state, failures, open_until, last_error_class, "
    "half_open_owner, half_open_until, updated_at"
)

_SOURCE_COLUMNS = (
    "source, state, failures, quarantined_until, last_error_class, "
    "yield_success, yield_total, updated_at"
)

# A row is claimable when it is pending/failed and due, or done and its TTL
# revalidation time has arrived.
_DUE_WHERE = """
    (
        state = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= ?)
    ) OR (
        state = 'failed' AND (next_retry_at IS NULL OR next_retry_at <= ?)
    ) OR (
        state = 'done' AND next_retry_at IS NOT NULL AND next_retry_at <= ?
    )
"""


def _value(value: Any) -> Any:
    """Unwrap enums so callers may pass ``ErrorClass.X`` / ``Scope.Y``."""
    if isinstance(value, Enum):
        return value.value
    return value


def _dumps(data: Any) -> str | None:
    if data is None:
        return None
    return json.dumps(data, ensure_ascii=False)


def _loads(raw: Any) -> Any:
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


class _SchemaVersion(str):
    """String that may also be read as ``store.schema_version()``."""

    def __call__(self) -> str:
        return str(self)


class ScanStateStore:
    """Durable, thread-safe scan state store."""

    def __init__(
        self,
        db_path: str,
        *,
        clock: Callable[[], float] = time.time,
        lease_seconds: float = 60.0,
    ) -> None:
        self.db_path = str(db_path)
        self._clock = clock
        self.lease_seconds = float(lease_seconds)
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._tx_depth = 0
        self.recovered_from_corrupt = False
        self.quarantined_path: str | None = None

        try:
            self._open_and_init()
        except sqlite3.DatabaseError:
            if not self._database_is_corrupt():
                # A schema problem on a valid database is a bug/unsupported
                # layout, not corruption: never quarantine valid data.
                raise
            self._quarantine_corrupt()
            self._open_and_init()

    def _database_is_corrupt(self) -> bool:
        """Best-effort integrity check used to distinguish corruption from a
        schema/operational error on a valid database."""
        try:
            conn = sqlite3.connect(self.db_path, timeout=1.0)
        except sqlite3.Error:
            return True
        try:
            row = conn.execute("PRAGMA quick_check").fetchone()
            return row is None or str(row[0]).strip().lower() != "ok"
        except sqlite3.DatabaseError:
            return True
        finally:
            try:
                conn.close()
            except sqlite3.Error:
                pass

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _open_and_init(self) -> None:
        db_dir = os.path.dirname(self.db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        # isolation_level=None: autocommit mode, so transaction boundaries are
        # exactly the explicit BEGIN IMMEDIATE / COMMIT issued below.
        conn = sqlite3.connect(
            self.db_path, timeout=30.0, check_same_thread=False, isolation_level=None
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("BEGIN IMMEDIATE")
            try:
                self._migrate_or_create(conn)
            except BaseException:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            else:
                conn.execute("COMMIT")
        except BaseException:
            conn.close()
            raise
        self._conn = conn
        self._tx_depth = 0

    @staticmethod
    def _existing_tables(conn: sqlite3.Connection) -> set[str]:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
        return {str(row[0]) for row in rows}

    @staticmethod
    def _existing_columns(conn: sqlite3.Connection, table: str) -> set[str]:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {str(row[1]) for row in rows}

    def _migrate_or_create(self, conn: sqlite3.Connection) -> None:
        """Create a fresh schema, migrate an older one, or reject a newer one.

        * A newer ``schema_version`` raises :class:`UnsupportedSchemaError`
          without touching (or quarantining) the database.
        * A fresh database (no tables) gets the current schema.
        * An older valid database keeps its rows and has missing tables /
          columns added in place before indexes are created.
        """
        tables = self._existing_tables(conn)
        if "meta" in tables:
            row = conn.execute(
                "SELECT value FROM meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is not None and row[0] is not None:
                try:
                    existing_version = int(str(row[0]).strip())
                except (TypeError, ValueError):
                    existing_version = None
                if existing_version is not None:
                    try:
                        current_version = int(SCHEMA_VERSION)
                    except ValueError:  # pragma: no cover - constant
                        current_version = 1
                    if existing_version > current_version:
                        raise UnsupportedSchemaError(
                            f"scan state database {self.db_path!r} has schema_version "
                            f"{existing_version}, newer than supported {current_version}"
                        )

        # Create any missing tables, add columns an older version of an
        # existing table was missing, then create indexes (which depend on the
        # migrated columns existing).
        for statement in _SCHEMA:
            conn.execute(statement)
        self._add_missing_columns(conn, "scan_items", _ITEM_MIGRATION_COLUMNS)
        self._add_missing_columns(conn, "scope_health", _SCOPE_MIGRATION_COLUMNS)
        self._add_missing_columns(conn, "sources", _SOURCE_MIGRATION_COLUMNS)
        for statement in _INDEXES:
            conn.execute(statement)
        conn.execute(
            "INSERT INTO meta (key, value) VALUES ('schema_version', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value "
            "WHERE meta.value IS NOT excluded.value",
            (SCHEMA_VERSION,),
        )

    def _add_missing_columns(
        self, conn: sqlite3.Connection, table: str, columns: tuple[tuple[str, str], ...]
    ) -> None:
        if table not in self._existing_tables(conn):
            return
        present = self._existing_columns(conn, table)
        for name, definition in columns:
            if name in present:
                continue
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")

    def _quarantine_corrupt(self) -> None:
        """Move a corrupt DB (and its -wal/-shm siblings) out of the way."""
        self.close()
        suffix = f".corrupt.{int(self._clock() * 1000)}"
        target = self.db_path + suffix
        counter = 0
        while os.path.exists(target):
            counter += 1
            target = f"{self.db_path}{suffix}.{counter}"

        # SQLite removes/rewrites the -wal and -shm siblings during the failed
        # open, so snapshot them next to the corrupt main file rather than
        # assuming they still exist on disk.
        self.recovered_from_corrupt = os.path.exists(self.db_path)
        self.quarantined_path = target if self.recovered_from_corrupt else None
        for source, suffix in (
            (self.db_path, ""),
            (self.db_path + "-wal", "-wal"),
            (self.db_path + "-shm", "-shm"),
        ):
            if not os.path.exists(source):
                continue
            destination = target + suffix
            try:
                os.replace(source, destination)
            except OSError:
                try:
                    os.unlink(source)
                except OSError:
                    pass

    def close(self) -> None:
        """Close the underlying connection.  Safe to call more than once."""
        with self._lock:
            conn, self._conn = self._conn, None
            self._tx_depth = 0
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    def __enter__(self) -> "ScanStateStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @property
    def schema_version(self) -> str | None:
        value = self.meta_get("schema_version")
        return None if value is None else _SchemaVersion(value)

    def _now(self, now: float | None) -> float:
        return float(self._clock() if now is None else now)

    def _lease(self, lease_seconds: float | None) -> float:
        return self.lease_seconds if lease_seconds is None else float(lease_seconds)

    def _connection(self) -> sqlite3.Connection:
        conn = self._conn
        if conn is None:
            raise RuntimeError("ScanStateStore is closed")
        return conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialise writers and run everything in one ``BEGIN IMMEDIATE``.

        Re-entrant: nested use joins the outer transaction.
        """
        with self._lock:
            conn = self._connection()
            if self._tx_depth:
                self._tx_depth += 1
                try:
                    yield conn
                finally:
                    self._tx_depth -= 1
                return
            conn.execute("BEGIN IMMEDIATE")
            self._tx_depth = 1
            try:
                yield conn
            except BaseException:
                self._tx_depth = 0
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                raise
            else:
                self._tx_depth = 0
                conn.commit()

    def _read(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            conn = self._connection()
            return conn.execute(sql, params).fetchall()

    def _one(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        rows = self._read(sql, params)
        return rows[0] if rows else None

    # ------------------------------------------------------------------
    # meta
    # ------------------------------------------------------------------

    def meta_get(self, key: str) -> str | None:
        row = self._one("SELECT value FROM meta WHERE key = ?", (key,))
        return None if row is None else row[0]

    def meta_set(self, key: str, value: str) -> None:
        with self._transaction() as conn:
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, str(value)),
            )

    # ------------------------------------------------------------------
    # Items
    # ------------------------------------------------------------------

    @staticmethod
    def _item_from_row(row: sqlite3.Row) -> ScanItem:
        return ScanItem(
            unit_key=row["unit_key"],
            url=row["url"],
            headers=_loads(row["headers_json"]),
            host=row["host"],
            source=row["source"],
            state=row["state"],
            attempts=int(row["attempts"] or 0),
            failures=int(row["failures"] or 0),
            last_error_class=row["last_error_class"],
            next_retry_at=row["next_retry_at"],
            lease_owner=row["lease_owner"],
            lease_expires_at=row["lease_expires_at"],
            result=_loads(row["result_json"]),
            result_at=row["result_at"],
            created_at=float(row["created_at"] or 0.0),
            updated_at=float(row["updated_at"] or 0.0),
        )

    def upsert_item(self, item: ScanItem) -> None:
        """Insert a new item, or refresh metadata of an existing one.

        Existing scan progress (state, attempts, failures, result, retry and
        lease fields) is always preserved: re-seeding the item list on restart
        must never throw away what the previous run learned.
        """
        now = self._now(None)
        created_at = float(item.created_at or now)
        inserted_updated_at = float(item.updated_at or now)
        state = _value(item.state) or ITEM_PENDING
        with self._transaction() as conn:
            conn.execute(
                f"""
                INSERT INTO scan_items ({_ITEM_COLUMNS})
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(unit_key) DO UPDATE SET
                    url = excluded.url,
                    headers_json = excluded.headers_json,
                    host = excluded.host,
                    source = excluded.source,
                    updated_at = ?
                """,
                (
                    item.unit_key,
                    item.url,
                    _dumps(item.headers),
                    item.host,
                    item.source,
                    state,
                    int(item.attempts or 0),
                    int(item.failures or 0),
                    _value(item.last_error_class),
                    item.next_retry_at,
                    item.lease_owner,
                    item.lease_expires_at,
                    None,
                    _dumps(item.result),
                    item.result_at,
                    created_at,
                    inserted_updated_at,
                    now,
                ),
            )

    def get_item(self, unit_key: str) -> ScanItem | None:
        row = self._one(
            f"SELECT {_ITEM_COLUMNS} FROM scan_items WHERE unit_key = ?", (unit_key,)
        )
        return None if row is None else self._item_from_row(row)

    def list_items(self, state: str | None = None) -> list[ScanItem]:
        state = _value(state)
        if state is None:
            rows = self._read(f"SELECT {_ITEM_COLUMNS} FROM scan_items ORDER BY unit_key")
        else:
            rows = self._read(
                f"SELECT {_ITEM_COLUMNS} FROM scan_items WHERE state = ? ORDER BY unit_key",
                (state,),
            )
        return [self._item_from_row(row) for row in rows]

    def claim_due(
        self,
        owner: str,
        *,
        now: float | None = None,
        limit: int = 1,
        lease_seconds: float | None = None,
    ) -> list[ScanItem]:
        """Atomically lease up to ``limit`` due items for ``owner``."""
        at = self._now(now)
        ttl = self._lease(lease_seconds)
        if limit is None or int(limit) <= 0:
            return []
        limit = int(limit)
        with self._transaction() as conn:
            self._requeue_expired_leases(conn, at)
            rows = conn.execute(
                f"""
                SELECT {_ITEM_COLUMNS} FROM scan_items
                WHERE {_DUE_WHERE}
                ORDER BY (next_retry_at IS NOT NULL), next_retry_at, unit_key
                LIMIT ?
                """,
                (at, at, at, limit),
            ).fetchall()
            claimed: list[ScanItem] = []
            for row in rows:
                previous = row["state"]
                conn.execute(
                    """
                    UPDATE scan_items
                    SET state = ?, lease_owner = ?, lease_expires_at = ?,
                        leased_from_state = ?, updated_at = ?
                    WHERE unit_key = ?
                    """,
                    (ITEM_LEASED, owner, at + ttl, previous, at, row["unit_key"]),
                )
                item = self._item_from_row(row)
                item.state = ITEM_LEASED
                item.lease_owner = owner
                item.lease_expires_at = at + ttl
                item.updated_at = at
                claimed.append(item)
        return claimed

    def _requeue_expired_leases(self, conn: sqlite3.Connection, at: float) -> int:
        cursor = conn.execute(
            """
            UPDATE scan_items
            SET state = COALESCE(leased_from_state, ?),
                lease_owner = NULL,
                lease_expires_at = NULL,
                leased_from_state = NULL
            WHERE state = ? AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?
            """,
            (ITEM_PENDING, ITEM_LEASED, at),
        )
        return int(cursor.rowcount or 0)

    def requeue_expired_leases(self, now: float | None = None) -> int:
        """Restore expired leases to their pre-lease state.

        Attempts, failures, results and ``next_retry_at`` are left untouched, so
        a worker that died mid-probe costs the item nothing but wall-clock time.
        ``updated_at`` is deliberately preserved: the last real progress is what
        pruning and reporting care about.
        """
        at = self._now(now)
        with self._transaction() as conn:
            return self._requeue_expired_leases(conn, at)

    def renew_lease(
        self,
        unit_key: str,
        owner: str,
        *,
        now: float | None = None,
        lease_seconds: float | None = None,
    ) -> bool:
        at = self._now(now)
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET lease_expires_at = ?, updated_at = ?
                WHERE unit_key = ? AND state = ? AND lease_owner = ?
                """,
                (at + self._lease(lease_seconds), at, unit_key, ITEM_LEASED, owner),
            )
            return bool(cursor.rowcount)

    def complete_item(
        self,
        unit_key: str,
        owner: str,
        result: dict,
        *,
        now: float | None = None,
        ttl_seconds: float = 0.0,
    ) -> bool:
        at = self._now(now)
        ttl = float(ttl_seconds or 0.0)
        # With no TTL a completed item is immediately due for revalidation
        # (``next_retry_at = completed_at``) rather than silently never due.
        next_retry_at = at + ttl if ttl > 0 else at
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET state = ?,
                    attempts = attempts + 1,
                    failures = 0,
                    last_error_class = NULL,
                    next_retry_at = ?,
                    result_json = ?,
                    result_at = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    leased_from_state = NULL,
                    updated_at = ?
                WHERE unit_key = ? AND state = ? AND lease_owner = ?
                """,
                (
                    ITEM_DONE,
                    next_retry_at,
                    _dumps(result),
                    at,
                    at,
                    unit_key,
                    ITEM_LEASED,
                    owner,
                ),
            )
            return bool(cursor.rowcount)

    def mark_failed(
        self,
        unit_key: str,
        owner: str,
        error_class: str,
        next_retry_at: float,
        *,
        now: float | None = None,
    ) -> bool:
        """Fail a leased item, keeping its last-known-good result intact."""
        at = self._now(now)
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET state = ?,
                    attempts = attempts + 1,
                    failures = failures + 1,
                    last_error_class = ?,
                    next_retry_at = ?,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    leased_from_state = NULL,
                    updated_at = ?
                WHERE unit_key = ? AND state = ? AND lease_owner = ?
                """,
                (
                    ITEM_FAILED,
                    _value(error_class),
                    next_retry_at,
                    at,
                    unit_key,
                    ITEM_LEASED,
                    owner,
                ),
            )
            return bool(cursor.rowcount)

    def release_lease(
        self,
        unit_key: str,
        owner: str,
        *,
        now: float | None = None,
    ) -> bool:
        """Drop a lease without penalising the item (cancellation/interrupt)."""
        at = self._now(now)
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET state = COALESCE(leased_from_state, ?),
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    leased_from_state = NULL,
                    updated_at = ?
                WHERE unit_key = ? AND state = ? AND lease_owner = ?
                """,
                (ITEM_PENDING, at, unit_key, ITEM_LEASED, owner),
            )
            return bool(cursor.rowcount)

    def reset_item(self, unit_key: str, *, now: float | None = None) -> bool:
        """Force an item back to pending (scheduler-driven revalidation)."""
        at = self._now(now)
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET state = ?, next_retry_at = NULL, lease_owner = NULL,
                    lease_expires_at = NULL, leased_from_state = NULL,
                    updated_at = ?
                WHERE unit_key = ?
                """,
                (ITEM_PENDING, at, unit_key),
            )
            return bool(cursor.rowcount)

    def delete_item(self, unit_key: str) -> bool:
        with self._transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM scan_items WHERE unit_key = ?", (unit_key,)
            )
            return bool(cursor.rowcount)

    def update_result(
        self, unit_key: str, result: dict, *, now: float | None = None
    ) -> bool:
        """Replace an item's stored result payload without touching its state.

        Used to annotate a completed unit's result (e.g. with newly joined
        channel refs) for fan-out/re-announcement while keeping attempts,
        result_at and freshness metadata unchanged.
        """
        at = self._now(now)
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_items
                SET result_json = ?, updated_at = ?
                WHERE unit_key = ?
                """,
                (_dumps(result), at, unit_key),
            )
            return bool(cursor.rowcount)

    # ------------------------------------------------------------------
    # Scope health / circuits
    # ------------------------------------------------------------------

    @staticmethod
    def _scope_from_row(row: sqlite3.Row) -> ScopeHealth:
        return ScopeHealth(
            scope=row["scope"],
            key=row["key"],
            state=row["state"],
            failures=int(row["failures"] or 0),
            open_until=row["open_until"],
            last_error_class=row["last_error_class"],
            half_open_owner=row["half_open_owner"],
            half_open_until=row["half_open_until"],
            updated_at=float(row["updated_at"] or 0.0),
        )

    def get_scope_health(self, scope: str, key: str) -> ScopeHealth | None:
        row = self._one(
            f"SELECT {_SCOPE_COLUMNS} FROM scope_health WHERE scope = ? AND key = ?",
            (_value(scope), key),
        )
        return None if row is None else self._scope_from_row(row)

    def save_scope_health(self, health: ScopeHealth) -> None:
        now = self._now(health.updated_at or None)
        with self._transaction() as conn:
            conn.execute(
                f"""
                INSERT INTO scope_health ({_SCOPE_COLUMNS})
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(scope, key) DO UPDATE SET
                    state = excluded.state,
                    failures = excluded.failures,
                    open_until = excluded.open_until,
                    last_error_class = excluded.last_error_class,
                    half_open_owner = excluded.half_open_owner,
                    half_open_until = excluded.half_open_until,
                    updated_at = excluded.updated_at
                """,
                (
                    _value(health.scope),
                    health.key,
                    _value(health.state),
                    int(health.failures or 0),
                    health.open_until,
                    _value(health.last_error_class),
                    health.half_open_owner,
                    health.half_open_until,
                    float(health.updated_at or now),
                ),
            )

    def list_scope_health(
        self, scope: str | None = None, state: str | None = None
    ) -> list[ScopeHealth]:
        clauses: list[str] = []
        params: list[Any] = []
        scope = _value(scope)
        state = _value(state)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        if state is not None:
            clauses.append("state = ?")
            params.append(state)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self._read(
            f"SELECT {_SCOPE_COLUMNS} FROM scope_health{where} ORDER BY scope, key",
            tuple(params),
        )
        return [self._scope_from_row(row) for row in rows]

    def acquire_half_open(
        self,
        scope: str,
        key: str,
        owner: str,
        *,
        now: float | None = None,
        lease_seconds: float | None = None,
        limit: int = 1,
    ) -> bool:
        """Claim a half-open probe slot for ``(scope, key)``.

        A circuit is eligible when it is ``open`` and its cooldown has elapsed,
        or when it is already ``half_open`` with a free slot.  Up to ``limit``
        live owners may hold slots for one key at the same time.  ``closed`` /
        missing circuits return ``False``: the caller should probe normally.
        Expired slots are reclaimed in the same transaction.
        """
        at = self._now(now)
        until = at + self._lease(lease_seconds)
        scope_v, key_v = _value(scope), _value(key)
        try:
            limit_v = int(limit)
        except (TypeError, ValueError):
            limit_v = 1
        if limit_v < 1:
            limit_v = 1
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT state, open_until FROM scope_health "
                "WHERE scope = ? AND key = ?",
                (scope_v, key_v),
            ).fetchone()
            if row is None:
                return False
            state = row["state"]
            if state == CIRCUIT_OPEN:
                open_until = row["open_until"]
                # An open circuit without a deadline is treated as
                # cooldown-elapsed (eligible for a half-open trial), matching
                # the scheduler's gate in ``_check_circuits``.
                if open_until is not None and open_until > at:
                    return False
                # Cooldown elapsed: promote to half-open for this trial.
                conn.execute(
                    """
                    UPDATE scope_health
                    SET state = ?, updated_at = ?
                    WHERE scope = ? AND key = ?
                    """,
                    (CIRCUIT_HALF_OPEN, at, scope_v, key_v),
                )
            elif state != CIRCUIT_HALF_OPEN:
                return False

            # Drop expired trial slots, then enforce the live owner count.
            conn.execute(
                "DELETE FROM half_open_slots "
                "WHERE scope = ? AND key = ? AND expires_at <= ?",
                (scope_v, key_v, at),
            )
            count = conn.execute(
                "SELECT COUNT(*) FROM half_open_slots WHERE scope = ? AND key = ?",
                (scope_v, key_v),
            ).fetchone()[0]
            if count >= limit_v:
                return False
            conn.execute(
                """
                INSERT INTO half_open_slots (scope, key, owner, expires_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(scope, key, owner) DO UPDATE SET
                    expires_at = excluded.expires_at
                """,
                (scope_v, key_v, owner, until),
            )
            conn.execute(
                """
                UPDATE scope_health
                SET state = ?, half_open_owner = ?, half_open_until = ?, updated_at = ?
                WHERE scope = ? AND key = ?
                """,
                (CIRCUIT_HALF_OPEN, owner, until, at, scope_v, key_v),
            )
            return True

    def release_half_open(
        self,
        scope: str,
        key: str,
        owner: str,
        *,
        now: float | None = None,
    ) -> bool:
        """Release a half-open slot held by ``owner`` (e.g. probe cancelled).

        The circuit state is left as ``half_open``.  When no live slot remains,
        ``half_open_owner``/``half_open_until`` are cleared so the next probe
        can claim a slot immediately.
        """
        at = self._now(now)
        scope_v, key_v = _value(scope), _value(key)
        with self._transaction() as conn:
            cursor = conn.execute(
                "DELETE FROM half_open_slots "
                "WHERE scope = ? AND key = ? AND owner = ?",
                (scope_v, key_v, owner),
            )
            deleted = bool(cursor.rowcount)
            conn.execute(
                "DELETE FROM half_open_slots "
                "WHERE scope = ? AND key = ? AND expires_at <= ?",
                (scope_v, key_v, at),
            )
            remaining = conn.execute(
                "SELECT COUNT(*), MAX(expires_at) FROM half_open_slots "
                "WHERE scope = ? AND key = ?",
                (scope_v, key_v),
            ).fetchone()
            count = remaining[0] or 0
            if count == 0:
                conn.execute(
                    """
                    UPDATE scope_health
                    SET half_open_owner = NULL, half_open_until = NULL, updated_at = ?
                    WHERE scope = ? AND key = ? AND state = ?
                    """,
                    (at, scope_v, key_v, CIRCUIT_HALF_OPEN),
                )
            else:
                # Keep the legacy single-owner fields pointing at a live slot.
                next_owner = conn.execute(
                    "SELECT owner FROM half_open_slots "
                    "WHERE scope = ? AND key = ? ORDER BY expires_at DESC LIMIT 1",
                    (scope_v, key_v),
                ).fetchone()[0]
                conn.execute(
                    """
                    UPDATE scope_health
                    SET half_open_owner = ?, half_open_until = ?, updated_at = ?
                    WHERE scope = ? AND key = ? AND state = ?
                    """,
                    (next_owner, remaining[1], at, scope_v, key_v, CIRCUIT_HALF_OPEN),
                )
            return deleted

    def open_circuit(
        self,
        scope: str,
        key: str,
        *,
        open_until: float,
        error_class: str | None = None,
        now: float | None = None,
    ) -> None:
        at = self._now(now)
        scope_v = _value(scope)
        with self._transaction() as conn:
            conn.execute(
                "DELETE FROM half_open_slots WHERE scope = ? AND key = ?",
                (scope_v, key),
            )
            conn.execute(
                """
                INSERT INTO scope_health
                    (scope, key, state, failures, open_until, last_error_class,
                     half_open_owner, half_open_until, updated_at)
                VALUES (?, ?, ?, 1, ?, ?, NULL, NULL, ?)
                ON CONFLICT(scope, key) DO UPDATE SET
                    state = excluded.state,
                    failures = scope_health.failures + 1,
                    open_until = excluded.open_until,
                    last_error_class = excluded.last_error_class,
                    half_open_owner = NULL,
                    half_open_until = NULL,
                    updated_at = excluded.updated_at
                """,
                (
                    scope_v,
                    key,
                    CIRCUIT_OPEN,
                    open_until,
                    _value(error_class),
                    at,
                ),
            )

    def close_circuit(self, scope: str, key: str, *, now: float | None = None) -> None:
        at = self._now(now)
        scope_v = _value(scope)
        with self._transaction() as conn:
            conn.execute(
                "DELETE FROM half_open_slots WHERE scope = ? AND key = ?",
                (scope_v, key),
            )
            conn.execute(
                """
                INSERT INTO scope_health
                    (scope, key, state, failures, open_until, last_error_class,
                     half_open_owner, half_open_until, updated_at)
                VALUES (?, ?, ?, 0, NULL, NULL, NULL, NULL, ?)
                ON CONFLICT(scope, key) DO UPDATE SET
                    state = excluded.state,
                    failures = 0,
                    open_until = NULL,
                    last_error_class = NULL,
                    half_open_owner = NULL,
                    half_open_until = NULL,
                    updated_at = excluded.updated_at
                """,
                (scope_v, key, CIRCUIT_CLOSED, at),
            )

    def record_scope_failure(
        self,
        scope: str,
        key: str,
        error_class: str,
        next_probe_at: float,
        now: float | None = None,
    ) -> None:
        """Open the circuit until ``next_probe_at`` (convenience wrapper)."""
        self.open_circuit(
            scope,
            key,
            open_until=next_probe_at,
            error_class=error_class,
            now=now,
        )

    # ------------------------------------------------------------------
    # Sources
    # ------------------------------------------------------------------

    @staticmethod
    def _source_from_row(row: sqlite3.Row) -> SourceHealth:
        return SourceHealth(
            source=row["source"],
            state=row["state"],
            failures=int(row["failures"] or 0),
            quarantined_until=row["quarantined_until"],
            last_error_class=row["last_error_class"],
            yield_success=int(row["yield_success"] or 0),
            yield_total=int(row["yield_total"] or 0),
            updated_at=float(row["updated_at"] or 0.0),
        )

    def get_source(self, source: str) -> SourceHealth | None:
        row = self._one(
            f"SELECT {_SOURCE_COLUMNS} FROM sources WHERE source = ?", (source,)
        )
        return None if row is None else self._source_from_row(row)

    def save_source(self, health: SourceHealth) -> None:
        now = self._now(health.updated_at or None)
        with self._transaction() as conn:
            conn.execute(
                f"""
                INSERT INTO sources ({_SOURCE_COLUMNS})
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source) DO UPDATE SET
                    state = excluded.state,
                    failures = excluded.failures,
                    quarantined_until = excluded.quarantined_until,
                    last_error_class = excluded.last_error_class,
                    yield_success = excluded.yield_success,
                    yield_total = excluded.yield_total,
                    updated_at = excluded.updated_at
                """,
                (
                    health.source,
                    _value(health.state),
                    int(health.failures or 0),
                    health.quarantined_until,
                    _value(health.last_error_class),
                    int(health.yield_success or 0),
                    int(health.yield_total or 0),
                    float(health.updated_at or now),
                ),
            )

    def list_sources(self, state: str | None = None) -> list[SourceHealth]:
        state = _value(state)
        if state is None:
            rows = self._read(f"SELECT {_SOURCE_COLUMNS} FROM sources ORDER BY source")
        else:
            rows = self._read(
                f"SELECT {_SOURCE_COLUMNS} FROM sources WHERE state = ? ORDER BY source",
                (state,),
            )
        return [self._source_from_row(row) for row in rows]

    def record_source_success(
        self, source: str, *, now: float | None = None
    ) -> SourceHealth:
        """Count a successful fetch attempt and clear any quarantine."""
        at = self._now(now)
        with self._transaction() as conn:
            conn.execute(
                """
                INSERT INTO sources
                    (source, state, failures, quarantined_until, last_error_class,
                     yield_success, yield_total, updated_at)
                VALUES (?, ?, 0, NULL, NULL, 1, 1, ?)
                ON CONFLICT(source) DO UPDATE SET
                    state = excluded.state,
                    failures = 0,
                    quarantined_until = NULL,
                    last_error_class = NULL,
                    yield_success = sources.yield_success + 1,
                    yield_total = sources.yield_total + 1,
                    updated_at = excluded.updated_at
                """,
                (source, SOURCE_ACTIVE, at),
            )
        return self.get_source(source)

    def record_source_failure(
        self,
        source: str,
        error_class: str,
        *,
        quarantined_until: float | None = None,
        now: float | None = None,
    ) -> SourceHealth:
        """Count a failed fetch attempt.

        ``yield_total`` counts attempts (successes and failures); ``yield_success``
        counts only successes, so yield is ``yield_success / yield_total``.
        """
        at = self._now(now)
        error_class = _value(error_class)
        state = SOURCE_QUARANTINED if quarantined_until is not None else SOURCE_ACTIVE
        with self._transaction() as conn:
            conn.execute(
                """
                INSERT INTO sources
                    (source, state, failures, quarantined_until, last_error_class,
                     yield_success, yield_total, updated_at)
                VALUES (?, ?, 1, ?, ?, 0, 1, ?)
                ON CONFLICT(source) DO UPDATE SET
                    state = CASE
                        WHEN excluded.quarantined_until IS NOT NULL
                        THEN excluded.state ELSE sources.state
                    END,
                    failures = sources.failures + 1,
                    quarantined_until = COALESCE(
                        excluded.quarantined_until, sources.quarantined_until
                    ),
                    last_error_class = excluded.last_error_class,
                    yield_total = sources.yield_total + 1,
                    updated_at = excluded.updated_at
                """,
                (source, state, quarantined_until, error_class, at),
            )
        return self.get_source(source)

    # ------------------------------------------------------------------
    # Legacy frozen import
    # ------------------------------------------------------------------

    def import_frozen(self, path: str, *, now: float | None = None) -> int:
        """Import legacy ``frozen.gz`` entries as failed, not-yet-scanned items.

        Missing or unreadable files return ``0`` and never raise.  Existing items
        are left completely untouched, so a successful result from a newer run
        can never be clobbered by stale legacy state.
        """
        if not path or not os.path.exists(path):
            return 0
        try:
            with gzip.open(path, "rb") as handle:
                data = pickle.load(handle)
        except Exception:
            return 0
        if not isinstance(data, dict):
            return 0

        at = self._now(now)
        imported = 0
        with self._transaction() as conn:
            for url, meta in data.items():
                if not isinstance(url, str) or not url:
                    continue
                if not isinstance(meta, dict):
                    continue
                try:
                    bad_count = int(meta.get("bad_count") or 0)
                except (TypeError, ValueError):
                    bad_count = 0
                frozen_until = meta.get("frozen_until")
                try:
                    frozen_until = float(frozen_until) if frozen_until is not None else None
                except (TypeError, ValueError):
                    frozen_until = None

                in_future = frozen_until is not None and frozen_until > at
                if not in_future and bad_count <= 0:
                    continue

                last_bad = meta.get("last_bad")
                try:
                    last_bad = float(last_bad) if last_bad else at
                except (TypeError, ValueError):
                    last_bad = at
                if last_bad > at:
                    last_bad = at

                # Normalize the legacy raw URL key the same way the scheduler
                # builds ScanUnits so imported failures match future probes.
                normalized = normalize_url(url)
                if not normalized:
                    continue
                computed_key = unit_key(url)

                cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO scan_items
                        (unit_key, url, headers_json, host, source, state, attempts,
                         failures, last_error_class, next_retry_at, lease_owner,
                         lease_expires_at, leased_from_state, result_json,
                         result_at, created_at, updated_at)
                    VALUES (?, ?, NULL, NULL, NULL, ?, 0, ?, ?, ?, NULL, NULL, NULL,
                            NULL, NULL, ?, ?)
                    """,
                    (
                        computed_key,
                        normalized,
                        ITEM_FAILED,
                        bad_count,
                        "unknown",
                        frozen_until if in_future else at,
                        last_bad,
                        last_bad,
                    ),
                )
                imported += int(cursor.rowcount or 0)
        return imported

    # ------------------------------------------------------------------
    # Stats / pruning
    # ------------------------------------------------------------------

    def snapshot_stats(self, *, now: float | None = None) -> dict:
        """JSON-serialisable summary of store state."""
        at = self._now(now)
        with self._lock:
            self._connection()
            counts = {state: 0 for state in _ITEM_STATES}
            total = 0
            for row in self._read(
                "SELECT state, COUNT(*) FROM scan_items GROUP BY state"
            ):
                total += int(row[1])
                if row[0] in counts:
                    counts[row[0]] = int(row[1])

            retrying = self._one(
                "SELECT COUNT(*) FROM scan_items "
                "WHERE state IN (?, ?) AND next_retry_at IS NOT NULL AND next_retry_at > ?",
                (ITEM_PENDING, ITEM_FAILED, at),
            )[0]

            errors_by_class = {
                row[0]: int(row[1])
                for row in self._read(
                    "SELECT last_error_class, COUNT(*) FROM scan_items "
                    "WHERE last_error_class IS NOT NULL GROUP BY last_error_class "
                    "ORDER BY last_error_class"
                )
            }

            open_circuits: dict[str, list[str]] = {}
            half_open_circuits: dict[str, list[str]] = {}
            for row in self._read(
                "SELECT scope, key, state FROM scope_health "
                "WHERE state IN (?, ?) ORDER BY scope, key",
                (CIRCUIT_OPEN, CIRCUIT_HALF_OPEN),
            ):
                bucket = open_circuits if row["state"] == CIRCUIT_OPEN else half_open_circuits
                bucket.setdefault(row["scope"], []).append(row["key"])

            quarantined_sources = int(
                self._one(
                    "SELECT COUNT(*) FROM sources WHERE state = ? "
                    "AND (quarantined_until IS NULL OR quarantined_until > ?)",
                    (SOURCE_QUARANTINED, at),
                )[0]
            )

            row = self._one(
                "SELECT MIN(next_retry_at) FROM scan_items "
                "WHERE next_retry_at IS NOT NULL AND next_retry_at > ?",
                (at,),
            )
            next_retry_at = None if row is None or row[0] is None else float(row[0])

        return {
            "total": total,
            "pending": counts[ITEM_PENDING],
            "leased": counts[ITEM_LEASED],
            "done": counts[ITEM_DONE],
            "failed": counts[ITEM_FAILED],
            "retrying": int(retrying),
            "errors_by_class": errors_by_class,
            "open_circuits": open_circuits,
            "half_open_circuits": half_open_circuits,
            "quarantined_sources": quarantined_sources,
            "next_retry_at": next_retry_at,
        }

    def prune(self, *, now: float | None = None, max_age_seconds: float = 30 * 86400) -> int:
        """Drop stale terminal items and stale closed circuit rows.

        Removes ``done``/``failed`` items whose ``updated_at`` is older than the
        cutoff, plus ``closed`` scope health rows older than the cutoff.  Open /
        half-open circuits, pending items and sources are never pruned.  Returns
        the total number of deleted rows.
        """
        at = self._now(now)
        cutoff = at - float(max_age_seconds)
        with self._transaction() as conn:
            items = conn.execute(
                "DELETE FROM scan_items "
                "WHERE state IN (?, ?) AND updated_at < ?",
                (ITEM_DONE, ITEM_FAILED, cutoff),
            )
            scopes = conn.execute(
                "DELETE FROM scope_health WHERE state = ? AND updated_at < ?",
                (CIRCUIT_CLOSED, cutoff),
            )
            return int(items.rowcount or 0) + int(scopes.rowcount or 0)


__all__ = ["ScanStateStore", "SCHEMA_VERSION", "UnsupportedSchemaError"]
