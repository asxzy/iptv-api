"""Tests for scanner observability in the processing status file and /update-status."""

import json
import os
import sqlite3
import sys
import time

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

import utils.processing_status as ps
from utils.scan.contracts import (
    CIRCUIT_HALF_OPEN,
    ITEM_DONE,
    ITEM_FAILED,
    SOURCE_QUARANTINED,
    ScanItem,
    ScopeHealth,
    SourceHealth,
)
from utils.scan.store import ScanStateStore

SCAN_KEYS = (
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

FLAT_SCAN_KEYS = (
    "scan_pending",
    "scan_failed",
    "scan_quarantined_sources",
    "scan_next_retry_at",
)


def _populated_store(db_path, now=1000.0):
    """Create a populated store on disk and close it."""
    st = ScanStateStore(str(db_path), clock=lambda: now, lease_seconds=30.0)
    try:
        st.upsert_item(ScanItem(unit_key="p1", url="http://u/p1"))
        st.upsert_item(
            ScanItem(unit_key="p2", url="http://u/p2", next_retry_at=now + 100)
        )
        st.upsert_item(
            ScanItem(
                unit_key="d1",
                url="http://u/d1",
                state=ITEM_DONE,
                next_retry_at=now + 500,
            )
        )
        st.upsert_item(
            ScanItem(
                unit_key="f1",
                url="http://u/f1",
                state=ITEM_FAILED,
                last_error_class="connect_timeout",
                next_retry_at=now + 50,
            )
        )
        st.upsert_item(
            ScanItem(
                unit_key="f2",
                url="http://u/f2",
                state=ITEM_FAILED,
                last_error_class="connect_timeout",
                next_retry_at=now + 60,
            )
        )
        st.upsert_item(
            ScanItem(
                unit_key="f3",
                url="http://u/f3",
                state=ITEM_FAILED,
                last_error_class="http_auth",
                next_retry_at=now + 70,
            )
        )
        st.upsert_item(ScanItem(unit_key="l1", url="http://u/l1"))
        # Claim the only due item (l1, next_retry_at NULL) so it becomes leased.
        st.claim_due("worker", now=now, limit=1)

        st.open_circuit("host", "b.example", open_until=now + 10, now=now)
        st.open_circuit("host", "a.example", open_until=now + 10, now=now)
        st.open_circuit("url", "http://x/1", open_until=now + 10, now=now)
        st.save_scope_health(
            ScopeHealth(
                scope="host",
                key="half.example",
                state=CIRCUIT_HALF_OPEN,
                half_open_owner="worker",
                half_open_until=now + 10,
                updated_at=now,
            )
        )
        st.record_source_failure("q1", "http_auth", quarantined_until=now + 100, now=now)
        st.save_source(
            SourceHealth(source="q2", state=SOURCE_QUARANTINED, quarantined_until=None)
        )
        st.record_source_success("ok", now=now)
    finally:
        st.close()


# ---------------------------------------------------------------------------
# processing_status snapshot + setters + persistence
# ---------------------------------------------------------------------------


def test_default_snapshot_has_scan_and_flat_aliases():
    snap = ps.status.get()
    json.dumps(snap)
    assert "scan" in snap
    scan = snap["scan"]
    assert set(scan) == set(SCAN_KEYS)
    assert scan["pending"] == scan["leased"] == scan["done"] == scan["failed"] == 0
    assert scan["retrying"] == scan["total"] == 0
    assert scan["errors_by_class"] == {}
    assert scan["open_circuits"] == {}
    assert scan["half_open_circuits"] == {}
    assert scan["quarantined_sources"] == 0
    assert scan["next_retry_at"] is None
    for key in FLAT_SCAN_KEYS:
        assert key in snap
    assert snap["scan_pending"] == 0
    assert snap["scan_failed"] == 0
    assert snap["scan_quarantined_sources"] == 0
    assert snap["scan_next_retry_at"] is None
    # Existing fields untouched.
    assert snap["phase"] == "idle"
    assert snap["progress"] == 0
    assert snap["is_processing"] is False
    assert snap["errors"] == []
    assert snap["total_urls"] == 0


def test_update_scan_stats_merges_and_persists(tmp_path, monkeypatch):
    status_file = tmp_path / "processing_status.json"
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    ps.status.reset()
    stats = {
        "total": 7,
        "pending": 2,
        "leased": 1,
        "done": 1,
        "failed": 3,
        "retrying": 4,
        "errors_by_class": {"connect_timeout": 2, "http_auth": 1},
        "open_circuits": {"host": ["a.example", "b.example"]},
        "half_open_circuits": {"host": ["half.example"]},
        "quarantined_sources": 2,
        "next_retry_at": 1050.0,
    }
    ps.status.update_scan_stats(stats)
    snap = ps.status.get()
    assert snap["scan"]["pending"] == 2
    assert snap["scan"]["errors_by_class"] == {"connect_timeout": 2, "http_auth": 1}
    assert snap["scan"]["next_retry_at"] == 1050.0
    assert snap["scan_pending"] == 2
    assert snap["scan_failed"] == 3
    assert snap["scan_quarantined_sources"] == 2
    assert snap["scan_next_retry_at"] == 1050.0
    on_disk = ps.read_status_file(str(status_file))
    assert on_disk["scan"]["pending"] == 2
    assert on_disk["scan_quarantined_sources"] == 2
    assert on_disk["scan_failed"] == 3
    # A partial update merges rather than wiping unrelated fields.
    ps.status.update_scan_stats({"pending": 1, "next_retry_at": None})
    snap2 = ps.status.get()
    assert snap2["scan"]["pending"] == 1
    assert snap2["scan"]["failed"] == 3
    assert snap2["scan"]["next_retry_at"] is None
    assert snap2["scan_pending"] == 1
    # reset clears scan stats but keeps the keys.
    ps.status.reset()
    snap3 = ps.status.get()
    assert set(snap3["scan"]) == set(SCAN_KEYS)
    assert snap3["scan"]["pending"] == 0
    assert snap3["scan"]["errors_by_class"] == {}
    assert snap3["scan_next_retry_at"] is None


def test_get_scan_status_from_populated_store(tmp_path):
    db_path = tmp_path / "state.db"
    _populated_store(db_path)
    now = 1000.0
    stats = ps.get_scan_status(str(db_path), now=now)
    json.dumps(stats)
    assert set(stats) == set(SCAN_KEYS)
    assert stats["total"] == 7
    assert stats["pending"] == 2
    assert stats["leased"] == 1
    assert stats["done"] == 1
    assert stats["failed"] == 3
    assert stats["retrying"] == 4
    assert stats["errors_by_class"] == {"connect_timeout": 2, "http_auth": 1}
    assert stats["open_circuits"] == {
        "host": ["a.example", "b.example"],
        "url": ["http://x/1"],
    }
    assert stats["half_open_circuits"] == {"host": ["half.example"]}
    assert stats["quarantined_sources"] == 2
    assert stats["next_retry_at"] == now + 50
    # Reading does not mutate the store.
    st = ScanStateStore(str(db_path), clock=lambda: now, lease_seconds=30.0)
    try:
        assert st.snapshot_stats(now=now) == stats
    finally:
        st.close()


def test_get_scan_status_missing_db_returns_safe_empty(tmp_path):
    db_path = tmp_path / "missing" / "state.db"
    stats = ps.get_scan_status(str(db_path))
    assert set(stats) == set(SCAN_KEYS)
    assert stats["total"] == 0
    assert stats["pending"] == 0
    assert stats["errors_by_class"] == {}
    assert stats["open_circuits"] == {}
    assert stats["next_retry_at"] is None
    assert not db_path.exists()
    assert not db_path.parent.exists()


def test_get_scan_status_corrupt_db_returns_safe_empty(tmp_path):
    db_path = tmp_path / "state.db"
    db_path.write_bytes(b"not a sqlite database at all" * 100)
    before = sorted(os.listdir(tmp_path))
    stats = ps.get_scan_status(str(db_path))
    assert set(stats) == set(SCAN_KEYS)
    assert stats["total"] == 0
    assert stats["next_retry_at"] is None
    # Read-only probing must not quarantine/replace the corrupt file.
    assert sorted(os.listdir(tmp_path)) == before


def test_get_scan_status_locked_db_returns_safe_quickly(tmp_path):
    db_path = tmp_path / "state.db"
    _populated_store(db_path)
    # Switch to rollback journal so an EXCLUSIVE lock blocks readers too.
    conn0 = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        conn0.execute("PRAGMA journal_mode=DELETE")
    finally:
        conn0.close()
    locker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0.2)
    try:
        locker.execute("BEGIN EXCLUSIVE")
        started = time.monotonic()
        stats = ps.get_scan_status(str(db_path), now=1000.0)
        elapsed = time.monotonic() - started
        locker.execute("ROLLBACK")
    finally:
        locker.close()
    assert set(stats) == set(SCAN_KEYS)
    assert stats["total"] == 0
    assert stats["pending"] == 0
    assert stats["next_retry_at"] is None
    assert elapsed < 2.0


def test_set_scan_stats_from_store_updates_singleton(tmp_path, monkeypatch):
    status_file = tmp_path / "processing_status.json"
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    ps.status.reset()
    db_path = tmp_path / "state.db"
    _populated_store(db_path)
    ps.status.set_scan_stats_from_store(str(db_path), now=1000.0)
    snap = ps.status.get()
    assert snap["scan"]["pending"] == 2
    assert snap["scan_quarantined_sources"] == 2
    assert snap["scan_next_retry_at"] == 1050.0
    assert ps.read_status_file(str(status_file))["scan"]["failed"] == 3
    ps.status.reset()


# ---------------------------------------------------------------------------
# /update-status Flask route
# ---------------------------------------------------------------------------


@pytest.fixture
def flask_app():
    from service.app import app

    app.config["TESTING"] = True
    old_db = app.config.pop("SCAN_STATE_DB_PATH", None)
    yield app
    app.config.pop("SCAN_STATE_DB_PATH", None)
    if old_db is not None:
        app.config["SCAN_STATE_DB_PATH"] = old_db
    ps.status.reset()


def test_update_status_route_reflects_store(tmp_path, monkeypatch, flask_app):
    status_file = tmp_path / "processing_status.json"
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    ps.status.reset()
    db_path = tmp_path / "state.db"
    now = time.time()
    _populated_store(db_path, now=now)
    flask_app.config["SCAN_STATE_DB_PATH"] = str(db_path)

    with flask_app.test_client() as client:
        resp = client.get("/update-status")
    assert resp.status_code == 200
    data = resp.get_json()
    # Existing keys preserved.
    for key in (
        "phase",
        "progress",
        "current_category",
        "current_name",
        "current_url",
        "total_items",
        "completed_items",
        "total_urls",
        "tested_urls",
        "errors",
        "elapsed_seconds",
        "phase_elapsed_seconds",
        "is_processing",
    ):
        assert key in data
    scan = data["scan"]
    assert set(scan) == set(SCAN_KEYS)
    assert scan["total"] == 7
    assert scan["pending"] == 2
    assert scan["leased"] == 1
    assert scan["done"] == 1
    assert scan["failed"] == 3
    assert scan["retrying"] == 4
    assert scan["errors_by_class"] == {"connect_timeout": 2, "http_auth": 1}
    assert scan["open_circuits"] == {
        "host": ["a.example", "b.example"],
        "url": ["http://x/1"],
    }
    assert scan["half_open_circuits"] == {"host": ["half.example"]}
    assert scan["quarantined_sources"] == 2
    assert scan["next_retry_at"] == pytest.approx(now + 50)
    for key in FLAT_SCAN_KEYS:
        assert key in data
    assert data["scan_pending"] == 2
    assert data["scan_failed"] == 3
    assert data["scan_quarantined_sources"] == 2
    assert data["scan_next_retry_at"] == pytest.approx(now + 50)


def test_update_status_route_missing_db_is_safe(tmp_path, monkeypatch, flask_app):
    status_file = tmp_path / "processing_status.json"
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    ps.status.reset()
    flask_app.config["SCAN_STATE_DB_PATH"] = str(tmp_path / "nope.db")
    with flask_app.test_client() as client:
        resp = client.get("/update-status")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["scan"]["total"] == 0
    assert data["scan"]["pending"] == 0
    assert data["scan_quarantined_sources"] == 0
    assert data["scan_next_retry_at"] is None
    assert data["phase"] == "idle"


def test_update_status_route_locked_db_is_safe_quickly(tmp_path, monkeypatch, flask_app):
    status_file = tmp_path / "processing_status.json"
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    ps.status.reset()
    db_path = tmp_path / "state.db"
    _populated_store(db_path)
    conn0 = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        conn0.execute("PRAGMA journal_mode=DELETE")
    finally:
        conn0.close()
    flask_app.config["SCAN_STATE_DB_PATH"] = str(db_path)
    locker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0.2)
    try:
        locker.execute("BEGIN EXCLUSIVE")
        started = time.monotonic()
        with flask_app.test_client() as client:
            resp = client.get("/update-status")
        elapsed = time.monotonic() - started
        locker.execute("ROLLBACK")
    finally:
        locker.close()
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["scan"]["total"] == 0
    assert data["scan_pending"] == 0
    assert elapsed < 2.0


def test_update_status_route_serves_old_status_file_without_scan(
    tmp_path, monkeypatch, flask_app
):
    status_file = tmp_path / "processing_status.json"
    old = {
        "phase": "speed_testing",
        "progress": 42,
        "current_category": "cctv",
        "current_name": "CCTV-1",
        "current_url": "http://example/1",
        "total_items": 10,
        "completed_items": 4,
        "total_urls": 100,
        "tested_urls": 30,
        "errors": ["some error"],
        "elapsed_seconds": 12.3,
        "phase_elapsed_seconds": 4.5,
        "is_processing": True,
    }
    status_file.write_text(json.dumps(old))
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    flask_app.config["SCAN_STATE_DB_PATH"] = str(tmp_path / "missing.db")
    with flask_app.test_client() as client:
        resp = client.get("/update-status")
    assert resp.status_code == 200
    data = resp.get_json()
    for key, value in old.items():
        assert data[key] == value
    assert "scan" in data
    assert data["scan"]["pending"] == 0
    assert data["scan_pending"] == 0
    assert data["scan_next_retry_at"] is None


def test_update_status_route_keeps_file_scan_when_store_missing(
    tmp_path, monkeypatch, flask_app
):
    status_file = tmp_path / "processing_status.json"
    file_scan = dict(ps.empty_scan_stats())
    file_scan.update(pending=9, failed=4, quarantined_sources=3, next_retry_at=1234.5)
    payload = ps.status.get()
    payload["scan"] = file_scan
    payload["phase"] = "fetching_subscribe"
    status_file.write_text(json.dumps(payload))
    monkeypatch.setattr(ps, "_STATUS_FILE", str(status_file))
    flask_app.config["SCAN_STATE_DB_PATH"] = str(tmp_path / "missing.db")
    with flask_app.test_client() as client:
        resp = client.get("/update-status")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["phase"] == "fetching_subscribe"
    assert data["scan"]["pending"] == 9
    assert data["scan"]["failed"] == 4
    assert data["scan_quarantined_sources"] == 3
    assert data["scan_next_retry_at"] == 1234.5
    assert data["scan_pending"] == 9
