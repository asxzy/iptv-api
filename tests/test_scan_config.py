"""Tests for scanner configuration knobs (Wave 1b).

Run with the project's working interpreter (local broken certifi shim):
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 python3 -m pytest tests/test_scan_config.py -q

The tests never touch the real ``config/config.ini`` through the global
singleton: a bare ``ConfigManager`` (``__new__``) with a temporary
``ConfigParser`` exercises the properties, so no state leaks between tests.
"""
import configparser
import os

import pytest

import utils.config as config_mod
from utils.config import ConfigManager

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_CONFIG_INI = os.path.join(_REPO_ROOT, "config", "config.ini")

SCAN_KEYS = (
    "open_scan_persist",
    "scan_state_db_path",
    "scan_lease_seconds",
    "scan_heartbeat_seconds",
    "scan_ttl_seconds",
    "scan_stale_grace_seconds",
    "scan_backoff_base",
    "scan_backoff_max",
    "scan_host_promote_after",
    "scan_ip_promote_after",
    "scan_half_open_limit",
    "scan_source_quarantine_seconds",
    "scan_exploration_quota",
    "scan_source_snapshot_ttl_seconds",
)


def make_manager(values=None):
    """ConfigManager with a throwaway ConfigParser (no file loading)."""
    manager = ConfigManager.__new__(ConfigManager)
    manager.config = configparser.ConfigParser()
    manager.config.add_section("Settings")
    for key, value in (values or {}).items():
        manager.config.set("Settings", key, str(value))
    return manager


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------

def test_defaults_with_empty_config():
    cfg = make_manager()

    assert cfg.open_scan_persist is True
    assert cfg.scan_state_db_path == "output/data/scan_state.db"
    assert cfg.scan_lease_seconds == 60
    assert cfg.scan_heartbeat_seconds == 15
    assert cfg.scan_ttl_seconds == 0, "0 means TTL skipping is disabled by default"
    assert cfg.scan_stale_grace_seconds == 86400
    assert cfg.scan_backoff_base == 60
    assert cfg.scan_backoff_max == 86400
    assert cfg.scan_host_promote_after == 2
    assert cfg.scan_ip_promote_after == 3
    assert cfg.scan_half_open_limit == 1
    assert cfg.scan_source_quarantine_seconds == 1800
    assert cfg.scan_exploration_quota == 0.1
    assert cfg.scan_source_snapshot_ttl_seconds == 1800


def test_numeric_types_are_consistent():
    cfg = make_manager()
    for value in (
        cfg.scan_lease_seconds,
        cfg.scan_heartbeat_seconds,
        cfg.scan_ttl_seconds,
        cfg.scan_stale_grace_seconds,
        cfg.scan_backoff_base,
        cfg.scan_backoff_max,
        cfg.scan_source_quarantine_seconds,
        cfg.scan_source_snapshot_ttl_seconds,
    ):
        assert isinstance(value, (int, float)), value
    assert isinstance(cfg.scan_exploration_quota, float)
    assert isinstance(cfg.scan_host_promote_after, int)
    assert isinstance(cfg.scan_ip_promote_after, int)
    assert isinstance(cfg.scan_half_open_limit, int)


# ---------------------------------------------------------------------------
# Parsing of valid values
# ---------------------------------------------------------------------------

def test_valid_values_are_parsed():
    cfg = make_manager(
        {
            "open_scan_persist": "False",
            "scan_state_db_path": "/tmp/custom.db",
            "scan_lease_seconds": "90",
            "scan_heartbeat_seconds": "30",
            "scan_ttl_seconds": "1800",
            "scan_stale_grace_seconds": "3600",
            "scan_backoff_base": "30",
            "scan_backoff_max": "7200",
            "scan_host_promote_after": "5",
            "scan_ip_promote_after": "7",
            "scan_half_open_limit": "4",
            "scan_source_quarantine_seconds": "600",
            "scan_exploration_quota": "0.25",
            "scan_source_snapshot_ttl_seconds": "900",
        }
    )

    assert cfg.open_scan_persist is False
    assert cfg.scan_state_db_path == "/tmp/custom.db"
    assert cfg.scan_lease_seconds == 90
    assert cfg.scan_heartbeat_seconds == 30
    assert cfg.scan_ttl_seconds == 1800
    assert cfg.scan_stale_grace_seconds == 3600
    assert cfg.scan_backoff_base == 30
    assert cfg.scan_backoff_max == 7200
    assert cfg.scan_host_promote_after == 5
    assert cfg.scan_ip_promote_after == 7
    assert cfg.scan_half_open_limit == 4
    assert cfg.scan_source_quarantine_seconds == 600
    assert cfg.scan_exploration_quota == 0.25
    assert cfg.scan_source_snapshot_ttl_seconds == 900


def test_float_values_accepted_for_seconds():
    cfg = make_manager(
        {
            "scan_lease_seconds": "2.5",
            "scan_heartbeat_seconds": "1.5",
            "scan_ttl_seconds": "0.5",
            "scan_stale_grace_seconds": "10.25",
            "scan_backoff_base": "0.5",
            "scan_backoff_max": "12.5",
            "scan_source_quarantine_seconds": "3.5",
            "scan_source_snapshot_ttl_seconds": "4.5",
        }
    )
    assert cfg.scan_lease_seconds == 2.5
    assert cfg.scan_heartbeat_seconds == 1.5
    assert cfg.scan_ttl_seconds == 0.5
    assert cfg.scan_stale_grace_seconds == 10.25
    assert cfg.scan_backoff_base == 0.5
    assert cfg.scan_backoff_max == 12.5
    assert cfg.scan_source_quarantine_seconds == 3.5
    assert cfg.scan_source_snapshot_ttl_seconds == 4.5


def test_open_scan_persist_accepts_common_boolean_spellings():
    for raw, expected in (
        ("true", True),
        ("TRUE", True),
        ("1", True),
        ("yes", True),
        ("on", True),
        ("false", False),
        ("0", False),
        ("no", False),
        ("off", False),
    ):
        assert make_manager({"open_scan_persist": raw}).open_scan_persist is expected


def test_invalid_boolean_falls_back_to_true():
    assert make_manager({"open_scan_persist": "maybe"}).open_scan_persist is True


# ---------------------------------------------------------------------------
# Invalid input -> fallback, never raise
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw", ["", "abc", "12s", "None", "-", "1,5"])
def test_invalid_numbers_fall_back(raw):
    cfg = make_manager(
        {
            "scan_lease_seconds": raw,
            "scan_heartbeat_seconds": raw,
            "scan_ttl_seconds": raw,
            "scan_stale_grace_seconds": raw,
            "scan_backoff_base": raw,
            "scan_backoff_max": raw,
            "scan_host_promote_after": raw,
            "scan_ip_promote_after": raw,
            "scan_half_open_limit": raw,
            "scan_source_quarantine_seconds": raw,
            "scan_exploration_quota": raw,
            "scan_source_snapshot_ttl_seconds": raw,
        }
    )
    assert cfg.scan_lease_seconds == 60
    assert cfg.scan_heartbeat_seconds == 15
    assert cfg.scan_ttl_seconds == 0
    assert cfg.scan_stale_grace_seconds == 86400
    assert cfg.scan_backoff_base == 60
    assert cfg.scan_backoff_max == 86400
    assert cfg.scan_host_promote_after == 2
    assert cfg.scan_ip_promote_after == 3
    assert cfg.scan_half_open_limit == 1
    assert cfg.scan_source_quarantine_seconds == 1800
    assert cfg.scan_exploration_quota == 0.1
    assert cfg.scan_source_snapshot_ttl_seconds == 1800


# ---------------------------------------------------------------------------
# Clamping
# ---------------------------------------------------------------------------

def test_lease_and_heartbeat_must_be_positive():
    assert make_manager({"scan_lease_seconds": "0"}).scan_lease_seconds == 60
    assert make_manager({"scan_lease_seconds": "-5"}).scan_lease_seconds == 60
    assert make_manager({"scan_heartbeat_seconds": "0"}).scan_heartbeat_seconds == 15
    assert make_manager({"scan_heartbeat_seconds": "-1"}).scan_heartbeat_seconds == 15


def test_heartbeat_never_exceeds_lease():
    cfg = make_manager({"scan_lease_seconds": "10", "scan_heartbeat_seconds": "30"})
    assert cfg.scan_heartbeat_seconds <= cfg.scan_lease_seconds


def test_ttl_zero_disables_and_negative_clamps_to_zero():
    assert make_manager({"scan_ttl_seconds": "0"}).scan_ttl_seconds == 0
    assert make_manager({"scan_ttl_seconds": "-100"}).scan_ttl_seconds == 0


def test_stale_grace_negative_clamps_to_zero():
    assert make_manager({"scan_stale_grace_seconds": "-1"}).scan_stale_grace_seconds == 0
    assert make_manager({"scan_stale_grace_seconds": "0"}).scan_stale_grace_seconds == 0


def test_backoff_values_must_be_positive():
    assert make_manager({"scan_backoff_base": "0"}).scan_backoff_base == 60
    assert make_manager({"scan_backoff_base": "-10"}).scan_backoff_base == 60
    assert make_manager({"scan_backoff_max": "0"}).scan_backoff_max == 86400
    assert make_manager({"scan_backoff_max": "-10"}).scan_backoff_max == 86400


def test_backoff_max_is_at_least_base():
    cfg = make_manager({"scan_backoff_base": "600", "scan_backoff_max": "60"})
    assert cfg.scan_backoff_max >= cfg.scan_backoff_base


def test_promote_thresholds_and_half_open_minimum():
    assert make_manager({"scan_host_promote_after": "0"}).scan_host_promote_after == 1
    assert make_manager({"scan_host_promote_after": "-3"}).scan_host_promote_after == 1
    assert make_manager({"scan_ip_promote_after": "0"}).scan_ip_promote_after == 1
    assert make_manager({"scan_ip_promote_after": "-3"}).scan_ip_promote_after == 1
    assert make_manager({"scan_half_open_limit": "0"}).scan_half_open_limit == 1
    assert make_manager({"scan_half_open_limit": "-2"}).scan_half_open_limit == 1


def test_quarantine_and_snapshot_ttl_negative_clamp_to_zero():
    assert make_manager({"scan_source_quarantine_seconds": "-1"}).scan_source_quarantine_seconds == 0
    assert make_manager({"scan_source_quarantine_seconds": "0"}).scan_source_quarantine_seconds == 0
    assert make_manager({"scan_source_snapshot_ttl_seconds": "-1"}).scan_source_snapshot_ttl_seconds == 0


def test_exploration_quota_clamped_to_unit_interval():
    assert make_manager({"scan_exploration_quota": "-0.5"}).scan_exploration_quota == 0.0
    assert make_manager({"scan_exploration_quota": "0"}).scan_exploration_quota == 0.0
    assert make_manager({"scan_exploration_quota": "1"}).scan_exploration_quota == 1.0
    assert make_manager({"scan_exploration_quota": "1.5"}).scan_exploration_quota == 1.0
    assert make_manager({"scan_exploration_quota": "2"}).scan_exploration_quota == 1.0


def test_state_db_path_blank_falls_back_and_whitespace_stripped():
    assert make_manager({"scan_state_db_path": "   "}).scan_state_db_path == "output/data/scan_state.db"
    assert make_manager({"scan_state_db_path": ""}).scan_state_db_path == "output/data/scan_state.db"
    assert make_manager({"scan_state_db_path": "  /tmp/a.db  "}).scan_state_db_path == "/tmp/a.db"


# ---------------------------------------------------------------------------
# Environment overrides
# ---------------------------------------------------------------------------

def test_env_override_uses_config_keys(monkeypatch):
    manager = make_manager({key: "0" for key in SCAN_KEYS})
    monkeypatch.setenv("scan_lease_seconds", "45")
    monkeypatch.setenv("SCAN_TTL_SECONDS", "120")
    monkeypatch.setenv("SETTINGS_SCAN_HALF_OPEN_LIMIT", "3")

    manager.override_config_with_env()

    assert manager.scan_lease_seconds == 45
    assert manager.scan_ttl_seconds == 120
    assert manager.scan_half_open_limit == 3


def test_env_override_prefers_lowercase_key(monkeypatch):
    manager = make_manager({"scan_backoff_base": "60"})
    monkeypatch.setenv("scan_backoff_base", "90")
    monkeypatch.setenv("SCAN_BACKOFF_BASE", "120")

    manager.override_config_with_env()
    assert manager.scan_backoff_base == 90


# ---------------------------------------------------------------------------
# config/config.ini ships the keys with matching defaults
# ---------------------------------------------------------------------------

def read_config_ini():
    parser = configparser.ConfigParser()
    parser.read(_CONFIG_INI, encoding="utf-8")
    return parser


def test_config_ini_has_all_scan_keys():
    parser = read_config_ini()
    assert parser.has_section("Settings")
    for key in SCAN_KEYS:
        assert parser.has_option("Settings", key), f"missing {key} in config/config.ini"


def test_config_ini_defaults_match_property_fallbacks():
    parser = read_config_ini()
    section = parser["Settings"]
    cfg = make_manager()

    assert section.getboolean("open_scan_persist") is cfg.open_scan_persist
    assert section.get("scan_state_db_path").strip() == cfg.scan_state_db_path
    assert section.getfloat("scan_lease_seconds") == cfg.scan_lease_seconds
    assert section.getfloat("scan_heartbeat_seconds") == cfg.scan_heartbeat_seconds
    assert section.getfloat("scan_ttl_seconds") == cfg.scan_ttl_seconds
    assert section.getfloat("scan_stale_grace_seconds") == cfg.scan_stale_grace_seconds
    assert section.getfloat("scan_backoff_base") == cfg.scan_backoff_base
    assert section.getfloat("scan_backoff_max") == cfg.scan_backoff_max
    assert section.getint("scan_host_promote_after") == cfg.scan_host_promote_after
    assert section.getint("scan_ip_promote_after") == cfg.scan_ip_promote_after
    assert section.getint("scan_half_open_limit") == cfg.scan_half_open_limit
    assert section.getfloat("scan_source_quarantine_seconds") == cfg.scan_source_quarantine_seconds
    assert section.getfloat("scan_exploration_quota") == cfg.scan_exploration_quota
    assert section.getfloat("scan_source_snapshot_ttl_seconds") == cfg.scan_source_snapshot_ttl_seconds


def test_config_ini_still_loads_with_existing_manager():
    manager = make_manager()
    manager.config = configparser.ConfigParser()
    manager.config.read(_CONFIG_INI, encoding="utf-8")
    # Existing settings keep working and the new properties read the shipped values.
    assert manager.open_update is True
    assert manager.scan_lease_seconds == 60
    assert manager.scan_state_db_path == "output/data/scan_state.db"


def test_scan_ini_block_is_bilingual():
    with open(_CONFIG_INI, "r", encoding="utf-8") as fh:
        lines = fh.read().splitlines()

    start = None
    for index, line in enumerate(lines):
        if "Scanner /" in line or "扫描调度器" in line:
            start = index
            break
    assert start is not None, "scanner section header missing from config/config.ini"

    block = "\n".join(lines[start:])
    for key in SCAN_KEYS:
        assert key in block, f"{key} missing from scanner block"
    # Comments are bilingual: each key should be preceded by a '#' line holding CJK.
    cjk = lambda text: any("\u4e00" <= ch <= "\u9fff" for ch in text)
    assert any(cjk(line) for line in block.splitlines() if line.strip().startswith("#"))
