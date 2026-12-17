"""Contract freeze tests for utils.scan.contracts (Wave 0).

Run with the project's working interpreter (local broken certifi shim):
    PYTHONPATH=/Users/asxzy/.cache/uv/archive-v0/17RNgIuEdJKDpmHbB4fE4 python3 -m pytest tests/test_scan_contracts.py -q
"""
import json

from utils.scan.contracts import (
    CIRCUIT_CLOSED,
    ErrorClass,
    ITEM_PENDING,
    LOCAL_ERRORS,
    ProbeOutcome,
    QUALITY_ERRORS,
    RetryPolicy,
    RunReport,
    ScanItem,
    Scope,
    ScopeHealth,
    SourceHealth,
    is_local_error,
    is_quality_error,
)


def test_error_classes_cover_required_categories():
    values = {e.value for e in ErrorClass}
    for required in (
        "local_timeout",
        "cancelled",
        "dns_nxdomain",
        "connect_timeout",
        "connect_refused",
        "tls_error",
        "http_auth",
        "http_not_found",
        "http_rate_limit",
        "http_server",
        "redirect_loop",
        "invalid_content",
        "empty_playlist",
        "malformed_playlist",
        "no_segments",
        "segment_auth",
        "segment_not_found",
        "segment_transient",
        "low_speed",
        "low_resolution",
        "ad_placeholder",
    ):
        assert required in values, required
    assert ErrorClass.CANCELLED.value == "cancelled"


def test_scope_enum_values():
    assert [s.value for s in Scope] == ["url", "host", "ip", "source"]


def test_quality_and_local_helpers():
    assert is_quality_error(ErrorClass.LOW_SPEED)
    assert is_quality_error("low_resolution")
    assert not is_quality_error(ErrorClass.CONNECT_TIMEOUT)
    assert not is_quality_error("not-a-class")
    assert is_local_error(ErrorClass.CANCELLED)
    assert is_local_error("local_timeout")
    assert ErrorClass.LOW_SPEED in QUALITY_ERRORS
    assert ErrorClass.CANCELLED in LOCAL_ERRORS


def test_probe_outcome_health_classification_and_serialization():
    ok = ProbeOutcome(url="http://x/a.m3u8", ok=True, result={"speed": 2.5})
    assert ok.is_quality_failure is False
    assert ok.is_health_failure is False

    bad = ProbeOutcome(url="http://x/a.m3u8", ok=False, error_class=ErrorClass.CONNECT_TIMEOUT, stage="headers")
    assert bad.is_health_failure is True
    assert bad.is_local_failure is False

    cancelled = ProbeOutcome(url="http://x/a.m3u8", ok=False, error_class=ErrorClass.CANCELLED)
    assert cancelled.is_health_failure is False
    assert cancelled.is_local_failure is True

    quality = ProbeOutcome(
        url="http://x/a.m3u8", ok=True, result={"speed": 0.01},
        quality_flags=(ErrorClass.LOW_SPEED,),
    )
    assert quality.is_quality_failure is True
    assert quality.is_health_failure is False

    payload = bad.to_dict()
    assert payload["error_class"] == "connect_timeout"
    assert payload["stage"] == "headers"
    json.dumps(payload)


def test_policy_item_health_report_serialize():
    policy = RetryPolicy(error_class=ErrorClass.HTTP_RATE_LIMIT, scope=Scope.HOST,
                         base_backoff=30, max_backoff=3600, respect_retry_after=True)
    assert policy.to_dict()["scope"] == "host"
    assert policy.to_dict()["error_class"] == "http_rate_limit"

    item = ScanItem(unit_key="u1", url="http://x/a.m3u8", state=ITEM_PENDING)
    assert item.attempts == 0 and item.headers is None

    sh = ScopeHealth(scope="host", key="x", state=CIRCUIT_CLOSED)
    assert sh.scope == "host"

    src = SourceHealth(source="http://s/list.txt")
    assert src.state == "active"

    report = RunReport(total_items=2, probed=1, errors_by_class={"http_auth": 1})
    assert report.to_dict()["errors_by_class"] == {"http_auth": 1}
    json.dumps(report.to_dict())
