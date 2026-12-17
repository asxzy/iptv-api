"""Frozen shared contracts for the scanner subsystem (Wave 0).

Keep this module small and dependency-free: every scanner work package imports
these types.  Do not add imports from other scanner modules here.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


class Scope(str, Enum):
    """Escalation / health scope for a failed probe."""

    URL = "url"
    HOST = "host"
    IP = "ip"
    SOURCE = "source"


class ErrorClass(str, Enum):
    """Failure taxonomy shared by probe classification, policy and reporting."""

    # Local/scheduler failures -- never blame a remote URL/source.
    LOCAL_TIMEOUT = "local_timeout"
    CANCELLED = "cancelled"

    # DNS / transport / TLS.
    DNS_NXDOMAIN = "dns_nxdomain"
    DNS_TRANSIENT = "dns_transient"
    CONNECT_TIMEOUT = "connect_timeout"
    CONNECT_REFUSED = "connect_refused"
    TLS_ERROR = "tls_error"
    CONNECTION_RESET = "connection_reset"
    REQUEST_TIMEOUT = "request_timeout"

    # HTTP status classification.
    HTTP_AUTH = "http_auth"
    HTTP_NOT_FOUND = "http_not_found"
    HTTP_RATE_LIMIT = "http_rate_limit"
    HTTP_SERVER = "http_server"
    HTTP_ERROR = "http_error"
    REDIRECT_LOOP = "redirect_loop"

    # Playlist / content classification.
    INVALID_CONTENT = "invalid_content"
    EMPTY_PLAYLIST = "empty_playlist"
    MALFORMED_PLAYLIST = "malformed_playlist"
    NO_SEGMENTS = "no_segments"
    SEGMENT_AUTH = "segment_auth"
    SEGMENT_NOT_FOUND = "segment_not_found"
    SEGMENT_TRANSIENT = "segment_transient"
    SEGMENT_FAILURE = "segment_failure"
    PROTOCOL_ERROR = "protocol_error"

    # Quality rejections: affect ranking/filters, never breaker health.
    LOW_SPEED = "low_speed"
    LOW_RESOLUTION = "low_resolution"
    AD_PLACEHOLDER = "ad_placeholder"

    UNKNOWN = "unknown"


QUALITY_ERRORS: frozenset[ErrorClass] = frozenset(
    {
        ErrorClass.LOW_SPEED,
        ErrorClass.LOW_RESOLUTION,
        ErrorClass.AD_PLACEHOLDER,
    }
)

# Local failures never penalize remote health and never count as attempts.
LOCAL_ERRORS: frozenset[ErrorClass] = frozenset(
    {
        ErrorClass.LOCAL_TIMEOUT,
        ErrorClass.CANCELLED,
    }
)


def is_quality_error(error_class: ErrorClass | str | None) -> bool:
    """True when ``error_class`` is a ranking/quality rejection, not a health failure."""
    if error_class is None:
        return False
    try:
        ec = error_class if isinstance(error_class, ErrorClass) else ErrorClass(error_class)
    except ValueError:
        return False
    return ec in QUALITY_ERRORS


def is_local_error(error_class: ErrorClass | str | None) -> bool:
    """True when ``error_class`` describes a local/scheduler failure."""
    if error_class is None:
        return False
    try:
        ec = error_class if isinstance(error_class, ErrorClass) else ErrorClass(error_class)
    except ValueError:
        return False
    return ec in LOCAL_ERRORS


@dataclass(frozen=True)
class ProbeOutcome:
    """Structured result of one URL probe.

    ``ok`` means the probe completed at the transport/availability level.  A
    quality rejection (LOW_SPEED / LOW_RESOLUTION / AD_PLACEHOLDER) is reported
    through ``quality_flags`` (or as a quality ``error_class``) and must never
    be treated as an availability failure by the breaker policy.

    ``stage`` is a short label for where a failure happened (headers,
    playlist, segment, download, ffmpeg, ...).  ``retry_after`` is the parsed
    HTTP Retry-After value in seconds, if any.
    """

    url: str
    ok: bool
    result: dict[str, Any] = field(default_factory=dict)
    error_class: ErrorClass | None = None
    stage: str = ""
    resolved_ip: str | None = None
    retry_after: float | None = None
    quality_flags: tuple[ErrorClass, ...] = ()
    latency_ms: float | None = None

    @property
    def is_quality_failure(self) -> bool:
        return bool(self.quality_flags) or is_quality_error(self.error_class)

    @property
    def is_local_failure(self) -> bool:
        return is_local_error(self.error_class)

    @property
    def is_health_failure(self) -> bool:
        """True only for remote failures that may update breaker health."""
        return (
            not self.ok
            and self.error_class is not None
            and not self.is_quality_failure
            and not self.is_local_failure
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["error_class"] = self.error_class.value if self.error_class else None
        data["quality_flags"] = [
            flag.value if isinstance(flag, ErrorClass) else str(flag)
            for flag in self.quality_flags
        ]
        return data


@dataclass(frozen=True)
class RetryPolicy:
    """Retry/backoff rule for one error class."""

    error_class: ErrorClass
    scope: Scope = Scope.URL
    retryable: bool = True
    base_backoff: float = 60.0
    max_backoff: float = 24 * 3600.0
    # Optional escalation (e.g. URL -> HOST after N distinct URLs fail).
    escalate_scope: Scope | None = None
    escalate_after: int = 0
    promote_on_single: bool = False
    respect_retry_after: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_class": self.error_class.value,
            "scope": self.scope.value,
            "retryable": self.retryable,
            "base_backoff": self.base_backoff,
            "max_backoff": self.max_backoff,
            "escalate_scope": self.escalate_scope.value if self.escalate_scope else None,
            "escalate_after": self.escalate_after,
            "promote_on_single": self.promote_on_single,
            "respect_retry_after": self.respect_retry_after,
        }


# Item states persisted by the state store.
ITEM_PENDING = "pending"
ITEM_LEASED = "leased"
ITEM_DONE = "done"
ITEM_FAILED = "failed"

# Scope circuit states.
CIRCUIT_CLOSED = "closed"
CIRCUIT_OPEN = "open"
CIRCUIT_HALF_OPEN = "half_open"

# Source states.
SOURCE_ACTIVE = "active"
SOURCE_QUARANTINED = "quarantined"


@dataclass
class ScanItem:
    """A unit of scan work (unique URL + headers fingerprint)."""

    unit_key: str
    url: str
    headers: dict[str, str] | None = None
    host: str | None = None
    source: str | None = None
    state: str = ITEM_PENDING
    attempts: int = 0
    failures: int = 0
    last_error_class: str | None = None
    next_retry_at: float | None = None
    lease_owner: str | None = None
    lease_expires_at: float | None = None
    result: dict[str, Any] | None = None
    result_at: float | None = None
    created_at: float = 0.0
    updated_at: float = 0.0


@dataclass
class ScopeHealth:
    """Circuit-breaker health for one (scope, key) pair."""

    scope: str
    key: str
    state: str = CIRCUIT_CLOSED
    failures: int = 0
    open_until: float | None = None
    last_error_class: str | None = None
    half_open_owner: str | None = None
    half_open_until: float | None = None
    updated_at: float = 0.0


@dataclass
class SourceHealth:
    """Health and yield accounting for one subscribe/local source."""

    source: str
    state: str = SOURCE_ACTIVE
    failures: int = 0
    quarantined_until: float | None = None
    last_error_class: str | None = None
    yield_success: int = 0
    yield_total: int = 0
    updated_at: float = 0.0


@dataclass
class RunReport:
    """Summary of one scheduler run."""

    total_items: int = 0
    probed: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped_fresh: int = 0
    deferred_cooldown: int = 0
    cancelled: int = 0
    stale_served: int = 0
    quarantined_sources: int = 0
    errors_by_class: dict[str, int] = field(default_factory=dict)
    open_circuits: dict[str, list[str]] = field(default_factory=dict)
    next_retry_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


__all__ = [
    "Scope",
    "ErrorClass",
    "QUALITY_ERRORS",
    "LOCAL_ERRORS",
    "is_quality_error",
    "is_local_error",
    "ProbeOutcome",
    "RetryPolicy",
    "ScanItem",
    "ScopeHealth",
    "SourceHealth",
    "RunReport",
    "ITEM_PENDING",
    "ITEM_LEASED",
    "ITEM_DONE",
    "ITEM_FAILED",
    "CIRCUIT_CLOSED",
    "CIRCUIT_OPEN",
    "CIRCUIT_HALF_OPEN",
    "SOURCE_ACTIVE",
    "SOURCE_QUARANTINED",
]
