"""Pure retry/backoff and health-promotion policy for the scanner.

Everything in this module is a pure function over scanner contracts:

* :data:`POLICY_TABLE` maps every :class:`ErrorClass` to a :class:`RetryPolicy`.
* :func:`policy_for` resolves an enum or its string value (unknown -> UNKNOWN).
* :func:`updates_health` decides whether a probe outcome may touch breaker
  health (quality rejections and local/scheduler failures never do).
* :func:`should_promote` decides whether a failure escalates to a wider scope.
* :func:`backoff_delay` computes the deterministic retry delay.

Policy summary
--------------
Immediate host promotion (one failing URL is enough)
    DNS failures (``DNS_NXDOMAIN``, ``DNS_TRANSIENT``), ``CONNECT_REFUSED``,
    ``TLS_ERROR`` and ``HTTP_RATE_LIMIT`` describe the host, not one path.

Host promotion only after multiple distinct URLs fail
    Content/HTTP failures (``HTTP_AUTH``, ``HTTP_NOT_FOUND``, ``HTTP_SERVER``,
    ``HTTP_ERROR``, ``INVALID_CONTENT``, ``EMPTY_PLAYLIST``,
    ``MALFORMED_PLAYLIST``, ``NO_SEGMENTS``, ``REDIRECT_LOOP``, segment and
    protocol errors, and per-connection transport errors) require at least two
    distinct failing URLs before escalating from URL to HOST, so one dead URL
    never blames a healthy host.

No promotion, no health updates
    Quality rejections (``LOW_SPEED``, ``LOW_RESOLUTION``,
    ``AD_PLACEHOLDER``) and local failures (``LOCAL_TIMEOUT``, ``CANCELLED``)
    never update health or promote.  Their policies use 0/0 backoff and
    :func:`backoff_delay` returns ``0.0`` for them (callers should requeue
    locally / re-run instead of health-backing-off).

IP scope
    ``Scope.IP`` is caller-driven: no policy promotes to IP automatically.
    ``should_promote(..., scope=Scope.IP)`` accepts transport evidence and
    returns ``Scope.IP`` when the policy's escalation rule is met.
"""
from __future__ import annotations

import hashlib

from utils.scan.contracts import (
    ErrorClass,
    LOCAL_ERRORS,
    ProbeOutcome,
    QUALITY_ERRORS,
    RetryPolicy,
    Scope,
    is_local_error,
    is_quality_error,
)

__all__ = [
    "POLICY_TABLE",
    "policy_for",
    "updates_health",
    "should_promote",
    "backoff_delay",
]

# Defaults (seconds).
_HOUR = 3600.0
_DAY = 24 * _HOUR
_MINUTE = 60.0

# Error classes describing a host-level failure: one URL is enough evidence.
_HOST_IMMEDIATE = frozenset(
    {
        ErrorClass.DNS_NXDOMAIN,
        ErrorClass.DNS_TRANSIENT,
        ErrorClass.CONNECT_REFUSED,
        ErrorClass.TLS_ERROR,
        ErrorClass.HTTP_RATE_LIMIT,
    }
)

# Error classes that are transport-level evidence (eligible for IP scope).
_TRANSPORT_ERRORS = frozenset(
    {
        ErrorClass.DNS_NXDOMAIN,
        ErrorClass.DNS_TRANSIENT,
        ErrorClass.CONNECT_TIMEOUT,
        ErrorClass.CONNECT_REFUSED,
        ErrorClass.TLS_ERROR,
        ErrorClass.CONNECTION_RESET,
        ErrorClass.REQUEST_TIMEOUT,
    }
)

# Error classes where one URL failing never proves the host is bad.
_HOST_ESCALATE = frozenset(
    {
        ErrorClass.CONNECT_TIMEOUT,
        ErrorClass.CONNECTION_RESET,
        ErrorClass.REQUEST_TIMEOUT,
        ErrorClass.HTTP_AUTH,
        ErrorClass.HTTP_NOT_FOUND,
        ErrorClass.HTTP_SERVER,
        ErrorClass.HTTP_ERROR,
        ErrorClass.REDIRECT_LOOP,
        ErrorClass.INVALID_CONTENT,
        ErrorClass.EMPTY_PLAYLIST,
        ErrorClass.MALFORMED_PLAYLIST,
        ErrorClass.NO_SEGMENTS,
        ErrorClass.SEGMENT_AUTH,
        ErrorClass.SEGMENT_NOT_FOUND,
        ErrorClass.SEGMENT_TRANSIENT,
        ErrorClass.SEGMENT_FAILURE,
        ErrorClass.PROTOCOL_ERROR,
    }
)


def _build_policy_table() -> dict[ErrorClass, RetryPolicy]:
    table: dict[ErrorClass, RetryPolicy] = {}

    # Local/scheduler failures: no health, zero backoff budget.
    for ec in LOCAL_ERRORS:
        table[ec] = RetryPolicy(
            error_class=ec,
            scope=Scope.URL,
            retryable=True,
            base_backoff=0.0,
            max_backoff=0.0,
        )
    # Quality rejections: ranking/filter outcomes, never breaker health.
    for ec in QUALITY_ERRORS:
        table[ec] = RetryPolicy(
            error_class=ec,
            scope=Scope.URL,
            retryable=True,
            base_backoff=0.0,
            max_backoff=0.0,
        )

    for ec in ErrorClass:
        if ec in table:
            continue
        if ec in _HOST_IMMEDIATE:
            if ec is ErrorClass.HTTP_RATE_LIMIT:
                table[ec] = RetryPolicy(
                    error_class=ec,
                    scope=Scope.HOST,
                    retryable=True,
                    base_backoff=30.0,
                    max_backoff=_HOUR,
                    escalate_scope=Scope.HOST,
                    escalate_after=1,
                    promote_on_single=True,
                    respect_retry_after=True,
                )
            elif ec in (ErrorClass.DNS_NXDOMAIN, ErrorClass.CONNECT_REFUSED):
                table[ec] = RetryPolicy(
                    error_class=ec,
                    scope=Scope.HOST,
                    retryable=True,
                    base_backoff=5 * _MINUTE,
                    max_backoff=_DAY,
                    escalate_scope=Scope.HOST,
                    escalate_after=1,
                    promote_on_single=True,
                )
            else:
                table[ec] = RetryPolicy(
                    error_class=ec,
                    scope=Scope.HOST,
                    retryable=True,
                    base_backoff=2 * _MINUTE,
                    max_backoff=_DAY,
                    escalate_scope=Scope.HOST,
                    escalate_after=1,
                    promote_on_single=True,
                )
        elif ec in _HOST_ESCALATE:
            table[ec] = RetryPolicy(
                error_class=ec,
                scope=Scope.URL,
                retryable=True,
                base_backoff=_MINUTE,
                max_backoff=_DAY,
                escalate_scope=Scope.HOST,
                escalate_after=2,
                promote_on_single=False,
            )
        elif ec is ErrorClass.UNKNOWN:
            table[ec] = RetryPolicy(
                error_class=ec,
                scope=Scope.URL,
                retryable=True,
                base_backoff=_MINUTE,
                max_backoff=_DAY,
                escalate_scope=Scope.HOST,
                escalate_after=2,
                promote_on_single=False,
            )
        else:  # pragma: no cover - future ErrorClass members get a safe default
            table[ec] = RetryPolicy(
                error_class=ec,
                scope=Scope.URL,
                retryable=True,
                base_backoff=_MINUTE,
                max_backoff=_DAY,
                escalate_scope=Scope.HOST,
                escalate_after=2,
                promote_on_single=False,
            )
    return table


POLICY_TABLE: dict[ErrorClass, RetryPolicy] = _build_policy_table()


def _resolve_class(error_class: ErrorClass | str) -> ErrorClass | None:
    """Resolve enum/string to ErrorClass, or None for unknown values."""
    if isinstance(error_class, ErrorClass):
        return error_class
    try:
        return ErrorClass(error_class)
    except (ValueError, TypeError):
        return None


def policy_for(error_class: ErrorClass | str) -> RetryPolicy:
    """Return the policy for ``error_class`` (enum or string value).

    Unknown values resolve to the ``UNKNOWN`` policy.
    """
    ec = _resolve_class(error_class)
    if ec is None:
        ec = ErrorClass.UNKNOWN
    return POLICY_TABLE[ec]


def updates_health(outcome: ProbeOutcome) -> bool:
    """True only for remote health failures.

    False for successful outcomes, quality flags/rejections, and local or
    cancelled outcomes, regardless of ``ok``.
    """
    if outcome.ok:
        return False
    if outcome.error_class is None:
        return False
    if outcome.is_quality_failure:
        return False
    if outcome.is_local_failure:
        return False
    if is_quality_error(outcome.error_class) or is_local_error(outcome.error_class):
        return False
    return True


def _resolve_scope(scope: Scope | str) -> Scope:
    if isinstance(scope, Scope):
        return scope
    try:
        return Scope(scope)
    except ValueError:
        return Scope.URL


def should_promote(
    error_class: ErrorClass | str,
    *,
    distinct_urls: int = 1,
    scope: Scope | str = Scope.URL,
) -> Scope | None:
    """Return the scope a failure should promote to, or ``None``.

    Quality and local error classes never promote.  Otherwise, for a policy
    with ``escalate_scope``:

    * if ``promote_on_single`` is true, promotion happens from one failing URL;
    * else promotion happens once ``distinct_urls >= escalate_after`` (at
      least 2).

    ``scope`` is the caller's evidence scope; ``Scope.IP`` is accepted for
    caller-provided transport evidence, while content/HTTP classes remain
    URL-scoped and never auto-promote to IP.
    """
    ec = _resolve_class(error_class)
    if ec is None:
        ec = ErrorClass.UNKNOWN
    if is_quality_error(ec) or is_local_error(ec):
        return None
    policy = POLICY_TABLE[ec]
    target = policy.escalate_scope
    if target is None:
        return None
    if policy.promote_on_single:
        promoted = distinct_urls >= 1
    else:
        threshold = max(1, policy.escalate_after)
        promoted = distinct_urls >= threshold
    if not promoted:
        return None
    if _resolve_scope(scope) is Scope.IP:
        # IP promotion is only valid on transport evidence, never content/HTTP.
        if ec in _TRANSPORT_ERRORS:
            return Scope.IP
        return None
    return target


def _jitter_factor(scope_value: str, key: str, failures: int) -> float:
    """Deterministic factor in [0.75, 1.0] from (scope, key, failures)."""
    seed = f"{scope_value}\x00{key}\x00{int(failures)}".encode("utf-8")
    digest = hashlib.sha256(seed).digest()
    # 16 bits of entropy are plenty and stable across platforms.
    unit = int.from_bytes(digest[:2], "big") / 0xFFFF
    return 0.75 + 0.25 * unit


def backoff_delay(
    error_class: ErrorClass | str,
    failures: int,
    *,
    scope: Scope | str,
    key: str,
    retry_after: float | None = None,
    now: float | None = None,
    base_backoff: float | None = None,
    max_backoff: float | None = None,
) -> float:
    """Compute the retry delay in seconds for one failure.

    * ``failures <= 0`` is treated as 1.
    * Base exponential is ``effective_base * 2 ** (failures - 1)``, capped at
      ``effective_max``, then multiplied by a deterministic jitter factor in
      ``[0.75, 1.0]`` derived from ``(scope, key, failures)``, and clamped to
      ``effective_max``.  The jitter factor is pinned to the unclamped value, so
      with the same key the raw ratio between two failure counts remains the
      pure exponential ratio until saturation.
    * ``base_backoff`` / ``max_backoff`` are optional configured *bounds* over
      the built-in per-error-class policy table: a positive ``base_backoff``
      raises the base to ``max(policy.base_backoff, base_backoff)`` (a floor);
      a positive ``max_backoff`` lowers the cap to
      ``min(policy.max_backoff, max_backoff)``.  ``None`` or ``0`` keeps the
      built-in table value unchanged.
    * Quality/local policies (``max_backoff == 0``) always return ``0.0``.
    * When the policy sets ``respect_retry_after`` and ``retry_after`` is not
      None, the server hint wins: it is clamped to ``[0, effective_max]`` (a
      past/negative hint becomes 0, no base minimum is added).
    * ``now`` is accepted for API compatibility with callers that pass a
      clock; the function is pure and does not read the wall clock.
    """
    ec = _resolve_class(error_class)
    policy = POLICY_TABLE[ec if ec is not None else ErrorClass.UNKNOWN]
    if ec is not None and (ec in QUALITY_ERRORS or ec in LOCAL_ERRORS):
        return 0.0
    if is_quality_error(error_class) or is_local_error(error_class):
        return 0.0
    if policy.max_backoff <= 0.0:
        return 0.0

    scope_value = _resolve_scope(scope).value
    try:
        attempts = int(failures)
    except (TypeError, ValueError):
        attempts = 1
    if attempts < 1:
        attempts = 1

    base = float(policy.base_backoff)
    ceiling = float(policy.max_backoff)
    try:
        base_override = float(base_backoff) if base_backoff is not None else 0.0
    except (TypeError, ValueError):
        base_override = 0.0
    try:
        max_override = float(max_backoff) if max_backoff is not None else 0.0
    except (TypeError, ValueError):
        max_override = 0.0
    if base_override == base_override and base_override > 0.0:
        base = max(base, base_override)
    if max_override == max_override and max_override > 0.0:
        ceiling = min(ceiling, max_override)
    if ceiling <= 0.0:
        return 0.0
    if base > ceiling:
        base = ceiling

    if policy.respect_retry_after and retry_after is not None:
        try:
            hint = float(retry_after)
        except (TypeError, ValueError):
            hint = None
        if hint is not None and hint == hint:  # not NaN
            if hint < 0.0:
                hint = 0.0
            return min(hint, ceiling)

    if attempts > 64:
        # Far beyond any usable backoff; avoid huge-int/float conversion.
        raw = ceiling
    else:
        raw = base * (2 ** (attempts - 1))
    if raw > ceiling or raw != raw:
        raw = ceiling
    factor = _jitter_factor(scope_value, str(key), attempts)
    delay = raw * factor
    if delay > ceiling:
        delay = ceiling
    if delay < 0.0:
        delay = 0.0
    return float(delay)
