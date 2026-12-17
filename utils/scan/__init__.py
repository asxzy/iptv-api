"""Scanner subsystem package.

See ``utils.scan.contracts`` for the shared data contracts used by the
scheduler, policy, durable state store and probe classification.  The most
commonly used contracts (and the priority-layer ``ChannelRef``) are re-exported
here for convenience::

    from utils.scan import ErrorClass, ProbeOutcome, Scope, ScanItem

Importing this package stays dependency-light: it re-exports the pure contract
dataclasses/enums and ``ChannelRef`` only (no config, store, network or clock).
"""
from utils.scan.contracts import (
    ErrorClass,
    ProbeOutcome,
    ScanItem,
    Scope,
    ScopeHealth,
    SourceHealth,
)
from utils.scan.priority import ChannelRef

__all__ = [
    "ChannelRef",
    "ErrorClass",
    "ProbeOutcome",
    "ScanItem",
    "Scope",
    "ScopeHealth",
    "SourceHealth",
]
