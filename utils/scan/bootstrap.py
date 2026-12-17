"""Bootstrap last-known-good scan results into the output pipeline.

On restart the durable scan state (``utils.scan.store``) may already contain
completed probe results whose rendered result files were never published or
were lost.  This module turns those stored items back into the
``CategoryChannelData`` shape understood by ``ResultAggregator`` so they can be
served immediately and survive the next flush.

Placement convention
--------------------
A stored ``ScanItem.result`` is placed into category/channel buckets using,
in order:

1. explicit placement keys ``result["cate"]`` and ``result["name"]`` (both
   non-empty strings) -> one placement; or
2. ``result["refs"]``: a list of mappings each with a category key (``category``
   or ``cate``) and ``name`` -> one placement per unique ``(category, name)``
   pair, preserving order; or
3. if neither yields a placement the item is skipped.  Results without any
   channel identity cannot be rendered, and skipping is not an error.

State and staleness
-------------------
* ``done`` items are included; they are stale only when older than
  ``stale_grace_seconds`` (strictly ``now - result_at > stale_grace_seconds``;
  a missing ``result_at`` counts as older).  ``stale_grace_seconds <= 0``
  disables age-based staleness entirely.
* ``failed`` items that still carry a non-null result (the store preserves the
  last-known-good result across a failed revalidation, see
  ``ScanStateStore.mark_failed``) are included as last-known-good and are
  *always* marked stale.
* Any other state (pending/leased) is ignored.

Each returned item is a shallow copy of the stored result dict with ``url``
defaulted from the item row, a ``stale`` boolean added, and the original
metric keys (``speed``, ``delay``, ``resolution``, ``origin``, ``host``,
``ipv_type``, ...) preserved.  Stored result dicts are never mutated.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable

from utils.scan.contracts import ITEM_DONE, ITEM_FAILED

DEFAULT_STALE_GRACE_SECONDS = 86400.0

__all__ = [
    "DEFAULT_STALE_GRACE_SECONDS",
    "BootstrapMeta",
    "completed_results",
    "apply_bootstrap",
]


class BootstrapMeta(list):
    """List of per-placement metadata dicts with aggregate counts.

    Each entry has ``unit_key``, ``url``, ``result_at``, ``stale``, ``state``,
    ``category`` and ``name``.  The object itself behaves as a regular list
    and additionally exposes ``stale_count`` and ``total_count`` (the number
    of placements).
    """

    def __init__(self, entries: Iterable[dict[str, Any]] = ()) -> None:
        super().__init__()
        self.total_count = 0
        self.stale_count = 0
        self.extend(entries)

    def append(self, entry: dict[str, Any]) -> None:
        super().append(entry)
        self.total_count += 1
        if entry.get("stale"):
            self.stale_count += 1

    def extend(self, entries: Iterable[dict[str, Any]]) -> None:
        for entry in entries:
            self.append(entry)

    def count_stale(self) -> int:
        return sum(1 for entry in self if entry.get("stale"))


def _field(item: Any, key: str, default: Any = None) -> Any:
    if isinstance(item, dict):
        return item.get(key, default)
    return getattr(item, key, default)


def _list_state(store: Any, state: str) -> list[Any]:
    try:
        return list(store.list_items(state=state))
    except TypeError:
        pass
    except AttributeError:
        return []
    try:
        items = list(store.list_items())
    except AttributeError:
        return []
    return [item for item in items if _field(item, "state") == state]


def _placements(result: dict) -> list[tuple[str, str]]:
    cate = result.get("cate")
    name = result.get("name")
    if isinstance(cate, str) and cate and isinstance(name, str) and name:
        return [(cate, name)]
    refs = result.get("refs")
    placements: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    if isinstance(refs, (list, tuple)):
        for ref in refs:
            if not isinstance(ref, dict):
                continue
            ref_cate = ref.get("category") or ref.get("cate")
            ref_name = ref.get("name")
            if not (isinstance(ref_cate, str) and ref_cate and isinstance(ref_name, str) and ref_name):
                continue
            key = (ref_cate, ref_name)
            if key not in seen:
                seen.add(key)
                placements.append(key)
    return placements


def _is_age_stale(result_at: Any, now: float, stale_grace_seconds: float) -> bool:
    if stale_grace_seconds <= 0:
        return False
    if result_at is None:
        return True
    try:
        return (now - float(result_at)) > float(stale_grace_seconds)
    except (TypeError, ValueError):
        return True


def completed_results(
    store: Any,
    *,
    now: float | None = None,
    stale_grace_seconds: float = DEFAULT_STALE_GRACE_SECONDS,
    clock=None,
) -> tuple[dict[str, dict[str, list[dict]]], BootstrapMeta]:
    """Bootstrap stored completed/failed scan results into channel buckets.

    Returns ``(grouped, meta)`` where ``grouped`` is a
    ``CategoryChannelData``-like ``{category: {channel_name: [result_items]}}``
    and ``meta`` is a :class:`BootstrapMeta` list with one entry per placement.
    ``now`` defaults to ``clock()`` when supplied, else to the store's own
    ``clock`` attribute (if callable), else to ``time.time()``.
    """
    if now is None:
        source = clock
        if source is None:
            source = getattr(store, "clock", None)
        if source is None:
            source = getattr(store, "_clock", None)
        if callable(source):
            now = float(source())
        else:
            from time import time

            now = time()
    now = float(now)
    grace = float(stale_grace_seconds)

    grouped: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    meta = BootstrapMeta()

    for state in (ITEM_DONE, ITEM_FAILED):
        for item in _list_state(store, state):
            if _field(item, "state", state) != state:
                continue
            result = _field(item, "result")
            if not isinstance(result, dict):
                continue
            placements = _placements(result)
            if not placements:
                continue
            result_at = _field(item, "result_at")
            stale = state == ITEM_FAILED or _is_age_stale(result_at, now, grace)
            url = result.get("url") or _field(item, "url") or ""
            unit_key = _field(item, "unit_key")
            for cate, name in placements:
                item_dict = dict(result)
                if url and not item_dict.get("url"):
                    item_dict["url"] = url
                host = _field(item, "host")
                if host and not item_dict.get("host"):
                    item_dict["host"] = host
                item_dict["stale"] = stale
                grouped[cate][name].append(item_dict)
                meta.append(
                    {
                        "unit_key": unit_key,
                        "url": url,
                        "result_at": result_at,
                        "stale": stale,
                        "state": state,
                        "category": cate,
                        "name": name,
                    }
                )

    return dict(grouped), meta


def apply_bootstrap(
    aggregator: Any,
    store: Any,
    *,
    now: float | None = None,
    stale_grace_seconds: float = DEFAULT_STALE_GRACE_SECONDS,
    max_items: int | None = None,
) -> int:
    """Merge bootstrapped stored results into ``aggregator``.

    Items are added with ``is_valid=False`` (they were validated by a previous
    run, so they must not trigger realtime flush counters) and with the
    ``stale`` flag from :func:`completed_results`.  ``max_items`` optionally
    caps the number of merged items (``0`` or negative merges nothing).
    Returns the number of items merged.
    """
    if max_items is not None and max_items <= 0:
        return 0
    grouped, _meta = completed_results(
        store, now=now, stale_grace_seconds=stale_grace_seconds
    )
    merged_count = 0
    for cate, names in grouped.items():
        for name, items in names.items():
            for item in items:
                if max_items is not None and merged_count >= max_items:
                    return merged_count
                aggregator.add_item(
                    cate,
                    name,
                    item,
                    is_valid=False,
                    stale=bool(item.get("stale")),
                )
                merged_count += 1
    return merged_count
