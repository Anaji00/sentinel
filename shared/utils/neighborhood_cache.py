"""
shared/utils/neighborhood_cache.py

A cache of each entity's graph neighbourhood in Redis, so a hot path does not walk three hops in Neo4j every time. Each entry remembers every
node on the paths it returned; a graph write names its two ends, and every entry that saw either one is dropped (incremental dirty-node
invalidation). An edge between two nodes that no cached path has seen can still change a cached top-N, so entries also expire after TTL_SEC.
A cache failure is counted and the query runs: the cache can only save work, never change whether an answer is available.
"""
from __future__ import annotations

import json
import logging
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Sequence

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("sentinel.neighborhood_cache")

ENTRY_KEY = "sentinel:graph:nbhd:{center}"
MEMBER_KEY = "sentinel:graph:nbhd_member:{node}"
TTL_SEC = 3600
MAX_DIRTY = 2000


def _raw(redis: Any) -> Any:
    return getattr(redis, "raw", redis)


def _name(value: Any) -> str:
    return str(value.decode() if isinstance(value, bytes) else value).upper()


async def cached(redis: Any, center: str, load: Callable[[], Awaitable[List[Dict[str, Any]]]]) -> List[Dict[str, Any]]:
    """The rows for `center`: from the cache, else from `load()`. Each row may carry "path", the node names it passed through."""
    raw = _raw(redis)
    center = _name(center)
    if raw is not None:
        try:
            hit = await raw.get(ENTRY_KEY.format(center=center))
            if hit:
                return json.loads(hit)
        except Exception as exc:
            swallowed("graph.neighborhood_cache.read", exc, logger)
    rows = [dict(r) for r in await load()]
    if raw is not None:
        try:
            members = {center} | {_name(n) for r in rows for n in (r.get("path") or []) if n}
            for node in members:
                key = MEMBER_KEY.format(node=node)
                await raw.sadd(key, center)
                await raw.expire(key, TTL_SEC)
            await raw.set(ENTRY_KEY.format(center=center), json.dumps(rows), ex=TTL_SEC)
        except Exception as exc:
            swallowed("graph.neighborhood_cache.write", exc, logger)
    return rows


async def invalidate(redis: Any, dirty: Iterable[str]) -> int:
    """Drops every cached neighbourhood that passed through a written node. Returns how many entries were named for removal."""
    raw = _raw(redis)
    if raw is None:
        return 0
    nodes: Sequence[str] = sorted({_name(n) for n in dirty if n})[:MAX_DIRTY]
    centers: set = set()
    try:
        for node in nodes:
            key = MEMBER_KEY.format(node=node)
            found = await raw.smembers(key)
            if found:
                centers |= {_name(c) for c in found}
                await raw.delete(key)
        for center in centers:
            await raw.delete(ENTRY_KEY.format(center=center))
    except Exception as exc:
        swallowed("graph.neighborhood_cache.invalidate", exc, logger)
    return len(centers)


__all__ = ["ENTRY_KEY", "MEMBER_KEY", "TTL_SEC", "cached", "invalidate"]
