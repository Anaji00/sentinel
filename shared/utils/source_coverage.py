"""What a successful request does not say: how old the newest item was, and how much of the source was read.

`source_freshness` watches for a source going quiet. A feed frozen for two years, or a page of 1,000 from a list of 6,000, answers 200 every time and
never looks quiet. Collectors record the two facts here; the health route lists them, worst first.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from shared.utils.quiet_failures import dropped, swallowed

NEWEST_KEY = "sentinel:sources:newest_item"
SHARE_KEY = "sentinel:sources:share_read"
TTL_SEC = 30 * 86400
FROZEN_AFTER = timedelta(days=30)       # longer than the slowest feed's usual gap


def _raw(redis_client: Any) -> Any:
    return getattr(redis_client, "raw", redis_client)


async def record_newest(redis_client: Any, source: str, newest: Optional[datetime], now: Optional[datetime] = None) -> None:
    """The time of the newest dated item in a source's answer. An answer with no dated item leaves the last known one standing."""
    if newest is None:
        return
    now = now or datetime.now(timezone.utc)
    if now - newest > FROZEN_AFTER:
        dropped("source_coverage.frozen", "a source answers, but its newest item is over a month old", detail=source, variant=source)
    if not redis_client:
        return
    try:
        raw = _raw(redis_client)
        await raw.hset(NEWEST_KEY, source, newest.timestamp())
        await raw.expire(NEWEST_KEY, TTL_SEC)
    except Exception as e:
        swallowed("source_coverage.record_newest", e)


async def record_share(redis_client: Any, source: str, read: int, total: Optional[int], complete: Optional[bool] = None) -> None:
    """How many rows of how many were read. `total` is None when the source does not say; `complete` then tells whether it was read to the end."""
    if not redis_client:
        return
    entry = {"read": int(read), "total": total, "at": time.time(),
             "complete": complete if complete is not None else (total is not None and read >= total)}
    try:
        raw = _raw(redis_client)
        await raw.hset(SHARE_KEY, source, json.dumps(entry))
        await raw.expire(SHARE_KEY, TTL_SEC)
    except Exception as e:
        swallowed("source_coverage.record_share", e)


def _text(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


async def source_coverage(redis_client: Any, now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Every source that has recorded either fact: frozen first, then partly read, then the rest by name."""
    if not redis_client:
        return []
    now = now or time.time()
    try:
        raw = _raw(redis_client)
        newest, shares = await raw.hgetall(NEWEST_KEY) or {}, await raw.hgetall(SHARE_KEY) or {}
    except Exception as e:
        swallowed("source_coverage.read", e)
        return []
    out: Dict[str, Dict[str, Any]] = {}

    def row(source: str) -> Dict[str, Any]:
        return out.setdefault(source, {"source": source, "newest_item_epoch": None, "newest_item_age_days": None, "frozen": False,
                                       "rows_read": None, "rows_total": None, "partly_read": False})

    for k, v in newest.items():
        try:
            at = float(_text(v))
        except ValueError:
            continue
        r = row(_text(k))
        r.update(newest_item_epoch=at, newest_item_age_days=round((now - at) / 86400, 1), frozen=now - at > FROZEN_AFTER.total_seconds())
    for k, v in shares.items():
        try:
            entry = json.loads(_text(v))
        except ValueError:
            continue
        row(_text(k)).update(rows_read=entry.get("read"), rows_total=entry.get("total"), partly_read=not entry.get("complete"))
    return sorted(out.values(), key=lambda r: (not r["frozen"], not r["partly_read"], r["source"]))


__all__ = ["FROZEN_AFTER", "record_newest", "record_share", "source_coverage"]
