"""Where the ship areas (shared/utils/ais_areas.py) are kept in Redis: one record of when each area last delivered, and each day's messages and
distinct ships for each area. collector-ais writes; enrichment and the API read."""
from __future__ import annotations

import logging
import time
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from shared.utils.quiet_failures import swallowed
from shared.utils.ais_areas import AreaClocks, AreaRecord, not_heard

logger = logging.getLogger("sentinel.ais_areas")

# No expiry, like the feed's own window: an area dead for a week must still read as dead.
RECORD_KEY = "sentinel:ais_areas:record"
MESSAGES_KEY = "sentinel:ais_areas:messages:{source}:{day}"            # hash, area to messages
SHIPS_KEY = "sentinel:ais_areas:ships:{source}:{day}:{area}"           # HyperLogLog of ship numbers, about 1% off
COUNTS_TTL_SEC = 15 * 86400
RECEIVERS_KEY = "sentinel:ais_areas:receivers:{source}"                # sorted set, receiver to when it last delivered a ship
RECEIVERS_KEPT_SEC = 7 * 86400                                         # a ship's own last position is kept two days


async def save_areas(redis_client: Any, clocks: AreaClocks, now: float) -> bool:
    """Stores the record and adds the unsaved counts, in one transaction so a failure cannot count anything twice."""
    day = datetime.fromtimestamp(now, tz=timezone.utc).date().isoformat()
    source = clocks.feed.key
    try:
        pipe = getattr(redis_client, "raw", redis_client).pipeline(transaction=True)
        pipe.set(RECORD_KEY, clocks.record().model_dump_json())
        messages = MESSAGES_KEY.format(source=source, day=day)
        for area, count in clocks.unsaved.items():
            pipe.hincrby(messages, area, count.messages)
            ships = SHIPS_KEY.format(source=source, day=day, area=area)
            pipe.pfadd(ships, *count.ships)
            pipe.expire(ships, COUNTS_TTL_SEC)
        if clocks.unsaved_receivers:
            receivers = RECEIVERS_KEY.format(source=source)
            pipe.zadd(receivers, clocks.unsaved_receivers)
            pipe.zremrangebyscore(receivers, "-inf", now - RECEIVERS_KEPT_SEC)
        if clocks.unsaved:
            pipe.expire(messages, COUNTS_TTL_SEC)
        await pipe.execute()
    except Exception as exc:
        swallowed("shared.ais_areas.save", exc, logger)
        return False
    clocks.saved(now)
    return True


async def read_areas(redis_client: Any) -> Optional[AreaRecord]:
    """The stored record, or None when none was ever written. Raises when it cannot be read: that is not the same answer."""
    blob = await getattr(redis_client, "raw", redis_client).get(RECORD_KEY)
    return AreaRecord.model_validate_json(blob) if blob else None


async def read_receivers(redis_client: Any, source: str) -> Optional[Dict[str, float]]:
    """When each receiver of a feed last delivered a ship. None when it cannot be read."""
    try:
        rows = await getattr(redis_client, "raw", redis_client).zrange(RECEIVERS_KEY.format(source=source), 0, -1, withscores=True)
    except Exception as exc:
        swallowed("shared.ais_areas.receivers", exc, logger)
        return None
    return {(name.decode() if isinstance(name, bytes) else str(name)): float(at) for name, at in rows}


async def read_not_heard(redis_client: Any) -> Optional[List[Dict[str, Optional[str]]]]:
    """The areas no ship is heard from now, for a page that counts ships. None when that is not known, which is not "all are heard"."""
    if redis_client is None:
        return None
    try:
        record = await read_areas(redis_client)
    except Exception as exc:
        swallowed("shared.ais_areas.not_heard", exc, logger)
        return None
    return None if record is None else [a.as_dict() for a in not_heard(record, time.time())]


async def read_counts(redis_client: Any, record: AreaRecord, days: List[date]) -> Dict[str, List[Dict[str, Any]]]:
    """Messages and distinct ships for each area on each day, zero where nothing arrived."""
    pipe = getattr(redis_client, "raw", redis_client).pipeline(transaction=False)
    for day in days:
        pipe.hgetall(MESSAGES_KEY.format(source=record.source, day=day.isoformat()))
        for area in record.areas:
            pipe.pfcount(SHIPS_KEY.format(source=record.source, day=day.isoformat(), area=area))
    answers = iter(await pipe.execute())
    out: Dict[str, List[Dict[str, Any]]] = {area: [] for area in record.areas}
    for day in days:
        messages = {(k.decode() if isinstance(k, bytes) else k): int(v) for k, v in (next(answers) or {}).items()}
        for area in record.areas:
            out[area].append({"day": day.isoformat(), "messages": messages.get(area, 0), "ships": int(next(answers) or 0)})
    return out


__all__ = ["COUNTS_TTL_SEC", "MESSAGES_KEY", "RECEIVERS_KEY", "RECORD_KEY", "SHIPS_KEY", "read_areas", "read_counts", "read_not_heard",
           "read_receivers", "save_areas"]
