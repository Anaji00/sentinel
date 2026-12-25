"""
services/collector-macro/strait_reports.py

Attack reports on ships and daily strait crossings from hormuz.data-tracking.net, for the pages about sensitive places
(shared/utils/ship_incidents.py). Off until SHIP_TRACKER_ENABLED=1, like the ship pages' reader of the same site, and never more often than
every 30 minutes, the site's own pace. Display only: no event, alert or model reads these rows.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date
from typing import Any, Dict, Optional, Tuple

from alt_series import store
from shared.utils import ship_incidents as si
from shared.utils.altdata_feed import Sync, run_feed
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.macro.strait_reports")

CHECK_INTERVAL_SEC = 1800
REQUEST_PAUSE_SEC = 2.0
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"

_INCIDENT_UPSERT = """
    INSERT INTO ship_incidents (incident_id, kind, lat, lon, occurred_at, vessel_type, place, fire, sunk, abandoned, casualty, report)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
    ON CONFLICT (incident_id) DO UPDATE SET kind = EXCLUDED.kind, lat = EXCLUDED.lat, lon = EXCLUDED.lon, occurred_at = EXCLUDED.occurred_at,
        vessel_type = EXCLUDED.vessel_type, place = EXCLUDED.place, fire = EXCLUDED.fire, sunk = EXCLUDED.sunk,
        abandoned = EXCLUDED.abandoned, casualty = EXCLUDED.casualty, report = EXCLUDED.report, updated_at = NOW()
"""
_NOTICE_UPSERT = """
    INSERT INTO ship_notices (name, said_on, what, mmsi, area, source) VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (name, said_on, what) DO UPDATE SET mmsi = EXCLUDED.mmsi, area = EXCLUDED.area, source = EXCLUDED.source, updated_at = NOW()
"""


def enabled() -> bool:
    return os.getenv(si.SWITCH, "").strip() == "1"


async def _json(session: Any, url: str) -> Any:
    async with session.get(url) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url.split('?')[0]}")
        return await resp.json(content_type=None)


async def sync_incidents(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    body = await _json(session, si.INCIDENTS_URL)
    rows = await asyncio.to_thread(si.parse_incidents, body)
    before = (await db.query("SELECT count(*) AS n FROM ship_incidents"))[0]["n"]
    await db.execute_many(_INCIDENT_UPSERT, [(r.incident_id, r.kind, r.lat, r.lon, r.occurred_at, r.vessel_type, r.place, r.fire, r.sunk,
                                              r.abandoned, r.casualty, r.report) for r in rows])
    notices, unread = si.parse_notices(body)
    if unread:
        dropped("collector_macro.strait_reports.notices", "a notice without a ship, a day and an event", logger, detail=str(unread))
        _collector_metrics("collector-macro").rejected("ship_notices")
    await db.execute_many(_NOTICE_UPSERT, [(n.name, n.date, n.what, n.mmsi, n.area, n.source) for n in notices])
    after = (await db.query("SELECT count(*) AS n FROM ship_incidents"))[0]["n"]
    return int(after) - int(before), max(r.occurred_at for r in rows).date(), f"{len(rows)} reports read"


async def sync_crossings(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    points = si.parse_hormuz_daily(await _json(session, si.HORMUZ_DAILY_URL), today)
    await asyncio.sleep(REQUEST_PAUSE_SEC)
    points += si.parse_bab_daily(await _json(session, si.BAB_DAILY_URL), today)
    return await store(db, si.FEED, points, False), max(p.obs_date for p in points), f"{len(points)} daily counts read"


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    if not enabled():
        logger.info("Strait reports idle: set %s=1 in .env and recreate collector-macro.", si.SWITCH)
        return
    await asyncio.sleep(120)
    feeds: Dict[str, Sync] = {si.INCIDENTS_FEED: sync_incidents, si.FEED: sync_crossings}
    failures = 0
    while True:
        try:
            timeout = aiohttp.ClientTimeout(total=60)
            async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": USER_AGENT}) as session:
                db = await get_timescale()
                results = [await run_feed(name, sync, session, db) for name, sync in feeds.items()]
            failures = 0 if all(results) else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.strait_reports", e, logger)
        # Never sooner than the site's own half hour, even after a failure.
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC, retry_sec=CHECK_INTERVAL_SEC))


__all__ = ["enabled", "run_forever", "sync_crossings", "sync_incidents"]
