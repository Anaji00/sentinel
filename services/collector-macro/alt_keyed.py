"""
services/collector-macro/alt_keyed.py

Two feeds that wait for a free key in .env and make no request without one:

  census_ports  US Census imports by port and 2-digit product code, monthly (CENSUS_API_KEY).
  nasa_fires    NASA FIRMS heat detections inside the oil-terminal boxes, daily (NASA_FIRMS_MAP_KEY).

NASA: the NOAA-20 satellite's feed. Suomi NPP's near-real-time feed stopped on 2 Nov 2026 and kept answering with empty tables, which were
stored as zero fires on the first live run (4 Dec); the product's newest day is now checked first. Measurement only.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from shared.utils import altdata_keyed as keyed
from shared.utils.altdata_feed import Sync, run_feed
from shared.utils.chokepoints import SAR_TERMINALS

logger = logging.getLogger("collector.macro.alt_keyed")

CHECK_INTERVAL_SEC = 24 * 3600
REQUEST_PAUSE_SEC = 1.0
CENSUS_URL = "https://api.census.gov/data/timeseries/intltrade/imports/porths"
HISTORY_MONTHS = 36
FIRMS_PRODUCT = "VIIRS_NOAA20_NRT"
FIRMS_URL = "https://firms.modaps.eosdis.nasa.gov/api/area/csv/{key}/{product}/{box}/{days}"
FIRMS_AVAILABILITY_URL = "https://firms.modaps.eosdis.nasa.gov/api/data_availability/csv/{key}/{product}"
FIRMS_DAYS, FIRMS_MAX_BEHIND_DAYS = 5, 2

_PORT_INSERT = """
    INSERT INTO census_port_imports (month, port, port_name, hs2, value_usd, vessel_kg) VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (month, port, hs2) DO NOTHING
"""
_FIRE_INSERT = """
    INSERT INTO firms_area_daily (area, day, detections, frp_total) VALUES ($1, $2, $3, $4)
    ON CONFLICT (area, day) DO UPDATE SET detections = GREATEST(firms_area_daily.detections, EXCLUDED.detections),
        frp_total = GREATEST(firms_area_daily.frp_total, EXCLUDED.frp_total)
"""


def _add_month(d: date, n: int) -> date:
    k = d.year * 12 + d.month - 1 + n
    return date(k // 12, k % 12 + 1, 1)


async def sync_census_ports(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    key = keyed.configured(keyed.CENSUS_KEY_ENV)
    newest = (await db.query("SELECT max(month) AS d FROM census_port_imports"))[0]["d"]
    month = _add_month(newest, 1) if newest else _add_month(today, -HISTORY_MONTHS)
    added = 0
    while month < date(today.year, today.month, 1):
        params = {"get": "PORT,PORT_NAME,I_COMMODITY,GEN_VAL_MO,VES_WGT_MO", "COMM_LVL": "HS2", "time": f"{month:%Y-%m}", "key": key}
        async with session.get(CENSUS_URL, params=params, allow_redirects=False) as resp:
            if resp.status == 204:                       # not published yet
                break
            if resp.status != 200:
                raise RuntimeError(f"Census API HTTP {resp.status} for {month:%Y-%m}" + (" (check CENSUS_API_KEY)" if resp.status == 302 else ""))
            rows = keyed.parse_port_imports(await resp.json(content_type=None), month)
        if not rows:
            raise RuntimeError(f"Census API returned no port rows for {month:%Y-%m}")
        await db.execute_many(_PORT_INSERT, [(r.month, r.port, r.port_name, r.hs2, r.value_usd, r.vessel_kg) for r in rows])
        added += len(rows)
        newest = month
        month = _add_month(month, 1)
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    if newest is None:
        raise RuntimeError("Census API published nothing in the months asked for")
    return added, newest, "months read"


async def sync_fires(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    key = keyed.configured(keyed.FIRMS_KEY_ENV)
    async with session.get(FIRMS_AVAILABILITY_URL.format(key=key, product=FIRMS_PRODUCT)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"FIRMS availability HTTP {resp.status}")
        newest = keyed.newest_available(await resp.text(), FIRMS_PRODUCT)
    if newest < today - timedelta(days=FIRMS_MAX_BEHIND_DAYS):
        raise RuntimeError(f"FIRMS {FIRMS_PRODUCT} holds nothing after {newest}: not read as zero fires")
    out: List[Tuple[str, date, int, float]] = []
    for area, b in SAR_TERMINALS.items():
        url = FIRMS_URL.format(key=key, product=FIRMS_PRODUCT, box=f"{b['west']},{b['south']},{b['east']},{b['north']}", days=FIRMS_DAYS)
        async with session.get(url) as resp:
            if resp.status != 200:
                raise RuntimeError(f"FIRMS HTTP {resp.status} for {area}")
            found = keyed.parse_fires(await resp.text())
        # Every day asked for gets a row, so a quiet day reads as zero and a missing day as not read. Today is still filling up.
        for i in range(1, FIRMS_DAYS):
            day = today - timedelta(days=i)
            n, power = found.get(day, (0, 0.0))
            out.append((area, day, n, power))
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    await db.execute_many(_FIRE_INSERT, out)
    return len(out), today - timedelta(days=1), f"{len(SAR_TERMINALS)} areas read"


def active_feeds() -> Dict[str, Sync]:
    feeds: Dict[str, Sync] = {"census_ports": sync_census_ports, "nasa_fires": sync_fires}
    return {name: sync for name, sync in feeds.items() if keyed.configured(keyed.KEY_ENV[name])}


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.quiet_failures import swallowed
    from shared.utils.retry_sleep import next_delay

    feeds = active_feeds()
    for name, env in keyed.KEY_ENV.items():
        if name not in feeds:
            logger.info("Alternative data %s idle: set %s in .env and recreate collector-macro.", name, env)
    if not feeds:
        return
    await asyncio.sleep(360)
    secrets = [keyed.configured(env) for env in keyed.KEY_ENV.values()]
    failures = 0
    while True:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=180)) as session:
                db = await get_timescale()
                results = [await run_feed(name, sync, session, db, secrets=secrets) for name, sync in feeds.items()]
            failures = 0 if all(results) else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.alt_keyed", RuntimeError(type(e).__name__), logger)
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC))


__all__ = ["active_feeds", "run_forever", "sync_census_ports", "sync_fires"]
