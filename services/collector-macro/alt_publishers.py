"""
services/collector-macro/alt_publishers.py

The record of macro figures as first published and as revised, in macro_publisher_values: CPI, core CPI, payrolls and unemployment from the
Bureau of Labor Statistics, the federal funds target from the New York Fed (both read here twice a day), and the BEA series whenever the release
reader downloads a changed file (publisher_releases.py). Keyless; BLS allows 25 unregistered queries a day.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

from shared.utils import altdata_publishers as pub
from shared.utils.altdata_feed import Sync, run_feed
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.macro.alt_publishers")

CHECK_INTERVAL_SEC = 12 * 3600
BLS_URL = "https://api.bls.gov/publicAPI/v1/timeseries/data/"
EFFR_URL = "https://markets.newyorkfed.org/api/rates/unsecured/effr/last/{n}.json"
EFFR_ROWS = 400

_STORED = """
    SELECT DISTINCT ON (series, period) series, period, value FROM macro_publisher_values
    WHERE publisher = $1 ORDER BY series, period, first_seen_at DESC
"""
_INSERT = "INSERT INTO macro_publisher_values (series, publisher, period, value) VALUES ($1, $2, $3, $4)"


async def _store(db: Any, publisher: str, values: List[pub.Value]) -> int:
    held = {(r["series"], r["period"]): float(r["value"]) for r in await db.query(_STORED, publisher) or []}
    fresh = [v for v in values if held.get((v.series, v.period)) != v.value]
    if fresh:
        await db.execute_many(_INSERT, [(v.series, v.publisher, v.period, v.value) for v in fresh])
    return len(fresh)


async def sync_bls(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    body = {"seriesid": list(pub.BLS_SERIES), "startyear": str(today.year - 9), "endyear": str(today.year)}
    async with session.post(BLS_URL, json=body) as resp:
        if resp.status != 200:
            raise RuntimeError(f"BLS HTTP {resp.status}")
        values = pub.parse_bls(await resp.json(content_type=None))
    return await _store(db, "bls", values), max(v.period for v in values), f"{len(pub.BLS_SERIES)} series read"


async def sync_nyfed(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    async with session.get(EFFR_URL.format(n=EFFR_ROWS)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"New York Fed HTTP {resp.status}")
        values = pub.parse_effr(await resp.json(content_type=None))
    return await _store(db, "nyfed", values), max(v.period for v in values), "target range read"


async def record_values(values: List[pub.Value]) -> None:
    """What the release reader just downloaded, kept where new or changed."""
    from shared.db import get_timescale
    if values:
        await _store(await get_timescale(), values[0].publisher, values)


FEEDS: Dict[str, Sync] = {"bls": sync_bls, "nyfed_target": sync_nyfed}


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    await asyncio.sleep(510)
    failures = 0
    while True:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60),
                                             headers={"User-Agent": "Sentinel-Intelligence-Platform/1.0"}) as session:
                db = await get_timescale()
                results = [await run_feed(name, sync, session, db) for name, sync in FEEDS.items()]
            failures = 0 if all(results) else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.alt_publishers", e, logger)
        # BLS counts requests per day: a failed pass waits an hour, not the usual quarter hour.
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC, retry_sec=3600))


__all__ = ["FEEDS", "record_values", "run_forever", "sync_bls", "sync_nyfed"]
