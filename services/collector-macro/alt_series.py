"""
services/collector-macro/alt_series.py

npm downloads, Indeed US job postings, BTS border crossings and the US Drought Monitor into alt_series (shared/utils/altdata_series.py),
and IMF monthly commodity prices and inflation (shared/utils/altdata_imf.py), read on a schedule only when switched on,
and BIS month-end central bank policy rates and inflation abroad (shared/utils/altdata_bis.py).
All free and keyless. A changed past figure is kept as a new row. Measurement only: nothing here reaches the model or the trader.
"""
from __future__ import annotations

import asyncio
import logging
import urllib.parse
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from shared.utils import altdata_bis as bis
from shared.utils import altdata_imf as imf
from shared.utils import altdata_series as alts
from shared.utils.altdata_feed import Sync, run_feed
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.macro.alt_series")

CHECK_INTERVAL_SEC = 12 * 3600
REQUEST_PAUSE_SEC = 1.0
# npm answered 429 after about twenty requests a second apart (3 Dec 2026).
NPM_PAUSE_SEC = 8.0
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"
NPM_URL = "https://api.npmjs.org/downloads/range/{start}:{end}/{package}"
NPM_FIRST_DAY, NPM_SPAN_DAYS, NPM_LOOKBACK_DAYS = date(2019, 1, 1), 500, 14
INDEED_URL = "https://raw.githubusercontent.com/hiring-lab/job_postings_tracker/master/US/aggregate_job_postings_US.csv"
BTS_URL = "https://data.bts.gov/resource/keg4-3bc2.json"
DROUGHT_URL = "https://usdmdataservices.unl.edu/api/USStatistics/GetDroughtSeverityStatisticsByAreaPercent"
FIRST_YEAR = 2016

_STORED = """
    SELECT DISTINCT ON (series, obs_date) series, obs_date, value FROM alt_series
    WHERE feed = $1 AND obs_date BETWEEN $2 AND $3 ORDER BY series, obs_date, first_seen_at DESC
"""
_INSERT = "INSERT INTO alt_series (feed, series, obs_date, value, backfill) VALUES ($1, $2, $3, $4, $5)"
_NEWEST = "SELECT max(obs_date) AS d FROM alt_series WHERE feed = $1"
_FIRST_DONE = "SELECT 1 FROM altdata_fetch_log WHERE feed = $1 AND ok LIMIT 1"


async def store(db: Any, feed: str, points: List[alts.Point], backfill: bool) -> int:
    """New and changed values only."""
    if not points:
        return 0
    days = [p.obs_date for p in points]
    held = {(r["series"], r["obs_date"]): float(r["value"]) for r in await db.query(_STORED, feed, min(days), max(days)) or []}
    fresh = [p for p in points if held.get((p.series, p.obs_date)) != p.value]
    if fresh:
        await db.execute_many(_INSERT, [(feed, p.series, p.obs_date, p.value, backfill) for p in fresh])
    return len(fresh)


async def _done_before(db: Any, feed: str) -> bool:
    return bool(await db.query(_FIRST_DONE, feed))


async def _text(session: Any, url: str, params: Optional[Dict[str, str]] = None) -> str:
    async with session.get(url, params=params) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url.split('?')[0]}")
        return await resp.text()


async def _json(session: Any, url: str, params: Optional[Dict[str, str]] = None) -> Any:
    async with session.get(url, params=params) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url.split('?')[0]}")
        return await resp.json(content_type=None)


async def _newest(db: Any, feed: str) -> Optional[date]:
    rows = await db.query(_NEWEST, feed)
    return rows[0]["d"] if rows else None


async def sync_npm(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    held = {r["series"]: r["d"] for r in await db.query("SELECT series, max(obs_date) AS d FROM alt_series WHERE feed = 'npm' GROUP BY 1") or []}
    end = today - timedelta(days=1)
    added, bad = 0, []
    for ticker, package in alts.NPM_PACKAGES.items():
        have = held.get(ticker)
        start = have - timedelta(days=NPM_LOOKBACK_DAYS) if have else NPM_FIRST_DAY
        points: List[alts.Point] = []
        try:                                   # one package's failure costs that package only
            while start <= end:
                stop = min(start + timedelta(days=NPM_SPAN_DAYS), end)
                url = NPM_URL.format(start=start, end=stop, package=urllib.parse.quote(package, safe="@/"))
                points += alts.parse_npm(await _json(session, url), ticker)
                start = stop + timedelta(days=1)
                await asyncio.sleep(NPM_PAUSE_SEC)
            added += await store(db, "npm", points, backfill=have is None)
        except Exception as e:
            swallowed("collector_macro.alt_series.npm_package", e, logger)
            bad.append(ticker)
            if "HTTP 429" in str(e):           # asked to slow down: end the pass, the next one reads what is missing
                bad += [t for t in list(alts.NPM_PACKAGES)[list(alts.NPM_PACKAGES).index(ticker) + 1:]]
                break
    if bad:
        raise RuntimeError(f"npm: {len(bad)} package(s) unread: {', '.join(bad)} ({added} rows added)")
    return added, await _newest(db, "npm"), f"{len(alts.NPM_PACKAGES)} packages read"


async def sync_indeed(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    points = alts.parse_indeed(await _text(session, INDEED_URL))
    added = await store(db, "indeed", points, backfill=not await _done_before(db, "indeed"))
    return added, await _newest(db, "indeed"), "postings file read"


async def sync_bts(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    measures = ", ".join(f"'{m}'" for m in alts.BTS_MEASURES)
    rows = await _json(session, BTS_URL, {"$select": "date,measure,sum(value) as total", "$group": "date,measure",
                                          "$where": f"measure in({measures}) and date >= '{FIRST_YEAR}-01-01'", "$limit": "5000"})
    added = await store(db, "bts", alts.parse_bts(rows), backfill=not await _done_before(db, "bts"))
    return added, await _newest(db, "bts"), "monthly totals read"


async def sync_drought(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    text = await _text(session, DROUGHT_URL, {"aoi": "us", "startdate": f"1/1/{FIRST_YEAR}", "enddate": f"{today.month}/{today.day}/{today.year}",
                                              "statisticsType": "1"})
    added = await store(db, "drought", alts.parse_drought(text), backfill=not await _done_before(db, "drought"))
    return added, await _newest(db, "drought"), "weekly maps read"


async def sync_imf(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    points: List[alts.Point] = []
    for query in imf.QUERIES:
        async with session.get(imf.BASE + query, params={"startPeriod": str(today.year - imf.YEARS_BACK)}) as resp:
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status} from {imf.BASE}{query.split('/')[0]}")
            body = await resp.read()
        found, unread = imf.parse(body)
        if unread:
            dropped("collector_macro.alt_series.imf_observation", f"{unread} IMF observations had no readable value", logger)
            _collector_metrics("collector-macro").rejected("imf_unreadable_observation")
        points += found
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    added = await store(db, "imf", points, backfill=not await _done_before(db, "imf"))
    missing = sorted(set(imf.SERIES) - {p.series for p in points})
    if missing:
        raise RuntimeError(f"imf: {len(missing)} series missing: {', '.join(missing)} ({added} rows added)")
    return added, await _newest(db, "imf"), f"{len(imf.SERIES)} monthly series read"


async def sync_bis(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    points: List[alts.Point] = []
    for prefix, areas, url in bis.QUERIES:
        found, unread = bis.parse(await _text(session, url, {"startPeriod": str(today.year - bis.YEARS_BACK), "format": "csv"}), prefix, areas)
        if unread:
            dropped("collector_macro.alt_series.bis_observation", f"{unread} BIS rows had no readable value", logger)
            _collector_metrics("collector-macro").rejected("bis_unreadable_observation")
        points += found
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    added = await store(db, "bis", points, backfill=not await _done_before(db, "bis"))
    missing = sorted(set(bis.SERIES) - {p.series for p in points})
    if missing:
        raise RuntimeError(f"bis: {len(missing)} series missing: {', '.join(missing)} ({added} rows added)")
    return added, await _newest(db, "bis"), f"{len(bis.SERIES)} monthly series read"


FEEDS: Dict[str, Sync] = {"npm": sync_npm, "indeed": sync_indeed, "bts": sync_bts, "drought": sync_drought, "bis": sync_bis}


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    await asyncio.sleep(480)
    failures = 0
    while True:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120), headers={"User-Agent": USER_AGENT}) as session:
                db = await get_timescale()
                feeds = {**FEEDS, **({"imf": sync_imf} if imf.enabled() else {})}
                results = [await run_feed(name, sync, session, db) for name, sync in feeds.items()]
            failures = 0 if all(results) else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.alt_series", e, logger)
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC))


__all__ = ["FEEDS", "run_forever", "store", "sync_bis", "sync_bts", "sync_drought", "sync_imf", "sync_indeed", "sync_npm"]
