"""Record-only retail attention and sentiment, daily (26 Nov 2026, owner's yes). Table retail_attention_daily; no events, no alerts, no model
calls, no trading effect, no Reddit login. Nothing may read the table until a test written in advance passes (tests/test_retail_attention.py
guards it). Trade prints and page views are not tracked: the owner wants only sentiment and what traders talk about.

  apewisdom_all / apewisdom_4chan  mention counts (apewisdom.io states no usage terms: recorded for the owner's own research only). A snapshot
                                   taken after DAILY_AFTER_UTC: a day the host sleeps through is lost.
  adanos_reddit / adanos_x         the 100 most discussed stocks of a completed UTC day with Adanos's bullish and bearish shares, sentiment score
                                   and buzz. One request per source and day. The free key allows 250 a month and 30 days of history, so the last
                                   CATCH_UP_DAYS days are re-asked for if missing, and requests stop at ADANOS_RESERVE. Key: ADANOS_API_KEY, sent
                                   only as a header, never logged or stored. A row fetched for an older day is marked backfilled.

First row wins (ON CONFLICT DO NOTHING), so history stays as first seen. A part is done only when it stored rows, and is parked after
MAX_ATTEMPTS failed attempts a day. A 429 is never retried in the same pass. Off with RETAIL_ATTENTION=off."""
import asyncio
import logging
import os
from datetime import date, datetime, time, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

import aiohttp

from shared.db import get_timescale
from shared.utils import retail_attention as ra
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import swallowed
from shared.utils.source_coverage import record_share

logger = logging.getLogger("collector.social.retail_attention")

# A generic client name: no personal contact details are sent to outside services.
USER_AGENT = "market-research-client/1.0"
APEWISDOM_URL = "https://apewisdom.io/api/v1.0/filter/{flt}/page/{page}"
APEWISDOM_FILTERS = {"apewisdom_all": "all-stocks", "apewisdom_4chan": "4chan"}
APEWISDOM_MAX_PAGES = 15
ADANOS_URL = "https://api.adanos.com/{platform}/stocks/v1/trending"
ADANOS_SOURCES = {"adanos_reddit": "reddit", "adanos_x": "x"}
ADANOS_LIMIT = 100
ADANOS_RESERVE = 20              # monthly requests left untouched for the owner's own checks
CATCH_UP_DAYS = 3
MAX_ATTEMPTS = 3
DAILY_AFTER_UTC = time(23, 15)
CHECK_EVERY_SEC = 900
_INSERT_SQL = """
    INSERT INTO retail_attention_daily (day, ticker, source, metrics) VALUES ($1, $2, $3, $4::jsonb)
    ON CONFLICT (day, ticker, source) DO NOTHING
"""
_HAVE_SQL = "SELECT 1 AS one FROM retail_attention_daily WHERE source = $1 AND day = $2::date LIMIT 1"
_remaining: List[int] = []       # the monthly allowance last reported by Adanos, this process


def allowance_exhausted() -> bool:
    return bool(_remaining) and _remaining[-1] <= ADANOS_RESERVE


def done_key(part: str, day: date) -> str:
    return f"sentinel:retail_attention:done:{part}:{day.isoformat()}"


async def run_part(raw: Any, part: str, day: date, job: Callable[[], Awaitable[int]]) -> Optional[int]:
    """Run one part for one day unless done or parked. Done only when it stored rows; failures are counted, never raised."""
    if await raw.get(done_key(part, day)):
        return None
    tries_key = f"sentinel:retail_attention:tries:{part}:{day.isoformat()}"
    if int(await raw.get(tries_key) or 0) >= MAX_ATTEMPTS:
        return None
    await raw.incr(tries_key)
    await raw.expire(tries_key, 14 * 86400)
    try:
        rows = await job()
    except Exception as exc:
        swallowed(f"collector_social.retail_attention.{part}", exc, logger, detail=str(day))
        _collector_metrics("collector-social").upstream_error(f"retail_{part}")
        return None
    if rows > 0:
        await raw.set(done_key(part, day), str(rows), ex=14 * 86400)
    logger.info("Retail attention %s for %s: %d rows", part, day, rows)
    return rows


async def collect_apewisdom(session: Any, db: Any, source: str, day: date, raw: Any = None) -> int:
    rows: List[tuple] = []
    page, pages = 1, 1
    while page <= min(pages, APEWISDOM_MAX_PAGES):
        async with session.get(APEWISDOM_URL.format(flt=APEWISDOM_FILTERS[source], page=page), headers={"User-Agent": USER_AGENT},
                               timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"ApeWisdom HTTP {resp.status}")
            data: Dict[str, Any] = await resp.json(content_type=None)
        pages = int(data.get("pages") or 1)
        taken = datetime.now(timezone.utc).isoformat()
        rows.extend((day, t, source, {**m, "taken_at": taken}) for t, m in ra.parse_apewisdom(data))
        page += 1
        await asyncio.sleep(1.0)
    if rows:
        await db.execute_many(_INSERT_SQL, rows)
    await record_share(raw, source, page - 1, pages)
    return len(rows)


async def collect_adanos(session: Any, db: Any, source: str, day: date, backfilled: bool) -> int:
    """One request: the most discussed stocks of `day` on one platform."""
    key = os.getenv("ADANOS_API_KEY", "").strip()
    if not key:
        raise RuntimeError("ADANOS_API_KEY is not set")
    if allowance_exhausted():
        raise RuntimeError(f"Adanos monthly allowance down to the reserve of {ADANOS_RESERVE}; no request made")
    params = {"from": day.isoformat(), "to": day.isoformat(), "limit": str(ADANOS_LIMIT)}
    async with session.get(ADANOS_URL.format(platform=ADANOS_SOURCES[source]), params=params,
                           headers={"X-API-Key": key, "User-Agent": USER_AGENT}, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        left = str(resp.headers.get("X-RateLimit-Remaining-Monthly") or "")
        if left.isdigit():
            _remaining.append(int(left))
            del _remaining[:-1]
        if resp.status != 200:
            raise RuntimeError(f"Adanos HTTP {resp.status}")
        body = await resp.json(content_type=None)
    taken = datetime.now(timezone.utc).isoformat()
    rows = [(day, t, source, {**m, "taken_at": taken, "backfilled": backfilled}) for t, m in ra.parse_adanos(body)]
    if rows:
        await db.execute_many(_INSERT_SQL, rows)
    return len(rows)


async def run_once(raw: Any, now: Optional[datetime] = None) -> None:
    now = now or datetime.now(timezone.utc)
    db = await get_timescale()
    async with aiohttp.ClientSession() as session:
        if now.time() >= DAILY_AFTER_UTC:
            today = now.date()
            for source in APEWISDOM_FILTERS:
                await run_part(raw, source, today, lambda s=source: collect_apewisdom(session, db, s, today, raw))
        days = ra.completed_days(now, CATCH_UP_DAYS)
        for day in days:
            for source in ADANOS_SOURCES:
                # A stored day is never re-requested: the allowance is monthly and Redis markers can be lost.
                if await db.query(_HAVE_SQL, source, day):
                    continue
                await run_part(raw, source, day,
                               lambda s=source, d=day: collect_adanos(session, db, s, d, backfilled=d != days[-1]))


async def run_forever(redis_client: Any) -> None:
    if os.getenv("RETAIL_ATTENTION", "on").strip().lower() in ("off", "0", "false"):
        logger.info("Retail attention recorder off (RETAIL_ATTENTION)")
        return
    raw = getattr(redis_client, "raw", redis_client)
    await asyncio.sleep(60)
    while True:
        try:
            await run_once(raw)
        except Exception as exc:
            swallowed("collector_social.retail_attention.loop", exc, logger)
        await asyncio.sleep(CHECK_EVERY_SEC)
