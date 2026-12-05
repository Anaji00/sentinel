"""
services/collector-macro/alt_wiki.py

Daily Wikipedia page views by people for the 800 most traded companies with an English article (CC0 data, no key). One request per article,
paced well inside Wikimedia's limit for clients that give no contact address. The first pass reads the history from 2019 and takes about
an hour and a half; later passes read the new days. Measurement only: nothing here reaches an alert, the model or the trader.
"""
from __future__ import annotations

import asyncio
import logging
import os
import urllib.parse
from datetime import date, timedelta
from typing import Any, Dict, List, Optional, Tuple

from shared.utils import altdata_wiki as wiki
from shared.utils.altdata_feed import run_feed
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.macro.alt_wiki")

CHECK_INTERVAL_SEC = 24 * 3600
FIRST_DAY = date(2019, 1, 1)
UNIVERSE = 800
# Wikimedia allows clients without a contact address about 10 requests a minute; with one (WIKIMEDIA_CONTACT) about 200.
PAUSE_ANONYMOUS_SEC, PAUSE_WITH_CONTACT_SEC = 6.5, 1.0
MAX_THROTTLES, MAX_RETRY_AFTER_SEC, PARK_AFTER_MISSING = 5, 300, 3
# Name resolution fails in short bursts on this host: one lost request costs that article only; this many in a row ends the pass.
MAX_LOST_IN_A_ROW, LOST_PAUSE_SEC = 5, 30
SPARQL_URL = "https://query.wikidata.org/sparql"
VIEWS_URL = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/{article}/daily/{start}/{end}"
FEATURE = "alt_wiki_attention"

_TOP_SQL = """
    SELECT ticker FROM daily_bars WHERE day >= $1 AND day < $2 AND ticker = ANY($3::text[])
    GROUP BY ticker HAVING count(*) >= 40 ORDER BY percentile_cont(0.5) WITHIN GROUP (ORDER BY close * volume) DESC LIMIT $4
"""
_ARTICLES_SQL = """
    SELECT a.ticker, a.article, max(v.day) AS last_day FROM wiki_articles a LEFT JOIN wiki_pageviews_daily v USING (ticker)
    WHERE a.missing < $1 GROUP BY a.ticker, a.article, a.rank ORDER BY a.rank
"""
_VIEWS_INSERT = "INSERT INTO wiki_pageviews_daily (ticker, day, views) VALUES ($1, $2, $3) ON CONFLICT (ticker, day) DO NOTHING"
_FEATURE_INSERT = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO NOTHING
"""


def user_agent() -> str:
    contact = (os.getenv("WIKIMEDIA_CONTACT") or "").strip()
    return "Sentinel-Intelligence-Platform/1.0" + (f" ({contact})" if contact else "")


def pause_seconds() -> float:
    return PAUSE_WITH_CONTACT_SEC if (os.getenv("WIKIMEDIA_CONTACT") or "").strip() else PAUSE_ANONYMOUS_SEC


async def map_universe(session: Any, db: Any, today: date) -> int:
    """Once: the registered universe stays as first chosen."""
    async with session.get(SPARQL_URL, params={"query": wiki.SPARQL, "format": "json"}) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Wikidata query HTTP {resp.status}")
        mapping = wiki.parse_mapping(await resp.json(content_type=None))
    top = await db.query(_TOP_SQL, today - timedelta(days=95), today, sorted(mapping), UNIVERSE) or []
    if not top:
        raise RuntimeError("no mapped ticker has recent daily bars")
    await db.execute_many("INSERT INTO wiki_articles (ticker, article, rank) VALUES ($1, $2, $3) ON CONFLICT (ticker) DO NOTHING",
                          [(r["ticker"], mapping[r["ticker"]], i + 1) for i, r in enumerate(top)])
    return len(top)


async def fetch_views(session: Any, article: str, start: date, end: date) -> Tuple[int, List[Tuple[date, int]], float]:
    """(status, rows, seconds the server asked us to wait)."""
    url = VIEWS_URL.format(article=urllib.parse.quote(article, safe=""), start=f"{start:%Y%m%d}", end=f"{end:%Y%m%d}")
    async with session.get(url) as resp:
        if resp.status == 200:
            return 200, wiki.parse_views(await resp.json(content_type=None)), 0.0
        try:
            wait = float(resp.headers.get("Retry-After") or 30)
        except ValueError:
            wait = 30.0
        return resp.status, [], wait


async def write_features(db: Any, today: date) -> int:
    """Today's attention figure per company, from the views known today."""
    end = wiki.last_wednesday(today - timedelta(days=2))
    rows = await db.query("SELECT ticker, day, views FROM wiki_pageviews_daily WHERE day > $1 AND day <= $2",
                          end - timedelta(days=wiki.RECENT_DAYS + wiki.BASE_DAYS), end) or []
    series: Dict[str, Dict[date, int]] = {}
    for r in rows:
        series.setdefault(r["ticker"], {})[r["day"]] = r["views"]
    out = [(t, today, FEATURE, v, "wikimedia_pageviews") for t, s in series.items() if (v := wiki.attention(s, end)) is not None]
    if out:
        await db.execute_many(_FEATURE_INSERT, out)
    return len(out)


async def sync_wiki(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    if not (await db.query("SELECT 1 FROM wiki_articles LIMIT 1")):
        logger.info("Wikipedia views: mapped %s companies to articles", await map_universe(session, db, today))
    end = today - timedelta(days=1)
    added = throttled = failed = done = lost = lost_in_a_row = 0
    for item in await db.query(_ARTICLES_SQL, PARK_AFTER_MISSING) or []:
        start = item["last_day"] + timedelta(days=1) if item["last_day"] else FIRST_DAY
        if start > end:
            continue
        try:
            status, rows, wait = await fetch_views(session, item["article"], start, end)
        except Exception as e:               # contained per article; the next pass reads it from where it stopped
            swallowed("collector_macro.alt_wiki.article", e, logger)
            lost += 1
            lost_in_a_row += 1
            if lost_in_a_row >= MAX_LOST_IN_A_ROW:
                raise RuntimeError(f"{lost_in_a_row} requests in a row failed, last {type(e).__name__} ({added} rows added)")
            await asyncio.sleep(LOST_PAUSE_SEC)
            continue
        lost_in_a_row = 0
        if status == 200 and rows:
            await db.execute_many(_VIEWS_INSERT, [(item["ticker"], d, v) for d, v in rows])
            added += len(rows)
        elif status == 404 and not item["last_day"]:
            await db.execute("UPDATE wiki_articles SET missing = missing + 1 WHERE ticker = $1", item["ticker"])
        elif status == 429:
            throttled += 1
            if throttled >= MAX_THROTTLES:
                raise RuntimeError(f"Wikimedia throttled {throttled} times; stopped after {done} articles ({added} rows added)")
            await asyncio.sleep(min(wait, MAX_RETRY_AFTER_SEC))
        elif status not in (200, 404):
            failed += 1
            if failed >= MAX_THROTTLES:
                raise RuntimeError(f"Wikimedia refused {failed} requests, last HTTP {status} ({added} rows added)")
        done += 1
        if done % 100 == 0:
            logger.info("Wikipedia views: %s articles read, %s rows", done, added)
        await asyncio.sleep(pause_seconds())
    if lost:                                 # an incomplete pass is retried soon and is not reported as a success
        raise RuntimeError(f"{lost} article requests failed ({done} read, {added} rows added)")
    await write_features(db, today)
    newest = await db.query("SELECT max(day) AS d FROM wiki_pageviews_daily")
    return added, newest[0]["d"] if newest else None, f"{done} articles read, {failed} refused, {throttled} throttled"


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    await asyncio.sleep(420)
    failures = 0
    while True:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90), headers={"User-Agent": user_agent()}) as session:
                ok = await run_feed("wikipedia", sync_wiki, session, await get_timescale())
            failures = 0 if ok else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.alt_wiki", e, logger)
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC))


__all__ = ["fetch_views", "map_universe", "run_forever", "sync_wiki", "write_features"]
