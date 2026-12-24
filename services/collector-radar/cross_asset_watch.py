"""
services/collector-radar/cross_asset_watch.py

Raises one event when a commodity fund or a country fund has an unusual day (shared/utils/cross_asset.py).

It asks for its own snapshots because the radar's universe leaves some of these funds out (USO, UNG, GLD, FXI, INDA), and
from the consolidated feed, fifteen minutes late, because the exchange feed barely trades the small country funds. One
request a sweep; one event per fund, direction and session.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

import aiohttp

try:
    import dividends_today
except ImportError:                    # loaded by path (tests), not from the radar's own folder
    import importlib.util as _ilu
    from pathlib import Path as _Path
    _spec = _ilu.spec_from_file_location("dividends_today", _Path(__file__).with_name("dividends_today.py"))
    dividends_today = _ilu.module_from_spec(_spec)
    _spec.loader.exec_module(dividends_today)

from shared.db import get_timescale
from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import cross_asset, day_moves, dividends, synth_context
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.radar.cross_asset")

NY = ZoneInfo("America/New_York")
SENT_KEY = "sentinel:cross_asset:{fund}:{day}:{side}"
SENT_TTL_SEC = 3 * 86400
_CLOSES_SQL = ("SELECT ticker, close FROM daily_bars WHERE ticker = ANY($1::text[]) "
               "AND day > current_date - 370 AND day < current_date ORDER BY ticker, day")

_sigmas: Dict[str, Optional[float]] = {}
_sigma_day = ""
_sigma_funds: tuple = ()


async def _fund_sigmas(today: str, funds: tuple) -> Dict[str, Optional[float]]:
    """Each fund's usual daily move, read once a day. A failed read leaves the ceilings in force and is tried again."""
    global _sigma_day, _sigma_funds
    if _sigma_day == today and _sigma_funds == funds:
        return _sigmas
    try:
        # One attempt, not the startup ladder. These sigmas are read once a day and
        # the ceilings below stand without them, but this runs inside the radar's
        # sweep: twelve doubling retries against a database that is down would hold
        # the sweep for over half an hour and publish no movers the whole time.
        db = await get_timescale(retries=1)
        rows = await db.query(_CLOSES_SQL, list(funds))
    except Exception as exc:
        swallowed("collector_radar.cross_asset_history", exc, logger)
        return _sigmas
    closes: Dict[str, list] = {}
    for row in rows:
        closes.setdefault(row["ticker"], []).append(float(row["close"]))
    _sigmas.clear()
    _sigmas.update({fund: cross_asset.daily_sigma(series) for fund, series in closes.items()})
    _sigma_day, _sigma_funds = today, funds
    return _sigmas


async def _breadth(raw: Any, today: str) -> Optional[dict]:
    """The day-move sweep's count of covered stocks up or down 8% today; None when it has not run or cannot be read."""
    try:
        blob = await raw.get(day_moves.BREADTH_KEY.format(day=today))
        return json.loads(blob) if blob else None
    except Exception as exc:
        swallowed("collector_radar.breadth_read", exc, logger)
        return None


async def check(session: aiohttp.ClientSession, producer: Any, redis_client: Any, headers: dict, url: str,
                now: Optional[datetime] = None) -> int:
    """One pass over the funds. Returns how many events were raised."""
    raw = getattr(redis_client, "raw", redis_client)
    moment = now or datetime.now(timezone.utc)
    funds = cross_asset.FUNDS
    try:
        stored = await raw.hgetall(cross_asset.MODEL_WATCH_KEY)
        funds += tuple(s for s in sorted(synth_context.live_watches(stored, moment.timestamp())) if s not in funds)
    except Exception as exc:
        swallowed("collector_radar.cross_asset_model_watches", exc, logger)
    try:
        async with session.get(f"{url}?symbols={','.join(funds)}&feed=delayed_sip", headers=headers,
                               timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status != 200:
                swallowed("collector_radar.cross_asset_snapshot", RuntimeError(f"HTTP {resp.status}"), logger)
                return 0
            snapshots = await resp.json() or {}
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        swallowed("collector_radar.cross_asset_snapshot", exc, logger)
        return 0

    today = moment.astimezone(NY).date().isoformat()
    sigmas = await _fund_sigmas(today, funds)
    raised = 0
    for fund in funds:
        snap = snapshots.get(fund) or {}
        day_bar, prev_bar = snap.get("dailyBar") or {}, snap.get("prevDailyBar") or {}
        # Yesterday's bar is still "today's" until the fund trades again: a weekend must not repeat Friday.
        if str(day_bar.get("t", ""))[:10] != today:
            continue
        close, previous = float(day_bar.get("c") or 0.0), float(prev_bar.get("c") or 0.0)
        if close <= 0 or previous <= 0:
            continue
        move = (close / previous - 1.0) * 100.0
        limit = cross_asset.threshold(fund, sigmas.get(fund))
        if abs(move) < limit:
            continue
        # A dividend going ex today is not a fall (16 Dec 2026, X2): Turkey's -5.1% on 15 Dec was all dividend.
        cash = (await dividends_today.cash_today(session, headers, [fund], today)).get(fund)
        if cash:
            adjusted = dividends.adjusted_move(close, previous, cash)
            if adjusted is not None:
                logger.info("%s goes ex-dividend today ($%.4f): %+.2f%% becomes %+.2f%%", fund, cash, move, adjusted)
                move = adjusted
                if abs(move) < limit:
                    continue
        key = SENT_KEY.format(fund=fund, day=today, side="up" if move > 0 else "down")
        if not await raw.set(key, "1", nx=True, ex=SENT_TTL_SEC):
            continue
        counts = await _breadth(raw, today) if fund in cross_asset.MARKET_FUNDS else None
        event = RawEvent(source=cross_asset.SOURCE, type=cross_asset.RAW_TYPE, occurred_at=moment,
                         raw_payload={**cross_asset.payload(fund, move, limit, close, counts), "time_basis": "observed"})
        try:
            await producer.send(Topics.RAW_RADAR, event.model_dump(mode="json"), key=fund)
        except Exception as exc:
            await raw.delete(key)          # not said, so it must be allowed to be said on the next sweep
            swallowed("collector_radar.cross_asset_publish", exc, logger, detail=fund)
            continue
        raised += 1
        logger.warning("Unusual day: %s %+.1f%% (its bar is %.1f%%)", fund, move, limit)
    return raised
