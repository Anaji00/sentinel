"""
services/collector-radar/day_move_watch.py

Raises one event when a covered stock ($1B or more) moves 8 points or more beyond SPY on the day (shared/utils/day_moves.py).

Made from the sweep the radar has already done, plus one snapshot for SPY, which the radar's company-only universe leaves out.
One event per stock, day and direction. The radar agent's model is not called for these: the payload carries no notional or
z-score, and the agent's admission check needs one.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Tuple

import aiohttp

from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import day_moves, sector_wave
from shared.utils import asset_universe
from shared.utils.market_cap import CAPS_KEY, FALLBACK_CAPS_KEY, MODEL_MIN_MARKET_CAP_USD
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.radar.day_moves")


async def spy_day_pct(session: aiohttp.ClientSession, headers: dict, url: str, feed: str, today: str) -> Optional[float]:
    """SPY's move on the day from the same feed as the sweep; None when its bar is not today's or the request fails."""
    try:
        async with session.get(f"{url}?symbols=SPY&feed={feed}", headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                swallowed("collector_radar.day_move_spy", RuntimeError(f"HTTP {resp.status}"), logger)
                return None
            snap = ((await resp.json()) or {}).get("SPY") or {}
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        swallowed("collector_radar.day_move_spy", exc, logger)
        return None
    day_bar, prev_bar = snap.get("dailyBar") or {}, snap.get("prevDailyBar") or {}
    close, previous = float(day_bar.get("c") or 0.0), float(prev_bar.get("c") or 0.0)
    if str(day_bar.get("t", ""))[:10] != today or close <= 0 or previous <= 0:
        return None
    return (close / previous - 1.0) * 100.0


async def caps_for(raw: Any, tickers: List[str]) -> Optional[Dict[str, float]]:
    """Best-known caps for `tickers`: the six-hourly table, else a figure converted from another currency. None when Redis fails."""
    try:
        best = await raw.hmget(CAPS_KEY, tickers)
        converted = await raw.hmget(FALLBACK_CAPS_KEY, tickers)
    except Exception as exc:
        swallowed("collector_radar.day_move_caps", exc, logger)
        return None
    return day_moves.merged_caps(tickers, best, converted)


async def _queue_uncapped(raw: Any, tickers: List[str], today: str) -> None:
    """Companies past every bar but the cap's: queued so the radar looks their cap up first, and each counted once a day."""
    for ticker in tickers:
        try:
            added = await raw.sadd(day_moves.NEEDS_CAP_KEY, ticker)
            await raw.expire(day_moves.NEEDS_CAP_KEY, day_moves.NEEDS_CAP_TTL_SEC)
        except Exception as exc:
            swallowed("collector_radar.day_move_needs_cap", exc, logger, detail=ticker)
            return
        if added:
            dropped("collector_radar.day_move_no_cap", "a company past every move bar has no cap on file", logger, detail=f"{ticker} {today}")


async def _store_breadth(raw: Any, today: str, counts: Dict[str, int]) -> None:
    """Today's count of covered stocks up or down 8%, read by the fund watch for the market-day headline; each sweep replaces it."""
    try:
        await raw.set(day_moves.BREADTH_KEY.format(day=today), json.dumps(counts), ex=day_moves.BREADTH_TTL_SEC)
    except Exception as exc:
        swallowed("collector_radar.breadth_store", exc, logger)


async def _clear_breadth(raw: Any, today: str) -> None:
    """Drops today's count when it cannot be known, so an earlier count is not quoted for a later sweep."""
    try:
        await raw.delete(day_moves.BREADTH_KEY.format(day=today))
    except Exception as exc:
        swallowed("collector_radar.breadth_clear", exc, logger)


async def check(producer: Any, redis_client: Any, moves: Mapping[str, Mapping[str, float]],
                dollar_volume: Mapping[str, float], today: str, moment: datetime, spy: Optional[float]) -> int:
    """One pass over the sweep's moves. `dollar_volume` holds only stocks whose daily bar is today's. Returns events raised."""
    if os.getenv("DAY_MOVE_EVENTS", "1") != "1" or not dollar_volume or spy is None:
        return 0                      # no SPY move today (weekend, holiday, a failed request): nothing to measure against
    raw = getattr(redis_client, "raw", redis_client)
    candidates = [t for t, m in moves.items() if t in dollar_volume and abs(m.get("day_pct") or 0.0) >= day_moves.MIN_MOVE_PCT]
    candidates, funds = day_moves.companies_only(candidates, await asset_universe.load_asset_kinds(raw))
    if funds:
        _collector_metrics("collector-radar").rejected("day_move_not_a_company", len(funds))
    if not candidates:
        # None past 8% now: the count is stored as zero, so an earlier sweep's count is not quoted later in the day.
        await _store_breadth(raw, today, {"up": 0, "down": 0})
        return 0
    known = await caps_for(raw, candidates)
    if known is None:
        return 0
    caps: Dict[str, float] = {t: known.get(t, 0.0) for t in candidates}
    if known:
        await _store_breadth(raw, today, day_moves.breadth({t: moves[t] for t in candidates}, caps, MODEL_MIN_MARKET_CAP_USD))
    else:
        # No cap on file for any mover (the numbers job has not written them): the count is unknown, not zero, so the
        # market-day headline leaves it out (code review, 17 Dec 2026).
        await _clear_breadth(raw, today)
    raised = 0
    movers = day_moves.big_movers({t: moves[t] for t in candidates}, caps, dollar_volume, spy, MODEL_MIN_MARKET_CAP_USD)
    uncapped = [t for t, _d, _e in day_moves.big_movers({t: moves[t] for t in candidates}, caps, dollar_volume, spy, 0.0)
                if caps.get(t, 0.0) <= 0]
    if uncapped:
        await _queue_uncapped(raw, uncapped, today)
    for ticker, move, _excess in movers:
        key = day_moves.SENT_KEY.format(ticker=ticker, day=today, side="up" if move > 0 else "down")
        if not await raw.set(key, "1", nx=True, ex=day_moves.SENT_TTL_SEC):
            continue
        event = RawEvent(source=day_moves.SOURCE, type=day_moves.RAW_TYPE, occurred_at=moment,
                         raw_payload={**day_moves.payload(ticker, moves[ticker], spy, caps[ticker], dollar_volume[ticker]), "time_basis": "observed"})
        try:
            await producer.send(Topics.RAW_RADAR, event.model_dump(mode="json"), key=ticker)
        except Exception as exc:
            await raw.delete(key)          # not said, so it must be allowed to be said on the next sweep
            swallowed("collector_radar.day_move_publish", exc, logger, detail=ticker)
            continue
        raised += 1
        logger.info("Day move: %s %+.1f%% (SPY %+.1f%%)", ticker, move, spy)
    return raised + await sector_waves(producer, raw, movers, today, moment, spy)


async def sector_waves(producer: Any, raw: Any, movers: List[Tuple[str, float, float]], today: str, moment: datetime,
                       spy: float) -> int:
    """One event per sector, side and day when five or more of the day's big movers share a sector. Off with SECTOR_WAVE_EVENTS=0."""
    if os.getenv("SECTOR_WAVE_EVENTS", "1") != "1" or len(movers) < sector_wave.MIN_MEMBERS:
        return 0
    tickers = [t for t, _day, _excess in movers]
    try:
        values = await raw.hmget(sector_wave.SECTORS_KEY, tickers)
    except Exception as exc:
        swallowed("collector_radar.sector_wave_map", exc, logger)
        return 0
    sectors = {t: (v.decode() if isinstance(v, bytes) else str(v)) for t, v in zip(tickers, values) if v is not None}
    if not sectors:
        dropped("collector_radar.sector_wave_no_map", "no sectors stored; the numbers job writes them", logger)
        _collector_metrics("collector-radar").rejected("sector_wave_no_map")
        return 0
    raised = 0
    for sector, side, members in sector_wave.waves([(t, excess) for t, _day, excess in movers], sectors):
        key = sector_wave.SENT_KEY.format(sector=sector_wave.slug(sector), day=today, side=side)
        if not await raw.set(key, "1", nx=True, ex=sector_wave.SENT_TTL_SEC):
            continue
        event = RawEvent(source=sector_wave.SOURCE, type=sector_wave.RAW_TYPE, occurred_at=moment,
                         raw_payload={**sector_wave.payload(sector, side, members, spy), "time_basis": "observed"})
        try:
            await producer.send(Topics.RAW_RADAR, event.model_dump(mode="json"), key=sector_wave.slug(sector))
        except Exception as exc:
            await raw.delete(key)
            swallowed("collector_radar.sector_wave_publish", exc, logger, detail=sector)
            continue
        raised += 1
        logger.info("Sector wave: %s %s, %d stocks (%s)", sector, side, len(members), ", ".join(t for t, _ in members[:6]))
    return raised
