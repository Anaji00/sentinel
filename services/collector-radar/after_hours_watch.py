"""
services/collector-radar/after_hours_watch.py

After the close, a covered stock's move from its regular close to its latest trade (shared/utils/day_moves.py, C1).

The radar's IEX feed prints nothing after 16:00 New York time and the extended-hours collector follows about 50 names, so a
company that reported after the bell and moved 15% was first seen at the next open (16 Dec 2026). The free plan's 15-minute
delayed consolidated feed carries after-hours trades and still gives the regular session's close as the day bar (checked
16 Dec: Lennar 69.93 at the close, 69.30 at 16:24). A move is raised when two sweeps in a row see it on the same side. One
event per stock, day and side, on the same source as the day moves, so the stock-shock rules join it to the results.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, time as dtime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

import aiohttp

from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import asset_universe, day_moves
from shared.utils.market_cap import CAPS_KEY, FALLBACK_CAPS_KEY, MODEL_MIN_MARKET_CAP_USD
from shared.utils.collector_metrics import for_service as _collector_metrics, parser_skip
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.radar.after_hours")

NY = ZoneInfo("America/New_York")
SWEEP_SEC = 300
OPENS, CLOSES = dtime(16, 10), dtime(20, 0)          # New York time; the delayed feed lags 15 minutes
CHUNK = 1000


def in_window(now: datetime) -> bool:
    """A weekday between 16:10 and 20:00 in New York."""
    ny = now.astimezone(NY)
    return ny.weekday() < 5 and OPENS <= ny.time() <= CLOSES


def read_snapshot(snap: Dict[str, Any], today: str) -> Optional[Dict[str, float]]:
    """(regular close, latest trade, move) when today's bar and an after-hours trade are both there; else None."""
    bar, trade = (snap or {}).get("dailyBar") or {}, (snap or {}).get("latestTrade") or {}
    if str(bar.get("t", ""))[:10] != today:
        return None
    try:
        traded = datetime.fromisoformat(str(trade.get("t", "")).replace("Z", "+00:00")).astimezone(NY)
    except ValueError:
        return None
    if traded.date().isoformat() != today or traded.time() < dtime(16, 1):
        return None
    pct = day_moves.after_hours_move(bar.get("c"), trade.get("p"))
    if pct is None:
        return None
    return {"regular_close": float(bar["c"]), "last_price": float(trade["p"]), "pct": pct}


async def _caps(raw: Any) -> Dict[str, float]:
    """Companies of $1B or more: the best-cap table, then figures converted from another currency for names it lacks; funds and
    other non-companies on the asset list left out (18 Dec 2026)."""
    out: Dict[str, float] = {}
    for table in (CAPS_KEY, FALLBACK_CAPS_KEY):
        for key, value in (await raw.hgetall(table) or {}).items():
            ticker = key.decode() if isinstance(key, bytes) else str(key)
            if ticker in out:
                continue
            try:
                cap = float(value.decode() if isinstance(value, bytes) else value)
            except (TypeError, ValueError):
                parser_skip("collector-radar", "after_hours_unreadable_cap")
                continue
            if cap >= MODEL_MIN_MARKET_CAP_USD:
                out[ticker] = cap
    kept, skipped = day_moves.companies_only(list(out), await asset_universe.load_asset_kinds(raw))
    if skipped:
        _collector_metrics("collector-radar").rejected("after_hours_not_a_company", len(skipped))
    return {t: out[t] for t in kept}


async def sweep(session: aiohttp.ClientSession, headers: dict, url: str, producer: Any, raw: Any,
                previous: Dict[str, float], now: datetime) -> Dict[str, float]:
    """One pass; returns this sweep's moves, which the next pass confirms against."""
    today = now.astimezone(NY).date().isoformat()
    caps = await _caps(raw)
    if not caps:
        dropped("collector_radar.after_hours_no_caps", "no market caps stored", logger)
        _collector_metrics("collector-radar").rejected("after_hours_no_caps")
        return {}
    tickers, seen, detail = sorted(caps), {}, {}
    for k in range(0, len(tickers), CHUNK):
        chunk = tickers[k:k + CHUNK]
        try:
            async with session.get(f"{url}?symbols={','.join(chunk)}&feed=delayed_sip", headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    swallowed("collector_radar.after_hours_fetch", RuntimeError(f"HTTP {resp.status}"), logger)
                    return {}
                body = await resp.json() or {}
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            swallowed("collector_radar.after_hours_fetch", exc, logger)
            return {}
        for ticker, snap in body.items():
            got = read_snapshot(snap, today)
            if got is not None:
                seen[ticker], detail[ticker] = got["pct"], got
        await asyncio.sleep(0.3)
    for ticker, pct in day_moves.after_hours_movers(seen, caps, MODEL_MIN_MARKET_CAP_USD, previous):
        key = day_moves.AFTER_HOURS_SENT_KEY.format(ticker=ticker, day=today, side="up" if pct > 0 else "down")
        if not await raw.set(key, "1", nx=True, ex=day_moves.SENT_TTL_SEC):
            continue
        d = detail[ticker]
        payload = {"ticker": ticker, "time_basis": "observed", "session": "after_hours", "after_hours_pct": pct, "prev_close": d["regular_close"],
                   "last_price": d["last_price"], "market_cap_usd": caps[ticker]}
        event = RawEvent(source=day_moves.SOURCE, type=day_moves.RAW_TYPE, occurred_at=now, raw_payload=payload)
        try:
            await producer.send(Topics.RAW_RADAR, event.model_dump(mode="json"), key=ticker)
        except Exception as exc:
            await raw.delete(key)
            swallowed("collector_radar.after_hours_publish", exc, logger, detail=ticker)
            continue
        logger.info("After-hours move: %s %+.1f%% from the close", ticker, pct)
    return seen


async def run(session: aiohttp.ClientSession, headers: dict, url: str, producer: Any, redis_client: Any) -> None:
    """Sweeps every five minutes inside the window. Off with AFTER_HOURS_MOVES=0."""
    if os.getenv("AFTER_HOURS_MOVES", "1") != "1":
        return
    raw = getattr(redis_client, "raw", redis_client)
    previous: Dict[str, float] = {}
    while True:
        now = datetime.now(timezone.utc)
        if in_window(now):
            try:
                previous = await sweep(session, headers, url, producer, raw, previous, now)
            except Exception as exc:
                swallowed("collector_radar.after_hours", exc, logger)
                previous = {}
        else:
            previous = {}
        await asyncio.sleep(SWEEP_SEC)


__all__ = ["in_window", "read_snapshot", "run", "sweep"]
