"""One pace for each outside service whose key several collectors share.

Alpaca allows 200 data requests a minute for stocks and 200 for options, Finnhub 60 in all, and every service paced only itself. Each caller below
takes the next slot from one clock in Redis, as sec_rate does for the SEC.

  ALPACA_STOCKS, ALPACA_OPTIONS   bulk readers only (history, research surfaces, the later pages of an option chain). They are held to half the limit,
                                  so the live polls, which do not wait here, always have the other half. The trader's broker never waits.
  FINNHUB                         every request. Background readers wait their turn; the enricher and the macro quote ask only if a slot is near.

If Redis fails the caller goes on at its own spacing and the failure is counted.
API_PACE=0 turns it off.
"""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Awaitable, Callable, NamedTuple

from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("api_pace")


class Pace(NamedTuple):
    name: str
    per_minute: int
    burst: int = 0                  # requests that may go at once after a quiet spell; per_minute + burst stays inside the limit


ALPACA_STOCKS = Pace("alpaca_stocks_bulk", 100)
ALPACA_OPTIONS = Pace("alpaca_options_bulk", 100)
FINNHUB = Pace("finnhub", 48, 10)

MAX_WAIT_SEC, QUEUE_TRIES = 120.0, 5
LIVE_WAIT_SEC = 1.5
# Reserves the next slot, which can lie up to `burst` steps in the past after a quiet spell, unless the queue is already longer than the caller may wait: then nothing is reserved and -1 is returned.
_LUA = (
    "local t = redis.call('TIME'); local now = t[1] * 1000 + math.floor(t[2] / 1000); "
    "local nxt = tonumber(redis.call('GET', KEYS[1]) or '0'); local floor = now - tonumber(ARGV[1]) * tonumber(ARGV[3]); if nxt < floor then nxt = floor end; "
    "if nxt - now > tonumber(ARGV[2]) then return -1 end; "
    "redis.call('SET', KEYS[1], nxt + tonumber(ARGV[1]), 'PX', math.max(nxt - now, 0) + 60000); return math.max(nxt - now, 0)"
)


async def _redis_raw() -> Any:
    from shared.db import get_redis
    return getattr(await get_redis(), "raw", None)


_raw_provider: Callable[[], Awaitable[Any]] = _redis_raw


def enabled() -> bool:
    return os.environ.get("API_PACE", "1").strip() != "0"


async def _reserve(pace: Pace, max_wait: float) -> float:
    """Milliseconds to the reserved slot, or -1 with nothing reserved when it is further off than `max_wait` seconds."""
    raw = await asyncio.wait_for(_raw_provider(), 2.0)
    return float(await asyncio.wait_for(
        raw.eval(_LUA, 1, f"sentinel:api_pace:{pace.name}", int(60_000 / pace.per_minute), int(max_wait * 1000), pace.burst), 2.0))


async def try_slot(pace: Pace, max_wait: float = LIVE_WAIT_SEC) -> bool:
    """For a caller on a live path: wait up to `max_wait` seconds for a slot. False means do not ask now, as after a refusal."""
    if not enabled():
        return True
    try:
        wait_ms = await _reserve(pace, max_wait)
    except Exception as exc:
        swallowed("api_pace.slot", exc, logger, detail=pace.name)
        return True
    if wait_ms < 0:
        dropped("api_pace.busy", "a request was not sent because the shared limit is used up", logger, detail=pace.name)
        return False
    await asyncio.sleep(wait_ms / 1000)
    return True


async def slot(pace: Pace) -> None:
    """For a background reader: wait as long as it takes, a full queue being asked again after MAX_WAIT_SEC, a few times at most."""
    for _ in range(QUEUE_TRIES if enabled() else 0):
        try:
            wait_ms = await _reserve(pace, MAX_WAIT_SEC)
        except Exception as exc:
            swallowed("api_pace.slot", exc, logger, detail=pace.name)
            return
        await asyncio.sleep(MAX_WAIT_SEC if wait_ms < 0 else wait_ms / 1000)
        if wait_ms >= 0:
            return
        dropped("api_pace.queue_full", "more requests are waiting than the service allows in two minutes", logger, detail=pace.name)


__all__ = ["ALPACA_OPTIONS", "ALPACA_STOCKS", "FINNHUB", "Pace", "slot", "try_slot"]
