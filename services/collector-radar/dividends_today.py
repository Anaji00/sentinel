"""
services/collector-radar/dividends_today.py

Today's cash dividends for the symbols a sweep is about to call a big move (shared/utils/dividends.py). One request per batch of
new symbols, remembered for the day, so a sweep asks only about symbols it has not asked about today. A failed request is
counted and the move is measured unadjusted, as before.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Dict, Iterable, Set

import aiohttp

from shared.utils import dividends
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.radar.dividends")

_day = ""
_asked: Set[str] = set()
_cash: Dict[str, float] = {}


async def cash_today(session: aiohttp.ClientSession, headers: dict, symbols: Iterable[str], today: str) -> Dict[str, float]:
    """{symbol: dividend going ex today} for those of `symbols` that have one."""
    global _day
    if _day != today:
        _day = today
        _asked.clear()
        _cash.clear()
    wanted = sorted({str(s).upper() for s in symbols} - _asked)
    for k in range(0, len(wanted), dividends.MAX_SYMBOLS):
        chunk = wanted[k:k + dividends.MAX_SYMBOLS]
        params = {"symbols": ",".join(chunk), "types": "cash_dividend", "start": today, "end": today}
        try:
            async with session.get(dividends.URL, params=params, headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"corporate actions HTTP {resp.status}")
                body = await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, RuntimeError) as exc:
            swallowed("collector_radar.dividends", exc, logger)
            continue
        _cash.update(dividends.cash_on(body, today))
        _asked.update(chunk)
    return {s: _cash[s] for s in symbols if s in _cash}


__all__ = ["cash_today"]
