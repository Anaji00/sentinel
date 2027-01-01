"""
services/collector-tradfi/extended_prints.py

Pre-market and after-hours blocks from the consolidated (SIP) tape, one event per print (shared/utils/block_prints.py).

The snapshot poller used to raise these from IEX minute bars: a minute's IEX volume is not a print, and the first poll
after the close read the closing auction (18 Dec 2026). The free plan serves the SIP tape once it is 15 minutes old, so this
reads it 16 minutes late, in windows of at most ten minutes, over the names the poller watches outside regular hours. Each
print of a block's size keeps its own time, trade id, venue and conditions, and is published once (a Redis key per trade id).

A block is at least eight times the stock's typical regular-hours print (block_prints.size_bar), read from the websocket's
baseline and never fed from here, and a stock raises at most one a minute, its largest print: a dry run over 17 Dec's evening
gave 2,703 prints of $200k or more in 40 minutes, most of them closing-price reports and Micron's earnings tape.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from shared.utils.block_prints import Print

import aiohttp

from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import block_prints, stock_trades, switches
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.source_coverage import record_share

logger = logging.getLogger("collector.tradfi.extended_prints")

TRADES_URL = "https://data.alpaca.markets/v2/stocks/trades"
BARS_URL = "https://data.alpaca.markets/v2/stocks/bars"
CHUNK = 100                      # symbols per request
MAX_PAGES_PER_PASS = 40          # 10,000 prints a page; past this the rest of the window is counted and skipped
PASS_SEC = 60
SOURCE = "alpaca_extended_hours"


async def _fetch_window(session: aiohttp.ClientSession, headers: Dict[str, str], symbols: List[str], start: datetime,
                        end: datetime) -> Tuple[Dict[str, List[Dict[str, Any]]], str]:
    """({symbol: prints in time order}, "ok" | "budget" | "failed"): "budget" when the page budget ran out."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    pages = 0
    for k in range(0, len(symbols), CHUNK):
        token: Optional[str] = None
        while True:
            if pages >= MAX_PAGES_PER_PASS:
                return out, "budget"
            params = {"symbols": ",".join(symbols[k:k + CHUNK]), "start": start.isoformat().replace("+00:00", "Z"),
                      "end": end.isoformat().replace("+00:00", "Z"), "limit": "10000", "feed": "sip", "sort": "asc"}
            if token:
                params["page_token"] = token
            try:
                async with session.get(TRADES_URL, params=params, headers=headers,
                                       timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"HTTP {resp.status}")
                    body = await resp.json() or {}
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as exc:
                swallowed("collector_tradfi.extended_prints_fetch", exc, logger)
                return out, "failed"
            pages += 1
            for sym, rows in (body.get("trades") or {}).items():
                out.setdefault(sym, []).extend(rows or [])
            token = body.get("next_page_token")
            if not token:
                break
    return out, "ok"


def _close_wanted() -> bool:
    return switches.set_on(switches.STOCK_TRADE_WORDS) or switches.set_on(switches.STOCK_ALERTS_NEED_STRONG)


async def _official_closes(session: aiohttp.ClientSession, headers: Dict[str, str], symbols: List[str], session_name: str, now: datetime,
                           known: Dict[Tuple[str, str, str], Optional[float]]) -> Dict[str, float]:
    """The official close an extended-hours print can be at: today's after the bell, the last one before the open. Each stock is asked for once a session;
    a failed request is counted and asked again next pass, and a stock without one is left out."""
    day = now.astimezone(block_prints.NY).date()
    for key in [k for k in known if k[0] != day.isoformat()]:
        del known[key]
    missing = [s for s in symbols if (day.isoformat(), session_name, s) not in known]
    for k in range(0, len(missing), CHUNK):
        part = missing[k:k + CHUNK]
        params = {"symbols": ",".join(part), "timeframe": "1Day", "start": (day - timedelta(days=6)).isoformat(), "limit": "1000", "feed": "sip",
                  "end": (now - block_prints.SIP_DELAY).isoformat().replace("+00:00", "Z")}
        try:
            async with session.get(BARS_URL, params=params, headers=headers, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"HTTP {resp.status}")
                bars = (await resp.json() or {}).get("bars") or {}
            for s in part:
                rows = [(str(b["t"])[:10], float(b["c"])) for b in bars.get(s) or []]
                fit = [c for d, c in rows if (d == day.isoformat() if session_name == "AFTER_HOURS" else d < day.isoformat())]
                known[(day.isoformat(), session_name, s)] = fit[-1] if fit else None
        except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError, KeyError, TypeError) as exc:
            swallowed("collector_tradfi.official_closes", exc, logger)
            break
    return {s: c for s in symbols if (c := known.get((day.isoformat(), session_name, s))) is not None}


async def one_pass(session: aiohttp.ClientSession, headers: Dict[str, str], producer: Any, raw: Any, symbols: List[str],
                   typical: Callable[[str], Optional[float]], last: Dict[str, Tuple[float, str]], now: datetime,
                   closes: Optional[Dict[Tuple[str, str, str], Optional[float]]] = None) -> int:
    """Read the next window of tape and publish its blocks; returns how many were published. `closes` remembers the official closes asked for."""
    blob = await raw.get(block_prints.CURSOR_KEY)
    cursor = block_prints.parse_time(blob.decode() if isinstance(blob, bytes) else blob) if blob else None
    window, skipped = block_prints.plan_window(cursor, now)
    if skipped.total_seconds() > 0:
        dropped("collector_tradfi.extended_prints_skipped", "tape older than the catch-up limit was not read", logger,
                detail=f"{int(skipped.total_seconds() // 60)} min")
    if window is None:
        return 0
    start, end = window
    part = block_prints.extended_part(start, end)
    if not symbols or part is None:
        await raw.set(block_prints.CURSOR_KEY, end.isoformat())
        return 0
    tape, status = await _fetch_window(session, headers, symbols, part[0], part[1])
    if status != "failed":
        await record_share(raw, "extended_prints", sum(len(rows) for rows in tape.values()), None, complete=status == "ok")
    if status == "budget":
        dropped("collector_tradfi.extended_prints_budget", "a window had more prints than the page budget; the rest is skipped",
                logger, detail=f"{start:%H:%M}-{end:%H:%M} UTC")
        _collector_metrics("collector-tradfi").rejected("extended_prints_budget")
    published = 0
    blocks: List[Tuple[str, Print, str, str]] = []
    for ticker, rows in tape.items():
        bar = block_prints.size_bar(typical(ticker))
        largest: Dict[datetime, Tuple[Print, str, str]] = {}     # minute -> its largest block, with side and session
        for row in rows:
            p = block_prints.parse_print(row)
            if p is None:
                _collector_metrics("collector-tradfi").rejected("extended_print_unreadable")
                continue
            if block_prints.NOT_BLOCK_CONDITIONS.intersection(p.conditions):
                continue                         # auction, report or average price: not a trade at this moment's price
            prev = last.get(ticker)
            side = block_prints.tick(prev[0] if prev else None, prev[1] if prev else None, p.price)
            last[ticker] = (p.price, side)
            session_name = block_prints.extended_session(p)
            if session_name is None or p.notional < bar:
                continue
            minute = block_prints.minute_of(p.at)
            if minute not in largest or p.notional > largest[minute][0].notional:
                largest[minute] = (p, side, session_name)
        blocks.extend((ticker, p, side, session_name) for p, side, session_name in largest.values())
    official: Dict[str, float] = {}
    if blocks and _close_wanted():
        official = await _official_closes(session, headers, sorted({b[0] for b in blocks}), blocks[0][3], now, closes if closes is not None else {})
    for ticker, p, side, session_name in blocks:
        if not await raw.set(block_prints.seen_key(ticker, p), "1", nx=True, ex=block_prints.SEEN_TTL_SEC):
            continue
        payload = block_prints.payload(ticker, p, side, session_name)
        if ticker in official:
            payload["at_official_close"] = stock_trades.at_close(p.price, official[ticker])
        event = RawEvent(source=SOURCE, occurred_at=p.at, raw_payload=payload)
        try:
            await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=ticker)
        except Exception as exc:
            await raw.delete(block_prints.seen_key(ticker, p))
            swallowed("collector_tradfi.extended_prints_publish", exc, logger, detail=ticker)
            continue
        published += 1
        _collector_metrics("collector-tradfi").ingested()
    # A failed request leaves the cursor, so the window is read again next pass (the per-trade keys stop a second event); a page
    # budget overrun moves on, counted above.
    if status != "failed":
        await raw.set(block_prints.CURSOR_KEY, end.isoformat())
    return published


async def run_forever(headers: Dict[str, str], producer: Any, redis_client: Any, symbols: Callable[[], List[str]],
                      typical: Callable[[str], Optional[float]]) -> None:
    """Once a minute. Off with EXTENDED_SIP_BLOCKS=0."""
    if os.getenv("EXTENDED_SIP_BLOCKS", "1") != "1":
        logger.info("Extended-hours SIP blocks off (EXTENDED_SIP_BLOCKS=0).")
        return
    raw = getattr(redis_client, "raw", redis_client)
    last: Dict[str, Tuple[float, str]] = {}
    closes: Dict[Tuple[str, str, str], Optional[float]] = {}
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                n = await one_pass(session, headers, producer, raw, list(symbols()), typical, last, datetime.now(timezone.utc), closes)
                if n:
                    logger.info("Extended-hours SIP blocks: %d published.", n)
            except Exception as exc:
                swallowed("collector_tradfi.extended_prints_pass", exc, logger)
            await asyncio.sleep(PASS_SEC)


__all__ = ["one_pass", "run_forever"]
