"""
shared/utils/block_prints.py

Which trade prints are blocks, outside regular hours and on the websocket. Pure.

Measured 18 Dec 2026 against the consolidated (SIP) tape:
- The extended-hours poller raised a "block" when an IEX minute bar's dollar volume crossed the block bar. Of 25 checked,
  16 were stamped 21:00 UTC (the first poll after the close, whose minute is the closing auction), 5 held no single print
  of $200k, and the rest stored the minute's IEX total rather than the print.
- Same-second repeats are the closing auction printed twice: the auction print (condition 6) and, about 10 ms later, the
  market centre's official-close report (condition M), same price and size (JCI and AXTI, 17 Dec). The websocket kept
  neither the trade time nor the conditions, so the two could not be told apart.

Outside regular hours a block is now one SIP print, read 16 minutes late (the free plan's delay), in the pre-market or
after-hours session, and not an auction, an official open/close report or an average-priced print. On the websocket a print
keeps its own time and conditions, and a second print of the same ticker, price and size within a second is a repeat.

A dry run on 17 Dec's after-hours tape (16 names, 40 minutes) gave 2,703 prints of $200k or more: off-exchange reports at the
closing price in the first seconds after the bell, and Micron's earnings evening (1,337 alone). So the bar is also eight times
the stock's typical regular-hours print, read and never updated here (feeding it every small evening print had pulled it to
the floor and into the websocket's own baseline), the minute after the close is skipped, and a stock raises at most one block
a minute, its largest print.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, time as dtime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
PRE_OPENS, REGULAR_OPENS, REGULAR_CLOSES, POST_CLOSES = dtime(4, 0), dtime(9, 30), dtime(16, 0), dtime(20, 0)
AFTER_BLOCKS_FROM = dtime(16, 1)           # the minute after the bell is the closing auction's off-exchange reports
BLOCK_FLOOR_USD = 200_000.0
BLOCK_MULTIPLE_OF_TYPICAL = 8.0            # as the websocket's test, against its regular-hours average print

# CTA/UTP sale conditions that make a print something other than a trade at that moment's price:
# 6 closing print, M official close report, Q official open report, 9 corrected close, O opening print (the auctions and
# their reports); 4 derivatively priced, B and W average price, 7 qualified contingent trade, Z and U sold out of sequence,
# P priced at an earlier reference (on 17 Dec a $150M Micron print at the closing price, 21:03 UTC, carried it).
NOT_BLOCK_CONDITIONS = frozenset({"6", "M", "Q", "9", "O", "4", "B", "W", "7", "Z", "U", "P"})
SIP_DELAY = timedelta(minutes=16)          # free plan: SIP data once it is 15 minutes old, plus a minute's margin
MAX_SPAN = timedelta(minutes=10)           # one pass reads at most this much tape
MAX_CATCHUP = timedelta(hours=2)           # after a long stop, older tape is skipped (and counted), not replayed
REPEAT_WINDOW_MS = 1000
SEEN_KEY = "sentinel:ext_print:{ticker}:{day}:{exchange}:{trade_id}"
SEEN_TTL_SEC = 3 * 86400
CURSOR_KEY = "sentinel:ext_print:cursor"

_FRACTION = re.compile(r"(\.\d{6})\d+")


@dataclass(frozen=True)
class Print:
    at: datetime
    price: float
    size: float
    exchange: str
    trade_id: str
    conditions: Tuple[str, ...]

    @property
    def notional(self) -> float:
        return self.price * self.size


def parse_time(text: Any) -> Optional[datetime]:
    """An RFC 3339 time (nanoseconds allowed) as an aware UTC datetime, or None."""
    if not isinstance(text, str) or not text:
        return None
    try:
        return datetime.fromisoformat(_FRACTION.sub(r"\1", text).replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        return None


def parse_print(row: Mapping[str, Any]) -> Optional[Print]:
    """One trade from Alpaca's trades endpoint ({t, p, s, x, i, c}), or None when a field is missing or unusable."""
    at = parse_time(row.get("t"))
    try:
        price, size = float(row.get("p")), float(row.get("s"))
    except (TypeError, ValueError):
        return None
    trade_id = row.get("i")
    if at is None or not (price > 0 and size > 0) or trade_id is None:
        return None
    conditions = tuple(str(c).strip() for c in (row.get("c") or []) if str(c).strip())
    return Print(at=at, price=price, size=size, exchange=str(row.get("x") or "?"), trade_id=str(trade_id), conditions=conditions)


def session_of(at: datetime) -> Optional[str]:
    """"PRE_MARKET", "REGULAR" or "AFTER_HOURS" for a weekday time in New York; None outside 04:00-20:00 or at a weekend."""
    ny = at.astimezone(NY)
    if ny.weekday() >= 5:
        return None
    t = ny.time()
    if PRE_OPENS <= t < REGULAR_OPENS:
        return "PRE_MARKET"
    if REGULAR_OPENS <= t < REGULAR_CLOSES:
        return "REGULAR"
    if REGULAR_CLOSES <= t < POST_CLOSES:
        return "AFTER_HOURS"
    return None


def extended_session(p: Print) -> Optional[str]:
    """The extended session a print can be a block in, or None: inside regular hours, outside 04:00-20:00, in the minute
    after the close, or an auction, report or average-priced print."""
    session = session_of(p.at)
    if session not in ("PRE_MARKET", "AFTER_HOURS"):
        return None
    if session == "AFTER_HOURS" and p.at.astimezone(NY).time() < AFTER_BLOCKS_FROM:
        return None
    if NOT_BLOCK_CONDITIONS.intersection(p.conditions):
        return None
    return session


def size_bar(typical: Optional[float]) -> float:
    """The smallest notional that is a block: the floor, or eight times the stock's typical regular-hours print if larger."""
    if typical is None or not typical == typical or typical <= 0:
        return BLOCK_FLOOR_USD
    return max(BLOCK_FLOOR_USD, float(typical) * BLOCK_MULTIPLE_OF_TYPICAL)


def minute_of(at: datetime) -> datetime:
    return at.replace(second=0, microsecond=0)


def tick(prev_price: Optional[float], prev_side: Optional[str], price: float) -> str:
    """Tick test with the zero-tick rule: a print at the last price takes the side of the last change."""
    if prev_price is None:
        return "ZeroTick"
    if price > prev_price:
        return "UpTick"
    if price < prev_price:
        return "DownTick"
    return prev_side or "ZeroTick"


def seen_key(ticker: str, p: Print) -> str:
    return SEEN_KEY.format(ticker=ticker, day=p.at.date().isoformat(), exchange=p.exchange, trade_id=p.trade_id)


def payload(ticker: str, p: Print, side: str, session: str) -> Dict[str, Any]:
    """The raw message for one extended-hours block; the enricher reads price, size_shares, notional_usd and tick_direction."""
    return {
        "ticker": ticker, "trade_type": "RAW_TRADE", "price": p.price, "size_shares": p.size, "notional_usd": p.notional,
        "tick_direction": side, "session": session, "trade_id": p.trade_id, "exchange_code": p.exchange,
        "sale_conditions": ",".join(p.conditions), "feed": "sip",
    }


def plan_window(cursor: Optional[datetime], now: datetime) -> Tuple[Optional[Tuple[datetime, datetime]], timedelta]:
    """((start, end) of tape to read now, or None) and how much older tape is skipped. The end is SIP_DELAY behind `now`, on
    a whole minute, so a minute is never split between two passes."""
    end = minute_of(now - SIP_DELAY)
    earliest = end - MAX_CATCHUP
    if cursor is None:
        start, skipped = end - timedelta(minutes=1), timedelta(0)
    elif cursor < earliest:
        start, skipped = earliest, earliest - cursor
    else:
        start, skipped = cursor, timedelta(0)
    if end <= start:
        return None, skipped
    return (start, min(end, start + MAX_SPAN)), skipped


def extended_part(start: datetime, end: datetime) -> Optional[Tuple[datetime, datetime]]:
    """The part of [start, end) where blocks can be: 04:00-09:30 or 16:01-20:00 New York on a weekday; None when there is
    none. A window is at most MAX_SPAN, so it meets at most one of them."""
    for day in sorted({start.astimezone(NY).date(), end.astimezone(NY).date()}):
        if day.weekday() >= 5:
            continue
        for opens, closes in ((PRE_OPENS, REGULAR_OPENS), (AFTER_BLOCKS_FROM, POST_CLOSES)):
            lo = datetime.combine(day, opens, NY).astimezone(timezone.utc)
            hi = datetime.combine(day, closes, NY).astimezone(timezone.utc)
            a, b = max(start, lo), min(end, hi)
            if a < b:
                return a, b
    return None


def overlaps_extended(start: datetime, end: datetime) -> bool:
    """Whether any minute of [start, end] falls in the pre-market or after-hours session."""
    at = start
    while at <= end:
        if session_of(at) in ("PRE_MARKET", "AFTER_HOURS"):
            return True
        at += timedelta(minutes=1)
    return session_of(end) in ("PRE_MARKET", "AFTER_HOURS")


class RepeatFilter:
    """Remembers each ticker's recent blocks; a block with the same price and size within REPEAT_WINDOW_MS is a repeat."""

    def __init__(self, keep: int = 8) -> None:
        self._recent: Dict[str, List[Tuple[int, float, float]]] = {}
        self._keep = keep

    def is_repeat(self, ticker: str, at_ms: int, price: float, size: float) -> bool:
        recent = self._recent.setdefault(ticker, [])
        repeat = any(abs(at_ms - t) <= REPEAT_WINDOW_MS and p == price and s == size for t, p, s in recent)
        recent.append((at_ms, price, size))
        del recent[:-self._keep]
        return repeat


def websocket_time(ms: Any) -> Optional[datetime]:
    """A Finnhub trade's own time (milliseconds since the epoch) as UTC, or None."""
    try:
        value = int(ms)
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    return datetime.fromtimestamp(value / 1000.0, tz=timezone.utc)


__all__ = [
    "BLOCK_FLOOR_USD", "CURSOR_KEY", "MAX_CATCHUP", "MAX_SPAN", "NOT_BLOCK_CONDITIONS", "Print", "REPEAT_WINDOW_MS", "RepeatFilter",
    "SEEN_TTL_SEC", "SIP_DELAY", "extended_part", "extended_session", "minute_of", "overlaps_extended", "parse_print", "parse_time",
    "payload", "plan_window", "seen_key", "session_of", "size_bar", "tick", "websocket_time",
]
