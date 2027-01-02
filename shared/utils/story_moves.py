"""What a stock did after a story broke: when to look, and how to say it. Pure; no I/O.

A price alert states the day's move, which includes what came before the story: GOOGL was already down 0.9% when the theft of Gemini's code was
reported on 29 December 2026. So the start here is the last price before the first report. During the session the move is read an hour later or at the
close; otherwise a quarter of an hour into the next session, past the opening prints.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Optional, Tuple
from zoneinfo import ZoneInfo

from shared.utils.market_session import Session, _is_half_day, current_session, us_session_day

NY = ZoneInfo("America/New_York")
AFTER = timedelta(hours=1)
SETTLE = timedelta(minutes=15)
SHORTEST = timedelta(minutes=15)             # less of the session than this is left: the next one is read
STALE = timedelta(minutes=30)                # an end price older than this is not one
START_STALE = timedelta(minutes=5)           # nor, during the session, a start price: the move would hold what came before the story
OLDEST_START = timedelta(days=5)             # over a long weekend the last price is days old
FLAT_PCT = 0.5
UNLIKELY_PCT = 40.0                          # more is a split or a bad print until somebody has looked


def close_of(day: date) -> datetime:
    return datetime.combine(day, time(13) if _is_half_day(day) else time(16), tzinfo=NY)


def look_at(told: datetime) -> Tuple[datetime, bool]:
    """(when to read the move, whether that is in the session in which the story broke)."""
    here = told.astimezone(NY)
    if current_session(told) == Session.REGULAR and close_of(here.date()) - here >= SHORTEST:
        return min(here + AFTER, close_of(here.date())).astimezone(timezone.utc), True
    day = here.date()
    while not (us_session_day(day) and datetime.combine(day, time(9, 30), tzinfo=NY) > here):
        day += timedelta(days=1)
    return (datetime.combine(day, time(9, 30), tzinfo=NY) + SETTLE).astimezone(timezone.utc), False


def move(start: Optional[Tuple[datetime, float]], end: Optional[Tuple[datetime, float]], told: datetime) -> Optional[float]:
    """Percent from the last price before the story to the price at the look, or None when either is missing, stale or not believable."""
    at, same_session = look_at(told)
    if start is None or end is None or start[1] <= 0 or end[1] <= 0:
        return None
    if start[0] > told or told - start[0] > (START_STALE if same_session else OLDEST_START) or end[0] <= told or not timedelta(0) <= at - end[0] <= STALE:
        return None
    pct = (end[1] / start[1] - 1.0) * 100.0
    return pct if abs(pct) <= UNLIKELY_PCT else None


def line(ticker: str, pct: float, market: Optional[float], told: datetime) -> str:
    """"GOOGL after the story: down 1.4% in 60 minutes, S&P 500 -0.2%."."""
    at, same_session = look_at(told)
    way = "little changed" if abs(pct) < FLAT_PCT else f"{'up' if pct > 0 else 'down'} {abs(pct):.1f}%"
    when = f"in {round((at - told).total_seconds() / 60)} minutes" if same_session else "from the last price before it to 15 minutes into the next session"
    beside = "" if market is None else ", S&P 500 flat" if abs(market) < 0.05 else f", S&P 500 {market:+.1f}%"
    return f"{ticker} after the story: {way} {when}{beside}."


__all__ = ["OLDEST_START", "STALE", "close_of", "line", "look_at", "move"]
