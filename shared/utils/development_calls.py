"""
shared/utils/development_calls.py

Whether the developments reader gets price direction right. Each time a development appears or turns, the model says which way
each affected symbol should move; these functions measure what the price then did, 1 and 5 sessions on. Pure.

Until the hit rate beats a coin flip over enough calls, the direction is information for a reader and drives nothing.
"""
from __future__ import annotations

from datetime import datetime, time, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple

HORIZONS = (1, 5)
MARKET = "SPY"
CLOSE_UTC = time(21, 0)            # a session's close counts as known only after this, so a call never uses an earlier price
COINS = frozenset({"BTC", "ETH"})
UNHEDGED = frozenset({"SPY", "QQQ"}) | COINS          # measured on their own move, not against the market
MIN_CALLS = 40                     # below this many graded calls the hit rate says nothing


def as_time(value: Any) -> datetime:
    """A stored timestamp: the database layer returns them as ISO text."""
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


def base_index(days: List[str], called_at: datetime, coin: bool) -> Optional[int]:
    """The first day whose close came after the call. A coin's day closes at midnight, so its own date already qualifies."""
    called = called_at.astimezone(timezone.utc)
    for i, day in enumerate(days):
        if coin:
            if day >= called.date().isoformat():
                return i
        elif datetime.combine(datetime.fromisoformat(day).date(), CLOSE_UTC, tzinfo=timezone.utc) >= called:
            return i
    return None


def move(symbol: str, called_at: datetime, sessions: int, closes: Mapping[str, float],
         market: Mapping[str, float]) -> Optional[float]:
    """The symbol's return over `sessions` closes from the call, less the market's over the same days where hedged.
    None while the prices are not in yet."""
    days = sorted(closes)
    start = base_index(days, called_at, symbol in COINS)
    if start is None or start + sessions >= len(days):
        return None
    first, last = days[start], days[start + sessions]
    if closes[first] <= 0:
        return None
    ret = closes[last] / closes[first] - 1.0
    if symbol in UNHEDGED:
        return ret
    if not market.get(first) or last not in market:
        return None
    return ret - (market[last] / market[first] - 1.0)


def record(rows: List[Tuple[str, Optional[float]]]) -> Dict[str, float]:
    """(direction, move) pairs to {calls, hits, hit_rate}; a flat price counts as a miss."""
    graded = [(d, m) for d, m in rows if m is not None]
    hits = sum(1 for d, m in graded if (m > 0 if d == "up" else m < 0))
    return {"calls": len(graded), "hits": hits, "hit_rate": round(hits / len(graded), 3) if graded else 0.0}
