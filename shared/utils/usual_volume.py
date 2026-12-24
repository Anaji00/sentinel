"""A stock's usual minute volume at this time of day, from its own earlier sessions. Pure; services/collector-radar/usual_volume_store.py keeps it.

The radar measures a minute against an average of recent minutes, corrected by one U-shaped curve for every stock. Stocks differ in how much of their
day trades at the open and the close, so at those hours the curve is wrong for many. This keeps each stock's own average for each half hour. It is
recorded beside each spike and decides nothing: whether it separates real spikes better than the curve can be measured once weeks have been stored.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Dict, Mapping, NamedTuple, Optional, Tuple
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
OPEN_MIN, CLOSE_MIN, SLOT_MIN = 9 * 60 + 30, 16 * 60, 30
MIN_DAYS = 5                        # fewer sessions than this is not a usual volume
MEMORY_DAYS = 20                    # about a month: older sessions fade


class Usual(NamedTuple):
    mean: float
    days: int


def slot_of(at: datetime) -> Optional[Tuple[str, int]]:
    """(New York date, half hour of the session), or None outside regular hours."""
    ny = (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).astimezone(NY)
    minute = ny.hour * 60 + ny.minute
    if ny.weekday() >= 5 or not OPEN_MIN <= minute < CLOSE_MIN:
        return None
    return ny.date().isoformat(), (minute - OPEN_MIN) // SLOT_MIN


def parse(stored: object) -> Optional[Usual]:
    text = stored.decode() if isinstance(stored, bytes) else str(stored or "")
    mean, _, days = text.partition("|")
    try:
        return Usual(float(mean), int(days))
    except ValueError:
        return None


def fold(before: Optional[Usual], day_mean: float) -> Usual:
    """The average with one more session in it: a plain mean at first, then one twentieth for each new session."""
    if before is None:
        return Usual(day_mean, 1)
    days = before.days + 1
    return Usual(before.mean + (day_mean - before.mean) / min(days, MEMORY_DAYS), days)


def folded(base: Mapping[str, Usual], sums: Mapping[str, Tuple[float, int]]) -> Dict[str, str]:
    """What to store for a half hour that is over."""
    out = {}
    for ticker, (total, n) in sums.items():
        u = fold(base.get(ticker), total / n)
        out[ticker] = f"{u.mean:.6g}|{u.days}"
    return out


def times_usual(volume: float, usual: Optional[Usual]) -> Optional[float]:
    return round(volume / usual.mean, 2) if usual and usual.days >= MIN_DAYS and usual.mean > 0 else None


__all__ = ["MIN_DAYS", "Usual", "fold", "folded", "parse", "slot_of", "times_usual"]
