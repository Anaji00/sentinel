"""
Stretches in which nothing at all was stored.

A quiet chart can mean a quiet market or a stopped pipeline (a sleeping host stops
every collector). These are the second: whole minutes with no row from any source.
One source going quiet is not visible here; the freshness line covers that.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Iterable, List, Tuple, Union

MIN_GAP_MINUTES = 10


def _utc(t: Union[datetime, str]) -> datetime:
    # The database helper hands timestamps back as ISO text.
    if isinstance(t, str):
        t = datetime.fromisoformat(t.replace("Z", "+00:00"))
    return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)


def gaps(minutes: Iterable[Union[datetime, str]], start: datetime, end: datetime, min_minutes: int = MIN_GAP_MINUTES) -> List[Tuple[datetime, datetime]]:
    """(from, to) for every run of at least `min_minutes` empty minutes between `start` and `end`."""
    start, end = _utc(start).replace(second=0, microsecond=0), _utc(end).replace(second=0, microsecond=0)
    seen = sorted({m for m in (_utc(x).replace(second=0, microsecond=0) for x in minutes) if start <= m <= end})
    out: List[Tuple[datetime, datetime]] = []
    cursor = start
    for m in seen:
        if m - cursor >= timedelta(minutes=min_minutes):
            out.append((cursor, m))
        cursor = m + timedelta(minutes=1)
    if end - cursor >= timedelta(minutes=min_minutes):
        out.append((cursor, end))
    return out


__all__ = ["MIN_GAP_MINUTES", "gaps"]
