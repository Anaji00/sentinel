"""
Each sector's move on each of the last few sessions, for replaying the market map.

Weighted by today's company value (past values are not stored), the same grouping as
the map itself. A day only counts as a session when at least half the stocks have a
close for it, so a partly loaded day is never drawn as the whole market.
"""
from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.sectors import aggregate

SESSIONS = 5


def sector_week(
    daily: Mapping[str, Sequence[Tuple[Any, float]]],
    caps: Mapping[str, float],
    sectors: Mapping[str, Optional[str]],
    sessions: int = SESSIONS,
) -> Dict[str, Any]:
    """{days: [iso, oldest first], sectors: {name: [change_pct or None per day]}}.

    `daily` is ticker -> [(day, close)] oldest first. A stock's move needs a close on
    that session and on the one before it; a longer hole is not counted as one day.
    """
    closes = {t: {d: float(c) for d, c in rows} for t, rows in daily.items()}
    count: Dict[Any, int] = {}
    for by_day in closes.values():
        for d in by_day:
            count[d] = count.get(d, 0) + 1
    floor = max(count.values(), default=0) / 2
    days = sorted(d for d, n in count.items() if n >= floor)[-(sessions + 1):]
    out: Dict[str, List[Optional[float]]] = {}
    for i in range(1, len(days)):
        before, day = days[i - 1], days[i]
        rows = []
        for t, by_day in closes.items():
            key = sectors.get(t)
            if key and by_day.get(before, 0) > 0 and day in by_day:
                rows.append({"ticker": t, "key": key, "change_pct": (by_day[day] / by_day[before] - 1.0) * 100.0,
                             "market_cap": caps.get(t), "volume_vs_20d": None})
        for g in aggregate(rows, "sector", min_group=3):
            out.setdefault(g["key"], [None] * (len(days) - 1))[i - 1] = g["change_pct"]
    return {"days": [d.isoformat() if hasattr(d, "isoformat") else str(d) for d in days[1:]], "sectors": out}


__all__ = ["SESSIONS", "sector_week"]
