"""Chokepoint transit episodes from IMF PortWatch: open when the 28-day mean differs a lot from a year earlier, closed when it no longer does. Pure.

History is the IMF's latest rewrite of it, not what was known at the time.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import altdata_portwatch as pw

OPEN_PCT, CLOSE_PCT = 25.0, 15.0
MIN_USUAL_TRANSITS = 5.0                 # a waterway with fewer ships a day a year earlier moves by large percentages on nothing

# Words a headline uses for a waterway; a name not listed is matched as PortWatch writes it.
ALIASES: Dict[str, Tuple[str, ...]] = {
    "Strait of Hormuz": ("hormuz",), "Bab el-Mandeb Strait": ("bab el-mandeb", "bab al-mandab", "bab el mandeb", "red sea"),
    "Suez Canal": ("suez",), "Panama Canal": ("panama canal",), "Bosporus Strait": ("bosporus", "bosphorus"),
    "Malacca Strait": ("malacca",), "Kerch Strait": ("kerch",), "Cape of Good Hope": ("cape of good hope",),
}


def as_day(x: Any) -> date:
    """A date from a date, a time or the text of either."""
    if isinstance(x, datetime):
        return x.date()
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


@dataclass(frozen=True)
class Episode:
    opened: date
    closed: Optional[date]               # None while it is still open
    pct: float                           # the year-on-year change on the day it opened

    def days(self, last: date) -> int:
        return ((self.closed or last) - self.opened).days


def series_of(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Tuple[str, Dict[date, float]]]:
    """entity -> (name, {day: transits}). Rows must be one version per entity and day."""
    out: Dict[str, Tuple[str, Dict[date, float]]] = {}
    for r in rows:
        if r.get("n_total") is not None:
            out.setdefault(str(r["entity_id"]), (str(r["name"]), {}))[1][as_day(r["obs_date"])] = float(r["n_total"])
    return out


def _pct(now: Tuple[float, int], ago: Tuple[float, int]) -> Optional[float]:
    """Percent change between two 28-day windows given as (total, days held). A waterway that stopped carrying ships is a change of -100%."""
    if now[1] < pw.MIN_WINDOW_DAYS or ago[1] < pw.MIN_WINDOW_DAYS or ago[0] / ago[1] < MIN_USUAL_TRANSITS:
        return None
    return ((now[0] / now[1]) / (ago[0] / ago[1]) - 1) * 100


def change_pct(daily: Mapping[date, float], end: date) -> Optional[float]:
    """Percent change of the 28-day mean on a year earlier; None where either window is thin or the waterway was nearly empty a year ago."""
    def window(last: date) -> Tuple[float, int]:
        held = [daily[d] for d in (last - timedelta(days=i) for i in range(pw.WINDOW_DAYS)) if d in daily]
        return sum(held), len(held)

    return _pct(window(end), window(end - timedelta(days=pw.YEAR_DAYS)))


def changes(daily: Mapping[date, float]) -> Dict[date, Optional[float]]:
    """`change_pct` for every day held, from running totals: the whole history of 28 waterways is walked on each pass."""
    if not daily:
        return {}
    first, last = min(daily).toordinal(), max(daily).toordinal()
    total, count = [0.0], [0]
    for o in range(first, last + 1):
        v = daily.get(date.fromordinal(o))
        total.append(total[-1] + (v or 0.0))
        count.append(count[-1] + (v is not None))

    def window(end: int) -> Tuple[float, int]:
        hi, lo = max(0, min(end - first + 1, len(total) - 1)), max(0, min(end - first + 1 - pw.WINDOW_DAYS, len(total) - 1))
        return total[hi] - total[lo], count[hi] - count[lo]

    return {d: _pct(window(d.toordinal()), window(d.toordinal() - pw.YEAR_DAYS)) for d in sorted(daily)}


def episodes(daily: Mapping[date, float]) -> List[Episode]:
    """Openings and closings in order. One that can no longer be measured (the year-ago figure is itself nearly nothing) is closed there."""
    out: List[Episode] = []
    live: Optional[Episode] = None
    for day, pct in changes(daily).items():
        if pct is None:
            ago = [daily[d] for d in (day - timedelta(days=pw.YEAR_DAYS + i) for i in range(pw.WINDOW_DAYS)) if d in daily] if live else []
            if live is not None and len(ago) >= pw.MIN_WINDOW_DAYS and sum(ago) / len(ago) < MIN_USUAL_TRANSITS:
                out.append(Episode(live.opened, day, live.pct))
                live = None
            continue
        if live is None:
            if abs(pct) >= OPEN_PCT:
                live = Episode(day, None, pct)
        elif abs(pct) < CLOSE_PCT or (pct > 0) != (live.pct > 0):
            out.append(Episode(live.opened, day, live.pct))
            live = Episode(day, None, pct) if abs(pct) >= OPEN_PCT else None
    if live is not None:
        out.append(live)
    return out


def words_for(name: str) -> Tuple[str, ...]:
    return ALIASES.get(name, (name.lower(),))


def naming(name: str, rows: Sequence[Mapping[str, Any]], since: date, shown: int = 3) -> List[Tuple[str, str]]:
    """The newest (event id, headline) since a day that names the waterway, one per wording."""
    words = words_for(name)
    found: Dict[str, str] = {}
    for r in sorted(rows, key=lambda r: str(r["occurred_at"]), reverse=True):
        headline = str(r.get("headline") or "")
        if as_day(r["occurred_at"]) >= since and any(w in headline.lower() for w in words) and headline not in found.values():
            found[str(r["id"])] = headline
        if len(found) >= shown:
            break
    return list(found.items())


__all__ = ["ALIASES", "CLOSE_PCT", "Episode", "MIN_USUAL_TRANSITS", "OPEN_PCT", "as_day", "change_pct", "changes", "episodes", "naming", "series_of", "words_for"]
