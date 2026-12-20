"""Readings for the wider subject board (17 December 2026): kinds of data that are one figure a day per stock, not a count of
events. Pure.

Each reading says how rare the latest figure is, as -log10 of its rank, the way the board's price reading does: borrow fees,
implied volatility and page views against the stock's own past 60 days; a short-interest report against every stock in the same
report (twelve reports are too few for a stock's own history to reach the board's 1-in-100 bar); a first listing on the Reg SHO
threshold list against how often the stock was listed in the past 60 list days. Only rises count: a fee or volatility falling
back is not news. Fixed before any result was looked at (reports/Wider subject board pre-registration - 17 Dec.md).
"""
from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.subject_readings import GROUPS, Reading

# The wider board's kinds and the group each counts under. Implied volatility reads the options market, as option flow does.
LEVEL_GROUPS: Mapping[str, str] = {
    "short_interest": "short", "borrow_fee": "short", "reg_sho": "short",
    "implied_vol": "options",
    "page_views": "attention",
}
WIDE_GROUPS: Mapping[str, str] = {**GROUPS, **LEVEL_GROUPS}
LOOKBACK = 60
MIN_PAST = 49                 # the fewest past values at which the top rank reaches the board's bar (-log10(0.5/50) = 2.0)
RECENT_DAYS = 3               # a daily figure older than this is not "today"
SHO_QUIET = 10                # list days off the list before a listing counts as new
SI_MIN_STOCKS = 200           # a short-interest report with fewer stocks than this was partly loaded


def rank_surprise(last: float, past: Sequence[float]) -> float:
    """-log10 of the share of past values at or above the latest, with the board's half-count continuity."""
    bigger = sum(1 for v in past if v >= last)
    return round(-math.log10((bigger + 0.5) / (len(past) + 1)), 2)


def _reading(subject: str, kind: str, surprise: float, history: int, top: float) -> Reading:
    return Reading(subject, kind, 1, 1, round(max(0.0, min(1.0, top)), 3), None, surprise, history)


def rise_reading(subject: str, kind: str, series: Sequence[Tuple[date, float]], today: date, log: bool = True) -> Optional[Reading]:
    """The latest day-on-day rise against the rises of the 60 days before it. `series` is (day, value), any order."""
    pts = sorted((d, v) for d, v in series if v is not None and v > 0)
    if len(pts) < MIN_PAST + 2 or (today - pts[-1][0]).days > RECENT_DAYS:
        return None
    pts = pts[-(LOOKBACK + 2):]
    steps = [(math.log(b / a) if log else b - a) for (_, a), (_, b) in zip(pts, pts[1:])]
    last, past = steps[-1], steps[:-1]
    if last <= 0 or len(past) < MIN_PAST:
        return None
    return _reading(subject, kind, rank_surprise(last, past), len(past), last)


def level_reading(subject: str, kind: str, series: Sequence[Tuple[date, float]], today: date) -> Optional[Reading]:
    """The latest value against the values of the 60 days before it (page views: a spike is the level, not the step)."""
    pts = sorted((d, v) for d, v in series if v is not None and v >= 0)
    if len(pts) < MIN_PAST + 1 or (today - pts[-1][0]).days > RECENT_DAYS:
        return None
    pts = pts[-(LOOKBACK + 1):]
    last, past = pts[-1][1], [v for _, v in pts[:-1]]
    usual = sorted(past)[len(past) // 2]
    if last <= usual:
        return None
    return _reading(subject, kind, rank_surprise(last, past), len(past), last / (5 * usual) if usual else 1.0)


def short_interest_readings(rows: Sequence[Tuple[str, Optional[float], Optional[float], Optional[float]]]) -> List[Reading]:
    """One report's (ticker, short shares, previous short shares, average daily volume) rows: each stock's rise in days to
    cover ranked against every stock's in the same report."""
    usable = [(t, (q - p) / v) for t, q, p, v in rows if q is not None and p is not None and v and v > 0]
    if len(usable) < SI_MIN_STOCKS:
        return []
    rises = [x for _, x in usable]
    out = []
    for ticker, x in usable:
        if x <= 0:
            continue
        out.append(_reading(f"stock:{ticker}", "short_interest", rank_surprise(x, rises), len(rises) - 1, x / 5))
    return out


def reg_sho_readings(listed: Mapping[date, Set[str]], today: date) -> List[Reading]:
    """Stocks on the latest list that were off it for the 10 list days before, scored by how often each was listed in the
    60 list days before that."""
    days = sorted(d for d in listed if d <= today)
    if len(days) < SHO_QUIET + 1 or (today - days[-1]).days > RECENT_DAYS:
        return []
    latest, before = days[-1], days[:-1][-LOOKBACK:]
    quiet = set().union(*(listed[d] for d in before[-SHO_QUIET:]))
    out = []
    for ticker in sorted(listed[latest] - quiet):
        on = sum(1 for d in before if ticker in listed[d])
        out.append(_reading(f"stock:{ticker}", "reg_sho", round(-math.log10((on + 0.5) / (len(before) + 1)), 2), len(before), 1.0))
    return out


def daily_series(rows: Sequence[Mapping[str, object]], value: str, day: str = "day") -> Dict[str, List[Tuple[date, float]]]:
    """Rows of (ticker, day, value) grouped by ticker."""
    out: Dict[str, List[Tuple[date, float]]] = {}
    for r in rows:
        v = r.get(value)
        if v is not None:
            out.setdefault(str(r["ticker"]), []).append((r[day], float(v)))  # type: ignore[arg-type]
    return out


def level_readings(borrow: Mapping[str, Sequence[Tuple[date, float]]], iv: Mapping[str, Sequence[Tuple[date, float]]],
                   views: Mapping[str, Sequence[Tuple[date, float]]],
                   short_report: Sequence[Tuple[str, Optional[float], Optional[float], Optional[float]]],
                   sho: Mapping[date, Set[str]], today: date) -> List[Reading]:
    """Every wider-board reading for `today`; short_report is empty unless that report is new in the last day."""
    out: List[Reading] = []
    for kind, data in (("borrow_fee", borrow), ("implied_vol", iv)):
        for ticker, series in data.items():
            got = rise_reading(f"stock:{ticker}", kind, series, today)
            if got:
                out.append(got)
    for ticker, series in views.items():
        got = level_reading(f"stock:{ticker}", "page_views", series, today)
        if got:
            out.append(got)
    out.extend(short_interest_readings(short_report))
    out.extend(reg_sho_readings(sho, today))
    return out


def since(today: date, days: int) -> date:
    return today - timedelta(days=days)


__all__ = ["LEVEL_GROUPS", "LOOKBACK", "MIN_PAST", "WIDE_GROUPS", "daily_series", "level_reading", "level_readings",
           "rank_surprise", "reg_sho_readings", "rise_reading", "short_interest_readings", "since"]
