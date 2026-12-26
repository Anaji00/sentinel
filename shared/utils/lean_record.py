"""The record of the stock page's positive or negative lean (24 Dec 2026). Pure; services/api_gateway/lean_log.py stores and grades.

The lean is a hand-weighted sum of votes (stock_signals.synthesize_stock_conviction). It was worked out on view and never kept, so nobody could say
whether it had ever been right. The pass mark was written before the first row: reports/Stock page lean pre-registration - 24 Dec.md. Until the read is
due, `reading` gives counts and no result.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils import switches
from shared.utils.excess_return import after_call_window
from shared.utils.track_record import day_clustered_t

LEAN_VERSION = 5                # raise it when a vote, weight or threshold of the lean changes: the record starts again
                                # 2: House members' trades reach the policy vote (25 Dec 2026)
                                # 3: without misread tickers and corrected trades counted twice
                                # 4: without options filed under the share's code
                                # 5: lobbying, in the corporate pressure vote, no longer counts amendments and outside firms twice (26 Dec 2026)
# Switches that change the disruption score, which votes in the lean. Each that is on adds its number to the version: a series of its own.
# 400 belongs to LEAN_MEASURED_VOTES.
SWITCH_VERSIONS = {switches.HAZARDS_NEED_ASSETS: 100, switches.STRAITS_NEED_TIES: 200, switches.STRAITS_BELOW_NORMAL: 800,
                   switches.STRAITS_ONLY_FALLS: 1600}
HELD = (1, 5, 20)               # sessions
READ_HELD = 5
READ_DAYS = 60
MIN_STOCKS = 50                 # a day with fewer graded stocks has no fair average to compare with
PASS_T = 2.0
GIVE_UP_SESSIONS = 5            # a close still missing this long after the exit will not come

Closes = Mapping[date, float]


def version_now() -> int:
    """The version a lean worked out now belongs to."""
    return LEAN_VERSION + sum(n for name, n in SWITCH_VERSIONS.items() if switches.set_on(name))


def grade_row(recorded_at: datetime, graded_held: int, sessions: Sequence[date], closes: Closes, spy: Closes) -> Optional[Tuple[date, Dict[int, Optional[float]], int]]:
    """(entry day, {sessions held: the stock's return less SPY's}, longest horizon settled), or None when nothing new can be settled yet.

    The clock starts at the first close after the lean was stored. A close that never comes settles as None, so it is not asked for again."""
    entry: Optional[date] = None
    out: Dict[int, Optional[float]] = {}
    for held in HELD:
        window = after_call_window(recorded_at, sessions, held)
        if window is None:
            break
        entry, exit_ = window
        a, b, m, n = closes.get(entry), closes.get(exit_), spy.get(entry), spy.get(exit_)
        if a and b and m and n:
            value: Optional[float] = b / a - n / m
        elif sum(1 for s in sessions if s > exit_) < GIVE_UP_SESSIONS:
            break
        else:
            value = None
        if held > graded_held:
            out[held] = value
    return (entry, out, max(out)) if entry is not None and out else None


def reading(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """What may be said about the lean. `rows`: entry_day, direction, excess (over READ_HELD sessions), one per stock and entry day.

    Each lean is compared with the average recorded stock of its own day, so a week when the most traded stocks beat SPY does not count as skill. Only the
    first READ_DAYS usable days are ever read, so the answer cannot be picked by waiting."""
    by_day: Dict[date, List[Tuple[str, float]]] = defaultdict(list)
    for r in rows:
        if r["excess"] is not None:
            by_day[r["entry_day"]].append((str(r["direction"]), float(r["excess"])))
    signed: List[Tuple[date, float]] = []
    usable = 0
    for day in sorted(by_day):
        stocks = by_day[day]
        leaning = [(1 if d == "bullish" else -1, x) for d, x in stocks if d in ("bullish", "bearish")]
        if len(stocks) < MIN_STOCKS or not leaning:
            continue
        average = sum(x for _, x in stocks) / len(stocks)
        signed.extend((day, side * (x - average)) for side, x in leaning)
        usable += 1
        if usable == READ_DAYS:
            break
    out: Dict[str, Any] = {"status": "collecting", "days": usable, "days_needed": READ_DAYS, "sessions_held": READ_HELD}
    if usable < READ_DAYS:
        return out
    t = day_clustered_t(signed, READ_HELD)["t_days"]
    daily: Dict[date, List[float]] = defaultdict(list)
    for day, x in signed:
        daily[day].append(x)
    mean = sum(sum(v) / len(v) for v in daily.values()) / len(daily)
    status = "no_edge" if t is None or abs(t) < PASS_T else ("right" if t > 0 else "wrong")
    return {**out, "status": status, "leans": len(signed), "mean_pct": round(mean * 100, 2), "t": t}


__all__ = ["HELD", "LEAN_VERSION", "READ_DAYS", "READ_HELD", "grade_row", "reading", "version_now"]
