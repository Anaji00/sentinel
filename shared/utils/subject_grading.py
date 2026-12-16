"""Did a subject on the board move more than a stock that had just moved as much? (13 December 2026) Pure.

Subjects are picked because something unusual happened, so they move more than ordinary days whatever the board adds. The
control is therefore other stocks on the same date whose own previous session was about as large for them
(reports/Subject board pre-registration - 13 Dec.md).
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Collection, Dict, List, Optional, Sequence, Tuple

from shared.utils.paper_ledger import entry_session
from shared.utils.producer_grades import move_ratio

HORIZONS = (1, 5)
BUCKETS = (1.0, 2.0)                # previous session against the stock's usual: under 1, 1 to 2, over 2
# 30 liquid names in the same band (15 Dec 2026): five illiquid ones moved 0.10-0.24 more than liquid stocks of the band.
MIN_CONTROLS = 30
# A report from four calendar days before the first outcome session to seven after it lands inside the 1- or 5-session
# outcome or is the gap that opened it (15 Dec 2026: most replayed entries were earnings weeks).
EARNINGS_WINDOW = (-4, 7)

Series = Tuple[List[date], List[float], List[float]]        # days, opens, closes, oldest first
Spy = Dict[date, Tuple[float, float]]


def bucket(ratio: float) -> int:
    return sum(ratio >= edge for edge in BUCKETS)


def prior_ratio(series: Series, spy: Spy, at: datetime) -> Optional[float]:
    """The session before the one the outcome starts on, against the stock's usual session: a flag raised after a day's
    open or close is matched on that day, not the one before it."""
    days, opens, closes = series
    entry = entry_session(days, at)
    if not entry:
        return None
    i = entry - 1
    start = datetime(days[i].year, days[i].month, days[i].day, tzinfo=timezone.utc)
    got = move_ratio(days, opens, closes, spy, start, 1)
    return got[0] if got else None


def outcome(series: Series, spy: Spy, at: datetime, k: int) -> Optional[float]:
    got = move_ratio(*series, spy, at, k)
    return got[0] if got else None


def near_earnings(days: Optional[int]) -> bool:
    """Whether a report `days` calendar days from the first outcome session falls inside EARNINGS_WINDOW."""
    return days is not None and EARNINGS_WINDOW[0] <= days <= EARNINGS_WINDOW[1]


def control(candidates: Dict[str, Series], spy: Spy, at: datetime, k: int, want: int, own: str,
            skip: Collection[str] = frozenset()) -> Optional[float]:
    """The mean move ratio of the candidates whose previous session fell in bucket `want`, leaving out `skip` (names
    reporting earnings around the same session)."""
    found: List[float] = []
    for ticker, series in candidates.items():
        if ticker == own or ticker in skip:
            continue
        prior = prior_ratio(series, spy, at)
        if prior is None or bucket(prior) != want:
            continue
        got = outcome(series, spy, at, k)
        if got is not None:
            found.append(got)
    return sum(found) / len(found) if len(found) >= MIN_CONTROLS else None


def verdict(rows: Sequence[Tuple[date, float, float]], min_rows: int = 50, min_days: int = 10) -> Dict[str, object]:
    """(date, move ratio, control ratio) rows, judged by a t over dates."""
    by_day: Dict[date, List[float]] = {}
    for day, got, ctl in rows:
        by_day.setdefault(day, []).append(got - ctl)
    if len(rows) < min_rows or len(by_day) < min_days:
        return {"n": len(rows), "days": len(by_day), "verdict": "too few"}
    means = [sum(v) / len(v) for v in by_day.values()]
    mean = sum(means) / len(means)
    var = sum((x - mean) ** 2 for x in means) / (len(means) - 1)
    t = mean / (var / len(means)) ** 0.5 if var > 0 else 0.0
    word = "moves more than the matched control" if t >= 2 else "moves less than the matched control" if t <= -2 else "no difference"
    return {"n": len(rows), "days": len(by_day), "excess": round(mean, 3), "t": round(t, 2), "verdict": word}


__all__ = ["BUCKETS", "EARNINGS_WINDOW", "HORIZONS", "MIN_CONTROLS", "Series", "bucket", "control", "near_earnings", "outcome",
           "prior_ratio", "verdict"]
