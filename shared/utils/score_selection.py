"""Does an event score pick stocks after which something happens? Pure statistics for the S-SEL registration (26 Nov 2026,
reports/Upgrade pre-registrations - 12 Nov.md). No I/O.
"""
from __future__ import annotations

import bisect
import math
from datetime import date
from typing import Dict, List, Optional, Sequence, Tuple

from shared.utils.reaction_study import two_sided_p

CUTOFF_MINUTE_ET = 15 * 60 + 45
BETA_LOOKBACK, BETA_MIN = 120, 60
BETA_CLIP = (-0.5, 3.5)
BUCKETS: Tuple[Tuple[float, float, str], ...] = (
    (-1.0, 0.3, "<0.3"), (0.3, 0.5, "0.3-0.5"), (0.5, 0.65, "0.5-0.65"), (0.65, 0.8, "0.65-0.8"), (0.8, 2.0, ">=0.8"))


def entry_index(sessions: Sequence[date], day: date, before_cutoff: bool) -> Optional[int]:
    """Index of the entry session: the event's New York date when it is a session and the event came before 15:45 there, otherwise
    the next session. None past the end of the calendar. `sessions` is ascending."""
    i = bisect.bisect_left(sessions, day)
    if i < len(sessions) and sessions[i] == day and not before_cutoff:
        i += 1
    return i if i < len(sessions) else None


def market_model(stock: Sequence[float], market: Sequence[float]) -> Optional[Tuple[float, float]]:
    """(beta clipped to BETA_CLIP, residual sd) from paired daily returns, skipping pairs with a NaN; None under BETA_MIN pairs
    or with no spread. Residuals use the clipped beta and are demeaned."""
    pairs = [(s, m) for s, m in zip(stock, market) if math.isfinite(s) and math.isfinite(m)][-BETA_LOOKBACK:]
    if len(pairs) < BETA_MIN:
        return None
    n = len(pairs)
    ms, mm = sum(p[0] for p in pairs) / n, sum(p[1] for p in pairs) / n
    var = sum((p[1] - mm) ** 2 for p in pairs)
    if var <= 0:
        return None
    beta = sum((s - ms) * (m - mm) for s, m in pairs) / var
    beta = min(BETA_CLIP[1], max(BETA_CLIP[0], beta))
    resid = [s - beta * m for s, m in pairs]
    mr = sum(resid) / n
    sd = math.sqrt(sum((r - mr) ** 2 for r in resid) / n)
    return (beta, sd) if sd > 1e-6 else None


def newey_west_t(series: Sequence[float], lag: int) -> Optional[Tuple[float, float, float]]:
    """(mean, t, two-sided p on n-1 degrees of freedom) of a daily series with a Bartlett-kernel long-run variance; None under
    5 days or with no spread."""
    n = len(series)
    if n < 5:
        return None
    mean = sum(series) / n
    dev = [x - mean for x in series]
    lrv = sum(d * d for d in dev) / n
    for k in range(1, min(lag, n - 1) + 1):
        lrv += 2.0 * (1.0 - k / (lag + 1.0)) * sum(dev[i] * dev[i - k] for i in range(k, n)) / n
    if lrv <= 1e-18:
        return None
    t = mean / math.sqrt(lrv * n / (n - 1) / n)
    return mean, t, two_sided_p(t, n - 1)


def midrank_percentiles(scores: Sequence[float]) -> List[float]:
    """Each score's mid-rank percentile in (0, 1); ties share one value."""
    s = sorted(scores)
    n = len(s)
    return [(bisect.bisect_left(s, x) + bisect.bisect_right(s, x)) / (2.0 * n) for x in scores]


def third(pct: float) -> int:
    """2 top, 0 bottom, 1 middle, with cuts at 1/3 and 2/3."""
    return 2 if pct > 2.0 / 3.0 else 0 if pct < 1.0 / 3.0 else 1


def bucket_of(score: float) -> str:
    return next(name for lo, hi, name in BUCKETS if lo <= score < hi)


def daily_means(rows: Sequence[Tuple[date, float]]) -> Dict[date, float]:
    acc: Dict[date, List[float]] = {}
    for d, v in rows:
        acc.setdefault(d, []).append(v)
    return {d: sum(v) / len(v) for d, v in acc.items()}


def daily_spread(top: Sequence[Tuple[date, float]], bottom: Sequence[Tuple[date, float]]) -> Dict[date, float]:
    """Mean of the top rows minus mean of the bottom rows, on the days that have both."""
    a, b = daily_means(top), daily_means(bottom)
    return {d: a[d] - b[d] for d in a if d in b}


def halves_agree(series: Dict[date, float]) -> bool:
    """Whether the mean has one sign in the earlier and the later half of the days."""
    days = sorted(series)
    if len(days) < 4:
        return False
    mid = len(days) // 2
    a = sum(series[d] for d in days[:mid]) / mid
    b = sum(series[d] for d in days[mid:]) / (len(days) - mid)
    return a * b > 0


def series_test(series: Dict[date, float], horizon: int) -> Optional[Dict[str, object]]:
    """Newey-West test of a daily series (lag horizon - 1) with the half-sample sign check."""
    ordered = [series[d] for d in sorted(series)]
    res = newey_west_t(ordered, max(0, horizon - 1))
    if res is None:
        return None
    return {"mean": res[0], "t": res[1], "p": res[2], "days": len(ordered), "halves": halves_agree(series)}
