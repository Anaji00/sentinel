"""R4: grade correlation families against a control matched on the stock's own move (registered 27 Nov, "R4" in the pre-registrations file).

Pure. A unit is compared with random stocks that had a similar move of their own just before the same moment, so a result cannot come from the
fact that a stock which has just moved tends to move again.
"""
from __future__ import annotations

import random
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.paper_ledger import entry_session
from shared.utils.producer_grades import move_ratio

BAND_SHARE = 0.25
BAND_FLOOR = 0.005
MIN_MATCHES = 5
MAX_MATCHES = 20
SEED = 20261127

Series = Tuple[Sequence[date], Sequence[float], Sequence[float]]          # (days, opens, closes)


def own_move(series: Series, spy_close_by_day: Mapping[date, float], at: datetime) -> Optional[float]:
    """|stock - SPY| return of the last completed session before the entry session (close over the previous close); None without bars."""
    days, _opens, closes = series
    i = entry_session(days, at)
    if i is None or i < 2:
        return None
    d, p = days[i - 1], days[i - 2]
    c0, c1, s0, s1 = closes[i - 2], closes[i - 1], spy_close_by_day.get(p), spy_close_by_day.get(d)
    if not (c0 and c1 and s0 and s1) or c0 <= 0 or s0 <= 0:
        return None
    return abs((c1 / c0 - 1.0) - (s1 / s0 - 1.0))


def matches(target: float, moves: Mapping[str, float], exclude: str, rng: random.Random, share: float = BAND_SHARE,
            floor: float = BAND_FLOOR, cap: int = MAX_MATCHES) -> List[str]:
    """Up to `cap` tickers whose own move lies within max(share x target, floor) of the target, excluding `exclude`."""
    band = max(share * target, floor)
    pool = sorted(t for t, m in moves.items() if t != exclude and abs(m - target) <= band)
    return rng.sample(pool, min(cap, len(pool)))


def excess_for_unit(ticker: str, at: datetime, k: int, bars: Mapping[str, Series], spy_by_day: Mapping[date, Tuple[float, float]],
                    spy_close_by_day: Mapping[date, float], moves: Mapping[str, float], rng: random.Random,
                    ratio: Callable[..., Any] = move_ratio) -> Optional[float]:
    """The unit's k-session move ratio minus the mean ratio of its own-move-matched stocks; None if the unit or its control cannot be measured."""
    s = bars.get(ticker)
    mine = own_move(s, spy_close_by_day, at) if s else None
    if mine is None:
        return None
    got = ratio(s[0], s[1], s[2], spy_by_day, at, k)
    if not got:
        return None
    picked = matches(mine, moves, ticker, rng)
    vals = []
    for t in picked:
        r = ratio(bars[t][0], bars[t][1], bars[t][2], spy_by_day, at, k)
        if r:
            vals.append(r[0])
    if len(vals) < MIN_MATCHES:
        return None
    return got[0] - sum(vals) / len(vals)


def halves(per_date: Dict[date, float]) -> Tuple[Optional[float], Optional[float]]:
    order = sorted(per_date)
    h = len(order) // 2
    mean = lambda ds: sum(per_date[d] for d in ds) / len(ds) if ds else None      # noqa: E731
    return mean(order[:h]), mean(order[h:])


__all__ = ["BAND_FLOOR", "BAND_SHARE", "MAX_MATCHES", "MIN_MATCHES", "SEED", "excess_for_unit", "halves", "matches", "own_move"]
