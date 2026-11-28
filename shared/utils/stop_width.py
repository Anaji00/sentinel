"""Stop-width backtest helpers (item 7, registered 22 Nov): the ledger's stop rule with a variable width, and a date bootstrap.

The live stop (`recommendations.stock_plan`) is price -/+ max(STOP_ATR x ATR, HORIZON_STOP_K x ATR x sqrt(h), MIN_STOP_PCT x price). The grid varies
HORIZON_STOP_K (m) and keeps the other two terms, so m = 1.2 is exactly the live rule. m = None means no stop. Pure.
"""
from __future__ import annotations

import math
import random
from typing import Dict, List, Optional, Sequence

STOP_ATR = 2.0
MIN_STOP_PCT = 0.02
LIVE_M = 1.2
GRID = (None, 0.6, 1.2, 1.8, 2.4, 3.0)


def stop_price(direction: int, price: float, atr: Optional[float], horizon_days: int, m: Optional[float]) -> Optional[float]:
    """The stop for width multiple m (None: no stop), or None without an ATR."""
    if m is None or not atr or atr <= 0 or price <= 0:
        return None
    dist = max(STOP_ATR * atr, m * atr * math.sqrt(max(1, horizon_days)), MIN_STOP_PCT * price)
    return round(price - direction * dist, 2)


def date_bootstrap_p(diffs: Sequence[float], draws: int = 10000, seed: int = 20261122) -> Optional[float]:
    """One-sided p that the mean of per-date differences is above zero: the share of date-resamples (centred on the sample mean) whose mean
    reaches the observed mean. None under 3 dates."""
    n = len(diffs)
    if n < 3:
        return None
    rng = random.Random(seed)
    mean = sum(diffs) / n
    centred = [d - mean for d in diffs]
    hits = 0
    for _ in range(draws):
        s = sum(centred[rng.randrange(n)] for _ in range(n)) / n
        if s >= mean:
            hits += 1
    return hits / draws


def by_date(units: Sequence[tuple]) -> Dict[object, float]:
    """[(date, value)] -> {date: mean}: one observation per date."""
    acc: Dict[object, List[float]] = {}
    for d, v in units:
        acc.setdefault(d, []).append(v)
    return {d: sum(v) / len(v) for d, v in acc.items()}


def candidate(mean_diff_bps: float, p: Optional[float], first_half_bps: Optional[float], second_half_bps: Optional[float],
              hold_ratio: Optional[float]) -> bool:
    """The registered bar: at least +100 bps over the live width, one-sided p < 0.05, same sign in both halves, median holding time not down
    more than 25%."""
    if p is None or first_half_bps is None or second_half_bps is None or hold_ratio is None:
        return False
    return mean_diff_bps >= 100.0 and p < 0.05 and first_half_bps > 0 and second_half_bps > 0 and hold_ratio >= 0.75


__all__ = ["GRID", "LIVE_M", "by_date", "candidate", "date_bootstrap_p", "stop_price"]
