"""How much of the practice account's result came from the market, and what is left (26 Dec 2026).

The account holds more bought than sold, so it rises and falls with the market. A straight line through (SPY's move, the account's move) from one
morning reading to the next gives how closely it followed; what the market does not explain is the rest. Display only: nothing that trades, sizes or
halts may read this (tests/test_market_part.py).

Limits: SPY's own dividends are not added (about 0.3% each quarter), and one line stands for the whole window although the holdings change."""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Tuple

# The sizes went to 100% bought and 40% sold on 1 Dec 2026, and that morning's reading came before the orders. Older days are a different book.
SIZES_SINCE = date(2026, 12, 2)
MIN_MOVES = 15                 # fewer than this and no estimate is given


def t_quantile_975(df: int) -> float:
    """The two-sided 95% point of Student's t (Cornish-Fisher expansion, within 0.002 from 10 degrees of freedom)."""
    z = 1.959964
    return (z + (z ** 3 + z) / (4 * df) + (5 * z ** 5 + 16 * z ** 3 + 3 * z) / (96 * df ** 2)
            + (3 * z ** 7 + 19 * z ** 5 + 17 * z ** 3 - 15 * z) / (384 * df ** 3))


def _usable(value: Any) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def market_part(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Any]:
    """`rows`: {day, net_equity, spy_at_equity, complete}, oldest first. A day without both readings is left out and its move joins the next one.
    Percentages, not fractions. `status` is "too_few" (only the counts are given) or "ok". `rest_low_pct` to `rest_high_pct` is the 95% range of the
    rest; `beyond_luck` says whether that range leaves out zero."""
    kept = [r for r in rows if _usable(r["net_equity"]) and _usable(r["spy_at_equity"])]
    moves: List[Tuple[float, float]] = [(b["spy_at_equity"] / a["spy_at_equity"] - 1.0, b["net_equity"] / a["net_equity"] - 1.0)
                                        for a, b in zip(kept, kept[1:])]
    n = len(moves)
    out: Dict[str, Any] = {"status": "too_few", "moves": n, "needed": MIN_MOVES, "first_day": str(kept[0]["day"]) if kept else None,
                           "last_day": str(kept[-1]["day"]) if kept else None}
    mean_x = sum(x for x, _ in moves) / n if n else 0.0
    mean_y = sum(y for _, y in moves) / n if n else 0.0
    sxx = sum((x - mean_x) ** 2 for x, _ in moves)
    if n < MIN_MOVES or sxx <= 0:
        return out
    follows = sum((x - mean_x) * (y - mean_y) for x, y in moves) / sxx
    left = mean_y - follows * mean_x
    variance = sum((y - left - follows * x) ** 2 for x, y in moves) / (n - 2)
    reach = t_quantile_975(n - 2)
    follows_err = reach * math.sqrt(variance / sxx)
    # The error of n average days' rest: it carries the uncertainty in `follows` too.
    rest_err = reach * n * math.sqrt(variance * (1.0 / n + mean_x ** 2 / sxx))
    account = kept[-1]["net_equity"] / kept[0]["net_equity"] - 1.0
    market = kept[-1]["spy_at_equity"] / kept[0]["spy_at_equity"] - 1.0
    rest = account - follows * market
    return {**out, "status": "ok", "account_pct": round(100 * account, 2), "market_pct": round(100 * market, 2), "follows": round(follows, 2),
            "follows_low": round(follows - follows_err, 2), "follows_high": round(follows + follows_err, 2),
            "market_part_pct": round(100 * follows * market, 2), "rest_pct": round(100 * rest, 2),
            "rest_low_pct": round(100 * (rest - rest_err), 2), "rest_high_pct": round(100 * (rest + rest_err), 2),
            "beyond_luck": abs(rest) > rest_err, "costs_complete": all(bool(r["complete"]) for r in kept)}


__all__ = ["MIN_MOVES", "SIZES_SINCE", "market_part", "t_quantile_975"]
