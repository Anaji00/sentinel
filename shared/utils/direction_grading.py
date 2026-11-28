"""Direction grading of peer-gap alerts: after a stock moves against its peers, does the gap close (reversion) or continue?

Pure: bars in, numbers out. Registered in `reports/Upgrade pre-registrations - 12 Nov.md` ("Tier-1 build items 3, 4 and 7") before it was run.
One observation per date, t over dates, halves by date; a cell is judged only with enough dates; Benjamini-Hochberg across judged cells.
"""
from __future__ import annotations

import math
from typing import Dict, List, Optional, Sequence, Tuple

MIN_DATES = 20
MIN_UNITS = 20
MIN_MEAN_BPS = {1: 10.0, 5: 20.0}
T_BAR = 2.0
BETA_SESSIONS = 126


def simple_returns(closes: Sequence[float]) -> List[Optional[float]]:
    """Session-to-session simple returns; None where a close is missing or not positive."""
    out: List[Optional[float]] = [None]
    for a, b in zip(closes, closes[1:]):
        out.append(b / a - 1.0 if a and b and a > 0 and b > 0 else None)
    return out


def ols_beta(y: Sequence[Optional[float]], x: Sequence[Optional[float]], lo: float = 0.0, hi: float = 2.0, min_n: int = 60) -> Optional[float]:
    """Slope of y on x over the pairs where both exist, clipped to [lo, hi]; None under `min_n` pairs or a flat x."""
    pairs = [(a, b) for a, b in zip(y, x) if a is not None and b is not None]
    if len(pairs) < min_n:
        return None
    my = sum(a for a, _ in pairs) / len(pairs)
    mx = sum(b for _, b in pairs) / len(pairs)
    var = sum((b - mx) ** 2 for _, b in pairs)
    if var <= 0:
        return None
    cov = sum((a - my) * (b - mx) for a, b in pairs)
    return max(lo, min(hi, cov / var))


def gap_sign(stock_ret: Optional[float], peer_rets: Sequence[Optional[float]], beta: Optional[float]) -> Optional[int]:
    """-1 when the stock sits below its peers (gap closes upward), +1 above, None when it cannot be measured or is exactly zero.
    Returns the sign of the residual (stock - beta x mean of peers)."""
    peers = [p for p in peer_rets if p is not None]
    if stock_ret is None or beta is None or len(peers) < 1:
        return None
    resid = stock_ret - beta * (sum(peers) / len(peers))
    if resid == 0:
        return None
    return 1 if resid > 0 else -1


def reversion_sign(residual_sign: Optional[int]) -> Optional[int]:
    """Direction a reversion trade takes: against the residual."""
    return None if residual_sign is None else -residual_sign


def forward_adjusted(opens: Sequence[float], closes: Sequence[float], spy_open: Sequence[float], spy_close: Sequence[float], entry: int, k: int,
                     beta_spy: Optional[float]) -> Optional[float]:
    """Beta-adjusted forward return from the open of session `entry` to the close of session `entry + k - 1`:
    stock return minus beta x SPY return. None without bars or beta."""
    last = entry + k - 1
    if beta_spy is None or entry < 0 or last >= len(closes) or last >= len(spy_close):
        return None
    o, c, so, sc = opens[entry], closes[last], spy_open[entry], spy_close[last]
    if not (o and c and so and sc) or o <= 0 or so <= 0:
        return None
    return (c / o - 1.0) - beta_spy * (sc / so - 1.0)


def t_over(xs: Sequence[float]) -> Optional[float]:
    n = len(xs)
    if n < 3:
        return None
    m = sum(xs) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    return None if sd == 0 else m / (sd / math.sqrt(n))


def per_date_means(units: Sequence[Tuple[object, float]]) -> Dict[object, float]:
    """[(date, signed return)] -> {date: mean}: one observation per date."""
    by: Dict[object, List[float]] = {}
    for d, v in units:
        by.setdefault(d, []).append(v)
    return {d: sum(v) / len(v) for d, v in by.items()}


def cell(units: Sequence[Tuple[object, float]], k: int) -> Dict[str, object]:
    """Statistics and the registered verdict for one cell of (date, signed forward return) units."""
    days = per_date_means(units)
    order = sorted(days)
    vals = [days[d] for d in order]
    half = len(order) // 2
    first, second = vals[:half], vals[half:]
    mean = sum(vals) / len(vals) if vals else None
    t = t_over(vals)
    out: Dict[str, object] = {"units": len(units), "dates": len(order), "mean_bps": None if mean is None else round(mean * 1e4, 1),
                              "t": None if t is None else round(t, 2),
                              "first_half_bps": round(1e4 * sum(first) / len(first), 1) if first else None,
                              "second_half_bps": round(1e4 * sum(second) / len(second), 1) if second else None}
    if len(order) < MIN_DATES or len(units) < MIN_UNITS or mean is None or t is None:
        out["verdict"] = "not judged"
        return out
    floor = MIN_MEAN_BPS.get(k, 20.0) / 1e4
    f1, f2 = (sum(first) / len(first)), (sum(second) / len(second))
    if mean >= floor and t >= T_BAR and f1 > 0 and f2 > 0:
        out["verdict"] = "REVERSION"
    elif mean <= -floor and t <= -T_BAR and f1 < 0 and f2 < 0:
        out["verdict"] = "CONTINUATION"
    else:
        out["verdict"] = "no direction"
    return out


def two_sided_p(t: float) -> float:
    return math.erfc(abs(t) / math.sqrt(2.0))


def benjamini_hochberg(pvalues: Sequence[float], q: float = 0.10) -> List[bool]:
    m = len(pvalues)
    order = sorted(range(m), key=lambda i: pvalues[i])
    cutoff = -1
    for rank, i in enumerate(order, start=1):
        if pvalues[i] <= q * rank / m:
            cutoff = rank
    keep = [False] * m
    for rank, i in enumerate(order, start=1):
        if rank <= cutoff:
            keep[i] = True
    return keep


__all__ = ["BETA_SESSIONS", "MIN_DATES", "MIN_UNITS", "T_BAR", "benjamini_hochberg", "cell", "forward_adjusted", "gap_sign", "ols_beta",
           "per_date_means", "reversion_sign", "simple_returns", "t_over", "two_sided_p"]
