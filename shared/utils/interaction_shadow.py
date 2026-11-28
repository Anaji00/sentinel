"""
shared/utils/interaction_shadow.py

Pure parts of the record-only interaction-term shadow (services/agents/interaction_shadow.py): turning one name's
stored inputs into the four regime_alpha terms, and grading a day's terms against what the names did next.

Nothing here is read by the trader, a gate or an alert. A term whose inputs are missing is None, never 0.0, and the
grade skips it. Pre-registration of the bar a term must clear before anything may use it:
reports/Interaction terms pre-registration - 22 Nov.md.

Pure: no I/O, no clock.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import regime_alpha as ra

TERMS = ("liquidity_dislocation", "catalyst_drift", "insider_contrarian", "supply_chain_lag")
FORWARD_SESSIONS = 5
MIN_NAMES_FOR_IC = 8


def _ok(x: object) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def signed_residual(ret: Optional[float], z: Optional[float]) -> Optional[float]:
    """The peer-residual z as a signed number: the divergence watch's z is a magnitude, its return carries the side."""
    if not _ok(ret) or not _ok(z) or ret == 0:
        return None
    return abs(float(z)) * (1.0 if ret > 0 else -1.0)


def overnight_and_multiday(rows: Sequence[Tuple[date, Optional[float], float]]) -> Tuple[Optional[float], Optional[float]]:
    """(ln(open_t / close_{t-1}), ln(close_t / close_{t-5})) from daily rows (day, open, close) oldest first, last row
    the signal day. None for a part the rows cannot support."""
    if len(rows) < 2:
        return None, None
    (_, _, c0), (_, o1, c1) = rows[-2], rows[-1]
    on = math.log(o1 / c0) if _ok(o1) and _ok(c0) and o1 > 0 and c0 > 0 else None
    multi = None
    if len(rows) >= 6 and _ok(rows[-6][2]) and _ok(c1) and rows[-6][2] > 0 and c1 > 0:
        multi = math.log(c1 / rows[-6][2])
    return on, multi


def term_row(*, residual_z: Optional[float], has_catalyst: Optional[bool], net_gex: Optional[float],
             in_blackout: Optional[bool], overnight: Optional[float], multiday: Optional[float],
             filing_change: Optional[float], insider_npr: Optional[float],
             supply_gap: Optional[float] = None) -> Dict[str, Optional[float]]:
    """The four terms for one name; each None when its own inputs are missing."""
    return {
        "liquidity_dislocation": ra.unexplained_liquidity_dislocation(residual_z, has_catalyst, net_gex, in_blackout),
        "catalyst_drift": ra.confirmed_catalyst_drift(has_catalyst, overnight, multiday, filing_change, net_gex),
        "insider_contrarian": ra.insider_contrarian_confirmation(insider_npr, residual_z),
        "supply_chain_lag": ra.supply_chain_lag_impulse(supply_gap),
    }


def _ranks(xs: Sequence[float]) -> List[float]:
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    out = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        for k in range(i, j + 1):
            out[order[k]] = (i + j) / 2.0
        i = j + 1
    return out


def rank_ic(xs: Sequence[float], ys: Sequence[float], min_n: int = MIN_NAMES_FOR_IC) -> Optional[float]:
    """Spearman rank correlation; None under `min_n` pairs or when either side is constant."""
    pairs = [(float(x), float(y)) for x, y in zip(xs, ys) if _ok(x) and _ok(y)]
    if len(pairs) < min_n:
        return None
    rx, ry = _ranks([p[0] for p in pairs]), _ranks([p[1] for p in pairs])
    n = len(pairs)
    mx, my = sum(rx) / n, sum(ry) / n
    sxx = sum((a - mx) ** 2 for a in rx)
    syy = sum((b - my) ** 2 for b in ry)
    if sxx <= 0 or syy <= 0:
        return None
    return sum((a - mx) * (b - my) for a, b in zip(rx, ry)) / math.sqrt(sxx * syy)


def forward_return(closes_after: Sequence[float], base_close: float,
                   sessions: int = FORWARD_SESSIONS) -> Optional[float]:
    """ln(close at `sessions` after the signal day / signal-day close); None when fewer sessions have passed."""
    if len(closes_after) < sessions or not _ok(base_close) or base_close <= 0 or not _ok(closes_after[sessions - 1]) \
            or closes_after[sessions - 1] <= 0:
        return None
    return math.log(closes_after[sessions - 1] / base_close)


def grade(terms: Mapping[str, Mapping[str, Optional[float]]], forward: Mapping[str, Optional[float]],
          sides: Mapping[str, int]) -> Dict[str, Any]:
    """Per-term rank IC against forward returns, computed WITHIN each side of the book and averaged.

    `forward` must already be net of the market (SPY) over the same window. Pooling longs and shorts on raw returns would
    let a term that merely tracks the side look skilled (longs are picked because they are expected to rise, shorts to
    fall), so the term is ranked against returns among longs only and among shorts only; the day's `ic` is the mean of the
    sides that have at least MIN_NAMES_FOR_IC names with both values, None if neither does. `n` is all names used."""
    out: Dict[str, Any] = {}
    for term in TERMS:
        per_side: Dict[str, Optional[float]] = {}
        counts: Dict[str, int] = {}
        for label, sign in (("long", 1), ("short", -1)):
            xs: List[float] = []
            ys: List[float] = []
            for ticker, row in terms.items():
                x, y = row.get(term), forward.get(ticker)
                if sides.get(ticker) == sign and _ok(x) and _ok(y):
                    xs.append(float(x))                        # type: ignore[arg-type]
                    ys.append(float(y))                        # type: ignore[arg-type]
            per_side[label] = rank_ic(xs, ys)
            counts[label] = len(xs)
        usable = [v for v in per_side.values() if v is not None]
        out[term] = {"ic": sum(usable) / len(usable) if usable else None, "ic_long": per_side["long"],
                     "ic_short": per_side["short"], "n_long": counts["long"], "n_short": counts["short"],
                     "n": counts["long"] + counts["short"]}
    return out


__all__ = ["FORWARD_SESSIONS", "TERMS", "forward_return", "grade", "overnight_and_multiday", "rank_ic",
           "signed_residual", "term_row"]
