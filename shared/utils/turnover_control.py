"""
shared/utils/turnover_control.py

Ways to trade B1 less, as challengers to its single monthly cliff (reports/Phase 4 pre-registration - 30 Nov.md). Pure; no I/O. The live trader
does not import this: nothing here changes live B1 until the owner promotes it.

  tranches                  cohorts of the book rebalanced on staggered days, each holding a share of the capital
  rank buffer               enter at B1's cuts, keep a name until it has fallen well back through them
  tracking-error buffer     move only far enough that the remaining tracking error equals the buffer (Carver, pysystemtrade)
  marginal-score deadband   trade a name only when its expected return, net of the risk it adds and of cost, favours the trade
"""
from __future__ import annotations

import math
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from shared.utils.auto_trade import B1_LONG, B1_SHORT_MAX
from shared.utils.crowding import TIGHT_EXIT_HOLD_CEILING

TRANCHE_STARTS: Tuple[int, ...] = (0, 5, 10, 16)       # sessions after the calendar's start: weekly steps through a 21-session month
HOLD_LONG_FLOOR = 0.80
HOLD_SHORT_CEILING = 0.20
TE_BUFFER_ANNUAL = 0.0125
SESSIONS_PER_YEAR = 252
IC_ASSUMED = 0.03
RISK_AVERSION = 1.0
COST_AVERSION = 1.0
LEG_GROSS = 0.5
MIN_POSITION_SHARE = 0.1      # of the reference book's usual position on that side
BREADTH_MULTIPLE = 2          # at most this many times the reference book's names on a side


def buffered_book(percentiles: Mapping[str, float], borrowable: Set[str], held_long: Set[str], held_short: Set[str],
                  tight_shorts: Optional[Set[str]] = None) -> Tuple[List[str], List[str]]:
    """(longs, shorts): B1's entry cuts, and a held name stays until it is below HOLD_LONG_FLOOR (long) or above HOLD_SHORT_CEILING (short).
    A name with no score leaves: there is nothing to hold it on. A held short stays even if it can no longer be borrowed anew; the venue, not
    this rule, forces a recall. A held short in `tight_shorts` (crowded: shared/utils/crowding.py) gets the tighter exit: it stays only
    while still inside crowding.TIGHT_EXIT_HOLD_CEILING. Longs are never tightened."""
    longs: List[str] = []
    shorts: List[str] = []
    for name, p in percentiles.items():
        if p is None or not math.isfinite(float(p)):
            continue
        p = float(p)
        if B1_LONG[0] <= p < B1_LONG[1] or (name in held_long and p >= HOLD_LONG_FLOOR):
            longs.append(name)
        elif (p <= B1_SHORT_MAX and name in borrowable) or (
                name in held_short and p <= (TIGHT_EXIT_HOLD_CEILING if name in (tight_shorts or ()) else HOLD_SHORT_CEILING)):
            shorts.append(name)
    return sorted(longs), sorted(shorts)


def combine_tranches(tranches: Sequence[Mapping[str, float]]) -> Dict[str, float]:
    """The account's target: each cohort's weights (of its own capital) times its equal share, netted by name. A cohort not yet started is an
    empty mapping and its share stays in cash."""
    if not tranches:
        return {}
    out: Dict[str, float] = {}
    for book in tranches:
        for name, w in book.items():
            out[name] = out.get(name, 0.0) + w / len(tranches)
    return {n: w for n, w in out.items() if abs(w) > 1e-12}


def tracking_error(trade: np.ndarray, cov_daily: np.ndarray) -> float:
    """Annualised volatility of the difference between two books, from a daily covariance."""
    return float(math.sqrt(max(0.0, float(trade @ cov_daily @ trade)) * SESSIONS_PER_YEAR))


def tracking_error_buffer(current: np.ndarray, target: np.ndarray, cov_daily: np.ndarray, buffer: float = TE_BUFFER_ANNUAL) -> np.ndarray:
    """current + scale x (target - current), with scale = max((TE - buffer) / TE, 0): nothing inside the buffer, and otherwise just far enough
    that what is left untraded is worth the buffer."""
    trade = target - current
    te = tracking_error(trade, cov_daily)
    if te <= 0.0:
        return current.copy()
    return current + max((te - buffer) / te, 0.0) * trade


def expected_returns(scores: np.ndarray, vol_horizon: np.ndarray, ic: float = IC_ASSUMED) -> np.ndarray:
    """A return forecast for each name from a ranking score, which is not one by itself: ic x the name's volatility over the horizon x the normal
    score of its rank (Grinold & Kahn). NaN inputs give 0: no view."""
    from scipy.stats import norm, rankdata

    out = np.zeros(len(scores))
    ok = np.isfinite(scores) & np.isfinite(vol_horizon)
    if ok.sum() < 2:
        return out
    z = norm.ppf((rankdata(scores[ok]) - 0.5) / ok.sum())
    out[ok] = ic * vol_horizon[ok] * z
    return out


def kkt_deadband(current: np.ndarray, target: np.ndarray, expected: np.ndarray, cov_horizon: np.ndarray, cost: np.ndarray,
                 risk_aversion: float = RISK_AVERSION, cost_aversion: float = COST_AVERSION) -> np.ndarray:
    """The marginal score of each proposed trade at the CURRENT book, m = expected - 2 x lambda x (Sigma w) - kappa x cost x sign(trade). The
    trade is made only where moving that way raises the objective (m has the trade's sign); elsewhere the name keeps its weight, the interior of
    the no-trade region. A name leaving the book is judged the same way."""
    trade = target - current
    direction = np.sign(trade)
    marginal = expected - 2.0 * risk_aversion * (cov_horizon @ current) - cost_aversion * cost * direction
    return np.where((direction != 0) & (np.sign(marginal) == direction), target, current)


def comparable_book(target: np.ndarray, reference: np.ndarray, leg: float = LEG_GROSS, floor_share: float = MIN_POSITION_SHARE,
                    breadth: int = BREADTH_MULTIPLE) -> np.ndarray:
    """`target` made comparable with `reference` (B1's book that session), each side by itself: close positions under floor_share of the
    reference's usual position, keep the largest `breadth` times the reference's names, then scale the side to `leg`. A side left empty takes
    the reference's. A side the reference does not hold is left empty (reports/Phase 4 fair repeat pre-registration - 30 Nov.md)."""
    out = np.zeros(len(target))
    for sign in (1.0, -1.0):
        base = np.flatnonzero(reference * sign > 0)
        if not len(base):
            continue
        floor = floor_share * leg / len(base)
        side = np.flatnonzero(target * sign >= floor - 1e-15)
        if len(side) > breadth * len(base):
            side = side[np.argsort(-np.abs(target[side]), kind="stable")][: breadth * len(base)]
        if not len(side):
            side, source = base, reference
        else:
            source = target
        out[side] = source[side] * leg / float(np.abs(source[side]).sum())
    return out


__all__ = ["BREADTH_MULTIPLE", "LEG_GROSS", "MIN_POSITION_SHARE", "comparable_book", "COST_AVERSION", "HOLD_LONG_FLOOR", "HOLD_SHORT_CEILING", "IC_ASSUMED", "RISK_AVERSION", "TE_BUFFER_ANNUAL", "TRANCHE_STARTS",
           "buffered_book", "combine_tranches", "expected_returns", "kkt_deadband", "tracking_error", "tracking_error_buffer"]
