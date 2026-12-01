"""
shared/utils/crowding.py

When a position is crowded, and cutting it only where crowding has been shown to hurt (reports/Phase 4 pre-registration - 30 Nov.md). Pure.
Record and replay only.

Three readings:
  factor residual   how far a factor's recent Sharpe has fallen below the hyperbolic decay fitted to its own earlier Sharpe, alpha(t) = k / (1 +
                    lambda t): crowding shows as decay faster than the factor's own usual fade
  short crowding    days-to-cover and the speed of the borrow fee: many shorts, getting dearer to hold
  peer congestion   the share of a book's names moving against it together, net of the market

The cut is asymmetric by rule: it applies to short positions with high days-to-cover (and to positions held on a reversal signal), never to a
long position held on momentum. The 1.65x to 1.84x higher crash risk quoted for those positions is the brief's figure; it was not re-measured
here, and the replay is what tests whether the cut helps this book.
"""
from __future__ import annotations

import math
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

DTC_PERCENTILE = 0.80
FEE_VELOCITY_Z = 2.0
CUT_SCALE = 0.5
TIGHT_EXIT_HOLD_CEILING = 0.10     # a crowded short is held only while still inside the entry cut, not out to the buffer's 20th percentile
SHORT_INTEREST_LAG_DAYS = 12       # FINRA publishes about eight business days after the settlement date
DECAY_MIN_POINTS = 24
CONGESTION_FLAG = 0.65


def hyperbolic_residual(sharpes: Sequence[float], recent: int = 6) -> Optional[Tuple[float, float]]:
    """(residual, fitted value): the mean of the last `recent` points of a factor's rolling Sharpe less the hyperbola k / (1 + lambda t) fitted to
    the points before them. Negative: fading faster than its own history says. None without DECAY_MIN_POINTS earlier points, or when the earlier
    Sharpe is not positive (a factor with no edge has no decay to fit)."""
    y = np.array([s for s in sharpes if math.isfinite(s)], dtype=float)
    if len(y) < DECAY_MIN_POINTS + recent:
        return None
    train, t = y[:-recent], np.arange(len(y) - recent, dtype=float)
    if train.mean() <= 0:
        return None
    best: Optional[Tuple[float, float, float]] = None
    for lam in np.concatenate([[0.0], np.geomspace(1e-4, 1.0, 60)]):
        basis = 1.0 / (1.0 + lam * t)
        k = float(basis @ train / (basis @ basis))
        err = float(((train - k * basis) ** 2).sum())
        if best is None or err < best[0]:
            best = (err, k, float(lam))
    _, k, lam = best  # type: ignore[misc]
    fitted = k / (1.0 + lam * np.arange(len(y) - recent, len(y), dtype=float))
    return float(y[-recent:].mean() - fitted.mean()), float(fitted.mean())


def crowded_shorts(days_to_cover: Mapping[str, float], universe: Mapping[str, float], fee_velocity: Optional[Mapping[str, float]] = None,
                   percentile: float = DTC_PERCENTILE) -> Set[str]:
    """Names whose days-to-cover is above `percentile` of `universe` (every scored name that day), or whose borrow fee is rising unusually fast
    while their days-to-cover is above the median. A name with no days-to-cover figure is not called crowded."""
    values = np.array([v for v in universe.values() if v is not None and math.isfinite(v)])
    if len(values) < 20:
        return set()
    cut, median = float(np.quantile(values, percentile)), float(np.median(values))
    out = {n for n, v in days_to_cover.items() if v is not None and math.isfinite(v) and v > cut}
    for n, z in (fee_velocity or {}).items():
        v = days_to_cover.get(n)
        if z is not None and z >= FEE_VELOCITY_Z and v is not None and v > median:
            out.add(n)
    return out


def peer_congestion(position_signs: Mapping[str, float], excess_returns: Mapping[str, float]) -> Optional[float]:
    """The share of positions whose market-net move went against them. Near one half is ordinary; CONGESTION_FLAG and above means they are being
    hit together."""
    against = [(position_signs[n] * excess_returns[n]) < 0 for n in position_signs if n in excess_returns and math.isfinite(excess_returns[n])]
    return float(np.mean(against)) if len(against) >= 10 else None


def asymmetric_cut(weights: Mapping[str, float], crowded: Set[str], reversal: Optional[Set[str]] = None, scale: float = CUT_SCALE
                   ) -> Dict[str, float]:
    """Weights with crowded SHORT positions, and crowded positions held on a reversal signal, multiplied by `scale`. A long held otherwise (a
    momentum winner) is never touched. The freed weight stays in cash: it is not handed to other names."""
    reversal = reversal or set()
    return {n: (w * scale if n in crowded and (w < 0 or n in reversal) else w) for n, w in weights.items()}


__all__: List[str] = ["CONGESTION_FLAG", "CUT_SCALE", "DTC_PERCENTILE", "SHORT_INTEREST_LAG_DAYS", "TIGHT_EXIT_HOLD_CEILING", "asymmetric_cut",
                      "crowded_shorts", "hyperbolic_residual", "peer_congestion"]
