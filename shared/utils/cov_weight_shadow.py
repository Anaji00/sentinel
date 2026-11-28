"""Record-only: what within-leg weights a covariance-aware sizer would have chosen for the stored B1 book, beside the equal weights B1 trades
(reports/Phase 5 execution design - 21 Nov.md, item 2, "shadow first"). Pure; no I/O; the trader never reads it and nothing here is applied.

Fixed before the first row (grading registered as S2 in reports/Upgrade pre-registrations - 12 Nov.md):
  returns       simple daily returns of the last 126 sessions up to the recorded session (127 closes), the session calendar being the dates in the data
  eligible      a name with a close on every one of those 127 sessions; any other name keeps relative weight 1.0 (equal share) and is listed
  covariance    Ledoit-Wolf shrinkage (shared.utils.joint_sizing.ledoit_wolf)
  views         none: expected returns are zero, so this is the minimum-variance split inside the bounds. A model score is not turned into a return forecast
  bounds        0.5x to 2x the equal share, both legs sized together, each leg's gross 0.5 (joint_weights); picks and sides unchanged
  too few       under 4 eligible names on either leg: nothing is recorded
The ex-ante volatility is computed from the same covariance the weights were chosen on, over the eligible names only: it is in-sample and says nothing about
what will be realised; that is what S2 measures.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from shared.utils import joint_sizing as js
from shared.utils.auto_trade import target_weights

SESSIONS = 126
MIN_ELIGIBLE_PER_LEG = 4
LEG = 0.5


def build_record(day: date, longs: Sequence[str], shorts: Sequence[str], closes: Mapping[str, Sequence[Tuple[date, float]]]) -> Optional[Dict[str, Any]]:
    """The day's record, or None when there is too little history. `closes` {ticker: [(day, close)]}."""
    L = sorted({str(t).upper() for t in longs})
    S = sorted({str(t).upper() for t in shorts})
    by = {t: {d: c for d, c in closes.get(t, ()) if d <= day and c and c > 0 and math.isfinite(c)} for t in L + S}
    calendar = sorted({d for m in by.values() for d in m})[-(SESSIONS + 1):]
    if len(calendar) < SESSIONS + 1:
        return None
    eligible = [t for t in L + S if all(d in by[t] for d in calendar)]
    el, es = [t for t in L if t in eligible], [t for t in S if t in eligible]
    if len(el) < MIN_ELIGIBLE_PER_LEG or len(es) < MIN_ELIGIBLE_PER_LEG:
        return None
    names = el + es
    prices = np.array([[by[t][d] for t in names] for d in calendar], dtype=float)
    shrunk = js.ledoit_wolf(prices[1:] / prices[:-1] - 1.0)
    if shrunk is None:
        return None
    cov_m, shrink = shrunk
    cov = {a: {b: float(cov_m[i, j]) for j, b in enumerate(names)} for i, a in enumerate(names)}
    signed = js.joint_weights(el, es, cov, {n: 0.0 for n in names}, leg=LEG)
    if not signed:
        return None
    relative = {t: 1.0 for t in L + S}
    relative.update(js.relative_weights(signed))
    equal = target_weights(L, S, LEG)
    sized = target_weights(L, S, LEG, weights=relative)

    def vol(w: Mapping[str, float]) -> float:
        v = np.array([w.get(n, 0.0) for n in names])
        return float(math.sqrt(max(0.0, v @ cov_m @ v)))

    return {"as_of": day.isoformat(), "applied": False, "sessions": SESSIONS, "n_long": len(L), "n_short": len(S), "eligible": len(names),
            "without_history": sorted(t for t in L + S if t not in eligible), "shrinkage": round(float(shrink), 4),
            "relative": {t: round(float(v), 4) for t, v in relative.items()},
            "weights": {t: [round(equal[t], 6), round(sized[t], 6)] for t in equal},
            "half_l1_distance": round(0.5 * sum(abs(sized[t] - equal[t]) for t in equal), 6),
            "exante_daily_vol": {"equal": round(vol(equal), 6), "cov": round(vol(sized), 6), "note": "in-sample, eligible names only"}}


__all__: List[str] = ["SESSIONS", "build_record"]
