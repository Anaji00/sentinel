"""
shared/utils/triple_barrier.py

Triple-barrier labels (Lopez de Prado 2018) and the gated fit of the four interaction terms against them
(reports/Phase 5 pre-registration - 30 Nov.md, R3). Pure; nothing live reads it.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

import numpy as np

BARRIER_SIGMAS = 2.0
MAX_SESSIONS = 10
MIN_LABELS = 500
MIN_DATES = 30


def label(entry: float, closes: Sequence[float], daily_sigma: float, sigmas: float = BARRIER_SIGMAS,
          max_sessions: int = MAX_SESSIONS) -> Optional[Tuple[int, float, int]]:
    """(label, return at exit, sessions held): +1 or -1 at the first close beyond sigmas x daily_sigma x sqrt(sessions held), else the sign of
    the return at max_sessions (0 if flat). None until a barrier is touched or max_sessions have passed, and for an unusable entry or sigma."""
    if not (entry is not None and math.isfinite(entry) and entry > 0 and daily_sigma and daily_sigma > 0 and math.isfinite(daily_sigma)):
        return None
    if max_sessions < 1:
        return None
    for k, close in enumerate(closes[:max_sessions], start=1):
        if close is None or not math.isfinite(close) or close <= 0:
            continue
        r = close / entry - 1.0
        if abs(r) >= sigmas * daily_sigma * math.sqrt(k):
            return (1 if r > 0 else -1), r, k
    if len(closes) < max_sessions:
        return None
    last_close = closes[max_sessions - 1]
    if last_close is None or not math.isfinite(last_close) or last_close <= 0:
        return None
    r = last_close / entry - 1.0
    return (0 if r == 0 else (1 if r > 0 else -1)), r, max_sessions


def fit_terms(rows: Sequence[Tuple[date, Mapping[str, Optional[float]], int]], families: Sequence[str]) -> Dict[str, Any]:
    """A logistic model of "up barrier first" on the interaction terms; refuses below MIN_LABELS rows over MIN_DATES dates. A missing term is
    0 beside a missing-flag column, so "unknown" is not read as "no signal"."""
    use = [(d, terms, y) for d, terms, y in rows if y != 0]
    dates = {d for d, _, _ in use}
    if len(use) < MIN_LABELS or len(dates) < MIN_DATES:
        return {"fitted": False, "why": f"{len(use)} labels over {len(dates)} dates; needs {MIN_LABELS} over {MIN_DATES}"}
    from sklearn.linear_model import LogisticRegression

    X = np.array([[x for f in families for x in ((terms.get(f) or 0.0), 1.0 if terms.get(f) is None else 0.0)] for _, terms, _ in use])
    y = np.array([1 if label_ > 0 else 0 for _, _, label_ in use])
    if len(set(y.tolist())) < 2:
        return {"fitted": False, "why": "every label is on one side"}
    model = LogisticRegression(C=1.0, max_iter=1000).fit(X, y)
    return {"fitted": True, "labels": len(use), "dates": len(dates),
            "coefficients": {f: float(model.coef_[0][2 * k]) for k, f in enumerate(families)}, "intercept": float(model.intercept_[0])}


def family_net_returns(terms: Mapping[str, Mapping[str, Optional[float]]], forward_excess: Mapping[str, Optional[float]],
                       families: Sequence[str], round_trip_cost: float = 0.002) -> Dict[str, float]:
    """Each family's net return for one signal day: the mean over names where its term is non-zero of sign(term) x the name's market-net
    forward return, less a round-trip cost. A family with no such name did not trade and is left out."""
    out: Dict[str, float] = {}
    for family in families:
        got = [math.copysign(1.0, v) * forward_excess[n] for n, row in terms.items()
               if (v := (row or {}).get(family)) not in (None, 0, 0.0) and forward_excess.get(n) is not None]
        if got:
            out[family] = float(np.mean(got)) - round_trip_cost
    return out


__all__ = ["BARRIER_SIGMAS", "MAX_SESSIONS", "MIN_DATES", "MIN_LABELS", "family_net_returns", "fit_terms", "label"]
