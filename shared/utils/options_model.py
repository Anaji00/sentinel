"""
shared/utils/options_model.py

A non-linear reading of the options surface: a gradient-boosted model of the next 5 sessions' return and of a crash, with dealer gamma deciding
whether a recent move is expected to give back or to run (reports/Phase 5 pre-registration - 30 Nov.md, R2). It refuses to train without enough
history, and nothing live reads it. Pure apart from scikit-learn.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

import numpy as np

SURFACE_FEATURES = ("otm_call_iv", "oi_delta", "oi_gamma", "iv_term_30_60", "vrp", "net_gex", "gex_distance_to_flip", "net_vanna",
                    "net_charm", "gex_routed_move")
HORIZON = 5
CRASH_SIGMAS = 2.0
MIN_SESSIONS = 60
MIN_ROWS = 5000
EMBARGO_SESSIONS = HORIZON
FOLDS = 4


def gex_regime_sign(net_gex: Optional[float], spot: Optional[float], flip: Optional[float]) -> Optional[int]:
    """+1 when dealers are taken to damp moves (spot above the gamma flip, else net gamma positive), -1 when to add to them; None unknown."""
    from shared.utils import gex as gx

    label = gx.regime(net_gex, spot, flip)
    return None if label is None else (1 if label == "positive" else -1)


def routed_move(sign: Optional[int], recent_return: Optional[float]) -> Optional[float]:
    """The recent move as the regime routes it: reversed under positive gamma (mean reversion), kept under negative (momentum)."""
    if sign is None or recent_return is None or not math.isfinite(recent_return):
        return None
    return -recent_return if sign > 0 else recent_return


def feature_row(surface: Mapping[str, Any], recent_return: Optional[float]) -> List[float]:
    """SURFACE_FEATURES for one stock and day; a missing value is NaN, which the trees handle, never zero."""
    spot, flip = surface.get("spot"), surface.get("gamma_flip")
    sign = gex_regime_sign(surface.get("net_gex"), spot, flip)
    derived = {"gex_distance_to_flip": (spot / flip - 1.0) if spot and flip else None, "gex_routed_move": routed_move(sign, recent_return)}
    return [float(v) if (v := derived.get(k, surface.get(k))) is not None else float("nan") for k in SURFACE_FEATURES]


def train_walk_forward(X: np.ndarray, forward: np.ndarray, sigma5: np.ndarray, days: Sequence[date]) -> Dict[str, Any]:
    """Purged walk-forward of the two models. {"trained": False, "why": ...} without MIN_SESSIONS distinct days and MIN_ROWS labelled rows."""
    ok = np.isfinite(forward) & np.isfinite(sigma5) & (sigma5 > 0)
    sessions = sorted({d for d, good in zip(days, ok) if good})
    if len(sessions) < MIN_SESSIONS or int(ok.sum()) < MIN_ROWS:
        return {"trained": False, "why": f"{len(sessions)} sessions and {int(ok.sum())} labelled rows; needs {MIN_SESSIONS} and {MIN_ROWS}"}
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor

    day_index = np.array([sessions.index(d) if good else -1 for d, good in zip(days, ok)])
    crash = (forward < -CRASH_SIGMAS * sigma5).astype(int)
    start = len(sessions) // 2
    width = max(1, (len(sessions) - start) // FOLDS)
    predicted, risk = np.full(len(forward), np.nan), np.full(len(forward), np.nan)
    for first in range(start, len(sessions), width):
        train = ok & (day_index >= 0) & (day_index < first - EMBARGO_SESSIONS)
        test = ok & (day_index >= first) & (day_index < first + width)
        if train.sum() < MIN_ROWS // 4 or not test.any():
            continue
        model = HistGradientBoostingRegressor(max_depth=3, learning_rate=0.05, max_iter=200, min_samples_leaf=200, random_state=7)
        predicted[test] = model.fit(X[train], forward[train]).predict(X[test])
        if len(set(crash[train])) == 2:
            model = HistGradientBoostingClassifier(max_depth=3, learning_rate=0.05, max_iter=200, min_samples_leaf=200, random_state=7)
            risk[test] = model.fit(X[train], crash[train]).predict_proba(X[test])[:, 1]
    scored = np.isfinite(predicted)
    from shared.utils.interaction_shadow import rank_ic

    ics = [v for d in sessions if (m := scored & (day_index == sessions.index(d))).sum() >= 20
           and (v := rank_ic(list(predicted[m]), list(forward[m]), 20)) is not None]
    return {"trained": True, "sessions": len(sessions), "rows": int(ok.sum()), "out_of_sample_rows": int(scored.sum()),
            "mean_daily_rank_ic": float(np.mean(ics)) if ics else None, "crash_base_rate": float(crash[ok].mean()),
            "crash_brier": float(np.mean((risk[np.isfinite(risk)] - crash[np.isfinite(risk)]) ** 2)) if np.isfinite(risk).any() else None}


__all__ = ["HORIZON", "MIN_ROWS", "MIN_SESSIONS", "SURFACE_FEATURES", "feature_row", "gex_regime_sign", "routed_move", "train_walk_forward"]
