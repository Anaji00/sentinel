"""
shared/utils/altdata_study.py

The statistics of the registered alternative-data tests (reports/Alternative data pre-registration - 2 Dec.md). Pure; numpy only.
"""
from __future__ import annotations

import math
from typing import Any, Dict, Hashable, List, Optional, Sequence

import numpy as np

T_BAR = 2.6


def ranks(x: np.ndarray) -> np.ndarray:
    """Average ranks, so tied values share one."""
    order = np.argsort(x, kind="stable")
    sx = x[order]
    starts = np.flatnonzero(np.r_[True, sx[1:] != sx[:-1]])
    ends = np.r_[starts[1:], len(x)]
    out = np.empty(len(x))
    for s, e in zip(starts, ends):
        out[order[s:e]] = (s + e - 1) / 2.0
    return out


def rank_corr(a: np.ndarray, b: np.ndarray) -> Optional[float]:
    ra, rb = ranks(a), ranks(b)
    if ra.std() == 0 or rb.std() == 0:
        return None
    return float(np.corrcoef(ra, rb)[0, 1])


def residual(y: np.ndarray, controls: Sequence[np.ndarray]) -> np.ndarray:
    """y after removing a linear fit on the ranks of the controls."""
    X = np.column_stack([np.ones(len(y))] + [ranks(c) for c in controls])
    beta = np.linalg.lstsq(X, y, rcond=None)[0]
    return y - X @ beta


def mean_nw(series: Sequence[float], lags: int = 1) -> Dict[str, float]:
    """Mean with a Newey-West standard error."""
    x = np.asarray(series, float)
    n = len(x)
    e = x - x.mean()
    var = float(e @ e) / n
    for lag in range(1, lags + 1):
        var += 2.0 * (1.0 - lag / (lags + 1)) * float(e[lag:] @ e[:-lag]) / n
    se = math.sqrt(max(var, 0.0) / (n - 1))
    return {"mean": float(x.mean()), "se": se, "t": float(x.mean()) / se if se > 0 else 0.0, "n": n}


def _ols(y: np.ndarray, X: np.ndarray):
    inv = np.linalg.pinv(X.T @ X)
    beta = inv @ X.T @ y
    return beta, y - X @ beta, inv


def slope_nw(y: Sequence[float], x: Sequence[float], lags: int = 1) -> Dict[str, float]:
    """Slope of y on x with a Newey-West standard error."""
    yv, xv = np.asarray(y, float), np.asarray(x, float)
    X = np.column_stack([np.ones(len(xv)), xv])
    beta, e, inv = _ols(yv, X)
    u = X * e[:, None]
    meat = u.T @ u
    for lag in range(1, lags + 1):
        g = u[lag:].T @ u[:-lag]
        meat += (1.0 - lag / (lags + 1)) * (g + g.T)
    n = len(xv)
    se = math.sqrt(max(float((inv @ meat @ inv)[1, 1]), 0.0) * n / (n - 2))
    return {"slope": float(beta[1]), "se": se, "t": float(beta[1]) / se if se > 0 else 0.0, "n": n}


def slope_clustered(y: Sequence[float], x: Sequence[float], control: Sequence[float], cluster: Sequence[Hashable]) -> Dict[str, float]:
    """Slope of y on x with one control, standard errors clustered."""
    yv = np.asarray(y, float)
    X = np.column_stack([np.ones(len(yv)), np.asarray(x, float), np.asarray(control, float)])
    beta, e, inv = _ols(yv, X)
    groups: Dict[Hashable, np.ndarray] = {}
    for i, key in enumerate(cluster):
        groups[key] = groups.get(key, 0.0) + X[i] * e[i]
    meat = sum(np.outer(v, v) for v in groups.values())
    n, k, g = len(yv), X.shape[1], len(groups)
    var = float((inv @ meat @ inv)[1, 1]) * g / (g - 1) * (n - 1) / (n - k)
    se = math.sqrt(max(var, 0.0))
    return {"slope": float(beta[1]), "se": se, "t": float(beta[1]) / se if se > 0 else 0.0, "n": n, "clusters": g}


def expanding_z(values: Sequence[float], min_history: int) -> List[Optional[float]]:
    """Each value against the mean and spread of the values before it only."""
    out: List[Optional[float]] = []
    for i, v in enumerate(values):
        past = np.asarray(values[:i], float)
        if len(past) < min_history or past.std(ddof=1) == 0:
            out.append(None)
        else:
            out.append(float((v - past.mean()) / past.std(ddof=1)))
    return out


def verdict(estimate: float, t: float, halves: Sequence[float], sign: int, n: int, min_n: int = 0, floor: float = 0.0,
            t_bar: float = T_BAR) -> Dict[str, Any]:
    """The registered bar: right sign, |t| >= t_bar, both halves the same sign, plus the test's own floor and minimum count."""
    checks = {
        "sign": estimate * sign > 0,
        "t": t * sign >= t_bar,
        "halves": all(h * sign > 0 for h in halves),
        "size": abs(estimate) >= floor,
        "count": n >= min_n,
    }
    return {"passed": all(checks.values()), "checks": checks}


__all__ = ["T_BAR", "expanding_z", "mean_nw", "rank_corr", "ranks", "residual", "slope_clustered", "slope_nw", "verdict"]
