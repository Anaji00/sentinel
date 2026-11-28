"""
shared/utils/joint_sizing.py

Joint, covariance-aware position sizing that stays inside the B1 book's shape. RECORD-ONLY: nothing in the trader
calls it. It answers "what within-leg weights would a covariance-aware sizer have chosen, and how far are they from
the equal weights B1 trades?", so the owner can replay the difference before any sizing change is approved
(reports/Phase 5 execution design - 21 Nov.md).

What is fixed by B1 and is never changed here: which names are long and which short (the picks), each leg's gross
(the `leg` share of the account), and the exclusion of index funds. What is chosen: the split of a leg's gross among its
names, as relative weights that auto_trade.target_weights() already accepts (`weights=`), bounded to
[MIN_REL, MAX_REL] times the equal share so a noisy covariance cannot concentrate the leg.

  ewma_covariance   exponentially weighted covariance with a half-life in observations (halved on a changepoint,
                    equity_regime.covariance_halflife_multiplier)
  ledoit_wolf       shrinkage toward a scaled identity with the Ledoit-Wolf (2004) analytic intensity
  black_litterman   posterior expected returns from an equilibrium prior and absolute views on the picked names
  joint_weights     projected-gradient mean-variance on both legs at once (so a long and a short that hedge each other
                    are sized together), per-leg bounded simplex
  weight_deltas     target minus current, the trade list as portfolio weight changes

Pure numpy: no I/O.
"""
from __future__ import annotations

import math
from typing import Dict, Mapping, Optional, Sequence, Tuple

import numpy as np

MIN_REL = 0.5
MAX_REL = 2.0
MIN_OBS = 40
BL_TAU = 0.05


def ewma_covariance(returns: np.ndarray, halflife: float) -> Optional[np.ndarray]:
    """Covariance of (T, N) returns with weights 0.5 ** (age / halflife), newest heaviest, demeaned by the weighted
    mean. None under MIN_OBS rows or a non-positive half-life."""
    r = np.asarray(returns, dtype=float)
    if r.ndim != 2 or r.shape[0] < MIN_OBS or halflife <= 0 or not np.isfinite(r).all():
        return None
    age = np.arange(r.shape[0] - 1, -1, -1, dtype=float)
    w = 0.5 ** (age / halflife)
    w /= w.sum()
    mean = w @ r
    x = r - mean
    return (x * w[:, None]).T @ x / (1.0 - float((w ** 2).sum()))


def ledoit_wolf(returns: np.ndarray) -> Optional[Tuple[np.ndarray, float]]:
    """(shrunk covariance, shrinkage intensity) toward mu * I, mu = mean variance, by the Ledoit-Wolf (2004) estimator.
    None under MIN_OBS rows or non-finite input."""
    x = np.asarray(returns, dtype=float)
    if x.ndim != 2 or x.shape[0] < MIN_OBS or not np.isfinite(x).all():
        return None
    t, n = x.shape
    x = x - x.mean(axis=0)
    s = x.T @ x / t
    mu = float(np.trace(s)) / n
    d2 = float(((s - mu * np.eye(n)) ** 2).sum()) / n
    b2 = sum(float(((np.outer(row, row) - s) ** 2).sum()) / n for row in x) / (t * t)
    b2 = min(b2, d2)
    shrink = 0.0 if d2 <= 0 else b2 / d2
    return shrink * mu * np.eye(n) + (1.0 - shrink) * s, shrink


TRUNC_FLOOR = 0.1          # how much of the slow weighting survives when the run says an observation is from before a change
TRUNC_HALFLIFE = 126.0


def truncation_weights(run_posterior: np.ndarray, n_obs: int, floor: float = TRUNC_FLOOR, half_life: float = TRUNC_HALFLIFE,
                       min_n_eff: float = MIN_OBS) -> Optional[Tuple[np.ndarray, float]]:
    """(weights oldest first summing to 1, effective sample size) from a changepoint run-length posterior (index r: the current
    segment holds the newest r observations; the last index means at least that many). An observation of age a (0 newest) belongs
    to the segment with probability P(run > a); its weight is the larger of that and floor * 0.5 ** (a / half_life). If the
    effective sample is under `min_n_eff` the floor is raised until it is not, so a false alarm cannot leave a covariance
    resting on a few days. None when even full slow weighting is too short."""
    r = np.asarray(run_posterior, dtype=float)
    if n_obs < 1 or r.ndim != 1 or len(r) < 2 or not np.isfinite(r).all() or not r.sum() > 0:
        return None
    r = r / r.sum()
    last = len(r) - 1
    tail = np.concatenate([np.cumsum(r[::-1])[::-1][1:], [0.0]])          # tail[a] = P(run > a)
    age = np.arange(n_obs)
    inside = np.where(age < last, tail[np.minimum(age, last)], r[last])
    slow = 0.5 ** (age / half_life)

    def weighted(f: float) -> Tuple[np.ndarray, float]:
        w = np.maximum(inside, f * slow)
        w = w / w.sum()
        return w, float(1.0 / (w ** 2).sum())

    f = floor
    w, n_eff = weighted(f)
    while n_eff < min_n_eff and f < 1e6:
        f = max(f, 1e-3) * 1.5
        w, n_eff = weighted(f)
    return (w[::-1], n_eff) if n_eff >= min_n_eff else None


def weighted_ledoit_wolf(returns: np.ndarray, weights: np.ndarray) -> Optional[Tuple[np.ndarray, float]]:
    """(covariance, shrinkage) toward mu * I for observation weights. The shrinkage intensity is Ledoit-Wolf's with each term
    weighted; their derivation assumes equal weights, so this is an approximation to be validated (test CP-1) before use."""
    x = np.asarray(returns, dtype=float)
    w = np.asarray(weights, dtype=float)
    if x.ndim != 2 or w.shape != (x.shape[0],) or x.shape[0] < MIN_OBS or not np.isfinite(x).all() or (w < 0).any() or not w.sum() > 0:
        return None
    w = w / w.sum()
    n = x.shape[1]
    x = x - w @ x
    s = (x * w[:, None]).T @ x
    mu = float(np.trace(s)) / n
    d2 = float(((s - mu * np.eye(n)) ** 2).sum()) / n
    b2 = min(d2, sum(float(wi * wi * ((np.outer(row, row) - s) ** 2).sum()) / n for wi, row in zip(w, x)))
    shrink = 0.0 if d2 <= 0 else b2 / d2
    unbiased = s / (1.0 - float((w ** 2).sum()))
    return shrink * float(np.trace(unbiased)) / n * np.eye(n) + (1.0 - shrink) * unbiased, shrink


def black_litterman(cov: np.ndarray, prior: np.ndarray, views: np.ndarray, view_var: np.ndarray,
                    tau: float = BL_TAU) -> np.ndarray:
    """Posterior mean with one absolute view per asset (P = I): mu = [(tau S)^-1 + O^-1]^-1 [(tau S)^-1 pi + O^-1 q].
    An asset with no view carries view_var = inf, which leaves it at the prior."""
    n = len(prior)
    ts_inv = np.linalg.inv(tau * cov + 1e-12 * np.eye(n))
    o_inv = np.diag([0.0 if not math.isfinite(v) else 1.0 / v for v in view_var])
    q = np.where(np.isfinite(view_var), views, 0.0)
    return np.linalg.solve(ts_inv + o_inv, ts_inv @ prior + o_inv @ q)


def _bounded_simplex(y: np.ndarray, total: float, lo: float, hi: float) -> np.ndarray:
    """Project y onto {lo <= x <= hi, sum = total} by bisection on the shift tau of x = clip(y - tau, lo, hi)."""
    a, b = float(y.min() - hi), float(y.max() - lo)
    for _ in range(100):
        tau = 0.5 * (a + b)
        if np.clip(y - tau, lo, hi).sum() > total:
            a = tau
        else:
            b = tau
    return np.clip(y - 0.5 * (a + b), lo, hi)


def joint_weights(longs: Sequence[str], shorts: Sequence[str], cov: Mapping[str, Mapping[str, float]],
                  mu: Mapping[str, float], leg: float = 0.5, risk_aversion: float = 5.0,
                  iterations: int = 300) -> Dict[str, float]:
    """Signed target weights (share of the account) for the picks: longs positive, shorts negative, each leg summing
    to `leg` in gross, each name within [MIN_REL, MAX_REL] x its equal share of the leg. Maximises mu'w - (lambda/2)
    w'Sw by projected gradient on both legs together. A name missing from `cov` or `mu` makes the whole call return {}
    (equal weights are the fallback, decided by the caller): a covariance with holes is not guessed."""
    names = list(longs) + list(shorts)
    if not names or len(set(names)) != len(names) or any(n not in cov or n not in mu for n in names):
        return {}
    try:
        s = np.array([[cov[a][b] for b in names] for a in names], dtype=float)
    except KeyError:
        return {}
    if not np.isfinite(s).all():
        return {}
    sign = np.array([1.0] * len(longs) + [-1.0] * len(shorts))
    m = np.array([mu[n] for n in names], dtype=float)
    nl, ns = len(longs), len(shorts)
    legs = [(slice(0, nl), nl), (slice(nl, nl + ns), ns)]
    x = np.zeros(len(names))
    for sl, k in legs:
        if k:
            x[sl] = leg / k
    step = 1.0 / (risk_aversion * max(float(np.linalg.eigvalsh(s).max()), 1e-12) + 1e-12)
    for _ in range(iterations):
        w = sign * x
        grad = sign * (m - risk_aversion * (s @ w))
        y = x + step * grad
        for sl, k in legs:
            if k:
                share = leg / k
                x[sl] = _bounded_simplex(y[sl], leg, MIN_REL * share, MAX_REL * share)
    return {n: float(sg * xi) for n, sg, xi in zip(names, sign, x)}


def relative_weights(signed: Mapping[str, float]) -> Dict[str, float]:
    """The signed weights as per-name relative weights within each leg (mean 1 per leg), the form
    auto_trade.target_weights(weights=) takes."""
    out: Dict[str, float] = {}
    for sign in (1.0, -1.0):
        leg = {n: abs(w) for n, w in signed.items() if w * sign > 0}
        if leg:
            mean = sum(leg.values()) / len(leg)
            out.update({n: v / mean for n, v in leg.items()})
    return out


def weight_deltas(target: Mapping[str, float], current: Mapping[str, float], min_delta: float = 1e-4) -> Dict[str, float]:
    """Target minus current per name (a name only in `current` is a full exit), small deltas dropped."""
    out: Dict[str, float] = {}
    for n in set(target) | set(current):
        d = target.get(n, 0.0) - current.get(n, 0.0)
        if abs(d) >= min_delta:
            out[n] = d
    return out


__all__ = ["BL_TAU", "MAX_REL", "MIN_REL", "black_litterman", "ewma_covariance", "joint_weights", "ledoit_wolf", "truncation_weights",
           "weighted_ledoit_wolf",
           "relative_weights", "weight_deltas"]
