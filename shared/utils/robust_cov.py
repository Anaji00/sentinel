"""
shared/utils/robust_cov.py

A heavy-tail-robust covariance and a clustered sizer, for within-leg weights (reports/Phase 4 pre-registration - 30 Nov.md). Pure; NumPy and
SciPy only (skfolio is not a dependency). Nothing here sizes a live position.

  MENS   each name's returns are replaced by the normal scores of their ranks, so one wild day cannot set a correlation; the eigenvalues of that
         matrix are shrunk with Ledoit & Wolf's (2020) analytical nonlinear formula; ordinary volatilities then scale it back to a covariance.
  NCO    Nested Clustered Optimization (Lopez de Prado 2019): cluster the names, find minimum-variance weights inside each cluster, then across
         the clusters. For the long leg the distance is taken after removing the first principal component, so clusters reflect what names share
         beyond the market.
"""
from __future__ import annotations

import math
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np
from scipy.cluster.hierarchy import fcluster, linkage
from scipy.spatial.distance import squareform
from scipy.stats import norm, rankdata

MIN_SESSIONS = 60
MAX_BETA = 0.05
MAX_SECTOR_NET = 0.05
WEIGHT_BOUNDS = (0.25, 3.0)          # times the equal weight within the leg: no name is dropped or allowed to dominate


def normal_scores(returns: np.ndarray) -> np.ndarray:
    """[T, N] -> each column's ranks mapped to normal quantiles, then standardised. Needs every value finite."""
    T = returns.shape[0]
    z = norm.ppf((rankdata(returns, axis=0) - 0.5) / T)
    z -= z.mean(axis=0)
    sd = z.std(axis=0, ddof=1)
    return z / np.where(sd > 0, sd, 1.0)


def nonlinear_shrinkage(x: np.ndarray) -> np.ndarray:
    """Ledoit & Wolf (2020), "Analytical nonlinear shrinkage of large-dimensional covariance matrices": the sample covariance of [T, p] data with
    each eigenvalue shrunk by a kernel estimate of the eigenvalue density and its Hilbert transform. Handles p above T. Needs T - 1 >= 12."""
    x = x - x.mean(axis=0)
    n, p = x.shape[0] - 1, x.shape[1]
    if n < 12 or p < 1:
        raise ValueError("too few observations to shrink a covariance")
    wide = p > 2 * n
    if wide:
        # The same eigenvalues and vectors from the thin SVD of the [T, p] data: the p x p matrix has rank at most n, and everything outside
        # that space is shrunk to one value, so only the n directions are needed. Same answer, far less work for a thousand names. Only well
        # past p = n: close to it the smallest eigenvalue is tiny and the formula magnifies rounding, so the original route is kept there.
        _, singular, rows = np.linalg.svd(x, full_matrices=False)
        lam = np.maximum(singular[:n][::-1] ** 2 / n, 1e-12)
        vectors = rows[:n][::-1].T
    else:
        values, vectors = np.linalg.eigh(x.T @ x / n)
        lam = np.maximum(values[max(0, p - n):], 1e-12)
    m = len(lam)
    L = np.tile(lam[:, None], (1, m))
    h = n ** -0.35
    H = h * L.T
    u = (L - L.T) / H
    root5 = math.sqrt(5.0)
    density = (3.0 / (4.0 * root5)) * np.mean(np.maximum(1.0 - u ** 2 / 5.0, 0.0) / H, axis=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        hilbert = (-3.0 / (10.0 * math.pi)) * u + (3.0 / (4.0 * root5 * math.pi)) * (1.0 - u ** 2 / 5.0) * np.log(np.abs((root5 - u) / (root5 + u)))
    edge = np.isclose(np.abs(u), root5)
    hilbert[edge] = (-3.0 / (10.0 * math.pi)) * u[edge]
    hilbert = np.mean(hilbert / H, axis=1)
    ratio = p / n
    if p <= n:
        shrunk = lam / ((math.pi * ratio * lam * density) ** 2 + (1.0 - ratio - math.pi * ratio * lam * hilbert) ** 2)
    else:
        hilbert0 = (1.0 / math.pi) * (3.0 / (10.0 * h ** 2) + 3.0 / (4.0 * root5 * h) * (1.0 - 1.0 / (5.0 * h ** 2))
                                      * math.log((1.0 + root5 * h) / (1.0 - root5 * h))) * float(np.mean(1.0 / lam))
        null_value = 1.0 / (math.pi * (p - n) / n * hilbert0)
        shrunk = lam / (math.pi ** 2 * lam ** 2 * (density ** 2 + hilbert ** 2))
        if wide:                                                           # add the shrunk null space back as a whole
            out = (vectors * (shrunk - null_value)) @ vectors.T + null_value * np.eye(p)
            return (out + out.T) / 2.0
        shrunk = np.concatenate([np.full(p - n, null_value), shrunk])
    out = (vectors * shrunk) @ vectors.T
    return (out + out.T) / 2.0


def mens_cov(returns: np.ndarray) -> Optional[np.ndarray]:
    """Daily covariance of [T, N] finite returns: the shrunk correlation of their normal scores, scaled by each name's own volatility. None with
    under MIN_SESSIONS rows."""
    if returns.ndim != 2 or returns.shape[0] < MIN_SESSIONS or returns.shape[1] < 1 or not np.isfinite(returns).all():
        return None
    shrunk = nonlinear_shrinkage(normal_scores(returns))
    d = np.sqrt(np.maximum(np.diag(shrunk), 1e-12))
    sd = returns.std(axis=0, ddof=1)
    return shrunk / np.outer(d, d) * np.outer(sd, sd)


def correlation(cov: np.ndarray) -> np.ndarray:
    d = np.sqrt(np.maximum(np.diag(cov), 1e-18))
    out = np.clip(cov / np.outer(d, d), -1.0, 1.0)
    np.fill_diagonal(out, 1.0)
    return out


def residual_correlation(corr: np.ndarray) -> np.ndarray:
    """The correlation left after removing the first principal component, the common market mode."""
    values, vectors = np.linalg.eigh(corr)
    values[-1] = 0.0
    return correlation((vectors * np.maximum(values, 0.0)) @ vectors.T + np.eye(len(corr)) * 1e-9)


def angular_distance(corr: np.ndarray) -> np.ndarray:
    out = np.sqrt(np.clip(0.5 * (1.0 - corr), 0.0, 1.0))
    np.fill_diagonal(out, 0.0)
    return (out + out.T) / 2.0


def cluster_count(n: int) -> int:
    return max(2, min(10, int(round(math.sqrt(n / 2.0))))) if n >= 4 else 1


def clusters(distance: np.ndarray, k: int) -> np.ndarray:
    """Average-linkage labels, at most k."""
    if k <= 1 or len(distance) <= 2:
        return np.zeros(len(distance), dtype=int)
    return fcluster(linkage(squareform(distance, checks=False), method="average"), t=k, criterion="maxclust") - 1


def min_variance(cov: np.ndarray) -> np.ndarray:
    """Long-only minimum-variance weights summing to 1: the unconstrained solution, dropping negative weights and re-solving."""
    n = len(cov)
    if n == 0:
        return np.array([], dtype=float)
    active = np.arange(n)
    while len(active):
        sub = cov[np.ix_(active, active)]
        trace = float(np.trace(sub))
        ridge = max(1e-10 * trace / len(active), 1e-12) if math.isfinite(trace) and trace > 0 else 1e-12
        try:
            raw = np.linalg.solve(sub + np.eye(len(active)) * ridge, np.ones(len(active)))
        except np.linalg.LinAlgError:
            return np.full(n, 1.0 / n)
        denom = float(raw.sum())
        if not math.isfinite(denom) or denom == 0.0:
            return np.full(n, 1.0 / n)
        w = raw / denom
        if (w >= -1e-12).all():
            out = np.zeros(n)
            out[active] = np.maximum(w, 0.0)
            s = float(out.sum())
            return out / s if s > 0 else np.full(n, 1.0 / n)
        active = active[w > 0]
    return np.full(n, 1.0 / n)


def nco_weights(cov: np.ndarray, distance: Optional[np.ndarray] = None, bounds: Tuple[float, float] = WEIGHT_BOUNDS) -> np.ndarray:
    """One leg's long-only weights summing to 1: minimum variance within each cluster, then across the cluster portfolios; finally held between
    `bounds` times the equal weight."""
    n = len(cov)
    if n == 1:
        return np.ones(1)
    labels = clusters(angular_distance(correlation(cov)) if distance is None else distance, cluster_count(n))
    names = sorted(set(labels.tolist()))
    inside = np.zeros((n, len(names)))
    for k, label in enumerate(names):
        members = np.flatnonzero(labels == label)
        inside[members, k] = min_variance(cov[np.ix_(members, members)])
    w = inside @ min_variance(inside.T @ cov @ inside)
    return clip_weights(w, bounds[0] / n, bounds[1] / n)


def clip_weights(w: np.ndarray, floor: float, cap: float) -> np.ndarray:
    """w held inside [floor, cap] and still summing to 1: the excess is shared among the names with room, until none is outside."""
    out = np.clip(w / w.sum(), floor, cap)
    for _ in range(100):
        gap = 1.0 - out.sum()
        if abs(gap) < 1e-12:
            break
        room = (cap - out) if gap > 0 else (out - floor)
        total = room.sum()
        if total <= 0:
            break
        out = out + gap * room / total
    return out


def neutralize(weights: np.ndarray, betas: np.ndarray, sectors: Sequence[Optional[str]], max_beta: float = MAX_BETA,
               max_sector: float = MAX_SECTOR_NET, rounds: int = 200) -> Tuple[np.ndarray, Dict[str, float]]:
    """Signed weights (longs positive) nudged, after selection, until |net beta| <= max_beta and every named sector's net weight is within
    max_sector, keeping each leg's gross and every name's side. Returns (weights, what remains). A bound that cannot be met with the sides and
    grosses fixed is left as close as it gets and reported, never hidden."""
    w = weights.astype(float).copy()
    side = np.sign(weights)
    gross = {s: float(np.abs(weights[side == s]).sum()) for s in (1.0, -1.0)}
    beta = np.where(np.isfinite(betas), betas, 1.0)               # an unmeasured beta counts as the market's
    names = sorted({s for s in sectors if s and s != "Other"})
    member = {s: np.array([x == s for x in sectors]) for s in names}

    def restore(v: np.ndarray) -> np.ndarray:
        v = np.where(side > 0, np.maximum(v, 0.0), np.where(side < 0, np.minimum(v, 0.0), 0.0))
        for s, total in gross.items():
            got = float(np.abs(v[side == s]).sum())
            if got > 0:
                v[side == s] *= total / got
        return v

    for _ in range(rounds):
        moved = False
        for mask in member.values():
            net = float(w[mask].sum())
            if abs(net) > max_sector:
                excess = net - math.copysign(max_sector * 0.98, net)
                heavy = mask & (side == math.copysign(1.0, net))
                total = float(np.abs(w[heavy]).sum())
                if total > 0:
                    w[heavy] -= excess * np.abs(w[heavy]) / total
                    w, moved = restore(w), True
        net_beta = float(w @ beta)
        if abs(net_beta) > max_beta:
            # shift weight within each leg from names pushing beta the wrong way to those pushing it back
            excess = net_beta - math.copysign(max_beta * 0.98, net_beta)
            direction = np.zeros(len(w))
            for s in (1.0, -1.0):
                leg = side == s
                if leg.sum() > 1:
                    direction[leg] = (beta[leg] - beta[leg].mean()) * np.abs(w[leg])
            slope = float(direction @ beta)
            if slope > 1e-12:
                w, moved = restore(w - direction * excess / slope), True
        if not moved:
            break
    left = {"net_beta": float(w @ beta), "max_sector_net": max((abs(float(w[m].sum())) for m in member.values()), default=0.0)}
    left["met"] = float(abs(left["net_beta"]) <= max_beta + 1e-9 and left["max_sector_net"] <= max_sector + 1e-9)
    return w, left


def betas_to(returns: np.ndarray, market: np.ndarray) -> np.ndarray:
    """Each column's OLS beta to the market over the rows both have."""
    ok_m = np.isfinite(market)
    if ok_m.sum() < 2:
        return np.full(returns.shape[1], np.nan)
    r_sub = returns[ok_m]
    m_sub = market[ok_m]
    m = m_sub - m_sub.mean()
    var = float(m @ m)
    if not math.isfinite(var) or var <= 0:
        return np.full(returns.shape[1], np.nan)
    return (r_sub - r_sub.mean(axis=0)).T @ m / var


def leg_weights(longs: Sequence[str], shorts: Sequence[str], returns: Mapping[str, np.ndarray], market: np.ndarray,
                sectors: Mapping[str, str], leg: float = 0.5) -> Optional[Tuple[Dict[str, float], Dict[str, float]]]:
    """Signed weights for the two legs by MENS + NCO (residual distance on the long leg), then made beta and sector neutral. A name without a
    full window of returns keeps the equal weight and takes no part in the optimisation. None when fewer than 4 names on a leg have a window."""
    usable = {n for n, r in returns.items() if np.isfinite(r).all()}
    out: Dict[str, float] = {}
    for names, sign in ((sorted(longs), 1.0), (sorted(shorts), -1.0)):
        inside = [n for n in names if n in usable]
        if len(inside) < 4:
            return None
        cov = mens_cov(np.column_stack([returns[n] for n in inside]))
        if cov is None:
            return None
        distance = angular_distance(residual_correlation(correlation(cov))) if sign > 0 else None
        w = nco_weights(cov, distance)
        share = len(inside) / len(names)
        out.update({n: sign * leg * share * float(v) for n, v in zip(inside, w)})
        out.update({n: sign * leg / len(names) for n in names if n not in usable})
    order = sorted(out)
    stack = np.column_stack([returns[n] if n in usable else np.full(len(market), np.nan) for n in order])
    beta = betas_to(np.where(np.isfinite(stack), stack, 0.0), market)
    beta[[n not in usable for n in order]] = np.nan
    w, left = neutralize(np.array([out[n] for n in order]), beta, [sectors.get(n) for n in order])
    return {n: float(v) for n, v in zip(order, w)}, left


__all__: List[str] = ["MAX_BETA", "MAX_SECTOR_NET", "MIN_SESSIONS", "angular_distance", "betas_to", "clip_weights", "cluster_count", "clusters",
                      "correlation", "leg_weights", "mens_cov", "min_variance", "nco_weights", "neutralize", "nonlinear_shrinkage",
                      "normal_scores", "residual_correlation"]
