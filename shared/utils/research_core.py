"""Pure pieces of the offline tests CP-1, EB-1 and HL-1 (reports/Frontier pre-registrations - 28 Nov.md). The constants are the
registration's. No I/O."""
from __future__ import annotations

import math
from typing import Dict, Mapping, Optional, Sequence, Tuple

import numpy as np

SEED = 20261128


# ── CP-1 ──────────────────────────────────────────────────────────────────────

def qlike(realised: float, forecast: float) -> float:
    if not (realised > 0 and forecast > 0):
        raise ValueError("QLIKE needs positive variances")
    ratio = realised / forecast
    return ratio - math.log(ratio) - 1.0


def random_baskets(n_names: int, n_baskets: int, per_leg: int, seed: int) -> np.ndarray:
    """[n_baskets, n_names] weights: `per_leg` longs at +0.5/per_leg and as many shorts at -0.5/per_leg."""
    if n_names < 2 * per_leg:
        raise ValueError("not enough names for two legs")
    rng = np.random.default_rng(seed)
    W = np.zeros((n_baskets, n_names))
    for b in range(n_baskets):
        pick = rng.choice(n_names, 2 * per_leg, replace=False)
        W[b, pick[:per_leg]], W[b, pick[per_leg:]] = 0.5 / per_leg, -0.5 / per_leg
    return W


def block_bootstrap_p(diffs: Sequence[float], block: int = 6, draws: int = 10_000, seed: int = SEED) -> float:
    """One-sided p that the mean of `diffs` (A loss minus B loss, positive when B is better) is not above zero, from a circular block
    bootstrap of the centred series."""
    d = np.asarray(diffs, dtype=float)
    n = len(d)
    if n < 2 * block:
        raise ValueError("too few units for the block length")
    centred = d - d.mean()
    rng = np.random.default_rng(seed)
    starts = rng.integers(0, n, (draws, math.ceil(n / block)))
    index = ((starts[:, :, None] + np.arange(block)) % n).reshape(draws, -1)[:, :n]
    return float((centred[index].mean(axis=1) >= d.mean()).mean())


# ── EB-1 ──────────────────────────────────────────────────────────────────────

_DOMAINS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("earnings", ("earnings",)),
    ("supply_distress", ("8k_dilution", "8k_delisting", "8k_nonreliance", "8k_bankruptcy", "late_filing")),
    ("filings", ("8k", "filing", "13d", "13g", "thirteen_f", "comment_letter")),
    ("insider", ("insider",)),
    ("options", ("options",)),
    ("news", ("news", "headline", "social")),
    ("market", ("market", "equity", "volume", "price", "block")),
)


def domain_of(family: str) -> str:
    """A family's domain by mechanism, first match wins; unmatched families are their own domain, so they borrow from nobody."""
    f = str(family).lower()
    for domain, stems in _DOMAINS:
        if any(f.startswith(s) for s in stems):
            return domain
    return f"other:{f}"


def vol_regime(spy_closes_before_entry: Sequence[float]) -> Optional[str]:
    """'stressed' when the newest 21-session volatility is above the median of the previous 252 such readings; None without history.
    `spy_closes_before_entry` ends at the session BEFORE entry."""
    c = np.asarray(spy_closes_before_entry, dtype=float)
    if len(c) < 21 + 252 + 1:
        return None
    r = np.diff(np.log(c[-(21 + 252 + 1):]))
    vols = np.array([r[i: i + 21].std(ddof=1) for i in range(len(r) - 20)])
    return "stressed" if vols[-1] > float(np.median(vols[:-1])) else "calm"


def gaussian_log_score(actual: float, mean: float, variance: float) -> float:
    if not variance > 0:
        raise ValueError("a predictive variance must be positive")
    return -0.5 * math.log(2 * math.pi * variance) - 0.5 * (actual - mean) ** 2 / variance


def eb_verdict(per_calendar: Sequence[Mapping[str, Mapping[str, float]]], coverage: Sequence[float]) -> Dict[str, object]:
    """`per_calendar[i][method] = {'log': mean log score, 'wse': weighted squared error}` for T, R, H, P."""
    wins = {other: {"log": sum(c["T"]["log"] > c[other]["log"] for c in per_calendar),
                    "wse": sum(c["T"]["wse"] < c[other]["wse"] for c in per_calendar)} for other in ("R", "H", "P")}
    need = math.ceil(0.75 * len(per_calendar))
    covered = float(np.mean(coverage)) if len(coverage) else float("nan")
    passed = (len(per_calendar) == 8 and all(w["log"] >= need and w["wse"] >= need for w in wins.values())
              and 0.85 <= covered <= 0.95)
    return {"pass": passed, "wins": wins, "needed": need, "coverage": round(covered, 4), "calendars": len(per_calendar)}


# ── HL-1 ──────────────────────────────────────────────────────────────────────

def bootstrap_curve(by_horizon: Sequence[Mapping[int, float]], draws: int = 2000, seed: int = SEED) -> Tuple[np.ndarray, np.ndarray, float]:
    """`by_horizon[i]` = {entry session: that session's mean aligned return at horizon i}. Returns (curve, its bootstrap variance,
    the lower 95% bound of the last point). Sessions are resampled together across horizons."""
    sessions = sorted(set().union(*by_horizon))
    M = np.array([[h.get(s, np.nan) for s in sessions] for h in by_horizon])
    curve = np.nanmean(M, axis=1)
    rng = np.random.default_rng(seed)
    boots = np.empty((draws, len(by_horizon)))
    for k in range(draws):
        pick = M[:, rng.integers(0, len(sessions), len(sessions))]
        with np.errstate(all="ignore"):
            boots[k] = np.nanmean(pick, axis=1)
    return curve, np.nanvar(boots, axis=0, ddof=1), float(np.nanquantile(boots[:, -1], 0.025))


def fit_half_life(u: Sequence[float], curve: Sequence[float], variance: Sequence[float]) -> Optional[Dict[str, float]]:
    """Weighted least squares of A_inf (1 - 2^(-u/H)) over a grid of H, beside a line through the origin. None on unusable input."""
    u, a, v = (np.asarray(x, dtype=float) for x in (u, curve, variance))
    if len(u) < 3 or not (np.isfinite(a).all() and np.isfinite(v).all() and (v > 0).all()):
        return None
    w = 1.0 / v
    best: Optional[Tuple[float, float, float]] = None
    for h in np.exp(np.linspace(math.log(0.25), math.log(60.0), 600)):
        shape = 1.0 - 2.0 ** (-u / h)
        level = float((w * shape * a).sum() / (w * shape * shape).sum())
        sse = float((w * (a - level * shape) ** 2).sum())
        if best is None or sse < best[0]:
            best = (sse, float(h), level)
    slope = float((w * u * a).sum() / (w * u * u).sum())
    return {"half_life": best[1], "a_inf": best[2], "sse": best[0], "line_sse": float((w * (a - slope * u) ** 2).sum())}


def reportable_half_life(fit: Optional[Mapping[str, float]], sessions: int, lower_last: float) -> Optional[float]:
    if not fit or sessions < 100 or not lower_last > 0 or not fit["sse"] < fit["line_sse"]:
        return None
    return fit["half_life"]


__all__ = ["SEED", "block_bootstrap_p", "bootstrap_curve", "domain_of", "eb_verdict", "fit_half_life", "gaussian_log_score",
           "qlike", "random_baskets", "reportable_half_life", "vol_regime"]
