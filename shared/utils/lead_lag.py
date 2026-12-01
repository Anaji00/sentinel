"""
shared/utils/lead_lag.py

Direction between two return series, which a correlation cannot give. Transfer entropy (Schreiber 2000) on three quantile states: how much
knowing the source's last state reduces the uncertainty about the target's next one, beyond the target's own last state. Small samples bias it
upward, so the mean over shuffled sources is subtracted. Record only. Pure.
"""
from __future__ import annotations

from typing import Optional

import numpy as np

STATES = 3
MIN_OBS = 100
SHUFFLES = 100


def _states(x: np.ndarray) -> np.ndarray:
    return np.searchsorted(np.quantile(x, [1 / 3, 2 / 3]), x, side="right")


def _te(source: np.ndarray, target: np.ndarray) -> float:
    """TE from source to target in bits, over state series: sum p(y1, y0, x0) log2[ p(y1 | y0, x0) / p(y1 | y0) ]."""
    counts = np.zeros((STATES, STATES, STATES))
    np.add.at(counts, (target[1:], target[:-1], source[:-1]), 1)
    joint = counts / counts.sum()
    past = joint.sum(axis=0, keepdims=True)                      # p(y0, x0)
    next_past = joint.sum(axis=2, keepdims=True)                 # p(y1, y0)
    own = joint.sum(axis=(0, 2), keepdims=True)                  # p(y0)
    with np.errstate(divide="ignore", invalid="ignore"):
        term = joint * np.log2((joint * own) / (past * next_past))
    return float(np.nansum(term))


def transfer_entropy(source: np.ndarray, target: np.ndarray, shuffles: int = SHUFFLES, seed: int = 7) -> Optional[float]:
    """Effective transfer entropy from `source` to `target` (aligned daily returns): the estimate less its mean with the source shuffled,
    never below zero. None under MIN_OBS aligned finite observations."""
    ok = np.isfinite(source) & np.isfinite(target)
    if ok.sum() < MIN_OBS:
        return None
    s, t = _states(source[ok]), _states(target[ok])
    rng = np.random.default_rng(seed)
    noise = float(np.mean([_te(rng.permutation(s), t) for _ in range(shuffles)]))
    return max(0.0, _te(s, t) - noise)


__all__ = ["MIN_OBS", "SHUFFLES", "STATES", "transfer_entropy"]
