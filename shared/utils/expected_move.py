"""Pure parts of the offline expected-move study (registration W6, 27 Nov 2026): walk-forward splits, ridge, daily top-K. No I/O.
Nothing live reads this.
"""
from __future__ import annotations

from typing import Dict, Iterator, List, Sequence, Tuple

import numpy as np


def walk_forward(days: Sequence[int], horizon: int, first_after: int = 20, refit_every: int = 5) -> Iterator[Tuple[List[int], List[int]]]:
    """(training days, test days) blocks. `days` are ascending session indices of entry. Testing starts after `first_after` entry days;
    each block of `refit_every` test days is fitted only on days whose outcome (entry + horizon) ended before the block's first day."""
    for start in range(first_after, len(days), refit_every):
        test = list(days[start:start + refit_every])
        train = [d for d in days[:start] if d + horizon < test[0]]
        if train:
            yield train, test


def ridge_fit(x: np.ndarray, y: np.ndarray, lam: float = 1.0) -> Tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """(weights, feature means, feature sds, target mean) of a ridge on standardised features; the intercept is not penalised."""
    mu, sd = x.mean(axis=0), x.std(axis=0)
    sd = np.where(sd > 0, sd, 1.0)
    z = (x - mu) / sd
    ym = float(y.mean())
    w = np.linalg.solve(z.T @ z + lam * np.eye(z.shape[1]), z.T @ (y - ym))
    return w, mu, sd, ym


def ridge_predict(model: Tuple[np.ndarray, np.ndarray, np.ndarray, float], x: np.ndarray) -> np.ndarray:
    w, mu, sd, ym = model
    return (x - mu) / sd @ w + ym


def top_k_daily(days: Sequence[int], ranks: Sequence[float], values: Sequence[float], k: int = 50) -> Dict[int, float]:
    """day -> mean value of the k rows ranked highest that day. Rows tied at the cut share the remaining places equally, so a constant
    ranking gives the day's mean (a random pick), not whatever order the rows came in."""
    by: Dict[int, List[Tuple[float, float]]] = {}
    for d, r, v in zip(days, ranks, values):
        by.setdefault(d, []).append((float(r), float(v)))
    out: Dict[int, float] = {}
    for d, rows in by.items():
        take = min(k, len(rows))
        rows.sort(key=lambda p: -p[0])
        cut = rows[take - 1][0]
        above = [v for r, v in rows if r > cut]
        tied = [v for r, v in rows if r == cut]
        out[d] = (sum(above) + (take - len(above)) * (sum(tied) / len(tied))) / take
    return out


def paired(a: Dict[int, float], b: Dict[int, float]) -> Dict[int, float]:
    return {d: a[d] - b[d] for d in a if d in b}
