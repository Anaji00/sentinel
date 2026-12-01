"""
shared/utils/rank_ic_objective.py

A pairwise tree objective that optimises Spearman rank IC itself. For two names i and j on one date, swapping their predicted ranks changes the
IC by Delta_ij = 12 x (rank_hat_j - rank_hat_i) x (y_i - y_j) / (n x (n^2 - 1)), y being the true ranks. Each sampled pair pushes the better
name's score up and the worse one's down by a logistic gradient weighted by |Delta_ij|. A challenger only
(reports/Phase 5 pre-registration - 30 Nov.md): the nightly model does not use it. Pure.
"""
from __future__ import annotations

from typing import Sequence, Tuple

import numpy as np

SIGMA = 1.0
PARTNERS = 30


def ranks(values: np.ndarray) -> np.ndarray:
    """0-based ranks, ties broken by position."""
    out = np.empty(len(values))
    out[np.argsort(values, kind="stable")] = np.arange(len(values))
    return out


def swap_delta(predicted_rank: np.ndarray, true_rank: np.ndarray, i: np.ndarray, j: np.ndarray) -> np.ndarray:
    """The change in Spearman rank IC from swapping the predicted ranks of i and j."""
    n = len(true_rank)
    return 12.0 * (predicted_rank[j] - predicted_rank[i]) * (true_rank[i] - true_rank[j]) / (n * (n * n - 1.0))


def gradients(scores: np.ndarray, target: np.ndarray, groups: Sequence[int], rng: np.random.Generator, partners: int = PARTNERS,
              sigma: float = SIGMA) -> Tuple[np.ndarray, np.ndarray]:
    """(gradient, hessian) of the loss LightGBM minimises, over consecutive groups (dates) of the given sizes. |Delta| is rescaled to a mean
    of 1 within each date, so dates of different breadth weigh alike."""
    grad, hess = np.zeros(len(scores)), np.zeros(len(scores))
    start = 0
    for n in groups:
        n = int(n)
        block = slice(start, start + n)
        start += n
        if n < 3:
            continue
        s, y = scores[block], ranks(target[block])
        predicted = ranks(s)
        i = np.repeat(np.arange(n), min(partners, n - 1))
        j = (i + rng.integers(1, n, size=len(i))) % n
        keep = target[block][i] != target[block][j]
        i, j = i[keep], j[keep]
        if not len(i):
            continue
        better = np.where(y[i] > y[j], i, j)
        worse = np.where(y[i] > y[j], j, i)
        weight = np.abs(swap_delta(predicted, y, better, worse))
        weight = weight + 1.0 / (n * n)                    # ties in prediction swap nothing; they must still be pulled apart
        weight /= weight.mean()
        rho = 1.0 / (1.0 + np.exp(np.clip(sigma * (s[better] - s[worse]), -35, 35)))
        step = sigma * rho * weight / min(partners, n - 1)
        curve = sigma * sigma * rho * (1.0 - rho) * weight / min(partners, n - 1)
        g, h = np.zeros(n), np.zeros(n)
        np.add.at(g, better, -step)
        np.add.at(g, worse, step)
        np.add.at(h, better, curve)
        np.add.at(h, worse, curve)
        grad[block], hess[block] = g, h
    return grad, np.maximum(hess, 1e-6)


__all__ = ["PARTNERS", "SIGMA", "gradients", "ranks", "swap_delta"]
