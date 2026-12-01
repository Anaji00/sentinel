"""
shared/utils/conformal_risk.py

Risk certificates and out-of-distribution flags (reports/Phase 4 pre-registration - 30 Nov.md). Pure; no I/O. Record and replay only.

  standardized ACI   Adaptive Conformal Inference (Gibbs & Candes 2021) on residuals divided by a volatility forecast: the band is
                     y_hat +/- q x sigma_hat, q the (1 - alpha) quantile of past standardized residuals, and alpha moves after each outcome by
                     alpha <- alpha + gamma x (alpha_target - miss). Coverage holds on average over time without assuming a distribution; it is
                     not a promise about any one day.
  spread-vol scale   min(1, sigma_target / sigma_21): the gross to carry given how volatile the long-short spread has been this month.
  dissimilarity      FreqAI's DI: a live feature vector's distance to its nearest training points, over the training points' own typical
                     distance. High means the model is being asked about a market unlike the one it learned from.
"""
from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, List, Optional, Sequence

import numpy as np

ALPHA_TARGET = 0.10
GAMMA = 0.005
ACI_WINDOW = 500
ACI_MIN_RESIDUALS = 100
SPREAD_VOL_SESSIONS = 21
SPREAD_TARGET_MIN_HISTORY = 252
DI_FLAG = 2.0
DI_NEIGHBOURS = 5


@dataclass
class StandardizedACI:
    alpha_target: float = ALPHA_TARGET
    gamma: float = GAMMA
    window: int = ACI_WINDOW
    alpha: float = field(default=ALPHA_TARGET)
    scores: Deque[float] = field(default_factory=deque)
    issued: int = 0
    covered: int = 0

    def quantile(self) -> Optional[float]:
        """The current band half-width in units of sigma; None before ACI_MIN_RESIDUALS. An alpha at or below 0 asks for certainty: the widest
        residual seen. At or above 1: no width."""
        if len(self.scores) < ACI_MIN_RESIDUALS:
            return None
        ordered = np.sort(np.array(self.scores))
        if self.alpha <= 0:
            return float(ordered[-1])
        if self.alpha >= 1:
            return 0.0
        k = min(len(ordered) - 1, max(0, int(math.ceil((len(ordered) + 1) * (1 - self.alpha))) - 1))
        return float(ordered[k])

    def interval(self, y_hat: float, sigma_hat: float) -> Optional[tuple]:
        q = self.quantile()
        if q is None or not sigma_hat > 0:
            return None
        return y_hat - q * sigma_hat, y_hat + q * sigma_hat

    def update(self, y: float, y_hat: float, sigma_hat: float) -> Optional[bool]:
        """Score the outcome against the band issued BEFORE it was known, then learn from it. Returns whether it was covered, or None while no
        band was being issued."""
        if not (sigma_hat > 0 and math.isfinite(y) and math.isfinite(y_hat)):
            return None
        band = self.interval(y_hat, sigma_hat)
        hit = None
        if band is not None:
            hit = band[0] <= y <= band[1]
            self.issued += 1
            self.covered += int(hit)
            self.alpha += self.gamma * (self.alpha_target - (0.0 if hit else 1.0))
        self.scores.append(abs(y - y_hat) / sigma_hat)
        while len(self.scores) > self.window:
            self.scores.popleft()
        return hit

    def coverage(self) -> Optional[float]:
        return self.covered / self.issued if self.issued else None


def trailing_vol(returns: Sequence[float], window: int = SPREAD_VOL_SESSIONS) -> Optional[float]:
    tail = [r for r in list(returns)[-window:] if math.isfinite(r)]
    return float(np.std(tail, ddof=1)) if len(tail) >= window - 5 else None


def spread_vol_scale(spread_returns: Sequence[float], window: int = SPREAD_VOL_SESSIONS,
                     min_history: int = SPREAD_TARGET_MIN_HISTORY) -> Optional[float]:
    """min(1, target / current), the target being the median of the spread's own trailing vol over all earlier sessions. Returns None with too
    little history: no scaling is claimed. Uses only the returns given, which must end before the day being sized."""
    r = np.array(spread_returns, dtype=float)
    if len(r) < min_history + window:
        return None
    sq = np.lib.stride_tricks.sliding_window_view(r, window)
    vols = sq.std(axis=1, ddof=1)
    current, earlier = float(vols[-1]), vols[:-1]
    earlier = earlier[np.isfinite(earlier)]
    if not math.isfinite(current) or current <= 0 or len(earlier) < min_history:
        return None
    return min(1.0, float(np.median(earlier)) / current)


DI_TRAIN_SESSIONS = 504
DI_GAP_SESSIONS = 21


def market_state(close: np.ndarray) -> np.ndarray:
    """[T, 6] one vector per session describing the whole cross-section: the median and interquartile spread, across names, of the 21-session
    return, of 12-1 month momentum and of 21-session volatility. Row t uses closes up to t only; NaN until a year of history."""
    T = close.shape[0]
    out = np.full((T, 6), np.nan)
    with np.errstate(all="ignore"):
        daily = np.vstack([np.full((1, close.shape[1]), np.nan), close[1:] / close[:-1] - 1.0])
        for t in range(252, T):
            month = close[t] / close[t - 21] - 1.0
            momentum = close[t - 21] / close[t - 252] - 1.0
            block = daily[t - 20:t + 1]
            vol = np.where(np.isfinite(block).sum(axis=0) >= 15, np.nanstd(np.where(np.isfinite(block), block, np.nan), axis=0), np.nan)
            row: List[float] = []
            for values in (month, momentum, vol):
                v = values[np.isfinite(values)]
                row += [float(np.median(v)), float(np.subtract(*np.percentile(v, [75, 25])))] if len(v) >= 20 else [np.nan, np.nan]
            out[t] = row
    return out


def session_di(states: np.ndarray, t: int, train: int = DI_TRAIN_SESSIONS, gap: int = DI_GAP_SESSIONS) -> float:
    """DI of session t against the `train` sessions ending `gap` before it. NaN without a year of complete training vectors."""
    window = states[max(0, t - gap - train):max(0, t - gap)]
    window = window[np.isfinite(window).all(axis=1)]
    if len(window) < 252 or not np.isfinite(states[t]).all():
        return float("nan")
    return float(dissimilarity_index(window, states[t])[0])


def dissimilarity_index(train: np.ndarray, live: np.ndarray, neighbours: int = DI_NEIGHBOURS) -> np.ndarray:
    """DI for each row of `live` against `train` ([n, features]): features standardised on the training rows; d = mean distance to the row's
    `neighbours` nearest training rows, over the same figure averaged across the training rows themselves (leaving each out of its own)."""
    train = np.asarray(train, dtype=float)
    live = np.atleast_2d(np.asarray(live, dtype=float))
    if len(train) <= neighbours + 1:
        return np.full(len(live), np.nan)
    mean, sd = train.mean(axis=0), train.std(axis=0, ddof=1)
    sd = np.where(sd > 0, sd, 1.0)
    a, b = (train - mean) / sd, (live - mean) / sd

    def nearest(x: np.ndarray, y: np.ndarray, skip_self: bool) -> np.ndarray:
        d = np.sqrt(np.maximum((x ** 2).sum(1)[:, None] + (y ** 2).sum(1)[None, :] - 2.0 * x @ y.T, 0.0))
        if skip_self:
            np.fill_diagonal(d, np.inf)
        return np.sort(d, axis=1)[:, :neighbours].mean(axis=1)

    typical = float(nearest(a, a, True).mean())
    return nearest(b, a, False) / typical if typical > 0 else np.full(len(live), np.nan)


__all__: List[str] = ["market_state", "session_di", "ACI_MIN_RESIDUALS", "ALPHA_TARGET", "DI_FLAG", "GAMMA", "SPREAD_VOL_SESSIONS", "StandardizedACI", "dissimilarity_index",
                      "spread_vol_scale", "trailing_vol"]
