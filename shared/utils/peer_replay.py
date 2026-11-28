"""Peer-set shadow replay (item 4, registered 22 Nov): the same peer-gap detector run over two peer sets.

Pure numpy/pandas. `gap_z` computes, for every session t, the stock's gap to its peers (return minus beta times the peers' signed mean return,
beta from the 60 sessions before t, clipped to 0..2) and that gap in units of the residual's own standard deviation over the same window.
`events` applies the live session rule (|z| >= 2.5 and |gap| >= 2%). `peer_reference` builds the peers' signed mean return, so a negative
market-neutral link enters with its sign.
"""
from __future__ import annotations

from typing import Dict, List, Sequence, Tuple

import numpy as np

WINDOW = 60
Z_MIN = 2.5
MOVE_MIN = 0.02
MIN_PEERS = 3


def peer_reference(returns: Dict[str, np.ndarray], peers: Sequence[Tuple[str, int]]) -> np.ndarray:
    """Signed mean of the peers' returns per session: each peer is (ticker, +1 or -1). NaN where no peer has a return."""
    cols = [sign * returns[t] for t, sign in peers if t in returns]
    if not cols:
        return np.full(len(next(iter(returns.values()))), np.nan)
    stack = np.vstack(cols)
    with np.errstate(all="ignore"):
        out = np.nanmean(stack, axis=0)
    return out


def gap_z(stock: np.ndarray, ref: np.ndarray, window: int = WINDOW) -> Tuple[np.ndarray, np.ndarray]:
    """(gap, z) per session; windows end the session BEFORE t, so t's own return never enters its beta or sigma. NaN until a full window."""
    n = len(stock)
    gap = np.full(n, np.nan)
    z = np.full(n, np.nan)
    ok = np.isfinite(stock) & np.isfinite(ref)
    for t in range(window, n):
        if not ok[t]:
            continue
        w = ok[t - window:t]
        if w.sum() < window * 0.8:
            continue
        s = stock[t - window:t][w]
        r = ref[t - window:t][w]
        var_r = float(np.var(r))
        if var_r <= 0:
            continue
        beta = float(np.clip(np.cov(s, r, bias=True)[0, 1] / var_r, 0.0, 2.0))
        resid = s - beta * r
        sd = float(np.std(resid))
        if sd <= 0:
            continue
        gap[t] = stock[t] - beta * ref[t]
        z[t] = gap[t] / sd
    return gap, z


def events(gap: np.ndarray, z: np.ndarray, z_min: float = Z_MIN, move_min: float = MOVE_MIN) -> List[int]:
    """Session indices where the live session rule fires."""
    with np.errstate(invalid="ignore"):
        hit = np.isfinite(z) & (np.abs(z) >= z_min) & (np.abs(gap) >= move_min)
    return [int(i) for i in np.where(hit)[0]]


def peers_from_stable(stable: Sequence[Tuple[str, str, float, float, float]], k: int = 8) -> Dict[str, List[Tuple[str, int]]]:
    """{ticker: [(partner, sign)]} from residual_corr.stable_pairs()["stable"] rows (a, b, r, r1, r2), strongest first, at most k."""
    out: Dict[str, List[Tuple[float, str, int]]] = {}
    for a, b, r, *_ in stable:
        sign = 1 if r > 0 else -1
        out.setdefault(a, []).append((abs(r), b, sign))
        out.setdefault(b, []).append((abs(r), a, sign))
    return {t: [(p, s) for _, p, s in sorted(v, reverse=True)[:k]] for t, v in out.items()}


def peers_from_top(rows: Sequence[Tuple[str, str, float, int]]) -> Dict[str, List[Tuple[str, int]]]:
    """{ticker: [(peer, +1)]} from sympathy.top_peers rows (ticker, peer, corr, sessions); all links are positive by construction."""
    out: Dict[str, List[Tuple[str, int]]] = {}
    for t, p, _c, _n in rows:
        out.setdefault(t, []).append((p, 1))
    return out


__all__ = ["MIN_PEERS", "MOVE_MIN", "WINDOW", "Z_MIN", "events", "gap_z", "peer_reference", "peers_from_stable", "peers_from_top"]
