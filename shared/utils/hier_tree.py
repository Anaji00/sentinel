"""Four-level empirical-Bayes shrinkage: domain -> event type -> cap band -> regime, one tree per horizon. SHADOW ONLY; the live gate
(shared/utils/tradable_cells.py) does not read it and shared/utils/hier_bayes.py (the registered three-level study) is unchanged.

A leaf cell's data are per-entry-session mean aligned excess returns, net of cost. Each leaf mean has a sampling variance that allows for
overlapping horizons (Bartlett-weighted autocorrelation) and borrows its within-cell variance from sibling cells when it has few sessions.
The tree is Gaussian:  child ~ Normal(parent, tau^2 of that level), the root fixed at 0 (no excess return). So the posterior is exact:
one upward pass combines children into their parent, one downward pass smooths each child toward the parent's posterior, and no cell is
counted twice. The four tau^2 are chosen by maximum marginal likelihood with a half-normal prior on each tau, which stops a small sample
from claiming that every family is exactly alike without a hand-set floor.

A cell with no data is not zero: it gets its parent's posterior with variance parent variance + tau^2. It can never be released on that:
release needs its own effective sample. Pure: numbers in, numbers out.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.hier_bayes import benjamini_hochberg

Key = Tuple[str, str, str, str]                  # (domain, event_type, cap, regime)
LEVELS = 4
NU0 = 8.0                                        # sessions' worth of weight the sibling variance carries in a cell's own variance
TAU_PRIOR_SCALE = 0.02                           # half-normal scale on each level's tau, as a return (2%)
RELEASE_P = 0.95
RELEASE_N_EFF = 30.0
OWN_N_EFF_MIN = 8.0


@dataclass(frozen=True)
class Cell:
    """`values` are session means in time order; `sessions` their calendar session numbers (strictly increasing)."""
    values: Sequence[float]
    sessions: Sequence[int]


@dataclass
class Posterior:
    key: Key
    n_sessions: int
    own_n_eff: float
    own_mean: Optional[float]
    mean: float
    sd: float
    p_positive: float
    n_eff: float
    borrowed: float                              # 1.0: nothing of its own; 0.0: all its own
    release_candidate: bool = False


def design_effect(values: Sequence[float], sessions: Sequence[int], overlap: int, rho: Optional[Sequence[float]] = None) -> float:
    """max(1, 1 + 2 * sum_l (1 - l/(L+1)) rho_l), L = overlap sessions. Lags are CALENDAR sessions, so a gap breaks adjacency. `rho` (pooled
    by the caller) is used when given; otherwise the cell's own autocorrelations."""
    if overlap <= 0 or len(values) < 2:
        return 1.0
    rho = rho if rho is not None else autocorrelations([(values, sessions)], overlap)
    return max(1.0, 1.0 + 2.0 * sum((1.0 - l / (overlap + 1.0)) * rho[l - 1] for l in range(1, overlap + 1)))


def autocorrelations(series: Sequence[Tuple[Sequence[float], Sequence[int]]], max_lag: int) -> List[float]:
    """Autocorrelation at lags 1..max_lag pooled over several cells, each demeaned by its own mean; 0 where no pair exists."""
    num, pairs = [0.0] * max_lag, [0] * max_lag
    den, count = 0.0, 0
    for values, sessions in series:
        if len(values) < 2:
            continue
        m = sum(values) / len(values)
        at = {s: v - m for s, v in zip(sessions, values)}
        den, count = den + sum(d * d for d in at.values()), count + len(at)
        for l in range(1, max_lag + 1):
            for s, d in at.items():
                if s + l in at:
                    num[l - 1] += d * at[s + l]
                    pairs[l - 1] += 1
    if count == 0 or den <= 0:
        return [0.0] * max_lag
    var = den / count
    return [max(-0.99, min(0.99, num[i] / pairs[i] / var)) if pairs[i] else 0.0 for i in range(max_lag)]


def _mean_var(xs: Sequence[float]) -> Tuple[float, float]:
    m = sum(xs) / len(xs)
    return m, (sum((x - m) ** 2 for x in xs) / (len(xs) - 1) if len(xs) > 1 else 0.0)


def leaf_estimates(cells: Mapping[Key, Cell], overlap: int) -> Dict[Key, Tuple[float, float, float, float]]:
    """{key: (mean, sampling variance of that mean, effective n, within-cell variance used)} for cells with at least one session."""
    for k, c in cells.items():
        if len(c.values) != len(c.sessions) or any(b <= a for a, b in zip(c.sessions, c.sessions[1:])):
            raise ValueError(f"cell {k}: one strictly increasing session number per value")
    filled = {k: c for k, c in cells.items() if c.values}
    spread = {k: _mean_var(c.values) for k, c in filled.items()}

    def pooled(keys: Sequence[Key]) -> Tuple[float, int]:
        dof = sum(len(filled[k].values) - 1 for k in keys)
        return (sum((len(filled[k].values) - 1) * spread[k][1] for k in keys) / dof if dof > 0 else 0.0), dof

    overall, _ = pooled(list(filled))
    out: Dict[Key, Tuple[float, float, float, float]] = {}
    for k, c in filled.items():
        siblings = [j for j in filled if j[:2] == k[:2]]
        parent_var, dof = pooled(siblings)
        if dof <= 0 or parent_var <= 0:
            parent_var = overall
        if parent_var <= 0:
            raise ValueError("no cell shows any variation: nothing can be estimated")
        n = len(c.values)
        s2 = (NU0 * parent_var + (n - 1) * spread[k][1]) / (NU0 + n - 1)
        rho = autocorrelations([(filled[j].values, filled[j].sessions) for j in siblings], overlap) if overlap > 0 else None
        n_eff = n / design_effect(c.values, c.sessions, overlap, rho)
        out[k] = (spread[k][0], s2 / n_eff, n_eff, s2)
    return out


def _upward(leaves: Mapping[Key, Tuple[float, float]], taus: Sequence[float]):
    """Messages (mean, variance) for every node holding data, and the log marginal likelihood. `taus` are variances, level 1 first."""
    msg: Dict[tuple, Tuple[float, float]] = dict(leaves)
    loglik = 0.0
    for depth in range(LEVELS - 1, 0, -1):                       # combine nodes of length depth+1 into their parents
        children: Dict[tuple, List[Tuple[float, float]]] = {}
        for k, (m, s) in msg.items():
            if len(k) == depth + 1:
                children.setdefault(k[:depth], []).append((m, s + taus[depth]))
        for parent, ms in children.items():
            precision = sum(1.0 / s for _, s in ms)
            mean = sum(m / s for m, s in ms) / precision
            loglik += sum(-0.5 * math.log(2 * math.pi * s) - 0.5 * m * m / s for m, s in ms)
            loglik += 0.5 * mean * mean * precision + 0.5 * math.log(2 * math.pi / precision)
            msg[parent] = (mean, 1.0 / precision)
    for k, (m, s) in msg.items():                                # the root is fixed at zero
        if len(k) == 1:
            v = s + taus[0]
            loglik += -0.5 * math.log(2 * math.pi * v) - 0.5 * m * m / v
    return msg, loglik


def fit_taus(leaves: Mapping[Key, Tuple[float, float]], rounds: int = 4) -> List[float]:
    """The four between-level variances: coordinate search on log tau maximising marginal likelihood plus the half-normal log prior."""
    log_tau = [math.log(TAU_PRIOR_SCALE / 2)] * LEVELS

    def score(lt: Sequence[float]) -> float:
        taus = [math.exp(x) ** 2 for x in lt]
        # log prior of log(tau) under a half-normal on tau (includes the change of variable)
        prior = sum(-0.5 * (math.exp(x) / TAU_PRIOR_SCALE) ** 2 + x for x in lt)
        return _upward(leaves, taus)[1] + prior

    low, high, gold = math.log(1e-5), math.log(1.0), (math.sqrt(5) - 1) / 2
    for _ in range(rounds):
        for i in range(LEVELS):
            a, b = low, high
            for _ in range(40):
                c, d = b - gold * (b - a), a + gold * (b - a)
                if score(log_tau[:i] + [c] + log_tau[i + 1:]) > score(log_tau[:i] + [d] + log_tau[i + 1:]):
                    b = d
                else:
                    a = c
            log_tau[i] = 0.5 * (a + b)
    return [math.exp(x) ** 2 for x in log_tau]


def smooth(leaves: Mapping[Key, Tuple[float, float]], taus: Sequence[float], wanted: Sequence[Key]) -> Dict[Key, Tuple[float, float, float]]:
    """{key: (posterior mean, posterior variance, share borrowed from above)} for every wanted cell, with or without data."""
    msg, _ = _upward(leaves, taus)
    post: Dict[tuple, Tuple[float, float, float]] = {(): (0.0, 0.0, 1.0)}

    def node(k: tuple) -> Tuple[float, float, float]:
        if k not in post:
            pm, pv, _ = node(k[:-1])
            tau = taus[len(k) - 1]
            if k in msg:
                m, s = msg[k]
                b = s / (s + tau)                                 # weight on the parent
                post[k] = ((1 - b) * m + b * pm, (1 - b) * s + b * b * pv, b)
            else:
                post[k] = (pm, pv + tau, 1.0)
        return post[k]

    return {k: node(k) for k in wanted}


def shrink_tree(cells: Mapping[Key, Cell], overlap: int = 0, taus: Optional[Sequence[float]] = None,
                wanted: Sequence[Key] = ()) -> Tuple[List[Posterior], List[float]]:
    """Posteriors for every given and `wanted` cell, and the four variances used. [] when no cell has data."""
    est = leaf_estimates(cells, overlap)
    if not est:
        return [], []
    leaves = {k: (m, v) for k, (m, v, _, _) in est.items()}
    taus = list(taus) if taus is not None else fit_taus(leaves)
    keys = sorted(set(cells) | set(wanted))
    smoothed = smooth(leaves, taus, keys)
    out: List[Posterior] = []
    for k in keys:
        mean, var, borrowed = smoothed[k]
        sd = math.sqrt(var)
        own = est.get(k)
        s2 = own[3] if own else sum(e[3] for e in est.values()) / len(est)
        out.append(Posterior(key=k, n_sessions=len(cells[k].values) if k in cells else 0, own_n_eff=own[2] if own else 0.0,
                             own_mean=own[0] if own else None, mean=mean, sd=sd,
                             p_positive=0.5 * math.erfc(-mean / sd / math.sqrt(2.0)) if sd > 0 else 0.5,
                             n_eff=s2 / var if var > 0 else 0.0, borrowed=borrowed))
    return out, taus


def release_candidates(posteriors: List[Posterior], q: float = 0.05) -> List[Posterior]:
    """Every condition must hold: posterior probability of a positive net return, total effective sample, the cell's OWN effective sample
    and own mean of the same sign (borrowed strength alone releases nothing), and the false-discovery step over all cells. A candidate is
    not a gate change; moving the gate is the owner's decision."""
    keep = benjamini_hochberg([1.0 - p.p_positive for p in posteriors], q) if posteriors else []
    for p, fdr in zip(posteriors, keep):
        p.release_candidate = bool(fdr and p.p_positive >= RELEASE_P and p.n_eff >= RELEASE_N_EFF and p.own_n_eff >= OWN_N_EFF_MIN
                                   and p.own_mean is not None and p.own_mean > 0)
    return [p for p in posteriors if p.release_candidate]


__all__ = ["Cell", "Key", "OWN_N_EFF_MIN", "Posterior", "autocorrelations", "design_effect", "fit_taus", "leaf_estimates",
           "release_candidates", "shrink_tree", "smooth"]
