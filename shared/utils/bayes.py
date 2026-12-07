"""Beta-binomial shrinkage for hit rates measured on small samples.

A hit rate from five scored predictions is mostly noise, and the alternatives
used before -- trust the raw rate above a sample floor, a flat 0.55 below it --
either believe a lucky streak or ignore the record entirely. The posterior mean
under a Beta prior does neither: with a prior worth `strength` observations
centred on a reference rate, the estimate starts at the reference and moves to
the measured rate as evidence accumulates (Efron & Morris; standard empirical
Bayes for proportions).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

DEFAULT_PRIOR_STRENGTH = 20.0


def posterior_hit_rate(
    hits: int,
    trials: int,
    prior_mean: float = 0.5,
    strength: float = DEFAULT_PRIOR_STRENGTH,
) -> float:
    """Posterior mean of a Beta(prior_mean*s, (1-prior_mean)*s) after the record."""
    import math
    pm = float(prior_mean) if (prior_mean is not None and math.isfinite(float(prior_mean))) else 0.5
    prior_mean = min(0.99, max(0.01, pm))
    s = max(0.0, float(strength)) if (strength is not None and math.isfinite(float(strength))) else DEFAULT_PRIOR_STRENGTH
    a = prior_mean * s
    b = (1.0 - prior_mean) * s
    hits = max(0, int(hits))
    trials = max(hits, int(trials))
    denom = trials + a + b
    return (hits + a) / denom if denom > 0 else prior_mean


def prob_rate_above(
    hits: int,
    trials: int,
    threshold: float = 0.5,
    prior_mean: float = 0.5,
    strength: float = DEFAULT_PRIOR_STRENGTH,
) -> Optional[float]:
    """P(true rate > threshold | record), or None without scipy."""
    try:
        from scipy.stats import beta as beta_dist
    except ImportError:
        return None
    prior_mean = min(0.99, max(0.01, float(prior_mean)))
    a = prior_mean * strength + max(0, int(hits))
    b = (1.0 - prior_mean) * strength + max(0, int(trials) - int(hits))
    return float(beta_dist.sf(threshold, a, b))


# -- hierarchical shrinkage ---------------------------------------------------------------------------------------------

DEFAULT_CELL_STRENGTH = 10.0
MIN_CELL_STRENGTH = 2.0
MAX_CELL_STRENGTH = 100.0
MIN_SIBLING_N = 5
MIN_SIBLINGS = 3

Cell = Tuple[str, str, str, str]        # (domain, event_type, cap, regime)


@dataclass(frozen=True)
class HierarchicalRate:
    key: Cell
    hits: int
    trials: int
    raw: Optional[float]                # None with no trials
    parent_rate: float                  # the (domain, event_type) posterior the cell is shrunk toward
    posterior: float
    strength: float                     # prior weight, in observations, put on the parent
    n_eff: float                        # own trials plus the parent evidence the cell actually borrows


def cell_strength(siblings: Sequence[Tuple[int, int]], parent_rate: float) -> float:
    """Prior weight for a cell, from how much its siblings disagree beyond binomial noise (method of moments for a
    beta-binomial). Siblings that agree give a high weight (borrow heavily); siblings that differ give a low one.
    Falls back to DEFAULT_CELL_STRENGTH under MIN_SIBLINGS cells of MIN_SIBLING_N or more trials."""
    rows = [(h, n) for h, n in siblings if n >= MIN_SIBLING_N]
    if len(rows) < MIN_SIBLINGS or not 0.0 < parent_rate < 1.0:
        return DEFAULT_CELL_STRENGTH
    total = sum(n for _, n in rows)
    between = sum(n * (h / n - parent_rate) ** 2 for h, n in rows) / total
    noise = parent_rate * (1.0 - parent_rate) * len(rows) / total
    excess = between - noise
    if excess <= 0:
        return MAX_CELL_STRENGTH
    k = parent_rate * (1.0 - parent_rate) / excess - 1.0
    return min(MAX_CELL_STRENGTH, max(MIN_CELL_STRENGTH, k))


def hierarchical_hit_rates(
    cells: Mapping[Cell, Tuple[int, int]],
    global_mean: float = 0.5,
    parent_strength: float = DEFAULT_PRIOR_STRENGTH,
) -> Dict[Cell, HierarchicalRate]:
    """Empirical-Bayes hit rates for (domain, event_type, cap, regime) cells from {cell: (hits, trials)}.

    Each (domain, event_type) parent is shrunk toward `global_mean` with weight `parent_strength`; each cell is then
    shrunk toward its parent's posterior, not toward zero edge, with a weight set from the siblings (cell_strength).
    A sparse cell in a family that works inherits the family's rate; a family with no record sits at the global mean.
    N_eff = own trials + min(strength, the parent's trials outside this cell): borrowed weight is real only when the
    parent has that much evidence of its own, so a lone cell cannot lend itself weight."""
    g = min(0.99, max(0.01, float(global_mean)))
    parents: Dict[Tuple[str, str], List[Tuple[Cell, int, int]]] = {}
    for key, (h, n) in cells.items():
        n = max(0, int(n))
        h = min(max(0, int(h)), n)
        parents.setdefault((key[0], key[1]), []).append((key, h, n))
    out: Dict[Cell, HierarchicalRate] = {}
    for pkey, members in parents.items():
        ph = sum(h for _, h, _ in members)
        pn = sum(n for _, _, n in members)
        parent_rate = posterior_hit_rate(ph, pn, g, parent_strength)
        k = cell_strength([(h, n) for _, h, n in members], parent_rate)
        for key, h, n in members:
            post = (h + parent_rate * k) / (n + k)
            out[key] = HierarchicalRate(key, h, n, (h / n) if n else None, parent_rate, post, k,
                                        n + min(k, float(pn - n)))
    return out


__all__ = ["DEFAULT_CELL_STRENGTH", "DEFAULT_PRIOR_STRENGTH", "HierarchicalRate", "cell_strength",
           "hierarchical_hit_rates", "posterior_hit_rate", "prob_rate_above"]
