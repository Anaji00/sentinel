"""
shared/utils/regime_alpha.py

Regime-conditional building blocks for the meta-model, all record-only until a registered replay says otherwise.

  rank_neutralize        cross-sectional rank of a signal inside each peer or sector group, centred and scaled to
                         [-1, 1], so a group-wide move is not read as stock-specific
  four interaction terms a signal that is only meaningful in a state: unexplained_liquidity_dislocation (a peer
                         residual with no catalyst, stronger when dealers are long gamma and no buyback blackout
                         removes the natural buyer), confirmed_catalyst_drift (overnight, multi-day or filing
                         momentum behind a real catalyst, stronger when dealers are short gamma),
                         insider_contrarian_confirmation (insiders buying into a fall, or selling into a rise) and
                         supply_chain_lag_impulse (the outstanding gap of a multi-hop catch-up signal)
  StrategyWeights        bounded multiplicative weights over strategy families and cash, from realised net-of-cost returns

A missing input gives None for the term, never a zero that would look like "no signal". The boosts are fixed
multipliers (the sign of the regime flag, not a fitted size) and are not calibrated; the weights never leave their
floor and cap, so no family is switched off or allowed to dominate. Pure: no I/O, no clock.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Sequence

MIN_GROUP = 4
GEX_BOOST = 0.25
BLACKOUT_PENALTY = 0.25
RESIDUAL_FLOOR = 1.0                   # |peer residual z| under this is not a dislocation
FAMILIES = ("liquidity_dislocation", "catalyst_drift", "insider_contrarian", "supply_chain_lag")


def _ok(x: object) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def rank_neutralize(values: Mapping[str, Optional[float]], groups: Mapping[str, str],
                    min_group: int = MIN_GROUP) -> Dict[str, float]:
    """Centred rank in [-1, 1] of each name within its group (ties share their mean rank). Names with no value or no
    group, and groups under `min_group` names with a value, are left out: a rank among two names is not a signal."""
    by_group: Dict[str, List[str]] = {}
    for name, v in values.items():
        g = groups.get(name)
        if g is not None and _ok(v):
            by_group.setdefault(g, []).append(name)
    out: Dict[str, float] = {}
    for names in by_group.values():
        n = len(names)
        if n < min_group:
            continue
        ordered = sorted(names, key=lambda k: values[k])          # type: ignore[arg-type,return-value]
        i = 0
        while i < n:
            j = i
            while j + 1 < n and values[ordered[j + 1]] == values[ordered[i]]:
                j += 1
            rank = (i + j) / 2.0                                    # mean 0-based rank of the tie block
            for k in range(i, j + 1):
                out[ordered[k]] = 2.0 * (rank + 0.5) / n - 1.0
            i = j + 1
    return out


def unexplained_liquidity_dislocation(peer_residual_z: Optional[float], has_catalyst: Optional[bool],
                                      net_gex: Optional[float], in_buyback_blackout: Optional[bool]) -> Optional[float]:
    """Mean-reversion score: minus the residual (fade the dislocation) when it is large and nothing explains it.
    A known catalyst makes it 0.0 (explained, not a dislocation); an unknown catalyst state gives None. Long dealer
    gamma (net_gex > 0) damps moves and so favours reversion: +25%. Outside a buyback blackout the natural buyer is
    present: +25%. Unknown gamma or blackout state adds nothing."""
    if not _ok(peer_residual_z) or has_catalyst is None:
        return None
    if has_catalyst or abs(peer_residual_z) < RESIDUAL_FLOOR:
        return 0.0
    mult = 1.0 + (GEX_BOOST if _ok(net_gex) and net_gex > 0 else 0.0) \
        + (BLACKOUT_PENALTY if in_buyback_blackout is False else 0.0)
    return -float(peer_residual_z) * mult


def confirmed_catalyst_drift(has_catalyst: Optional[bool], overnight_ret: Optional[float],
                             multiday_ret: Optional[float], filing_momentum: Optional[float],
                             net_gex: Optional[float]) -> Optional[float]:
    """Momentum score behind a real catalyst: the mean of the available components (overnight return, multi-day
    post-event drift, filing-change momentum), each in its own signed units, so they must agree in sign to add.
    Short dealer gamma (net_gex < 0) lets moves run: +25%. No catalyst gives 0.0; unknown gives None."""
    if has_catalyst is None:
        return None
    parts = [float(x) for x in (overnight_ret, multiday_ret, filing_momentum) if _ok(x)]
    if not parts:
        return None
    if not has_catalyst:
        return 0.0
    mult = 1.0 + (GEX_BOOST if _ok(net_gex) and net_gex < 0 else 0.0)
    return sum(parts) / len(parts) * mult


def insider_contrarian_confirmation(insider_net_purchase_ratio: Optional[float],
                                    peer_residual_z: Optional[float]) -> Optional[float]:
    """Insiders buying into a stock that has fallen against its peers (or selling into one that has risen): the
    product of the insider ratio (-1..1, buys less sells over all) and the opposite-signed residual, 0.0 when they
    point the same way, since insiders then confirm the move and say nothing against it."""
    if not _ok(insider_net_purchase_ratio) or not _ok(peer_residual_z):
        return None
    r, z = float(insider_net_purchase_ratio), float(peer_residual_z)
    if r * z >= 0:
        return 0.0
    return abs(r) * abs(z) * (1.0 if r > 0 else -1.0)


def supply_chain_lag_impulse(catch_up_gap: Optional[float], max_abs: float = 0.05) -> Optional[float]:
    """The outstanding gap of a shock_diffusion catch-up signal as a score in [-1, 1]: gap / max_abs, clipped."""
    if not _ok(catch_up_gap) or not _ok(max_abs) or float(max_abs) <= 0:
        return None
    return max(-1.0, min(1.0, float(catch_up_gap) / float(max_abs)))


CASH = "cash"
SHOCK_SHARE = 0.2                      # the one-off extra share after a changepoint


@dataclass
class StrategyWeights:
    """Sleeping experts with a cash expert and a fixed share, over strategy families.

    It replaces an Exp3 update that divided every observed reward by the family's probability. Exp3 does that because it samples ONE arm and sees
    only that reward; here nothing is sampled and every family that traded is seen. With rewards also mapped to [0, 1], any loss short of the
    floor raised a family's weight: a family losing 0.2% on every trade, trading alone, climbed to the cap (probe, 27 Nov 2026).

    Experts are the families plus cash, whose gain is always 0 and which is always awake. In each update the awake experts (cash and the
    families with a resolved outcome) are scored against their own weighted average, g_f - g_bar, with g = clip(net return / scale, -1, 1); they
    trade weight only among themselves, so an idle family's weight is untouched by what others did. A fixed share then pulls every weight a
    little toward equal, so a family that stopped working can be left and one that started again can come back (Herbster and Warmuth's idea).
    Call update() once per entry session, when that session's outcomes resolve. Nothing reads these weights."""

    families: Sequence[str] = FAMILIES
    t_ref: int = 250                       # sessions the learning rate and the share are set for
    floor: float = 0.05
    cap: float = 0.5
    scale: float = 0.02
    weights: Dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.experts = tuple(self.families) + (CASH,)
        k = len(self.experts)
        if not (0.0 < self.floor * k <= 1.0 <= self.cap * k) or self.t_ref < 1:
            raise ValueError("floor and cap must leave a feasible simplex and t_ref must be positive")
        if not self.weights:
            self.weights = {f: 1.0 / k for f in self.experts}
        self.eta = math.sqrt(8.0 * math.log(k) / self.t_ref)
        self.share = 1.0 / self.t_ref

    def probabilities(self) -> Dict[str, float]:
        """The weights as shares, cash included, each held in [floor, cap]."""
        total = sum(self.weights[f] for f in self.experts)
        return self._clamp({f: self.weights[f] / total for f in self.experts})

    def _clamp(self, p: Dict[str, float]) -> Dict[str, float]:
        """Project onto {floor <= p <= cap, sum = 1}. Clip the rescaled free names; if the clipped total is too high the
        names under the floor are pinned there, if too low the names over the cap are pinned; repeat on the rest."""
        fixed: Dict[str, float] = {}
        for _ in range(len(p) + 1):
            free = [f for f in p if f not in fixed]
            budget = 1.0 - sum(fixed.values())
            mass = sum(p[f] for f in free)
            if mass <= 0:
                cand = {f: budget / max(1, len(free)) for f in free}
            else:
                cand = {f: p[f] * budget / mass for f in free}
            clipped = {f: min(self.cap, max(self.floor, v)) for f, v in cand.items()}
            diff = sum(clipped.values()) - budget
            if abs(diff) < 1e-12:
                return {**fixed, **clipped}
            pin = ({f: self.floor for f, v in cand.items() if v < self.floor} if diff > 0
                   else {f: self.cap for f, v in cand.items() if v > self.cap})
            if not pin:
                break
            fixed.update(pin)
        out = {**fixed, **{f: p[f] for f in p if f not in fixed}}
        total = sum(out.values())
        return {f: v / total for f, v in out.items()}

    def _mix(self, share: float) -> None:
        total = sum(self.weights[f] for f in self.experts)
        k = len(self.experts)
        self.weights = {f: (1.0 - share) * self.weights[f] / total + share / k for f in self.experts}

    def update(self, net_returns: Mapping[str, Optional[float]]) -> Dict[str, float]:
        """`net_returns` maps each family that has a resolved outcome to its net-of-cost return; a missing or unusable value means it did not
        trade. With no family awake only the share applies."""
        if not _ok(self.scale) or float(self.scale) <= 0:
            return self._store()
        gains = {f: max(-1.0, min(1.0, float(r) / self.scale)) for f, r in net_returns.items() if f in self.families and _ok(r)}
        self._mix(0.0)
        if gains:
            gains[CASH] = 0.0
            mass = sum(self.weights[f] for f in gains)
            average = sum(self.weights[f] * g for f, g in gains.items()) / mass
            raised = {f: self.weights[f] * math.exp(self.eta * (g - average)) for f, g in gains.items()}
            keep = mass / sum(raised.values())
            for f, v in raised.items():
                self.weights[f] = v * keep
        self._mix(self.share)
        return self._store()

    def _store(self) -> Dict[str, float]:
        """The bounded shares become the state: a weight left to run past the cap would take many sessions, or a large shock, to show any change."""
        self.weights = self.probabilities()
        return dict(self.weights)

    def shock(self, share: float = SHOCK_SHARE) -> Dict[str, float]:
        """One extra share after a detected changepoint: forget part of what was learnt."""
        s = float(share) if _ok(share) else SHOCK_SHARE
        self._mix(max(0.0, min(1.0, s)))
        return self._store()


__all__ = ["CASH", "FAMILIES", "StrategyWeights", "confirmed_catalyst_drift", "insider_contrarian_confirmation", "rank_neutralize",
           "supply_chain_lag_impulse", "unexplained_liquidity_dislocation"]
