"""
shared/utils/execution_guards.py

Pure decision rules for execution hygiene and replay realism. NOTHING here is called by the live trader: it changes
no sizing, cap, kill-switch or execution behaviour. Each rule is a function from numbers to a verdict, with
its defaults stated, so the owner can read, test and replay them before any of them is wired in (design and approval
request: reports/Phase 5 execution design - 21 Nov.md). The one consumer today is the replay backtester, behind the
off-by-default SENTINEL_REPLAY_PASSIVE_HAIRCUT flag.

  crumbling_quote         cancel or re-peg a resting passive limit when the book turns against it
  slice_lots              mixed Poisson / log-normal child-lot sizes for an order over 1.5% of five-minute volume
  time_decay_exit         a position held past 1.5 half-lives of its signal without progress
  thesis_flip_exit        the signal now points the other way
  slippage_kill           realised slippage at or above 2x the modelled cost over a minimum number of fills
  passive_exit_filled     adverse-selection haircut for a resting limit that a bar only touched (replays)
"""
from __future__ import annotations

import math
import os
import random
from typing import List, Mapping, Optional, Sequence

PARTICIPATION_SLICE_ABOVE = 0.015          # of five-minute volume
SKEW_ADVERSE = -0.5                        # microprice skew against the side, in [-1, 1]
OFI_ADVERSE_Z = -1.5                       # order-flow z against the side
VPIN_TOXIC = 0.7
HALF_LIFE_MULTIPLE = 1.5
SLIPPAGE_KILL_MULTIPLE = 2.0
SLIPPAGE_MIN_FILLS = 5
PASSIVE_THROUGH_FRAC = 0.25                # a limit fills only if the bar trades through it by this share of its range
PASSIVE_ADVERSE_BPS = 2.0                  # and fills this much worse than its limit
REPLAY_FLAG = "SENTINEL_REPLAY_PASSIVE_HAIRCUT"


def _ok(x: object) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def crumbling_quote(side: int, microprice_skew: Optional[float], ofi_z: Optional[float],
                    vpin: Optional[float]) -> bool:
    """True when a resting passive limit on `side` (+1 buy, -1 sell) should be cancelled or re-pegged: the microprice
    leans away from it (skew * side below SKEW_ADVERSE) AND either flow is against it (ofi_z * side below
    OFI_ADVERSE_Z) or flow is toxic (vpin at or above VPIN_TOXIC). Both a skew and one corroborating measure are
    needed; with no skew, or no corroboration measured, it is False (leave the order)."""
    if side not in (1, -1) or not _ok(microprice_skew) or microprice_skew * side > SKEW_ADVERSE:
        return False
    flow_against = _ok(ofi_z) and ofi_z * side < OFI_ADVERSE_Z
    toxic = _ok(vpin) and vpin >= VPIN_TOXIC
    return bool(flow_against or toxic)


def slice_lots(quantity: int, volume_5m: Optional[float], seed: Optional[int] = None, lot: int = 1,
               poisson_mean: float = 3.0, sigma: float = 0.5) -> List[int]:
    """Child-lot sizes summing exactly to `quantity`. At or under 1.5% of five-minute volume (or with volume unknown)
    the order is one lot: slicing a small order only adds cost. Above it, the number of children is 2 + Poisson and
    the sizes are log-normal draws, so no two parent orders trace the same footprint. `seed` makes it repeatable."""
    q = int(quantity)
    if q <= 0:
        return []
    if not _ok(volume_5m) or volume_5m <= 0 or q <= PARTICIPATION_SLICE_ABOVE * volume_5m or q <= lot:
        return [q]
    rng = random.Random(seed)
    n = 2
    limit, k, p = math.exp(-poisson_mean), 0, 1.0
    while True:                                   # Knuth's Poisson draw
        p *= rng.random()
        if p <= limit:
            break
        k += 1
    n += min(k, 10)
    n = min(n, max(1, q // max(1, lot)))
    raw = [rng.lognormvariate(0.0, sigma) for _ in range(n)]
    total = sum(raw)
    lots = [max(lot, int(q * r / total)) for r in raw]
    lots[-1] += q - sum(lots)                     # exact total, remainder in the last child
    if lots[-1] < 1:                              # a clamped lot overshot: take the excess back from the largest
        excess = 1 - lots[-1]
        lots[-1] = 1
        big = max(range(len(lots) - 1), key=lambda i: lots[i]) if len(lots) > 1 else 0
        lots[big] -= excess
    return [x for x in lots if x > 0]


def time_decay_exit(elapsed: float, signal_half_life: Optional[float], progress: Optional[float]) -> bool:
    """True when a position has been held longer than HALF_LIFE_MULTIPLE half-lives of its signal and has not moved
    toward its target (progress <= 0, where progress is the signed return since entry in the trade's direction).
    Unknown half-life or progress is False: nothing is exited on a guess."""
    if not _ok(elapsed) or not _ok(signal_half_life) or signal_half_life <= 0 or not _ok(progress):
        return False
    return elapsed > HALF_LIFE_MULTIPLE * signal_half_life and progress <= 0.0


def thesis_flip_exit(entry_direction: int, current_direction: Optional[int]) -> bool:
    """True when the live signal's direction is the opposite of the one the position was opened on."""
    return current_direction in (1, -1) and entry_direction in (1, -1) and current_direction == -entry_direction


def slippage_kill(realised_bps: Sequence[float], modelled_bps: float, min_fills: int = SLIPPAGE_MIN_FILLS) -> bool:
    """True when mean realised slippage is at least SLIPPAGE_KILL_MULTIPLE x the modelled cost, over at least
    `min_fills` fills (fewer is noise). Realised and modelled are both costs in bps, positive = worse."""
    fills = [x for x in realised_bps if _ok(x)]
    if len(fills) < min_fills or not _ok(modelled_bps) or modelled_bps <= 0:
        return False
    return sum(fills) / len(fills) >= SLIPPAGE_KILL_MULTIPLE * modelled_bps


def replay_haircut_enabled(env: Optional[Mapping[str, str]] = None) -> bool:
    return str((env if env is not None else os.environ).get(REPLAY_FLAG, "")).strip().lower() in ("1", "true", "yes", "on")


def passive_exit_filled(target: float, open_: float, high: float, low: float,
                        enabled: Optional[bool] = None) -> Optional[float]:
    """Fill price of a resting SELL limit at `target` on a bar, or None if it does not fill. Disabled (the default),
    this is the replay's old rule: it fills if the bar's high reaches the target, at max(open, target). Enabled, a
    bar that only touches the limit does not fill it (queue position and adverse selection: the touches that fill a
    passive order are the ones that keep going, so a touch is not a fill) -- the high must exceed the target by
    PASSIVE_THROUGH_FRAC of the bar's range -- and a fill is PASSIVE_ADVERSE_BPS worse than the limit."""
    if not all(_ok(x) for x in (target, open_, high, low)) or high < target:
        return None
    price = max(open_, target)
    on = replay_haircut_enabled() if enabled is None else enabled
    if not on:
        return price
    if high - target < PASSIVE_THROUGH_FRAC * max(high - low, 0.0):
        return None
    return price * (1.0 - PASSIVE_ADVERSE_BPS / 1e4)


__all__ = ["REPLAY_FLAG", "crumbling_quote", "passive_exit_filled", "replay_haircut_enabled", "slice_lots",
           "slippage_kill", "thesis_flip_exit", "time_decay_exit"]
