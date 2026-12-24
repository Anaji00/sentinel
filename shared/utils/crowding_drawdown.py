"""Pure statistics for the registered 13F crowding trial (reports/13F crowding drawdown pre-registration - 23 Dec.md).

Question: do the companies institutions would take longest to leave fall further over the next 63 sessions than others that trade as much and swing
as much? Crowded names are also thinly traded ones, and thinly traded names fall further anyway, so names are only compared inside a bucket of
similar dollar volume and volatility. One number per rebalance date; the dates are 63 sessions apart, so no window overlaps another.

No I/O, no clock. Nothing here feeds a score, a gate or the model.
"""
from __future__ import annotations

import math
from datetime import date
from statistics import mean
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from shared.utils.breadth_change import clustered_bootstrap

HORIZON = 63
CROWDED_SHARE = 0.2          # the most crowded fifth of each bucket
MIN_NAMES = 300              # a date with fewer measured names is not used
MIN_BUCKET = 15              # so a bucket's crowded fifth has at least three names
MIN_GAP_BPS = 100.0          # crowded names must fall at least one percentage point further
MIN_ABS_T = 2.5


class Name(NamedTuple):
    days_to_exit: float
    dollar_volume: float
    volatility: float
    drawdown: float          # zero or below


def worst_drawdown(entry: float, closes: Sequence[float]) -> Optional[float]:
    """The lowest close after entry against the entry close, never above zero. None with no close to read."""
    seen = [c for c in closes if math.isfinite(c) and c > 0]
    return min(0.0, min(seen) / entry - 1.0) if seen and entry > 0 else None


def _terciles(values: Mapping[str, float]) -> Dict[str, int]:
    ranked = sorted(values, key=lambda t: (values[t], t))
    return {t: min(2, 3 * k // len(ranked)) for k, t in enumerate(ranked)}


def crowded_gap(names: Mapping[str, Name]) -> Optional[float]:
    """Mean worst drawdown of the crowded fifth less that of the rest, inside each bucket and averaged by the crowded names in it. Negative means the
    crowded names fell further."""
    good = {t: n for t, n in names.items() if all(math.isfinite(v) for v in n)}
    if len(good) < MIN_NAMES:
        return None
    volume, swing = _terciles({t: n.dollar_volume for t, n in good.items()}), _terciles({t: n.volatility for t, n in good.items()})
    buckets: Dict[Tuple[int, int], List[str]] = {}
    for t in good:
        buckets.setdefault((volume[t], swing[t]), []).append(t)
    total, weight = 0.0, 0
    for members in buckets.values():
        if len(members) < MIN_BUCKET:
            continue
        members.sort(key=lambda t: (good[t].days_to_exit, t))
        k = int(len(members) * CROWDED_SHARE)
        total += k * (mean(good[t].drawdown for t in members[-k:]) - mean(good[t].drawdown for t in members[:-k]))
        weight += k
    return total / weight if weight else None


def judge(gaps: Sequence[Tuple[date, float]]) -> Dict[str, Any]:
    """The registered bar: at least MIN_GAP_BPS deeper, t of -MIN_ABS_T or below over the dates, and deeper in both halves of them."""
    out = clustered_bootstrap(gaps)
    out.pop("passes")
    if "t" not in out:
        return {**out, "passes": False}
    return {**out, "passes": bool(out["mean_bps"] <= -MIN_GAP_BPS and out["t"] <= -MIN_ABS_T and out["same_sign"])}


__all__ = ["HORIZON", "Name", "crowded_gap", "judge", "worst_drawdown"]
