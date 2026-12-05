"""Grades the two within-leg weight records, `cov_weights` (S2, reports/Upgrade pre-registrations - 12 Nov.md) and `nco_weights`
(reports/Theory tests pre-registration - 5 Dec.md), by the same registered bar. Read-only. Under 60 scored sessions it computes no return.

Details fixed on 5 Dec 2026 before any return was read: a recorded session is scored when a later SPY session exists; a name without both closes is
left out of both books that day and counted; the first record's entry is charged to neither; borrow is 44 bps per 21 sessions on each book's own short
side; the bootstrap resamples days (10,000 draws, seed 20261205).

Run: as scripts/grade_fair_combined.py, with scripts/grade_weight_shadows.py.
"""
import asyncio
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils.b1_variants import SHORT_FEE_BPS  # noqa: E402

KINDS = ("cov_weights", "nco_weights")
SESSIONS = 60
COST = 10.0 / 1e4
FEE = SHORT_FEE_BPS / 1e4 / 21.0
VOL_RATIO_MAX, RETURN_SLACK = 0.90, 1.0 / 1e4
DRAWS, SEED = 10_000, 20261205
Closes = Mapping[str, Mapping[date, float]]
Record = Mapping[str, Sequence[float]]            # {name: [equal weight, recorded weight]}


def _fall(r: np.ndarray) -> float:
    path = np.cumprod(1.0 + r)
    return float((path / np.maximum.accumulate(np.r_[1.0, path])[1:] - 1.0).min())


def grade(records: Mapping[date, Record], sessions: Sequence[date], closes: Closes) -> Dict[str, Any]:
    ordered = sorted(sessions)
    after = dict(zip(ordered, ordered[1:]))
    scored = [d for d in sorted(records) if d in after]
    out: Dict[str, Any] = {"records": len(records), "scored_sessions": len(scored), "needed": SESSIONS}
    if len(scored) < SESSIONS:
        return {**out, "status": "too early: no return is computed"}
    returns: Dict[int, List[float]] = {0: [], 1: []}
    previous: Record = {}
    left_out = 0
    for day in scored:
        weights = records[day]
        usable = {n: w for n, w in weights.items() if day in closes.get(n, {}) and after[day] in closes.get(n, {})}
        left_out += len(weights) - len(usable)
        for k in (0, 1):
            traded = sum(abs(weights.get(n, (0, 0))[k] - previous.get(n, (0, 0))[k]) for n in set(weights) | set(previous)) if previous else 0.0
            gain = sum(w[k] * (closes[n][after[day]] / closes[n][day] - 1.0) for n, w in usable.items())
            short = -sum(w[k] for w in usable.values() if w[k] < 0)
            returns[k].append(gain - COST * traded - FEE * short)
        previous = weights
    equal, other = np.array(returns[0]), np.array(returns[1])
    rng = np.random.default_rng(SEED)
    picks = rng.integers(0, len(equal), size=(DRAWS, len(equal)))
    ratios = other[picks].std(axis=1, ddof=1) / equal[picks].std(axis=1, ddof=1)
    low, high = (float(x) for x in np.quantile(ratios, [0.025, 0.975]))
    ratio = float(other.std(ddof=1) / equal.std(ddof=1))
    bars = {"volatility_10pct_lower": ratio <= VOL_RATIO_MAX and high < 1.0,
            "mean_return_not_lower_1bp": float(other.mean() - equal.mean()) >= -RETURN_SLACK,
            "largest_fall_no_larger": _fall(other) >= _fall(equal)}
    return {**out, "status": "registered reading", "name_days_left_out": left_out, "volatility_ratio": ratio, "ratio_interval_95": [low, high],
            "mean_daily_bps": {"equal": float(equal.mean()) * 1e4, "recorded": float(other.mean()) * 1e4},
            "largest_fall": {"equal": _fall(equal), "recorded": _fall(other)}, "bars": bars, "met": all(bars.values())}


async def main() -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    out: Dict[str, Any] = {}
    for kind in KINDS:
        records: Dict[date, Record] = {}
        for r in await db.query("SELECT day, payload FROM book_shadow_ledger WHERE kind = $1 ORDER BY day", kind) or []:
            p = r["payload"]
            records[r["day"]] = (json.loads(p) if isinstance(p, (str, bytes)) else p)["weights"]
        sessions = [r["day"] for r in await db.query("SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date ORDER BY day",
                                                     min(records)) or []] if records else []
        closes: Dict[str, Dict[date, float]] = {}
        if len(records) >= SESSIONS:
            names = sorted({n for w in records.values() for n in w})
            for k in range(0, len(names), 200):
                for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0",
                                        names[k:k + 200], min(records)) or []:
                    closes.setdefault(r["ticker"], {})[r["day"]] = float(r["close"])
        out[kind] = grade(records, sessions, closes)
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    asyncio.run(main())
