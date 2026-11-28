"""Registered test CP-1 (reports/Frontier pre-registrations - 28 Nov.md). Read-only; writes one JSON file to --out.

Containers do not mount scripts/, and the live services are too small for it: run it in its own container with a few GB of memory.

--smoke loads the data and prints counts only: no forecast is scored, so it can be run before the test without looking at the result.
Run the full test outside 22:00-06:00 UTC with no other heavy job."""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.db import get_timescale  # noqa: E402
from shared.utils import equity_regime as er  # noqa: E402
from shared.utils import joint_sizing as js  # noqa: E402
from shared.utils import research_core as rc  # noqa: E402

UNIVERSE, WINDOW, FORWARD, BASKETS, PER_LEG, CP_HISTORY = 400, 126, 21, 200, 40, 504

_TOP_SQL = """
    SELECT ticker FROM daily_bars WHERE day >= '2016-01-01' AND close > 0 GROUP BY ticker
    HAVING count(*) >= 127 AND avg(close * volume) > 1e7 ORDER BY avg(close * volume) DESC LIMIT 2500
"""
_BARS_SQL = "SELECT ticker, day, close, volume FROM daily_bars WHERE day >= '2016-01-01' AND close > 0 AND ticker = ANY($1::text[])"


async def load() -> tuple:
    """Dense float32 arrays filled one small batch at a time. Keeping every row first ran the 512 MB API container out of memory on
    28 Nov 2026: run this in a container of its own, never inside a live service."""
    db = await get_timescale()
    names = [r["ticker"] for r in await db.query(_TOP_SQL)]
    if "SPY" not in names:
        names.append("SPY")
    spy_days = sorted({r["day"] for r in await db.query(_BARS_SQL, ["SPY"])})
    di, ti = {d: i for i, d in enumerate(spy_days)}, {t: j for j, t in enumerate(names)}
    close = np.full((len(spy_days), len(names)), np.nan, dtype=np.float32)
    volume = np.full_like(close, np.nan)
    for k in range(0, len(names), 50):
        for r in await db.query(_BARS_SQL, names[k: k + 50]):
            i = di.get(r["day"])
            if i is not None:
                close[i, ti[r["ticker"]]], volume[i, ti[r["ticker"]]] = float(r["close"]), float(r["volume"] or 0.0)
    return spy_days, names, close, volume


def month_ends(days) -> list:
    return [i for i in range(len(days) - 1) if str(days[i])[:7] != str(days[i + 1])[:7]]


def run(days, names, close, volume, smoke: bool) -> dict:
    spy = names.index("SPY")
    stocks = np.array([j for j in range(len(names)) if j != spy])
    with np.errstate(all="ignore"):
        ret = np.vstack([np.full(len(names), np.nan), close[1:] / close[:-1] - 1.0])
        dollar = close * volume
    mask = np.isfinite(close) & (np.nan_to_num(dollar) > 1e7)
    mom = er.momentum_factor(close, er.momentum_12_1(close), mask)
    disp = er.dispersion(close, mask)
    with np.errstate(all="ignore"):
        series = np.column_stack([ret[:, spy], mom, np.log(disp)])
    months = [i for i in month_ends(days) if i >= CP_HISTORY and i + FORWARD < len(days)]
    out = {"months": len(months), "first": str(days[months[0]])[:10] if months else None,
           "last": str(days[months[-1]])[:10] if months else None, "names_loaded": len(names)}
    if smoke:
        return out
    units, missing = [], 0
    for m, t in enumerate(months):
        have = stocks[np.isfinite(close[t - WINDOW: t + 1][:, stocks]).all(axis=0)]
        if len(have) < UNIVERSE:
            continue
        liquidity = np.nanmean(dollar[t - 62: t + 1][:, have], axis=0)
        cols = have[np.argsort(-liquidity)[:UNIVERSE]]
        R = ret[t - WINDOW + 1: t + 1][:, cols]
        posterior = er.run_length_posterior(series[t - CP_HISTORY + 1: t + 1])
        weighted = js.truncation_weights(posterior, WINDOW) if posterior is not None else None
        plain = js.ledoit_wolf(R)
        if weighted is None or plain is None:
            continue
        broken = js.weighted_ledoit_wolf(R, weighted[0])
        forward = ret[t + 1: t + 1 + FORWARD][:, cols]
        missing += int((~np.isfinite(forward)).sum())
        W = rc.random_baskets(len(cols), BASKETS, PER_LEG, rc.SEED + m)
        realised = ((np.nan_to_num(forward) @ W.T) ** 2).mean(axis=0)
        loss = {}
        for key, cov in (("A", plain[0]), ("B", broken[0])):
            f = np.einsum("bi,ij,bj->b", W, cov, W)
            loss[key] = float(np.mean([rc.qlike(v, x) for v, x in zip(realised, f) if v > 0 and x > 0]))
        units.append({"day": str(days[t])[:10], "A": loss["A"], "B": loss["B"], "calm": bool(posterior[:22].sum() <= 0.5)})
    a, b = np.array([u["A"] for u in units]), np.array([u["B"] for u in units])
    calm = np.array([u["calm"] for u in units])
    p = rc.block_bootstrap_p(a - b)
    calm_ratio = float(b[calm].mean() / a[calm].mean() - 1.0) if calm.any() else None
    out.update(units=len(units), mean_loss_A=float(a.mean()), mean_loss_B=float(b.mean()), p=p, calm_months=int(calm.sum()),
               calm_excess=calm_ratio, missing_forward_cells=missing,
               passed=bool(b.mean() < a.mean() and p < 0.05 and calm_ratio is not None and calm_ratio <= 0.02), per_month=units)
    return out


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/tmp/cp1.json")
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()
    result = await asyncio.to_thread(run, *await load(), args.smoke)
    if not args.smoke:
        Path(args.out).write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "per_month"}))


if __name__ == "__main__":
    asyncio.run(main())
