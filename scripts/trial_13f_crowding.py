"""The registered 13F crowding trial (reports/13F crowding drawdown pre-registration - 23 Dec.md). Report only; writes nothing to the database.

Run it once, after the collector has read every 13F quarter and `backfill_trial_features.py 13f` has finished. Outside 22:00 to 06:00 UTC:
    docker compose --profile agents run --rm -T --no-deps factor-model python - < scripts/trial_13f_crowding.py
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, timedelta
from statistics import pstdev
from typing import Any, Dict, List, Tuple

sys.path.insert(0, "/app")

START = date(2017, 1, 1)
MIN_CLOSES = 50              # of the 63 sessions before a date, to measure a name's volatility
STRESS = -0.08               # SPY's own worst drawdown in the window, for the descriptive split

_SPY_SQL = "SELECT day, close FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date AND close > 0 ORDER BY day"
_FEATURE_SQL = """
    SELECT DISTINCT ON (ticker) ticker, value FROM stock_features_daily
    WHERE feature = 'inst_days_adv_13f' AND day <= $1::date AND day > $1::date - 7 ORDER BY ticker, day DESC
"""
_BARS_SQL = """
    SELECT ticker, day, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0 ORDER BY ticker, day
"""


async def main() -> Dict[str, Any]:
    from shared.db import get_timescale
    from shared.utils import crowding_drawdown as cd

    db = await get_timescale()
    spy = await db.query(_SPY_SQL, START - timedelta(days=120)) or []
    days = [r["day"] for r in spy]
    first = next(i for i, d in enumerate(days) if d >= START)
    gaps: List[Tuple[date, float]] = []
    stress: List[Tuple[date, float]] = []
    skipped: List[str] = []
    unpriced = 0
    for i in range(max(first, cd.HORIZON), len(days) - cd.HORIZON, cd.HORIZON):
        d, end = days[i], days[i + cd.HORIZON]
        feature = {r["ticker"]: float(r["value"]) for r in await db.query(_FEATURE_SQL, d) or []}
        bars: Dict[str, List[Dict[str, Any]]] = {}
        for r in await db.query(_BARS_SQL, sorted(feature), days[i - cd.HORIZON], end) or [] if feature else []:
            bars.setdefault(r["ticker"], []).append(r)
        names: Dict[str, cd.Name] = {}
        for t, rows in bars.items():
            before = [r for r in rows if r["day"] <= d]
            closes = [float(r["close"]) for r in before]
            fall = cd.worst_drawdown(closes[-1], [float(r["close"]) for r in rows if r["day"] > d]) if closes and before[-1]["day"] == d else None
            if fall is None or len(closes) < MIN_CLOSES:
                unpriced += 1
                continue
            traded = [float(r["close"]) * float(r["volume"] or 0) for r in before[-20:]]
            names[t] = cd.Name(feature[t], sum(traded) / len(traded), pstdev(b / a - 1.0 for a, b in zip(closes, closes[1:])), fall)
        gap = cd.crowded_gap(names)
        if gap is None:
            skipped.append(f"{d}: {len(names)} names")
            continue
        gaps.append((d, gap))
        market = cd.worst_drawdown(float(spy[i]["close"]), [float(r["close"]) for r in spy[i + 1:i + cd.HORIZON + 1]])
        if market is not None and market <= STRESS:
            stress.append((d, gap))
    return {
        "result": cd.judge(gaps),
        "stress_dates": {"n": len(stress), "mean_bps": round(1e4 * sum(g for _, g in stress) / len(stress), 1) if stress else None},
        "skipped_dates": skipped, "names_without_prices": unpriced,
        "gaps_bps": {str(d): round(g * 1e4, 1) for d, g in gaps},
    }


if __name__ == "__main__":
    print(json.dumps(asyncio.run(main()), indent=2))
