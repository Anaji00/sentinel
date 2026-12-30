"""Read-only 10-trading-day analysis of the shortfall shadow. Run inside a service container once about ten shadow records exist:

    MSYS_NO_PATHCONV=1 docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python scripts/shortfall_shadow_report.py

Prints: veto share by spread source, the names that bind, the bar-spread against quote-spread rank correlation on the names that have both
(measured now from tick_quotes and daily bars), and predicted against realised cost from each filled order's ref_price and fill_price. Writes
nothing and changes no trader code. The statistics are shared/utils/shadow_analysis.py."""

import asyncio
import json
from typing import Any, Dict, List

from services.agents.auto_trader import PORTFOLIO, SHORTFALL_SHADOW_KEY, _SHADOW_BARS_SQL, _SHADOW_QUOTES_SQL
from shared.db import get_redis, get_timescale
from shared.utils import shadow_analysis as sa
from shared.utils import shortfall_shadow as ss

_FILLS_SQL = """
    SELECT day::text AS day, symbol, side, ref_price, fill_price FROM auto_trade_orders
    WHERE portfolio = $1 AND status <> 'duplicate' AND fill_status IN ('filled', 'partial') AND fill_price IS NOT NULL AND ref_price IS NOT NULL
"""


def _text(x):
    return x.decode() if isinstance(x, bytes) else x


async def main() -> None:
    raw = (await get_redis()).raw
    days: List[Dict[str, Any]] = []
    async for k in raw.scan_iter(SHORTFALL_SHADOW_KEY.format(portfolio=PORTFOLIO, day="*")):
        blob = await raw.get(k)
        if blob:
            days.append(json.loads(_text(blob)))
    days.sort(key=lambda d: d.get("day", ""))
    print(f"== shortfall shadow: {len(days)} daily records ({days[0]['day']} to {days[-1]['day']})" if days else "== no shadow records yet")
    if not days:
        return
    print(f"orders per day {[d.get('orders') for d in days]}, would_veto {[d.get('would_veto') for d in days]}, unknown {[d.get('unknown') for d in days]}")
    print("\n-- veto share by spread source (rows are capped at 300 a day, vetoed first: shares are upper bounds on days with more orders)")
    for src, v in sorted(sa.veto_share_by_source(days).items()):
        print(f"{src:15} rows {int(v['rows']):6d} vetoed {int(v['vetoed']):5d} share {v['share']:.1%}")
    print("\n-- names that bind (vetoed on most days)")
    for r in sa.binding_names(days):
        print(f"{r['symbol']:7} days {r['days_vetoed']:2d}  mean cost {r['mean_cost_bps']:6.1f} bps")

    db = await get_timescale()
    quotes = {str(r["ticker"]).upper(): float(r["med"]) for r in await db.query(_SHADOW_QUOTES_SQL) or [] if r["med"] is not None}
    bars: Dict[str, List[Any]] = {}
    for r in await db.query(_SHADOW_BARS_SQL, sorted(quotes)) or []:
        bars.setdefault(str(r["ticker"]).upper(), []).append(
            (float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]), float(r["volume"] or 0.0)))
    pairs = [(quotes[t], ss.bar_spread_bps(bars[t])) for t in quotes if bars.get(t) and ss.bar_spread_bps(bars[t])]
    rho = sa.spearman([p[0] for p in pairs], [p[1] for p in pairs])
    print(f"\n-- bar spread against quote spread: {len(pairs)} names with both, Spearman {rho if rho is None else round(rho, 3)}, "
          f"median bar/quote ratio {sorted(b / q for q, b in pairs)[len(pairs) // 2]:.2f}" if pairs else "\n-- no names with both spreads")

    fills = [dict(r) for r in await db.query(_FILLS_SQL, PORTFOLIO) or []]
    pr = sa.predicted_vs_realised(days, fills)
    print("\n-- predicted against realised one-way cost (realised = side-signed fill against ref_price)")
    if pr["n"]:
        print(f"n {pr['n']}  mean predicted {pr['mean_predicted_bps']:.1f} bps  mean realised {pr['mean_realised_bps']:.1f} bps  Spearman {pr['spearman']}")
    else:
        print("no filled orders with a reference price matched to a shadow row yet")


asyncio.run(main())
