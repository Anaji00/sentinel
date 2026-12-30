"""Builds the per-fill input table for the registered cost calibrations C1 and C2 (shared/utils/fill_inputs.py). READ-ONLY on the database; it fits nothing and
touches no order. Prints one JSON document: {"summary": ..., "rows": [...]}.

    docker cp scripts/build_fill_inputs.py sentinel-factor-model:/tmp/bfi.py
    docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python /tmp/bfi.py > reports/fill_inputs.json

Quote spread: the median top-of-book spread in `tick_quotes` over the five minutes before the order was submitted, with at least five quotes and spreads of
5% or more dropped; otherwise the daily-bar Corwin-Schultz spread, labelled bars_unscaled.
"""
import asyncio
import json
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import fill_inputs as fi  # noqa: E402

_FILLS = ("SELECT day, symbol, side, filled_qty, fill_price, ref_price, submitted_at FROM auto_trade_orders "
          "WHERE portfolio = 'b1_extremes' AND status <> 'duplicate' AND coalesce(filled_qty, 0) > 0 AND fill_price > 0 ORDER BY day, symbol")
_BARS = ("SELECT ticker, day, open, high, low, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day < $3::date "
         "AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume IS NOT NULL ORDER BY ticker, day")
_QUOTE = ("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY (ask - bid) / ((ask + bid) / 2) * 1e4) AS med, count(*) AS n FROM tick_quotes "
          "WHERE ticker = $1 AND time >= $2::timestamptz AND time < $3::timestamptz AND bid > 0 AND ask > bid AND (ask - bid) / ((ask + bid) / 2) < 0.05")
MIN_QUOTES = 5
QUOTE_WINDOW = timedelta(minutes=5)


def _when(v: object) -> datetime:
    return v if isinstance(v, datetime) else datetime.fromisoformat(str(v).replace("Z", "+00:00"))


def _day(v: object) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


async def main() -> None:
    db = await get_timescale()
    fills = [dict(r) for r in await db.query(_FILLS) or []]
    if not fills:
        print(json.dumps({"summary": fi.sample_summary([]), "rows": []}))
        return
    for f in fills:
        f["day"] = _day(f["day"])
    symbols = sorted({f["symbol"] for f in fills})
    first, last = min(f["day"] for f in fills), max(f["day"] for f in fills)
    bars = {}
    for i in range(0, len(symbols), 100):
        for r in await db.query(_BARS, symbols[i:i + 100], first - timedelta(days=120), last) or []:
            bars.setdefault(r["ticker"], []).append((_day(r["day"]), float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]), float(r["volume"])))
    rows = []
    for f in fills:
        quote = None
        if f.get("submitted_at") is not None:
            at = _when(f["submitted_at"])
            q = await db.query_one(_QUOTE, f["symbol"], at - QUOTE_WINDOW, at)
            if q and int(q.get("n") or 0) >= MIN_QUOTES and q.get("med") is not None:
                quote = float(q["med"])
        rows.append(fi.fill_row(f, bars.get(f["symbol"], []), quote))
    print(json.dumps({"summary": fi.sample_summary(rows), "rows": rows}, default=str))


if __name__ == "__main__":
    asyncio.run(main())
