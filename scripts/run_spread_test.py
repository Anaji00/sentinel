"""Read-only. Test M-1 (registered 28 Nov 2026): daily-bar spread estimates against the stored quoted spread. Prints one JSON document.

    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/run_spread_test.py > reports/spread_test_m1.json
"""
import asyncio
import json
import sys
from collections import defaultdict
from datetime import date, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import spread_estimators as se  # noqa: E402
from shared.utils import spread_test as st  # noqa: E402
from shared.utils.microstructure import corwin_schultz  # noqa: E402

BARS, MIN_BARS, MIN_QUOTES, MIN_DAYS = 21, 15, 50, 5
_QUOTES = """
    SELECT ticker, (time AT TIME ZONE 'America/New_York')::date AS day, count(*) AS n,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY ((ask - bid) / ((ask + bid) / 2))::float8) AS quoted
    FROM tick_quotes
    WHERE bid > 0 AND ask > bid AND (ask - bid) / ((ask + bid) / 2) < 0.05
      AND (time AT TIME ZONE 'America/New_York')::time >= TIME '09:30' AND (time AT TIME ZONE 'America/New_York')::time < TIME '16:00'
      AND extract(isodow FROM time AT TIME ZONE 'America/New_York') <= 5
    GROUP BY 1, 2 HAVING count(*) >= $1
"""
_DAILY = ("SELECT ticker, day, open, high, low, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND open > 0 AND high >= low "
          "AND low > 0 AND close > 0 ORDER BY ticker, day")


def _day(v: object) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


async def main() -> None:
    db = await get_timescale()
    by_name = defaultdict(list)
    for r in await db.query(_QUOTES, MIN_QUOTES) or []:
        by_name[r["ticker"]].append((_day(r["day"]), float(r["quoted"])))
    by_name = {t: sorted(v) for t, v in by_name.items() if len(v) >= MIN_DAYS}
    first = min(d for v in by_name.values() for d, _ in v) - timedelta(days=60)
    bars = defaultdict(list)
    names = sorted(by_name)
    for i in range(0, len(names), 100):
        for r in await db.query(_DAILY, names[i:i + 100], first) or []:
            bars[r["ticker"]].append((_day(r["day"]), (float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]))))
    units, short = [], 0
    for ticker in names:
        for day, quoted in by_name[ticker]:
            window = [b for d, b in bars[ticker] if d < day][-BARS:]
            if len(window) < MIN_BARS or quoted <= 0:
                short += 1
                continue
            units.append({"ticker": ticker, "day": day.isoformat(), "quoted": quoted,
                          "cs": corwin_schultz([b[1] for b in window], [b[2] for b in window]),
                          "cs_gap": se.corwin_schultz_gap(window), "edge": se.edge(window)})
    result = st.reading(units)
    result["name_days_without_15_prior_bars"] = short
    result["median_quoted_bps"] = round(sorted(u["quoted"] for u in units)[len(units) // 2] * 1e4, 2) if units else None
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    asyncio.run(main())
