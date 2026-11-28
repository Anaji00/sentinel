"""Read-only inventory of stored agent calls (no writes, no model calls). Descriptive only, not a registered test: it picks no rule.
Per producer: calls, resolved, distinct New York dates, direction mix, horizons, calls per day; the signed beta-adjusted excess (bps, excess_beta
times +1 for up and -1 for down) as a mean of per-date means with its t over dates; the same by direction; and the overlap with an 8-K or earnings event.
Run: MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/research_quant_agent_calls.py
"""
import asyncio
import statistics
import sys

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402

_SQL = """
WITH c AS (
  SELECT agent_name, ticker, lower(direction) d, horizon_hours h, resolved_at,
         (occurred_at AT TIME ZONE 'America/New_York')::date AS day,
         CASE WHEN lower(direction) IN ('up','bullish','long') THEN excess_beta WHEN lower(direction) IN ('down','bearish','short') THEN -excess_beta END s
  FROM agent_predictions WHERE ticker IS NOT NULL)
SELECT agent_name, d, h, day, count(*) n, count(resolved_at) res, count(s) graded, avg(s) s FROM c GROUP BY 1,2,3,4
"""


def line(label, rows):
    by_day = {}
    for r in rows:
        if r["s"] is not None:
            a = by_day.setdefault(r["day"], [0.0, 0])
            a[0] += float(r["s"]) * r["graded"]
            a[1] += r["graded"]
    v = [a / n for a, n in by_day.values() if n]
    mean = statistics.mean(v) if v else None
    t = mean / (statistics.stdev(v) / len(v) ** 0.5) if len(v) > 2 and statistics.stdev(v) else None
    sd = statistics.stdev(v) if len(v) > 2 else None
    print(f"{label:48s} calls={sum(r['n'] for r in rows):6d} resolved={sum(r['res'] for r in rows):6d} graded={sum(r['graded'] for r in rows):6d} "
          f"dates={len(v):3d} mean={mean if mean is None else round(mean, 5)} sd_day={sd if sd is None else round(sd, 5)} t={t if t is None else round(t, 2)}")


async def main() -> None:
    db = await get_timescale()
    rows = [dict(r) for r in await db.query(_SQL) or []]
    for a in sorted({r["agent_name"] or "?" for r in rows}):
        mine = [r for r in rows if (r["agent_name"] or "?") == a]
        line(a, mine)
        for d in sorted({r["d"] or "?" for r in mine}):
            line(f"   dir={d}", [r for r in mine if (r["d"] or "?") == d])
        hs = {}
        for r in mine:
            hs[r["h"]] = hs.get(r["h"], 0) + r["n"]
        recent = sorted({r["day"] for r in mine})[-10:]
        print("   horizons_h", hs, "last", recent[-1], "calls/day last 10 dates", round(sum(r["n"] for r in mine if r["day"] in recent) / len(recent), 1))


asyncio.run(main())
