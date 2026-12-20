"""Restate stored day moves that kept the stale-close error (reports/Open data gaps pre-registration - 18 Dec.md, rule R).

Run inside a container with the app on the path (scripts/ is not mounted):
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-correlation python - [--apply] < scripts/restate_day_moves_18_dec.py

Without --apply it only counts, read-only. With --apply, each changed row's old financial data and tags go into
events_restated_18dec first, in the same transaction as the update, one New York day at a time.

Rules, per event (market_anomaly from the four price sources, AFTER_HOURS_MOVE events excluded: theirs is a move from the close):
- pre-market (before 09:30 New York): change_pct_day and gap_pct become null, as live events have been since 02:55 UTC 18 Dec;
- regular hours: change_pct_day = event price / previous close - 1; gap_pct = day open / previous close - 1;
- after hours: change_pct_day = day close / previous close - 1 (that day's regular-session move); gap_pct as above;
- a day-move event whose restated move fails the bars (8% and 8 points beyond SPY's day) gets the day_move_restated_below_bar tag.
A value within half a point of the restated one is left as stored (the pre-registered bar).
The previous close is the ticker's prior row in daily_bars. A row with no bar to check against is left as it is and counted.
The chunk before 3 Dec is compressed: it is not touched (the 30 Nov memory crash), and the report says so.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone

from shared.db import get_timescale

FIRST = datetime(2026, 12, 3, 0, 0, tzinfo=timezone.utc)           # the first uncompressed chunk
LAST = datetime(2026, 12, 18, 2, 55, tzinfo=timezone.utc)          # F1-F3 live; rows after this were stored right
TAG = "day_move_restated_below_bar"
TOLERANCE = 0.5                                                    # points: the pre-registered bar; closer is left as stored

CALC = """
WITH ev AS (
  SELECT e.event_id, e.occurred_at, e.source, e.financial_data, e.tags, UPPER(e.primary_entity_id) AS t,
         (e.occurred_at AT TIME ZONE 'America/New_York') AS et,
         (e.financial_data->>'change_pct_day')::float AS v, (e.financial_data->>'gap_pct')::float AS g,
         coalesce(nullif((e.financial_data->>'close_price')::float, 0), (e.financial_data->>'underlying_price')::float) AS px
  FROM events e
  WHERE e.type = 'market_anomaly' AND e.occurred_at >= $1 AND e.occurred_at < $2
    AND e.source IN ('finnhub_equities', 'alpaca_extended_hours', 'alpaca_quant_radar', 'alpaca_day_move')
    AND (e.financial_data->>'change_pct_day' IS NOT NULL OR e.financial_data->>'gap_pct' IS NOT NULL)
    AND (e.financial_data->>'trade_type') IS DISTINCT FROM 'AFTER_HOURS_MOVE'
), bars AS (
  SELECT ticker, day, open, close, lag(close) OVER (PARTITION BY ticker ORDER BY day) AS pc
  FROM daily_bars WHERE day >= $1::timestamptz::date - 10 AND day <= $2::timestamptz::date
), spy AS (
  SELECT day, (close / pc - 1) * 100 AS spy_pct FROM bars WHERE ticker = 'SPY' AND pc > 0
), j AS (
  SELECT ev.*, CASE WHEN ev.et::time < '09:30' THEN 'pre' WHEN ev.et::time < '16:00' THEN 'reg' ELSE 'aft' END AS sess,
         b.pc, b.open AS d_open, b.close AS d_close, s.spy_pct
  FROM ev LEFT JOIN bars b ON b.ticker = ev.t AND b.day = ev.et::date LEFT JOIN spy s ON s.day = ev.et::date
), calc AS (
  SELECT j.*,
         CASE WHEN sess = 'pre' THEN true
              WHEN pc > 0 AND sess = 'reg' AND px > 0 THEN true
              WHEN pc > 0 AND sess = 'aft' AND d_close > 0 THEN true ELSE false END AS checkable,
         CASE WHEN sess = 'pre' THEN NULL
              WHEN sess = 'reg' AND pc > 0 AND px > 0 THEN round(((px / pc - 1) * 100)::numeric, 4)::float
              WHEN sess = 'aft' AND pc > 0 AND d_close > 0 THEN round(((d_close / pc - 1) * 100)::numeric, 4)::float END AS new_v,
         CASE WHEN sess = 'pre' THEN NULL
              WHEN pc > 0 AND d_open > 0 THEN round(((d_open / pc - 1) * 100)::numeric, 4)::float
              ELSE g END AS new_g
  FROM j
), flagged AS (
  SELECT calc.*,
         coalesce(source = 'alpaca_day_move' AND new_v IS NOT NULL AND spy_pct IS NOT NULL
                  AND (abs(new_v) < 8 OR abs(new_v - spy_pct) < 8), false) AS below_bar
  FROM calc
), changed AS (
  SELECT * FROM flagged
  WHERE checkable AND (below_bar
     OR (v IS NULL) <> (new_v IS NULL) OR abs(coalesce(v, 0) - coalesce(new_v, 0)) > $3
     OR (g IS NULL) <> (new_g IS NULL) OR abs(coalesce(g, 0) - coalesce(new_g, 0)) > $3)
)
"""

COUNT = CALC + """
SELECT source, sess, count(*) AS n, count(*) FILTER (WHERE below_bar) AS below FROM changed GROUP BY 1, 2 ORDER BY 1, 2
"""

UNCHECKABLE = """
SELECT count(*) FROM (""" + CALC + """ SELECT 1 FROM calc WHERE NOT checkable) x
"""

BACKUP = """
CREATE TABLE IF NOT EXISTS events_restated_18dec (
  event_id uuid NOT NULL, occurred_at timestamptz NOT NULL, source text NOT NULL, session text NOT NULL,
  old_financial_data jsonb, old_tags text[], new_change_pct_day float8, new_gap_pct float8, below_bar boolean NOT NULL,
  restated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (event_id, occurred_at))
"""

SAVE = CALC + """
INSERT INTO events_restated_18dec (event_id, occurred_at, source, session, old_financial_data, old_tags, new_change_pct_day,
                                   new_gap_pct, below_bar)
SELECT event_id, occurred_at, source, sess, financial_data, tags, new_v, new_g, below_bar FROM changed
ON CONFLICT (event_id, occurred_at) DO NOTHING
"""

APPLY = """
UPDATE events e
SET financial_data = e.financial_data || jsonb_build_object('change_pct_day', r.new_change_pct_day, 'gap_pct', r.new_gap_pct),
    tags = CASE WHEN r.below_bar AND NOT ($3 = ANY(coalesce(e.tags, '{}'))) THEN array_append(coalesce(e.tags, '{}'), $3) ELSE e.tags END
FROM events_restated_18dec r
WHERE r.event_id = e.event_id AND r.occurred_at = e.occurred_at AND e.occurred_at >= $1 AND e.occurred_at < $2
  AND r.occurred_at >= $1 AND r.occurred_at < $2
"""


async def main(apply: bool) -> None:
    db = await get_timescale()
    totals: dict = {}
    async with db._pool.acquire() as conn:
        if apply:
            await conn.execute(BACKUP)
        day = FIRST
        while day < LAST:
            end = min(day + timedelta(days=1), LAST)
            async with conn.transaction(readonly=not apply):
                await conn.execute("SET LOCAL statement_timeout = '600s'")
                rows = await conn.fetch(COUNT, day, end, TOLERANCE, timeout=600)
                if apply:
                    await conn.execute(SAVE, day, end, TOLERANCE, timeout=600)
                    status = await conn.execute(APPLY, day, end, TAG, timeout=600)
                    print("APPLIED", day.date(), status)
            for r in rows:
                key = (r["source"], r["sess"])
                tot = totals.setdefault(key, [0, 0])
                tot[0] += r["n"]
                tot[1] += r["below"]
            day = end
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = '600s'")
            print("UNCHECKABLE", await conn.fetchval(UNCHECKABLE, FIRST, LAST, TOLERANCE, timeout=900))
    for (source, sess), (n, below) in sorted(totals.items()):
        print("CHANGE", source, sess, n, "below_bar", below)


if __name__ == "__main__":
    asyncio.run(main("--apply" in sys.argv[1:]))
