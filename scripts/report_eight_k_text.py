"""What eight_k_filings holds, over the last N days. Read-only.

    docker exec -w /app sentinel-factor-model python scripts/report_eight_k_text.py 7

Two questions. How many 8-Ks of priced stocks have text, and how long after filing it was stored. And what the live feed's name matching left out:
filings, those with an item the trader's veto acts on, and how many of those were on a stock ranked by the monthly model.
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.db import get_timescale
from shared.utils.auto_trade import VETO_8K_ITEMS

TEXT_SQL = """
    SELECT text_status, count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM read_at - filed_at) / 60)
               FILTER (WHERE read_at IS NOT NULL) AS median_min
    FROM eight_k_filings WHERE first_seen_at > NOW() - make_interval(days => $1) GROUP BY 1 ORDER BY 2 DESC
"""
# A watched company's own poller can publish what the feed left out, so a filing that reached events by any path is not missed.
MISSED_SQL = """
    WITH seen AS (
        SELECT filing_data->>'accession_number' AS a FROM events
        WHERE type = 'filing' AND occurred_at > NOW() - make_interval(days => $1 + 15) AND filing_data IS NOT NULL
    ), ranked AS (
        SELECT DISTINCT ticker FROM factor_scores_daily
        WHERE horizon = 'monthly' AND as_of = (SELECT max(as_of) FROM factor_scores_daily WHERE horizon = 'monthly')
    )
    SELECT count(*) AS listed, count(*) FILTER (WHERE k.live_ticker IS NULL) AS unmatched,
           count(*) FILTER (WHERE k.live_ticker <> k.ticker) AS other_ticker,
           count(*) FILTER (WHERE m.missed) AS missed, count(*) FILTER (WHERE m.missed AND k.items && $2::text[]) AS missed_veto,
           count(*) FILTER (WHERE m.missed AND k.items && $2::text[] AND k.ticker IN (SELECT ticker FROM ranked)) AS missed_veto_ranked
    FROM eight_k_filings k
    CROSS JOIN LATERAL (SELECT k.live_ticker IS NULL AND NOT EXISTS (SELECT 1 FROM seen WHERE a = k.accession) AS missed) m
    WHERE k.first_seen_at > NOW() - make_interval(days => $1)
"""


async def main(days: int) -> None:
    db = await get_timescale()
    print(f"Last {days} days")
    for r in await db.query(TEXT_SQL, days) or []:
        print(f"  text {r['text_status']:<11} {r['n']:>6}" + (f"   median {r['median_min']:.0f} min after filing" if r["median_min"] is not None else ""))
    r = (await db.query(MISSED_SQL, days, sorted(VETO_8K_ITEMS)))[0]
    print(f"  8-Ks of listed companies: {r['listed']}; name not matched: {r['unmatched']}; matched to another ticker: {r['other_ticker']}")
    print(f"  never reached events: {r['missed']}; with a veto item ({', '.join(sorted(VETO_8K_ITEMS))}): {r['missed_veto']}; "
          f"of those on a ranked stock: {r['missed_veto_ranked']}")


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 7))
