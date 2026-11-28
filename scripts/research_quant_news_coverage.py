"""Read-only coverage count for the stored LLM news scores. It reads no prices and no returns, so it cannot show whether the scores predict anything.
Per New York scoring date: rows, tickers, non-zero rows, stale-tagged rows; and the lag from the headline's own time to the time it was scored.
Run: MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/research_quant_news_coverage.py
"""
import asyncio
import sys

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402


async def main() -> None:
    db = await get_timescale()
    cols = await db.query("SELECT column_name FROM information_schema.columns WHERE table_name = 'stock_news_llm' ORDER BY ordinal_position")
    names = [c["column_name"] for c in cols or []]
    print(names)
    r = await db.query("""SELECT count(*) n, count(DISTINCT news_id) news, count(DISTINCT ticker) tickers, min(created_at) first, max(created_at) last,
        count(*) FILTER (WHERE score <> 0) nonzero, count(*) FILTER (WHERE model LIKE '%#stale') stale FROM stock_news_llm""")
    print(dict(r[0]))
    for x in await db.query("""SELECT (created_at AT TIME ZONE 'America/New_York')::date AS d, count(*) n, count(DISTINCT ticker) tk,
        count(*) FILTER (WHERE score <> 0 AND model NOT LIKE '%#stale') nz FROM stock_news_llm GROUP BY 1 ORDER BY 1 DESC LIMIT 12""") or []:
        print(dict(x))


asyncio.run(main())
