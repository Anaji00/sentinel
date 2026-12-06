"""Read-only. Grades the registered connected-company catch-up test (reports/Connected company catch-up pre-registration - 5 Dec.md).
Prints counts only until 60 sessions exist.
Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/connected_catchup_test.py
Reads the frozen link file and the daily bars of the companies in it, 100 at a time."""
import asyncio
import csv
import hashlib
import json
import sys
from datetime import date, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import connected_catchup as cc  # noqa: E402

LINKS = "/app/shared/data/connected_links_2026_12_05.csv"
SHA256 = "59198355a546e05bdf06de5ab94ff77278cefdb8bfe4aeccc049711e8fb055ec"
_UNIVERSE = """
    SELECT b.ticker FROM daily_bars b JOIN company_profile c ON c.ticker = b.ticker
    WHERE b.day = (SELECT max(day) FROM daily_bars WHERE ticker = 'SPY' AND day < $1::date) AND b.close * b.volume > 2e8 AND b.ticker ~ '^[A-Z]{1,5}$'
    ORDER BY b.close * b.volume DESC LIMIT 800
"""
_BARS = "SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND open > 0 AND close > 0"


def _day(x: object) -> date:
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


async def main() -> None:
    raw = open(LINKS, "rb").read()
    if hashlib.sha256(raw.replace(b"\r\n", b"\n")).hexdigest() != SHA256:
        print("the frozen link file has changed: not judged")
        return
    links = cc.neighbours(csv.DictReader(raw.decode().splitlines()))
    db = await get_timescale()
    universe = {r["ticker"] for r in await db.query(_UNIVERSE, cc.FIRST_SESSION) or []}        # fixed at the last session before the sample
    tickers = sorted(universe | {cc.BENCH})
    since = cc.FIRST_SESSION - timedelta(days=420)
    bars: dict = {}
    for i in range(0, len(tickers), 100):
        for r in await db.query(_BARS, tickers[i:i + 100], since) or []:
            bars.setdefault(r["ticker"], {})[_day(r["day"])] = (float(r["open"]), float(r["close"]))
    if cc.BENCH not in bars:
        print("no SPY bars: nothing graded")
        return
    days = sorted(bars[cc.BENCH])
    daily: dict = {h: [] for h in cc.HORIZONS}
    for i, d in enumerate(days):
        if d < cc.FIRST_SESSION:
            continue
        for h in cc.HORIZONS:
            if i + h < len(days):
                got = await asyncio.to_thread(cc.session_units, bars, days, links, i, h)
                if got:
                    daily[h].append((d, sum(v for _, v in got) / len(got), len(got)))
    judged = cc.verdict(daily[1])
    if judged["sessions"] >= cc.SESSIONS:
        five = [v for d, v, _ in sorted(daily[5])[:cc.SESSIONS]]
        judged["five_session_mean_reported_only"] = round(sum(five) / len(five), 5) if five else None
    print(json.dumps({"companies": len(universe), **judged}, indent=2))


asyncio.run(main())
