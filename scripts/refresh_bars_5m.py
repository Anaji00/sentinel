"""Refresh the 5-minute continuous aggregate for a window after bars were backfilled (swe-review R2, 22 Nov 2026). The built-in policy covers only the last day.
    docker exec -i -w /app sentinel-api_gateway python - 2026-08-01 2026-09-01 < scripts/refresh_bars_5m.py
Runs one day at a time (a month at once is what pushed the database toward its memory limit), outside a transaction as the call requires, and prints each day."""
import asyncio
import sys
from datetime import date, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402


async def main(start: date, end: date) -> None:
    db = await get_timescale()
    day = start
    while day < end:
        nxt = day + timedelta(days=1)
        await db.execute_without_transaction(f"CALL refresh_continuous_aggregate('tradfi_bars_5m', '{day}', '{nxt}')")
        print("refreshed", day, flush=True)
        day = nxt


asyncio.run(main(date.fromisoformat(sys.argv[1]), date.fromisoformat(sys.argv[2])))
