"""Fills auto_trade_equity.spy_at_equity for rows written before the trader recorded it. Run once with --apply on 4 Dec 2026 with the
owner's yes: 21 rows filled, 2026-11-19 left empty. Prints only, unless --apply is given. Each row's time is taken as the first order of that day's last run (orders more than
30 minutes apart are separate runs); the value is the close of SPY's last stored minute bar in the 30 minutes up to it. A day with no
order or no bar stays NULL and is listed. An approximation: the account was read shortly before that order."""

import asyncio
import pathlib
import sys
from datetime import date, datetime, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from shared.db import get_timescale  # noqa: E402

RUN_GAP = timedelta(minutes=30)
ROWS_SQL = "SELECT day, portfolio FROM auto_trade_equity WHERE spy_at_equity IS NULL ORDER BY day"
ORDERS_SQL = "SELECT submitted_at FROM auto_trade_orders WHERE portfolio = $1 AND day = $2 ORDER BY submitted_at"
BAR_SQL = """SELECT close FROM tradfi_bars WHERE ticker = 'SPY' AND close > 0 AND time <= $1::timestamptz
    AND time > $1::timestamptz - interval '30 minutes' ORDER BY time DESC LIMIT 1"""
UPDATE_SQL = "UPDATE auto_trade_equity SET spy_at_equity = $3 WHERE day = $1 AND portfolio = $2 AND spy_at_equity IS NULL"


def last_run_start(times):
    start = None
    for k, t in enumerate(times):
        if k == 0 or t - times[k - 1] > RUN_GAP:
            start = t
    return start


async def main(apply: bool) -> None:
    db = await get_timescale()
    found, missing = 0, []
    for r in await db.query(ROWS_SQL) or []:
        day = date.fromisoformat(str(r["day"])[:10])
        # The database layer hands times back as text.
        sent = [datetime.fromisoformat(str(o["submitted_at"])) for o in await db.query(ORDERS_SQL, r["portfolio"], day) or []]
        when = last_run_start(sent)
        bar = await db.query_one(BAR_SQL, when) if when else None
        if not bar:
            missing.append(str(day))
            continue
        found += 1
        print(day, r["portfolio"], when, float(bar["close"]))
        if apply:
            await db.execute(UPDATE_SQL, day, r["portfolio"], float(bar["close"]))
    print(("written" if apply else "would write"), found, "| left empty:", len(missing), missing)


if __name__ == "__main__":
    asyncio.run(main("--apply" in sys.argv[1:]))
