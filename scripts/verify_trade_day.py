"""Read-only check of one trade day after the run record and shortfall shadow went live. Run inside a service container after 15:00 UTC on a trading day:

    MSYS_NO_PATHCONV=1 docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python scripts/verify_trade_day.py [YYYY-MM-DD] [--radar-nothing-lines N]

The radar log lives on the host, not in the container: count it there and pass the number in
(docker logs sentinel-radar 2>&1 | grep -c 'produced nothing'). Without it the script flags that the check was skipped. The checks themselves are
shared/utils/trade_day_check.py. Writes nothing."""

import argparse
import asyncio
import json
from datetime import datetime
from zoneinfo import ZoneInfo

from services.agents.auto_trader import PORTFOLIO, RUN_RECORD_KEY, SHORTFALL_SHADOW_KEY
from shared.db import get_redis, get_timescale
from shared.utils.trade_day_check import evaluate

_ORDERS_SQL = "SELECT status, fill_status, count(*) AS n, count(DISTINCT client_order_id) AS distinct_ids FROM auto_trade_orders WHERE portfolio = $1 AND day = $2::date GROUP BY 1, 2"
_COUNTER_FIELD = "c|collector_rejected_reason:collector-filings:424b2_low_value"


def _text(x):
    return x.decode() if isinstance(x, bytes) else x


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("day", nargs="?", default=datetime.now(ZoneInfo("America/New_York")).date().isoformat())
    ap.add_argument("--radar-nothing-lines", type=int, default=None)
    args = ap.parse_args()
    raw = (await get_redis()).raw

    run = {_text(k): _text(v) for k, v in (await raw.hgetall(RUN_RECORD_KEY.format(portfolio=PORTFOLIO, day=args.day))).items()}
    blob = await raw.get(SHORTFALL_SHADOW_KEY.format(portfolio=PORTFOLIO, day=args.day))
    shadow = json.loads(_text(blob)) if blob else None
    from datetime import date
    orders = [dict(r) for r in await (await get_timescale()).query(_ORDERS_SQL, PORTFOLIO, date.fromisoformat(args.day)) or []]
    counter = await raw.hget("sentinel:metrics:collector-filings", _COUNTER_FIELD)
    lines, flags = evaluate(args.day, run or None, shadow, orders, int(float(_text(counter))) if counter is not None else 0, args.radar_nothing_lines)
    print("\n".join(lines))
    print("\nFLAGS" if flags else "\nno flags")
    for f in flags:
        print(" -", f)


asyncio.run(main())
