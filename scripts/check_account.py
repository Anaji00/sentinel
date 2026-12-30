"""Read only: what the practice account holds, today's trader run, and whether a stop has fired. Changes nothing.

scripts/ is not mounted in the containers, so pipe it in (PowerShell, from the project folder):
    Get-Content scripts\\check_account.py -Raw | docker exec -i -w /app sentinel-auto-trader python -
"""
import asyncio
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, "/app")
from services.agents import auto_trader as tr  # noqa: E402
from services.agents.clear_halt import stops  # noqa: E402
from shared.broker.alpaca import AlpacaBroker  # noqa: E402
from shared.db import get_redis  # noqa: E402


async def main() -> None:
    raw = (await get_redis()).raw
    broker = AlpacaBroker(paper=True)
    account = await broker.get_account()
    positions = await broker.get_positions()
    longs = sum(p.market_value for p in positions if p.market_value > 0)
    shorts = -sum(p.market_value for p in positions if p.market_value < 0)
    value = float(account.portfolio_value)
    day = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    print("value $%.0f | bought $%.0f (%.0f%%) | bet against $%.0f (%.0f%%) | positions %d" % (
        value, longs, longs / value * 100, shorts, shorts / value * 100, len(positions)))
    print("open orders:", len(await broker.list_open_orders()))
    record = await raw.hgetall(tr.RUN_RECORD_KEY.format(portfolio=tr.PORTFOLIO, day=day))
    print("trader's record for %s:" % day, record or "nothing yet")
    print("stop:", "; ".join(await stops(raw)) or "none active")


asyncio.run(main())
