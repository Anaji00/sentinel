"""Shows what stops the paper auto-trader, and with --clear ends the trader's own halt.

    docker exec sentinel-auto-trader python -m services.agents.trader_service halt
    docker exec sentinel-auto-trader python -m services.agents.trader_service halt --clear

A halt is kept in three places: Redis, a file on the trader's own volume, and the running process. --clear records the time in Redis and deletes
the Redis key; the trader drops its file and its own copy when it next looks, up to five minutes later. The master kill switch and AUTO_TRADE_HALT
are shown and never changed here. A drawdown halt comes back at the next check while the account is still that far below its peak.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, List, Sequence

from services.agents import auto_trader as tr
from shared.utils.feature_flags import master_stop

SETTLE_SEC = 2.0


async def stops(raw: Any, portfolio: str = tr.PORTFOLIO) -> List[str]:
    """Every stop that can be seen from here, in words. Reads only."""
    out: List[str] = []
    if (os.getenv("AUTO_TRADE_HALT") or "").strip().lower() in ("1", "true", "yes", "on"):
        out.append("AUTO_TRADE_HALT is set in .env")
    if master := await master_stop(raw):
        out.append(master)
    if v := await raw.get(tr.HALT_KEY.format(portfolio=portfolio)):
        out.append(f"the trader's own halt: {v.decode() if isinstance(v, bytes) else v}")
    name = (os.getenv("AUTO_TRADE_HALT_LATCH_PATH") or "").strip()
    written = tr.latch_written_at(Path(name)) if name else None
    if written is not None:
        cleared = await raw.get(tr.HALT_CLEARED_KEY.format(portfolio=portfolio))
        cleared_at = tr.utc_stamp(cleared.decode() if isinstance(cleared, bytes) else str(cleared)) if cleared else None
        if cleared_at is None or written > cleared_at:
            try:
                why = str(json.loads(Path(name).read_text(encoding="utf-8"))["reason"])
            except (OSError, ValueError, KeyError, TypeError):
                why = "the file cannot be read"
            out.append(f"the halt file: {why}")
    return out


async def clear(raw: Any, portfolio: str = tr.PORTFOLIO) -> None:
    """Ends the trader's own halt. The time goes in first: a trader that looks in between must not put the deleted key back."""
    await raw.set(tr.HALT_CLEARED_KEY.format(portfolio=portfolio), datetime.now(timezone.utc).isoformat())
    await raw.delete(tr.HALT_KEY.format(portfolio=portfolio))


async def main(end: bool) -> int:
    from shared.db import get_redis
    raw = (await get_redis()).raw
    if end:
        await clear(raw)
        await asyncio.sleep(SETTLE_SEC)
    left = await stops(raw)
    if end:
        print("The trader's own halt is cleared." if not any("own halt" in s or "halt file" in s for s in left) else "The halt is back or new:")
    for s in left:
        print("stopped by", s)
    if not left:
        print("Nothing stops the trader.")
    return 1 if left else 0


def command(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="trader_service", description="Show or clear what stops the paper auto-trader.")
    parser.add_argument("what", choices=["halt"])
    parser.add_argument("--clear", action="store_true", help="end the trader's own halt")
    return asyncio.run(main(parser.parse_args(argv).clear))
