"""
services/agents/trader_service.py

The paper-account auto-trader in its own process (30 Nov 2026, review 4.2-6). It shared one event loop and 8 GB with the nightly
model and about thirty research jobs: a job that blocked the loop silenced the trader, and one that ran the container out of memory
would have killed it in the middle of a rebalance.

One trader at a time: a lease in Redis is taken before the trader starts and renewed while it runs. A second copy waits; a copy that
loses its lease stops.
"""
from __future__ import annotations

import asyncio
import logging
import os
import socket
import sys
import uuid
from typing import Any, Awaitable, Callable

from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.trader_service")

COMPONENT = "auto-trader"
LEADER_KEY = "sentinel:autotrade:leader"
LEASE_SEC = 90
RENEW_SEC = 20
HEARTBEAT_SEC = 30
HEARTBEAT_TTL_SEC = 900                       # the key outlives the watchdog's stale bar, so 'old' and 'gone' are told apart
# Both compare the holder first, in one step, so an expired lease that another process has taken is never extended or removed.
_RENEW_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('expire', KEYS[1], ARGV[2]) end return 0"
_RELEASE_LUA = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0"


class LeaseLost(RuntimeError):
    """Another process holds the trader's lease, or it could not be renewed in time."""


async def acquire(raw: Any, holder: str, wait: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
    """Returns once this process holds the lease."""
    waited = False
    while not await raw.set(LEADER_KEY, holder, nx=True, ex=LEASE_SEC):
        if not waited:
            logger.warning("Another auto-trader holds the lease; waiting for it.")
            waited = True
        await wait(RENEW_SEC)


async def keep(raw: Any, holder: str, wait: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
    """Renews the lease until it is gone, then raises LeaseLost. A renewal that cannot be made counts against the lease's own time."""
    missed = 0
    while True:
        await wait(RENEW_SEC)
        try:
            held = await raw.eval(_RENEW_LUA, 1, LEADER_KEY, holder, LEASE_SEC)
        except Exception as exc:
            swallowed("agents.trader_service.renew", exc, logger)
            missed += 1
            if missed * RENEW_SEC >= LEASE_SEC - RENEW_SEC:
                raise LeaseLost("the lease could not be renewed before it ran out") from exc
            continue
        if not held:
            raise LeaseLost("the lease belongs to another process or has expired")
        missed = 0


async def run_while_leading(raw: Any, holder: str, trade: Callable[[], Awaitable[None]],
                            wait: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
    """Runs `trade` only while the lease is held. Losing it cancels the trader and raises LeaseLost."""
    await acquire(raw, holder, wait)
    trading = asyncio.create_task(trade(), name="auto-trader")
    renewing = asyncio.create_task(keep(raw, holder, wait), name="auto-trader-lease")
    try:
        done, _ = await asyncio.wait({trading, renewing}, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()                       # raises what ended it
    finally:
        for task in (trading, renewing):
            task.cancel()
        await asyncio.gather(trading, renewing, return_exceptions=True)
        try:
            await raw.eval(_RELEASE_LUA, 1, LEADER_KEY, holder)
        except Exception as exc:
            swallowed("agents.trader_service.release", exc, logger)       # it expires by itself


async def main() -> None:
    from shared.db import get_redis, get_timescale
    from shared.utils.heartbeat import start_heartbeat_task
    from shared.utils.logging import setup_sentinel_logging
    from shared.utils.tasks import safe_create_task

    from services.agents.auto_trader import AutoTrader

    setup_sentinel_logging("auto_trader")
    db, redis = await get_timescale(), await get_redis()
    raw = getattr(redis, "raw", redis)
    safe_create_task(start_heartbeat_task(redis, COMPONENT, interval=HEARTBEAT_SEC, ttl=HEARTBEAT_TTL_SEC), name="auto-trader-beat")
    holder = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"

    async def trade() -> None:
        await AutoTrader(db, redis).run()
        # run() returns when trading is switched off. Exiting here would only restart the container over and over.
        while True:
            await asyncio.sleep(3600)

    try:
        await run_while_leading(raw, holder, trade)
    except LeaseLost as exc:
        dropped("agents.trader_service.lease_lost", f"the trader stopped: {exc}", logger)
        raise SystemExit(1)                     # the container restarts and waits for the lease


if __name__ == "__main__":
    if sys.argv[1:]:                            # `halt` or `halt --clear`; anything else is refused, never a second trader
        from services.agents.clear_halt import command

        raise SystemExit(command(sys.argv[1:]))
    from shared.utils.shutdown import run_service

    run_service(main())
