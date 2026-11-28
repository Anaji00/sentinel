"""
services/agents/universe_snapshot_job.py

Record-only: one dated copy a UTC day of the venue's asset list (stock or fund, shortable, easy to borrow, exchange) with each company's industry code,
in `universe_snapshot_daily`. Nothing reads it yet; a later backtest will, so that a past book is filtered only with what was known then.

The list is fetched fresh, never taken from the 14-day Redis cache, so a stale list is never filed under today. A short or failed fetch stores nothing and
is retried the next hour. It writes no Redis key and changes no filter, score, order or size.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime, timezone
from typing import Any, Dict, Optional

import aiohttp

from shared.utils import universe_snapshot as us
from shared.utils.asset_universe import compact, fetch_assets
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.universe_snapshot")

INTERVAL_SEC = 3600
START_DELAY_SEC = 480
_HAVE_SQL = "SELECT count(*) AS n FROM universe_snapshot_daily WHERE day = $1::date"
_SIC_SQL = "SELECT upper(ticker) AS ticker, sic FROM company_profile WHERE sic IS NOT NULL"
_INSERT_SQL = ("INSERT INTO universe_snapshot_daily (day, taken_at, symbols, counts, assets) VALUES ($1::date, $2, $3, $4::jsonb, $5::jsonb) "
               "ON CONFLICT (day) DO NOTHING")


def _headers() -> Optional[Dict[str, str]]:
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    return {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret} if key and secret else None


class UniverseSnapshotJob:
    def __init__(self, db: Any):
        self.db = db

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                logger.info("Universe snapshot: %s", await self.run_once())
            except Exception as exc:
                swallowed("agents.universe_snapshot.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _assets(self) -> list:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as session:
            return await fetch_assets(session, _headers(), "active")

    async def run_once(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        now = now or datetime.now(timezone.utc)
        day: date = now.date()
        try:
            have = await self.db.query_one(_HAVE_SQL, day)
            if have and int(have.get("n") or 0) >= 1:
                return {"recorded": 0, "failed": 0, "why": "already recorded", "day": day.isoformat()}
            assets = await self._assets()
            sic = {r["ticker"]: int(r["sic"]) for r in await self.db.query(_SIC_SQL) or []}
            built = await asyncio.to_thread(lambda: us.build_snapshot(compact(assets), sic))
            if built is None:
                dropped("agents.universe_snapshot.short_list", f"the asset list held {len(assets)} entries; nothing stored", logger)
                return {"recorded": 0, "failed": 1, "why": "asset list missing or short", "day": day.isoformat()}
            rows, counts = built
            await self.db.execute(_INSERT_SQL, day, now, counts["symbols"], counts, rows)      # dicts: the pool's jsonb codec encodes them
        except Exception as exc:
            swallowed("agents.universe_snapshot.run", exc, logger)
            return {"recorded": 0, "failed": 1, "day": day.isoformat()}
        return {"recorded": 1, "failed": 0, "day": day.isoformat(), **counts}


__all__ = ["UniverseSnapshotJob"]
