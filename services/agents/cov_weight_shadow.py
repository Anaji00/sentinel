"""
services/agents/cov_weight_shadow.py

Record-only daily row 'cov_weights' in `book_shadow_ledger`: the covariance-aware within-leg weights beside the equal weights of the stored B1 book
(shared/utils/cov_weight_shadow.py), keyed by the last completed session. The trader does not read it; no order, size, cap, kill switch or execution is
touched. A failed read or write is counted with swallowed() and never reported as recorded.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from services.agents.shadow_ledger import BOOK_KEY, _loads, last_session
from shared.utils import cov_weight_shadow as cw
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agent.cov_weight_shadow")

KIND = "cov_weights"
INTERVAL_SEC = 3600
START_DELAY_SEC = 420
_COUNT_SQL = "SELECT count(*) AS n FROM book_shadow_ledger WHERE day = $1::date AND kind = $2"
_INSERT_SQL = "INSERT INTO book_shadow_ledger (day, kind, payload) VALUES ($1::date, $2, $3::jsonb) ON CONFLICT (day, kind) DO NOTHING"
_CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day <= $2::date AND day > $2::date - 230 ORDER BY ticker, day"


class CovWeightShadow:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                logger.info("Covariance weight shadow: %s", await self.run_once())
            except Exception as exc:
                swallowed("agents.cov_weight_shadow.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def run_once(self, today: Optional[date] = None) -> Dict[str, Any]:
        try:
            stored = _loads(await self.raw.get(BOOK_KEY)) if self.raw is not None else None
            if not stored or not (stored.get("long") and stored.get("short")):
                return {"recorded": 0, "failed": 0, "why": "no stored book"}
            day = await last_session(self.db, today or datetime.now(timezone.utc).date())
            if day is None:
                return {"recorded": 0, "failed": 1, "why": "no completed session"}
            done = await self.db.query_one(_COUNT_SQL, day, KIND)
            if done and int(done.get("n") or 0) >= 1:
                return {"recorded": 0, "failed": 0, "why": "already recorded", "day": day.isoformat()}
            names = sorted({str(t).upper() for t in list(stored["long"]) + list(stored["short"])})
            closes: Dict[str, List[Any]] = defaultdict(list)
            for r in await self.db.query(_CLOSES_SQL, names, day) or []:
                closes[r["ticker"]].append((r["day"], float(r["close"])))
            payload = await asyncio.to_thread(cw.build_record, day, stored["long"], stored["short"], dict(closes))
            if payload is None:
                return {"recorded": 0, "failed": 0, "why": "too little history", "day": day.isoformat()}
            payload["rebalanced_on"] = stored.get("rebalanced_on")
            await self.db.execute(_INSERT_SQL, day, KIND, payload)                  # a dict: the pool's jsonb codec encodes it
        except Exception as exc:
            swallowed("agents.cov_weight_shadow.run", exc, logger)
            return {"recorded": 0, "failed": 1}
        return {"recorded": 1, "failed": 0, "day": day.isoformat(), "eligible": payload["eligible"], "half_l1": payload["half_l1_distance"]}


__all__: List[str] = ["CovWeightShadow"]
