"""
services/agents/shock_ledger_job.py

Record-only daily row 'shock_catch_up' in `book_shadow_ledger`: the multi-hop shock-diffusion catch-up signals
(shared/utils/shock_diffusion.py over peer_of and customer_link links) as they would have stood that day, with every path's provenance
(requested 21 Nov 2026, quant-upgrade hand-off; defaults in shared/utils/shock_ledger.py). Nothing is emitted: no Kafka message, no alert, no
trader or scorer reads it. Neo4j is read only. A failed read or write is counted with swallowed() and never reported as recorded.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from services.agents.shadow_ledger import last_session
from shared.utils import commodity_links as cmd
from shared.utils import shock_ledger as sl
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agent.shock_ledger")

KIND = "shock_catch_up"
INTERVAL_SEC = 3600
START_DELAY_SEC = 300
_COUNT_SQL = "SELECT count(*) AS n FROM book_shadow_ledger WHERE day = $1::date AND kind = $2"
_INSERT_SQL = "INSERT INTO book_shadow_ledger (day, kind, payload) VALUES ($1::date, $2, $3::jsonb) ON CONFLICT (day, kind) DO NOTHING"
_PEERS_CYPHER = ("MATCH (a:Company)-[r:PEER_OF]->(b:Company) WHERE r.coefficient IS NOT NULL "
                 "RETURN coalesce(a.id, a.name) AS src, coalesce(b.id, b.name) AS dst, r.coefficient AS rho, r.window AS window")
_CUSTOMERS_SQL = "SELECT supplier, customer_ticker, pct, filed FROM customer_links WHERE customer_ticker IS NOT NULL AND filed <= $1::date"
_SERIES_SQL = "SELECT series, day, value FROM commodity_prices WHERE day <= $1::date AND day > $1::date - 150 AND value > 0 ORDER BY series, day"
_CLOSES_SQL = ("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day <= $2::date AND day > $2::date - 150 "
               "ORDER BY ticker, day")


class ShockLedgerJob:
    def __init__(self, db: Any, redis: Any = None, neo: Any = None):
        self.db, self.neo = db, neo

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                logger.info("Shock ledger: %s", await self.run_once())
            except Exception as exc:
                swallowed("agents.shock_ledger.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _neo(self) -> Any:
        if self.neo is None:
            from shared.db import get_neo4j
            self.neo = await get_neo4j()
        return self.neo

    async def _inputs(self, day: date) -> Optional[Dict[str, Any]]:
        try:
            peer_rows = [(str(r["src"]), str(r["dst"]), float(r["rho"]), str(r.get("window") or "")) for r in await (await self._neo()).query(_PEERS_CYPHER)
                         if r.get("src") and r.get("dst") and r.get("rho") is not None]
            customers: Dict[str, List[Any]] = defaultdict(list)
            for r in await self.db.query(_CUSTOMERS_SQL, day) or []:
                customers[r["supplier"]].append((r["filed"], str(r["customer_ticker"]), float(r["pct"]) if r["pct"] is not None else 0.0))
            series: Dict[str, List[Any]] = defaultdict(list)
            for r in await self.db.query(_SERIES_SQL, day) or []:
                series[str(r["series"])].append((r["day"], float(r["value"])))
            names = sorted({t for e in peer_rows for t in e[:2]} | set(customers) | {c[1] for v in customers.values() for c in v}
                           | set(cmd.linked_tickers()))
            closes: Dict[str, List[Any]] = defaultdict(list)
            for r in await self.db.query(_CLOSES_SQL, names, day) or []:
                closes[r["ticker"]].append((r["day"], float(r["close"])))
            return {"peer_rows": peer_rows, "customer_rows": dict(customers), "closes": dict(closes), "series": dict(series)}
        except Exception as exc:
            swallowed("agents.shock_ledger.inputs", exc, logger)
            return None

    async def run_once(self, today: Optional[date] = None) -> Dict[str, Any]:
        try:
            day = await last_session(self.db, today or datetime.now(timezone.utc).date())   # keyed by the last completed session, not the UTC date
        except Exception as exc:
            swallowed("agents.shock_ledger.session", exc, logger)
            return {"recorded": 0, "failed": 1, "why": "session unreadable"}
        if day is None:
            return {"recorded": 0, "failed": 1, "why": "no completed session"}
        try:
            done = await self.db.query_one(_COUNT_SQL, day, KIND)
        except Exception as exc:
            swallowed("agents.shock_ledger.count", exc, logger)
            return {"recorded": 0, "failed": 1, "day": day.isoformat()}
        if done and int(done.get("n") or 0) >= 1:
            return {"recorded": 0, "failed": 0, "why": "already recorded", "day": day.isoformat()}
        inputs = await self._inputs(day)
        if inputs is None:
            return {"recorded": 0, "failed": 1, "day": day.isoformat()}
        payload = await asyncio.to_thread(sl.build_payload, day, inputs["peer_rows"], inputs["customer_rows"], inputs["closes"],
                                          inputs.get("series") or {})
        try:
            await self.db.execute(_INSERT_SQL, day, KIND, payload)                      # a dict: the pool's jsonb codec encodes it
        except Exception as exc:
            swallowed("agents.shock_ledger.write", exc, logger, detail=KIND)
            return {"recorded": 0, "failed": 1, "day": day.isoformat()}
        return {"recorded": 1, "failed": 0, "day": day.isoformat(), "shocked": payload["shocked_total"], "signals": payload["signals_total"], "skipped_stale": payload["skipped_stale"]}


__all__: List[str] = ["ShockLedgerJob"]
