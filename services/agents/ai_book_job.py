"""
services/agents/ai_book_job.py

The AI book (reports/AI book rules - 1 Dec.md): once a session, record what a paper portfolio of the AI agents' own calls holds, and publish how it
has done beside the current picks and SPY. Record only: no orders, nothing sizes or trades on it, and it makes no model call.

The forward record is written for the latest session only, soon after its close, so it is what the book held at the time. Everything before the
first record is a replay and is published as one.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional

from shared.utils import ai_book as ab
from shared.utils import auto_trade as at
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY

logger = logging.getLogger("agent.ai_book")

INTERVAL_SEC = 3600
KIND = "ai_book"
REPORT_KEY = "sentinel:ai_book:report"
SETTLE = timedelta(hours=1)          # after the close, for the day's calls and bars to arrive
RECORD_WITHIN = timedelta(days=3)    # a session older than this is not written as if recorded at the time
B1_LEG = 0.5                         # the current picks at the AI book's own size

_CALLS_SQL = """
    SELECT agent_name, ticker, direction, horizon_hours, occurred_at FROM agent_predictions
    WHERE ticker IS NOT NULL AND lower(direction) IN ('long', 'short', 'up', 'down', 'bullish', 'bearish')
"""
_SESSIONS_SQL = "SELECT day FROM daily_bars WHERE ticker = 'SPY' AND close > 0 AND day >= $1::date ORDER BY day"
_CLOSES_SQL = "SELECT upper(ticker) AS ticker, day, close FROM daily_bars WHERE day >= $1::date AND close > 0 AND upper(ticker) = ANY($2::text[])"
_STORED_SQL = "SELECT day, payload FROM book_shadow_ledger WHERE kind = $1 ORDER BY day"
_INSERT_SQL = "INSERT INTO book_shadow_ledger (day, kind, payload) VALUES ($1::date, $2, $3::jsonb) ON CONFLICT (day, kind) DO NOTHING"


def _day(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def _loads(value: Any) -> Any:
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def block(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {"rows": rows, "net": ab.summarise(rows, "net"), "gross": ab.summarise(rows, "gross")}


class AiBookJob:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(420)
        while True:
            try:
                out = await self.run_once()
                if out.get("recorded"):
                    logger.info("AI book: recorded %s", out)
            except Exception as exc:
                swallowed("agents.ai_book.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _stocks(self) -> set:
        from shared.utils.asset_universe import load_asset_meta
        meta = await load_asset_meta(self.raw)
        return {t.upper() for t, m in meta.items() if m and m[0] == "stock"} - set(at.INDEX_FUNDS)

    async def run_once(self, now: Optional[datetime] = None, record: bool = True) -> Dict[str, Any]:
        """One pass: record the latest closed session if it is not on file, then publish the report. `record` False only reads."""
        now = now or datetime.now(timezone.utc)
        stocks = await self._stocks()
        if not stocks:
            dropped("agents.ai_book.no_stock_list", "no list of listed stocks; the AI book was not updated", logger)
            return {"recorded": None, "why": "no stock list"}
        calls = ab.parse_calls(await self.db.query(_CALLS_SQL) or [], stocks)
        if not calls:
            return {"recorded": None, "why": "no calls"}
        start = min(c.at for c in calls).date()
        sessions = [d for d in (_day(r["day"]) for r in await self.db.query(_SESSIONS_SQL, start) or []) if ab.close_of(d) + SETTLE <= now]
        if not sessions:
            return {"recorded": None, "why": "no closed session"}
        votes = ab.holdings(calls, sessions)
        books = [ab.weights(v) for v in votes]
        stored = {_day(r["day"]): _loads(r["payload"]) for r in await self.db.query(_STORED_SQL, KIND) or []}
        recorded = None
        latest = sessions[-1]
        if record and latest not in stored and now - ab.close_of(latest) <= RECORD_WITHIN:
            kept = _loads(await self.raw.get(AUTO_TRADE_BOOK_KEY)) if self.raw is not None else None
            b1 = at.target_weights(kept.get("long") or [], kept.get("short") or [], B1_LEG) if kept else {}
            if not b1:
                dropped("agents.ai_book.no_current_picks", "the current picks could not be read; the AI book is recorded without them", logger)
            payload = {"rules_version": ab.RULES_VERSION, "recorded_at": now.isoformat(), "votes": votes[-1], "weights": books[-1], "b1": b1,
                       "voters": sorted({c.voter for c in calls})}
            await self.db.execute(_INSERT_SQL, latest, KIND, payload)
            stored[latest] = payload
            recorded = latest.isoformat()
        report = await self._report(now, calls, sessions, votes, books, stored)
        if self.raw is not None:
            await self.raw.set(REPORT_KEY, json.dumps(report))
        return {"recorded": recorded, "sessions": len(sessions), "calls": len(calls), "names": len(books[-1]),
                "forward_days": len(report["forward"]["ai"]["rows"])}

    async def _report(self, now: datetime, calls: List[ab.Call], sessions: List[date], votes: List[Dict[str, int]],
                      books: List[Dict[str, float]], stored: Mapping[date, Mapping[str, Any]]) -> Dict[str, Any]:
        first = min(stored) if stored else None
        names = {"SPY"} | {t for b in books for t in b} | {t for p in stored.values() for k in ("weights", "b1") for t in (p.get(k) or {})}
        closes: Dict[date, Dict[str, float]] = {}
        for r in await self.db.query(_CLOSES_SQL, sessions[0], sorted(names)) or []:
            closes.setdefault(_day(r["day"]), {})[str(r["ticker"])] = float(r["close"])
        # Replay: up to the first record. Forward: from it, on the books as recorded; a session with no record holds nothing and says so.
        cut = sessions.index(first) if first in sessions else len(sessions) - 1
        replay = ab.series(sessions[:cut + 1], books[:cut + 1], closes)
        ahead = sessions[cut:] if first in sessions else []
        ai = ab.series(ahead, [stored.get(d, {}).get("weights") or {} for d in ahead], closes) if ahead else []
        b1 = ab.series(ahead, [stored.get(d, {}).get("b1") or {} for d in ahead], closes) if ahead else []
        last, today = votes[-1], books[-1]
        picks = [{"ticker": t, "votes": last[t], "weight": today[t]} for t in sorted(today, key=lambda t: (-abs(last[t]), t))]
        by_voter: Dict[str, int] = {}
        for c in calls:
            by_voter[c.voter] = by_voter.get(c.voter, 0) + 1
        return {"generated_at": now.isoformat(), "rules_version": ab.RULES_VERSION, "judge_after": ab.JUDGE_AFTER_SESSIONS,
                "calls_used": len(calls), "voters": by_voter, "first_record": first.isoformat() if first else None,
                "missed_sessions": [d.isoformat() for d in ahead[:-1] if d not in stored], "replay": block(replay),
                "forward": {"ai": block(ai), "current_picks": block(b1)},
                "holds": {"formed": sessions[-1].isoformat(), "long": [p for p in picks if p["weight"] > 0],
                          "short": [p for p in picks if p["weight"] < 0]}}


__all__ = ["AiBookJob", "KIND", "REPORT_KEY"]
