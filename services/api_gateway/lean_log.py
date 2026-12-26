"""Stores the stock page's lean once per session for the most traded stocks, and grades it on what followed (shared/utils/lean_record.py).

A fixed list, not page views: people open the stocks that have just moved, and a record of those would grade the readers. The lean is asked for through the
page's own route, so what is graded is what a reader saw. Stored data only, no model call; no alert, score or trade reads the table.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from services.api_gateway.routes.intel_hub import get_stock_signals
from shared.utils.equities import is_valid_primary_equity
from shared.utils.lean_record import READ_HELD, compare, grade_row, reading, version_now, version_on_trial
from shared.utils.money import FUND_SIC
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("api_gateway.lean_log")

START_DELAY_SEC = 120.0
CHECK_SEC = 900.0               # longer than the route's 600 s stale copy: a session is recorded on the check after the one that first saw it
STOCKS = 150
NAME_TIMEOUT_SEC = 25.0
PAUSE_SEC = 1.0
MAX_PASSES = 3                  # over one session's list, for the names that failed
MAX_BASE_AGE_DAYS = 6           # older prices mean the feed is down, not that nothing happened
GRADE_BACK_DAYS = 75

_BASE_SQL = "SELECT max(day) AS day FROM daily_bars WHERE ticker = 'SPY'"
_NAMES_SQL = """
    SELECT b.ticker FROM daily_bars b JOIN company_profile p ON p.ticker = b.ticker
    WHERE b.day = $1::date AND b.close > 0 AND b.volume > 0 AND p.sic > 0 AND NOT p.sic = ANY($2::int[])
    ORDER BY b.close * b.volume DESC LIMIT $3
"""
_HAVE_SQL = "SELECT ticker FROM stock_lean_log WHERE base_day = $1::date AND version = $2"
_INSERT_SQL = """
    INSERT INTO stock_lean_log (base_day, ticker, version, score, direction, drivers) VALUES ($1::date, $2, $3, $4, $5, $6::jsonb)
    ON CONFLICT DO NOTHING
"""
_PENDING_SQL = """
    SELECT base_day, ticker, version, recorded_at, graded_held FROM stock_lean_log
    WHERE graded_held < 20 AND recorded_at > NOW() - make_interval(days => $1)
"""
_CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY day"
_GRADE_SQL = """
    UPDATE stock_lean_log SET entry_day = $4::date, excess_1 = coalesce($5, excess_1), excess_5 = coalesce($6, excess_5),
        excess_20 = coalesce($7, excess_20), graded_held = $8
    WHERE base_day = $1::date AND ticker = $2 AND version = $3
"""
# A restart can store two sessions' leans on one day; the first stands.
_READ_SQL = """
    SELECT DISTINCT ON (entry_day, ticker) entry_day, direction, excess_5 AS excess FROM stock_lean_log
    WHERE version = $1 AND graded_held >= $2 ORDER BY entry_day, ticker, recorded_at
"""
_BOTH_SQL = """
    SELECT DISTINCT ON (h.entry_day, h.ticker) h.entry_day, h.direction AS hand_set, m.direction AS measured, h.excess_5 AS excess
    FROM stock_lean_log h JOIN stock_lean_log m ON m.base_day = h.base_day AND m.ticker = h.ticker AND m.entry_day = h.entry_day
    WHERE h.version = $1 AND m.version = $2 AND h.graded_held >= $3 AND m.graded_held >= $3 ORDER BY h.entry_day, h.ticker, h.recorded_at
"""
_STORED_SQL = "SELECT count(DISTINCT base_day) AS days, max(base_day) AS latest FROM stock_lean_log WHERE version = $1"


def _day(value: Any) -> date:
    return value if isinstance(value, date) and not isinstance(value, datetime) else date.fromisoformat(str(value)[:10])


def _at(value: Any) -> datetime:
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


async def base_day(db: Any) -> Optional[date]:
    """The last session with prices, or None when the prices are too old to say anything about now."""
    rows = await db.query(_BASE_SQL)
    if not rows or not rows[0]["day"]:
        return None
    day = _day(rows[0]["day"])
    return day if (datetime.now(timezone.utc).date() - day).days <= MAX_BASE_AGE_DAYS else None


async def record_once(db: Any, redis: Any, day: date) -> Dict[str, int]:
    """Stores the lean of each stock on `day`'s list that is not stored yet."""
    have = {r["ticker"] for r in await db.query(_HAVE_SQL, day, version_now()) or []}
    listed = [r["ticker"] for r in await db.query(_NAMES_SQL, day, sorted(FUND_SIC), STOCKS) or []]
    todo = [t for t in listed if t not in have and is_valid_primary_equity(t)]
    out = {"stored": 0, "failed": 0}
    for ticker in todo:
        try:
            page = await asyncio.wait_for(get_stock_signals(ticker, db=db, redis=redis, _user=None), NAME_TIMEOUT_SEC)
            if (page.get("trend_regime") or {}).get("regime") in (None, "insufficient_history"):
                # One of the most traded stocks has prices. Without them the read failed, and "neutral" would be a gap stored as a view.
                raise ValueError("no price history came back")
            if (page.get("physical_disruption") or {}).get("straits_read") is False:
                raise ValueError("the straits' traffic levels were not read")
            lean, other = page["conviction"], page.get("lean_on_trial")      # a page cached before the second set of votes existed has none
            if other:
                await db.execute(_INSERT_SQL, day, ticker, version_on_trial(), float(other["conviction_score"]), str(other["direction"]),
                                 list(other.get("drivers") or []))
            await db.execute(_INSERT_SQL, day, ticker, version_now(), float(lean["conviction_score"]), str(lean["direction"]),
                             list(lean.get("drivers") or []))
            out["stored"] += 1
        except Exception as exc:
            out["failed"] += 1
            swallowed("api_gateway.lean_log.name", exc, logger, detail=ticker)
        await asyncio.sleep(PAUSE_SEC)
    return out


async def grade_pending(db: Any) -> int:
    """Settles every stored lean whose closes have arrived; returns how many rows moved."""
    rows = await db.query(_PENDING_SQL, GRADE_BACK_DAYS) or []
    if not rows:
        return 0
    since = min(_day(r["base_day"]) for r in rows)
    closes: Dict[str, Dict[date, float]] = defaultdict(dict)
    for c in await db.query(_CLOSES_SQL, sorted({r["ticker"] for r in rows} | {"SPY"}), since) or []:
        closes[c["ticker"]][_day(c["day"])] = float(c["close"])
    spy = closes["SPY"]
    sessions = sorted(spy)
    updates: List[tuple] = []
    for r in rows:
        settled = grade_row(_at(r["recorded_at"]), int(r["graded_held"]), sessions, closes.get(r["ticker"], {}), spy)
        if settled:
            entry, excess, held = settled
            updates.append((_day(r["base_day"]), r["ticker"], r["version"], entry, excess.get(1), excess.get(5), excess.get(20), held))
    if updates:
        await db.execute_many(_GRADE_SQL, updates)
    return len(updates)


async def lean_record(db: Any) -> Dict[str, Any]:
    """What the stock page may say about its own lean."""
    stored = (await db.query(_STORED_SQL, version_now()) or [{}])[0]
    rows = await db.query(_READ_SQL, version_now(), READ_HELD) or []
    both = await db.query(_BOTH_SQL, *sorted((version_now(), version_on_trial())), READ_HELD) or []
    return {**reading(rows), "votes_compared": compare(both), "days_stored": int(stored.get("days") or 0), "latest": stored.get("latest"), "stocks": STOCKS}


class LeanLog:
    """The loop's memory: which session it saw last, and how often it has gone over its list."""

    def __init__(self, db: Any, redis: Any):
        self._db, self._redis = db, redis
        self._seen: Optional[date] = None
        self._passes = 0

    async def check(self) -> None:
        graded = await grade_pending(self._db)
        if graded:
            logger.info("Stock page leans graded: %d", graded)
        day = await base_day(self._db)
        if day is None:
            return
        if day != self._seen:
            self._seen, self._passes = day, 0
            return
        if self._passes >= MAX_PASSES:
            return
        self._passes += 1
        out = await record_once(self._db, self._redis, day)
        if any(out.values()):
            logger.info("Stock page leans for %s: %s", day, out)
        if not out["failed"]:
            self._passes = MAX_PASSES
        elif self._passes == MAX_PASSES:
            dropped("api_gateway.lean_log.gave_up", f"{out['failed']} stocks have no stored lean for {day}", logger)


async def lean_loop(db: Any, redis: Any) -> None:
    await asyncio.sleep(START_DELAY_SEC)
    log = LeanLog(db, redis)
    while True:
        try:
            await log.check()
        except Exception as exc:
            swallowed("api_gateway.lean_log.check", exc, logger)
        await asyncio.sleep(CHECK_SEC)


__all__ = ["LeanLog", "base_day", "grade_pending", "lean_loop", "lean_record", "record_once"]
