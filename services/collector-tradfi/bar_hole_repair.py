"""Repair a session the host slept through, for every name that traded on a good recent session (K1, 27 Nov 2026). On 24 and 25 Nov only 424 and
430 of about 1,900 names had minute bars, because the start-up and signal backfills cover a few hundred; the rest needed a manual run.

What it asks of the database and the vendor, at most: one holed day a pass, MAX_NAMES_PER_PASS (2,500) names in batches of BATCH (150) through
backfill_bars with PAUSE_SEC between them. A full day is about 0.75 million rows of upserts and some 90 requests (the manual 26 Nov run wrote 1.47
million rows for two days with database memory at 1.13 to 1.24 of 1.5 GiB). Passes are CHECK_EVERY_SEC (6 h) apart, none runs during the regular
session, any batch error ends the pass (an overloaded vendor is not asked again), and a day is given up after MAX_ATTEMPTS passes. The check
itself reads one hour of bars a day. The aggregates are refreshed by backfill_bars's own bounded drain."""
import asyncio
import logging
from datetime import date, datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

from shared.utils import bar_holes as bh
from shared.utils.market_session import Session, current_session
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.tradfi.bar_holes")

LOOKBACK_SESSIONS = 5
BATCH = 150
PAUSE_SEC = 8.0
MAX_NAMES_PER_PASS = 2500
MAX_ATTEMPTS = 2
FIRST_DELAY_SEC = 30 * 60        # after the start-up and first signal backfills
CHECK_EVERY_SEC = 6 * 3600
_COVERAGE_SQL = "SELECT count(DISTINCT ticker) AS n FROM tradfi_bars WHERE time >= $1 AND time < $2"
_MISSING_SQL = """
    SELECT DISTINCT ticker FROM tradfi_bars WHERE time >= $1 AND time < $2 AND source = 'alpaca_sip'
    EXCEPT SELECT DISTINCT ticker FROM tradfi_bars WHERE time >= $3 AND time < $4
"""


def _attempts_key(day: date) -> str:
    return f"sentinel:bars:hole_attempts:{day.isoformat()}"


async def repair_once(db: Any, raw: Any, backfill: Callable[..., Awaitable[Dict[str, Any]]], now: Optional[datetime] = None,
                      sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep) -> Dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    if current_session(now) == Session.REGULAR:
        return {"skipped": "regular_session"}
    coverage: Dict[date, int] = {}
    for day in bh.recent_sessions(now, LOOKBACK_SESSIONS):
        row = await db.query_one(_COVERAGE_SQL, *bh.probe_window(day))
        coverage[day] = int((row or {}).get("n") or 0)
    holes = bh.find_holes(coverage)
    ref = bh.reference_day(coverage)
    day: Optional[date] = None
    for candidate in holes:                                     # oldest first; a parked day is passed over
        if int(await raw.get(_attempts_key(candidate)) or 0) < MAX_ATTEMPTS:
            day = candidate
            break
    if day is None or ref is None:
        return {"skipped": "no_hole" if not holes else "parked", "holes": holes}
    await raw.incr(_attempts_key(day))
    await raw.expire(_attempts_key(day), 30 * 86400)
    names: List[str] = sorted(str(r["ticker"]) for r in await db.query(_MISSING_SQL, *bh.probe_window(ref), *bh.probe_window(day)) or [])
    names = names[:MAX_NAMES_PER_PASS]
    start, end = bh.session_window(day)
    logger.warning("Bar hole: %s has %d names against %d on %s; repairing %d.", day, coverage[day], coverage[ref], ref, len(names))
    out: Dict[str, Any] = {"day": day, "names": len(names), "bars": 0, "stopped": None}
    for i in range(0, len(names), BATCH):
        report = await backfill(db, names[i:i + BATCH], timeframe="1Min", start=start, end=end)
        out["bars"] += int(report.get("bars_written") or 0)
        await sleep(PAUSE_SEC)
        if report.get("errors"):
            out["stopped"] = "errors"
            break
    logger.info("Bar hole repair for %s: %d bars for %d names%s.", day, out["bars"], len(names), ", stopped on errors" if out["stopped"] else "")
    return out


async def bar_hole_repair_loop(get_db: Callable[[], Awaitable[Any]], raw: Any, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep) -> None:
    from historical_backfill import backfill_bars
    await sleep(FIRST_DELAY_SEC)
    while True:
        try:
            await repair_once(await get_db(), raw, backfill_bars, sleep=sleep)
        except Exception as exc:
            swallowed("collector_tradfi.bar_hole_repair", exc, logger)
        await sleep(CHECK_EVERY_SEC)
