"""One-off: fetch the last 10 days of daily bars for every name that had a bar in the last 45 days (the names the top-ups were missing since
6 Nov). Idempotent upserts. Run inside sentinel-tradfi: python /tmp/rdb.py

After the upserts it lists every stored grade that was priced on a bar the repair changed or added (shared/utils/bar_repair.py). It re-grades nothing and
writes to no graded table: whether to re-grade is the owner's decision."""

import asyncio
import sys
from datetime import date
from typing import Any, Dict, List, Mapping, Set, Tuple

sys.path.insert(0, "/app/services/collector-tradfi")

from shared.db import get_timescale  # noqa: E402
from shared.utils import bar_repair as br  # noqa: E402

LOOKBACK_DAYS = 10
SNAPSHOT_DAYS = LOOKBACK_DAYS + 5       # wider than the fetch, so no bar it writes falls outside the before-and-after comparison

_SNAPSHOT_SQL = """
    SELECT ticker, day, open, high, low, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - $2::int
"""
# Candidates only: bar_repair decides which of them read a changed bar. $1 is the earliest changed day.
_RECOMMENDATIONS_SQL = """
    SELECT day, horizon, ticker, direction, graded_at, exit_day, option_graded_at FROM recommendation_log
    WHERE (graded_at IS NOT NULL AND exit_day >= $1::date) OR (option_graded_at IS NOT NULL AND option_graded_at >= $1::date)
"""
_PREDICTIONS_SQL = """
    SELECT id, upper(ticker) AS ticker, occurred_at, horizon_hours, sector_etf, excess_beta FROM agent_predictions
    WHERE excess_graded_at IS NOT NULL AND ticker IS NOT NULL
      AND occurred_at + make_interval(hours => coalesce(horizon_hours, 0)) >= $1::date - 5
"""
_PREDICTIONS_BETA_SQL = """
    SELECT id, upper(ticker) AS ticker, occurred_at, horizon_hours, sector_etf, excess_beta FROM agent_predictions
    WHERE excess_beta IS NOT NULL AND ticker IS NOT NULL AND occurred_at > $1::date
"""
_PAPER_SQL = """
    SELECT idea_day, horizon, ticker, entry_day, exit_day FROM paper_trades
    WHERE entry_day IS NOT NULL AND (exit_day IS NULL OR exit_day >= $1::date)
"""
_IC_SQL = "SELECT as_of, horizon, end_day FROM factor_ic WHERE end_day >= $1::date"


async def snapshot(db: Any, names: List[str]) -> Dict[Tuple[str, date], Mapping[str, Any]]:
    out: Dict[Tuple[str, date], Mapping[str, Any]] = {}
    for i in range(0, len(names), 500):
        for r in await db.query(_SNAPSHOT_SQL, names[i:i + 500], SNAPSHOT_DAYS) or []:
            out[(str(r["ticker"]).upper(), br.as_day(r["day"]))] = dict(r)
    return out


async def graded_rows(db: Any, first: date, last: date) -> List[br.Graded]:
    """Every stored grade that could have read a bar from `first` on. A beta reads months before its call, so calls made after `first` count too."""
    predictions = {r["id"]: r for r in await db.query(_PREDICTIONS_SQL, first) or []}
    predictions.update({r["id"]: r for r in await db.query(_PREDICTIONS_BETA_SQL, first) or []})
    return (br.recommendation_grades(await db.query(_RECOMMENDATIONS_SQL, first) or [])
            + br.prediction_grades(predictions.values())
            + br.paper_grades(await db.query(_PAPER_SQL, first) or [], last)
            + br.ic_grades(await db.query(_IC_SQL, first) or []))


async def list_touched(db: Any, changed: Mapping[str, Set[date]], out: Any = print) -> int:
    """Prints each stored grade that read a changed bar, and the count per table. Reads only."""
    if not changed:
        out("graded rows touched: none (no bar changed)")
        return 0
    days = [d for s in changed.values() for d in s]
    out(f"bars changed or added: {len(days)} over {len(changed)} names, {min(days)} to {max(days)}")
    hits = br.touched(await graded_rows(db, min(days), max(days)), changed)
    for row, bars in sorted(hits, key=lambda h: (h[0].table, h[0].key, h[0].what)):
        more = f" (+{len(bars) - 3} more)" if len(bars) > 3 else ""
        out(f"  {row.table} | {row.key} | {row.what} | {', '.join(bars[:3])}{more}")
    totals: Dict[str, int] = {}
    for row, _ in hits:
        totals[f"{row.table} {row.what}"] = totals.get(f"{row.table} {row.what}", 0) + 1
    out(f"graded rows touched: {len(hits)} {totals}. None was re-graded.")
    return len(hits)


async def main() -> None:
    from historical_backfill import backfill_daily_bars

    db = await get_timescale()
    rows = await db.query("SELECT DISTINCT ticker FROM daily_bars WHERE day > CURRENT_DATE - 45")
    names = sorted({str(r["ticker"]).upper() for r in rows or []})
    print("names to refresh:", len(names), flush=True)
    before = await snapshot(db, names)
    rep = await backfill_daily_bars(db, names, lookback_days=LOOKBACK_DAYS)
    print({k: (v if k != "errors" else v[:3]) for k, v in rep.items()}, flush=True)
    r = await db.query("SELECT day, count(*) AS n FROM daily_bars WHERE day > CURRENT_DATE - 8 GROUP BY 1 ORDER BY 1")
    print("tickers per day now:", [(str(x["day"]), x["n"]) for x in r or []])
    try:
        await list_touched(db, br.changed_bars(before, await snapshot(db, names)))
    except Exception as exc:
        # The repair is done and cannot be undone by failing here; a listing that did not run must not read as "nothing touched".
        print(f"GRADED-ROW LISTING FAILED ({type(exc).__name__}: {exc}); which grades the repair touched is unknown.")
        raise


if __name__ == "__main__":
    asyncio.run(main())
