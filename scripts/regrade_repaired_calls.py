"""Re-grade agent calls whose price bars have changed since they were graded (owner approval, 27 Nov 2026). DRY RUN unless --apply.

A repair does not record which bars it changed, so the test is direct: each stored grade is recomputed from today's `daily_bars` with the grader's own rules (the
session-aligned window for 24 h and longer, the call window below it, beta from the 126 sessions before the call). A call whose stock, SPY, sector return or beta
disagrees read a bar that is now different. A value that cannot be computed now leaves the grade alone. Nothing else is touched: `outcome_correct`, Brier scores and
the scorecards come from the live resolver, not from these bars. Recommendation, paper-ledger and model-IC grades are not covered (listed by repair_daily_bars.py).

On --apply the old values of every row it rewrites are first saved to --backup (a CSV; it refuses to write without it). A rewritten return clears beta_126d and
excess_beta so the daily grader recomputes them. A second run changes nothing. It runs 200 tickers at a time (a one-piece read pushed the database to its memory limit).
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - [--apply] [--backup /tmp/regrade_backup.csv] < scripts/regrade_repaired_calls.py
After --apply, copy the backup out before the container is recreated:  docker cp sentinel-api_gateway:/tmp/regrade_backup.csv reports/
"""
import argparse
import asyncio
import csv
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils.excess_return import (  # noqa: E402
    ALIGNED_MIN_HORIZON_HOURS, BETA_SESSIONS, aligned_window, beta_to_spy, call_window, sector_etf_for_sic, window_return,
)
from shared.utils.regrade_compare import changed_fields, matching_rule  # noqa: E402

_ROWS = """
    SELECT p.id, p.agent_name, upper(p.ticker) AS ticker, p.direction, p.occurred_at, p.horizon_hours, cp.sic, p.sector_etf,
           p.stock_return, p.spy_return, p.sector_return, p.excess_spy, p.excess_sector, p.beta_126d, p.excess_beta, p.excess_beta_attempts
    FROM agent_predictions p LEFT JOIN company_profile cp ON cp.ticker = upper(p.ticker)
    WHERE p.excess_graded_at IS NOT NULL AND p.ticker IS NOT NULL AND coalesce(p.horizon_hours, 0) > 0
    ORDER BY p.id
"""
_BARS = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day"
_UPDATE = """
    UPDATE agent_predictions SET stock_return = $2, spy_return = $3, sector_return = $4, excess_spy = $5, excess_sector = $6,
        beta_126d = NULL, excess_beta = NULL, excess_beta_attempts = 0, after_call_graded_at = NULL, after_call_attempts = 0 WHERE id = $1
"""
_CLEAR_BETA = ("UPDATE agent_predictions SET beta_126d = NULL, excess_beta = NULL, excess_beta_attempts = 0, "
               "after_call_graded_at = NULL, after_call_attempts = 0 WHERE id = $1")
_CLEAR_HORIZONS = "DELETE FROM agent_call_horizons WHERE call_id = $1"        # graded again by the next daily pass, with the new beta and bars
BACKUP_COLUMNS = ("id", "agent_name", "ticker", "occurred_at", "stock_return", "spy_return", "sector_etf", "sector_return", "excess_spy", "excess_sector",
                  "beta_126d", "excess_beta", "excess_beta_attempts")


def _when(x) -> datetime:
    return datetime.fromisoformat(x.replace("Z", "+00:00")) if isinstance(x, str) else x


async def main(apply: bool, backup: str) -> None:
    db = await get_timescale()
    rows = await db.query(_ROWS) or []
    if not rows:
        print("no graded calls")
        return
    etfs = ({sector_etf_for_sic(r["sic"]) for r in rows} | {r["sector_etf"] for r in rows}) - {None}
    tickers = sorted({r["ticker"] for r in rows} | etfs | {"SPY"})
    first = min(_when(r["occurred_at"]).date() for r in rows) - timedelta(days=int(BETA_SESSIONS * 1.6) + 15)
    bars = defaultdict(lambda: ([], []))
    for i in range(0, len(tickers), 200):
        for b in await db.query(_BARS, tickers[i:i + 200], first) or []:
            d, c = bars[str(b["ticker"]).upper()]
            d.append(b["day"] if isinstance(b["day"], date) else date.fromisoformat(str(b["day"])[:10]))
            c.append(float(b["close"]))
    spy_days, spy_closes = bars["SPY"]
    found = []
    unplaced = other_rule = 0
    by_field, by_agent, by_basis = Counter(), Counter(), Counter()
    for r in rows:
        horizon = int(r["horizon_hours"])
        if r["ticker"] not in bars:
            unplaced += 1
            continue
        aligned = aligned_window(r["occurred_at"], horizon, spy_days) if horizon >= ALIGNED_MIN_HORIZON_HOURS else None
        windows = {"aligned": aligned, "call_window": call_window(_when(r["occurred_at"]), horizon)}

        def ret(t, window):
            d, c = bars.get(t, ([], []))
            return window_return(d, c, *window) if d else None

        etf = r["sector_etf"]           # the fund the grade was made against; today's industry code may name another
        beta = None
        if r["beta_126d"] is not None:
            d, c = bars[r["ticker"]]
            beta = beta_to_spy(d, c, spy_days, spy_closes, call_window(_when(r["occurred_at"]), 0)[0])
        candidates = {name: {"stock_return": ret(r["ticker"], w), "spy_return": ret("SPY", w), "sector_return": ret(etf, w) if etf and r["sector_etf"] else None,
                             "beta_126d": beta} for name, w in windows.items() if w is not None}
        candidates = {k: v for k, v in candidates.items() if v["stock_return"] is not None and v["spy_return"] is not None}
        order = ("aligned", "call_window") if horizon >= ALIGNED_MIN_HORIZON_HOURS else ("call_window",)
        rule, fresh, basis = matching_rule(r, candidates, order)
        if rule is None:
            unplaced += 1
            continue
        if basis == "agrees":
            other_rule += horizon >= ALIGNED_MIN_HORIZON_HOURS and rule == "call_window"
            continue
        fields = changed_fields(r, fresh)
        found.append((r, fresh, fields))
        by_field.update(fields)
        by_agent[r["agent_name"]] += 1
        by_basis[basis] += 1
    print(f"graded calls {len(rows)}; disagree with today's bars {len(found)}; cannot be placed now {unplaced}; apply={apply}")
    print(f"agree with today's bars only under the older call window (24 h or longer, not re-graded; left as they are): {other_rule}")
    print("how the window was identified for the disagreeing calls:", dict(by_basis))
    print("fields that differ:", dict(by_field))
    print("by agent:", dict(by_agent.most_common()))
    print("ids that would be rewritten:", ",".join(str(r["id"]) for r, _, _ in found))
    for r, fresh, fields in sorted(found, key=lambda x: -abs((x[1]["stock_return"] or 0) - float(x[0]["stock_return"] or 0)))[:8]:
        print(f"  id {r['id']} {r['ticker']} {str(r['occurred_at'])[:10]} {fields} stock {r['stock_return']} -> {fresh['stock_return']}; "
              f"spy {r['spy_return']} -> {fresh['spy_return']}")
    if not apply or not found:
        return
    with open(backup, "x", newline="", encoding="utf-8") as fh:        # never replaces an earlier backup: it may hold originals
        writer = csv.writer(fh)
        writer.writerow(BACKUP_COLUMNS)
        for r, _, _ in found:
            writer.writerow([r[k] for k in BACKUP_COLUMNS])
    print(f"saved {len(found)} old rows to {backup}")
    for r, fresh, fields in found:
        await db.execute(_CLEAR_HORIZONS, r["id"])
        if set(fields) == {"beta_126d"}:
            await db.execute(_CLEAR_BETA, r["id"])
            continue
        stock = fresh["stock_return"] if fresh["stock_return"] is not None else r["stock_return"]
        spy = fresh["spy_return"] if fresh["spy_return"] is not None else r["spy_return"]
        sector = fresh["sector_return"] if fresh["sector_return"] is not None else r["sector_return"]
        await db.execute(_UPDATE, r["id"], float(stock), float(spy), None if sector is None else float(sector), float(stock) - float(spy),
                         None if sector is None else float(stock) - float(sector))
    print(f"rewrote {len(found)} rows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--backup", default="/tmp/regrade_backup.csv")
    args = parser.parse_args()
    asyncio.run(main(args.apply, args.backup))
