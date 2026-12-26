"""Mark the bars that hold a fund's price under a futures symbol (Brent at BNO's 58.82), so they can be told from the contract's own.

Only the row's `source` changes, to fund_price:<fund>. No price is changed and nothing is deleted. The old source goes into
marked_fund_priced_futures first, in the same transaction, and --undo puts it back. The mark does not take the prices out of the charts or the
5-minute to monthly rollups: moving the marked rows to the fund's symbol, as in October, would be a separate step.

Needs shared/utils/futures_prices.py on the host. Read-only unless --apply or --undo:
    docker exec -i -w /app sentinel-factor-model python - < scripts/mark_fund_priced_futures.py
    docker exec -i -w /app sentinel-factor-model python - --apply --rows N < scripts/mark_fund_priced_futures.py
    docker exec -i -w /app sentinel-factor-model python - --undo < scripts/mark_fund_priced_futures.py
--apply refuses unless --rows equals what it finds.

How a row is judged (stored_price_kind): a contract bar is stamped on the minute, a quote at the second it was fetched. A quote row is the fund's
when it sits near the fund's own price of that hour and at least twice as near to it as to the contract's. A price missing from the minute bars
comes from the daily closes (the first dry run missed Brent's rows of late December: BNO's minute bars stop on 3 December). With no fund price at
all, a row 26% below or 35% above the contract is the fund's, since a quote was one or the other. Rows that fit neither are counted as unclear and
left alone. Starts on 15 October 2026, when the older rows were moved to the funds' symbols.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence

START = datetime(2026, 10, 15, tzinfo=timezone.utc)
SAVED = "marked_fund_priced_futures"
MARK = "fund_price:"
REFERENCE_AGE = timedelta(days=5)          # a long weekend; an older price says little about this one
TIMEOUT = 600

QUOTE_ROWS = """
    SELECT ticker, time, close, source FROM tradfi_bars
    WHERE ticker = ANY($1::text[]) AND time >= $2 AND time < $3 AND date_trunc('minute', time) <> time AND close > 0
      AND coalesce(source, '') NOT LIKE 'fund_price:%'
    ORDER BY ticker, time
"""
# The last price in each hour: the contract's own bars, and the fund's.
CONTRACT_HOURS = """
    SELECT ticker, date_trunc('hour', time) AS hour, (array_agg(close ORDER BY time DESC))[1] AS close FROM tradfi_bars
    WHERE ticker = ANY($1::text[]) AND time >= $2 AND time < $3 AND date_trunc('minute', time) = time AND close > 0
    GROUP BY 1, 2 ORDER BY 1, 2
"""
FUND_HOURS = """
    SELECT ticker, date_trunc('hour', time) AS hour, (array_agg(close ORDER BY time DESC))[1] AS close FROM tradfi_bars
    WHERE ticker = ANY($1::text[]) AND time >= $2 AND time < $3 AND close > 0 GROUP BY 1, 2 ORDER BY 1, 2
"""
# Daily closes, stamped at 21:00 UTC, about when the US session ends.
FUND_DAYS = """
    SELECT ticker, (day + time '21:00') AT TIME ZONE 'UTC' AS hour, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0 ORDER BY 1, 2
"""
CONTRACT_DAYS = """
    SELECT symbol AS ticker, (day + time '21:00') AT TIME ZONE 'UTC' AS hour, close FROM macro_daily_bars
    WHERE symbol = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0 ORDER BY 1, 2
"""
CREATE_SAVED = f"""
    CREATE TABLE IF NOT EXISTS {SAVED} (
        ticker TEXT NOT NULL, time TIMESTAMPTZ NOT NULL, close DOUBLE PRECISION NOT NULL, fund TEXT NOT NULL, old_source TEXT,
        marked_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (ticker, time))
"""
SAVE = f"INSERT INTO {SAVED} (ticker, time, close, fund, old_source) VALUES ($1, $2, $3, $4, $5)"
MARK_ROWS = f"""
    UPDATE tradfi_bars b SET source = '{MARK}' || s.fund FROM {SAVED} s
    WHERE b.ticker = s.ticker AND b.time = s.time AND b.ticker = ANY($1::text[]) AND b.time >= $2 AND b.time < $3
"""
UNDO_ROWS = f"""
    UPDATE tradfi_bars b SET source = s.old_source FROM {SAVED} s
    WHERE b.ticker = s.ticker AND b.time = s.time AND b.ticker = ANY($1::text[]) AND b.time >= $2 AND b.time < $3
"""
# Rows older than a week are compressed, and an update has to unpack them.
UNPACK = "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0"

Hours = Mapping[str, tuple[list[datetime], list[float]]]


def by_ticker(rows: Sequence[Mapping[str, Any]]) -> Hours:
    out: dict[str, tuple[list[datetime], list[float]]] = defaultdict(lambda: ([], []))
    for r in rows:
        out[r["ticker"]][0].append(r["hour"])
        out[r["ticker"]][1].append(float(r["close"]))
    return out


def price_near(hours: Hours, ticker: str, at: datetime) -> Optional[float]:
    """The price of the hour holding `at`, else the last one before it, else the first after, none further than REFERENCE_AGE."""
    times, closes = hours.get(ticker, ([], []))
    i = bisect_right(times, at) - 1
    if i >= 0 and at - times[i] <= REFERENCE_AGE:
        return closes[i]
    if i + 1 < len(times) and times[i + 1] - at <= REFERENCE_AGE:
        return closes[i + 1]
    return None


def reference(minutes: Hours, days: Hours, ticker: str, at: datetime) -> Optional[float]:
    """The instrument's own price around `at`: from its minute bars, else from its daily closes."""
    near = price_near(minutes, ticker, at)
    return near if near is not None else price_near(days, ticker, at)


async def find(conn: Any, end: datetime) -> list[tuple[str, datetime, float, str, Optional[str]]]:
    """The rows to mark, as saved: (ticker, time, close, fund, source). Prints what every quote row was judged to be."""
    from shared.utils.futures_prices import FUND_OF, stored_price_kind

    futures, funds = list(FUND_OF), list(FUND_OF.values())
    rows = await conn.fetch(QUOTE_ROWS, futures, START, end, timeout=TIMEOUT)
    contract = by_ticker(await conn.fetch(CONTRACT_HOURS, futures, START - REFERENCE_AGE, end, timeout=TIMEOUT))
    fund = by_ticker(await conn.fetch(FUND_HOURS, funds, START - REFERENCE_AGE, end, timeout=TIMEOUT))
    span_days = ((START - REFERENCE_AGE).date(), end.date())
    contract_days = by_ticker(await conn.fetch(CONTRACT_DAYS, futures, *span_days, timeout=TIMEOUT))
    fund_days = by_ticker(await conn.fetch(FUND_DAYS, funds, *span_days, timeout=TIMEOUT))
    found: list[tuple[str, datetime, float, str, Optional[str]]] = []
    kinds: dict[str, Counter[str]] = defaultdict(Counter)
    unclear: dict[str, list[str]] = defaultdict(list)
    for r in rows:
        ticker, at, close = r["ticker"], r["time"], float(r["close"])
        fund_price, contract_price = reference(fund, fund_days, FUND_OF[ticker], at), reference(contract, contract_days, ticker, at)
        kind = stored_price_kind(at, close, fund_price, contract_price)
        kinds[ticker][kind] += 1
        if kind == "fund" and fund_price is None:
            kinds[ticker]["far"] += 1
        if kind == "unclear":
            unclear[ticker].append(f"{at:%d %b %H:%M} {close:g} (fund {fund_price}, contract {contract_price})")
        if kind == "fund":
            found.append((ticker, at, close, FUND_OF[ticker], r["source"]))
    for ticker, n in sorted(kinds.items()):
        mine = [f for f in found if f[0] == ticker]
        span = f", {mine[0][1]:%d %b} to {mine[-1][1]:%d %b}, newest {mine[-1][2]:g}" if mine else ""
        print(f"{ticker} ({FUND_OF[ticker]}): {n['fund']} the fund's, {n['contract']} the contract's, {n['unclear']} unclear{span}"
              f"; {n['far']} of the fund's judged by distance from the contract alone")
        for line in dict.fromkeys(unclear[ticker][:2] + unclear[ticker][-2:]):
            print("    unclear:", line)
    return found


def changed(status: str) -> int:
    return int(status.split()[-1])


async def run(conn: Any, args: argparse.Namespace) -> int:
    from shared.utils.futures_prices import FUND_OF

    futures, end = list(FUND_OF), datetime.now(timezone.utc)
    saved = (await conn.fetchval(f"SELECT count(*) FROM {SAVED}")) if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", SAVED) else 0
    if args.undo:
        async with conn.transaction():
            await conn.execute(UNPACK)
            done = changed(await conn.execute(UNDO_ROWS, futures, START, end, timeout=TIMEOUT)) if saved else 0
            if done != saved:
                raise RuntimeError(f"{saved} rows saved but {done} restored; nothing was changed")
            if saved:
                await conn.execute(f"DELETE FROM {SAVED}")
        print(f"RESTORED {done} rows")
        return 0
    async with conn.transaction(readonly=not args.apply):
        found = await find(conn, end)
        print(f"FOUND {len(found)} rows holding a fund's price ({saved} marked earlier)")
        if args.apply:
            if len(found) != args.rows:
                print(f"REFUSED: expected {args.rows} rows. Nothing was changed.")
                return 1
            await conn.execute(CREATE_SAVED)
            await conn.execute(UNPACK)
            await conn.executemany(SAVE, found, timeout=TIMEOUT)
            done = changed(await conn.execute(MARK_ROWS, futures, START, end, timeout=TIMEOUT))
            if done != len(found) + saved:
                raise RuntimeError(f"{len(found) + saved} rows saved but {done} marked; nothing was changed")
            print(f"MARKED {len(found)} rows")
    if not args.apply:
        print("DRY RUN: nothing was changed.")
    return 0


def parse(argv: Sequence[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Mark bars that hold a fund's price under a futures symbol")
    p.add_argument("--rows", type=int)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--undo", action="store_true")
    args = p.parse_args(argv)
    if args.apply and args.rows is None:
        p.error("--apply needs --rows, the count the dry run printed")
    return args


async def main(args: argparse.Namespace) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    async with db._pool.acquire() as conn:
        return await run(conn, args)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(parse(sys.argv[1:]))))
