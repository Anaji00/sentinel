"""One-off: 8-Ks the platform missed while the host slept (24-25 Nov 2026), into signal_event_archive only.

Run inside the filings container. A dry run by default; --apply writes.

    MSYS_NO_PATHCONV=1 docker exec -w /app -e PYTHONPATH=/app sentinel-filings python scripts/backfill_8k_gap.py 2026-11-23 2026-11-25 [--apply]

Never the live events table and never Kafka: the trader's 8-K veto and the filing extractor select by created_at, so a late live row would change a
veto and spend model calls. Rows are built and inserted by the history loader's own code (services/collector-filings/history.py), stamped at the
SEC acceptance time. Companies come from EDGAR's daily form index; a filing already in events or the archive is skipped, so a re-run adds nothing.
SEC requests wait for sec_slot() and send SEC_USER_AGENT."""

import argparse
import asyncio
import sys
from datetime import date, datetime, time, timedelta, timezone

import aiohttp

sys.path.insert(0, "/app")
sys.path.insert(0, "/app/services/collector-filings")

import eight_k_gap  # noqa: E402
import main as filings_main  # noqa: E402
from thirteen_f import load_sec_company_tickers, resolve_ticker_dynamically  # noqa: E402

from shared.db import get_redis, get_timescale  # noqa: E402


async def main(first: date, last: date, apply: bool) -> None:
    db, redis = await get_timescale(), await get_redis()
    since = datetime.combine(first, time(0), tzinfo=timezone.utc)
    until = datetime.combine(last + timedelta(days=1), time(5), tzinfo=timezone.utc)
    async with aiohttp.ClientSession() as session:
        await load_sec_company_tickers(session, redis)
        cik_ticker = {str(int(c)): str(t).upper()
                      for c, t in (resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}).items()}
        for r in await db.query("SELECT ticker, cik FROM issuer_ticker") or []:
            cik_ticker.setdefault(str(int(r["cik"])), str(r["ticker"]).upper())
        wanted: dict = {}
        day = first
        while day <= last:
            if day.weekday() < 5:
                found = await eight_k_gap.index_for(session, filings_main.SEC_HEADERS, day, cik_ticker)
                print(f"index {day}: {sum(len(v) for v in found.values())} listed-company 8-K filings", flush=True)
                for cik, accs in found.items():
                    wanted.setdefault(cik, set()).update(accs)
            day += timedelta(days=1)
        out = await eight_k_gap.fill(session, db, filings_main.SEC_HEADERS, filings_main.ITEM_DESCRIPTIONS, cik_ticker, wanted,
                                     since, until, apply)
    print(f"done: {out['rows']} new rows, {out['written']} written ({'applied' if apply else 'dry run'}), {out['failed']} companies failed "
          f"of {out['companies']} fetched", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("first")
    ap.add_argument("last")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    asyncio.run(main(date.fromisoformat(a.first), date.fromisoformat(a.last), a.apply))
