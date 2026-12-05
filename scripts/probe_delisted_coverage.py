"""Coverage probe for departed companies ("Delisted coverage pre-registration - 4 Dec.md"). Read-only: it writes nothing to any table or key;
its results go to --out. Free sources only: EDGAR's quarterly indexes (SEC_USER_AGENT, sec_slot), Alpaca's asset lists and monthly bars
(the existing keys, never printed), and `daily_bars` read in small batches. Run in its own small container:

    MSYS_NO_PATHCONV=1 docker run --rm --name sentinel-delist-probe --memory 1500m --network sentinel-network --env-file .env \
        -v <repo>/shared:/app/shared:ro -v <repo>/services:/app/services:ro -v <repo>/scripts:/app/scripts:ro -v <out>:/out \
        -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/probe_delisted_coverage.py --out /out
"""
import argparse
import asyncio
import gzip
import hashlib
import json
import logging
import os
import sys
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
from pydantic import BaseModel, ConfigDict, ValidationError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import delisting_coverage as dc  # noqa: E402
from shared.utils.asset_universe import fetch_assets  # noqa: E402
from shared.utils.quiet_failures import dropped  # noqa: E402
from shared.utils.sec_rate import sec_slot  # noqa: E402

logger = logging.getLogger("scripts.probe_delisted_coverage")
INDEX_URL = "https://www.sec.gov/Archives/edgar/full-index/{year}/QTR{quarter}/master.gz"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/{name}"
TICKERS_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
BARS_URL = "https://data.alpaca.markets/v2/stocks/bars"
FIRST_INDEX_YEAR = 2014
ALPACA_GAP_SEC = 0.8              # the live collectors share the key: stay well under its per-minute allowance
CHUNK = 100
DB_BATCH = 100

_STORED_SQL = """
    SELECT ticker, (date_trunc('month', day))::date AS month FROM daily_bars
    WHERE ticker = ANY($1::text[]) GROUP BY 1, 2
"""


class _Bar(BaseModel):
    model_config = ConfigDict(extra="ignore")
    t: datetime


class _BarsPage(BaseModel):
    model_config = ConfigDict(extra="ignore")
    bars: Optional[Dict[str, List[_Bar]]] = None
    next_page_token: Optional[str] = None


async def sec_get(session: aiohttp.ClientSession, url: str, agent: str) -> bytes:
    for attempt in range(3):
        await sec_slot()
        async with session.get(url, headers={"User-Agent": agent, "Accept-Encoding": "gzip, deflate"}) as resp:
            if resp.status == 200:
                return await resp.read()
            if resp.status in (403, 404):
                raise RuntimeError(f"SEC answered {resp.status} for {url}")
        await asyncio.sleep(5 * (attempt + 1))
    raise RuntimeError(f"SEC did not answer for {url}")


async def read_indexes(session: aiohttp.ClientSession, agent: str, today: date) -> Tuple[dc.FilingBook, int]:
    book, rows = dc.FilingBook(), 0
    for year in range(FIRST_INDEX_YEAR, today.year + 1):
        for quarter in range(1, 5):
            if date(year, 3 * quarter - 2, 1) > today:
                break
            raw = await sec_get(session, INDEX_URL.format(year=year, quarter=quarter), agent)
            text = await asyncio.to_thread(lambda: gzip.decompress(raw).decode("latin-1"))
            got = await asyncio.to_thread(lambda: book.add(dc.parse_master(text.splitlines())))
            if got == 0:
                raise RuntimeError(f"{year} Q{quarter}: the index parsed to no rows")
            rows += got
        print(f"indexes read to {year}: {rows} rows, {len(book.delisted)} companies with a Form 25", flush=True)
    return book, rows


class _Filings(BaseModel):
    model_config = ConfigDict(extra="ignore")
    recent: dc.FilingPage
    files: List[Dict[str, object]] = []


class _Submissions(BaseModel):
    model_config = ConfigDict(extra="ignore")
    tickers: List[Optional[str]] = []
    filings: _Filings


async def symbols_from_filings(session: aiohttp.ClientSession, agent: str, d: dc.Departure) -> Set[str]:
    """Probe 2's second source. A company whose record cannot be read keeps only its asset-list symbols, and is counted."""
    try:
        record = _Submissions.model_validate_json(await sec_get(session, SUBMISSIONS_URL.format(name=f"CIK{d.cik:010d}.json"), agent))
        found, seen = dc.filing_symbols(record.filings.recent, d.day)
        for older in ([] if seen else record.filings.files):
            if str(older.get("filingTo", "")) >= (d.day - dc.ANNUAL_WITHIN).isoformat() and str(older.get("filingFrom", "")) <= d.day.isoformat():
                page = dc.FilingPage.model_validate_json(await sec_get(session, SUBMISSIONS_URL.format(name=older["name"]), agent))
                found |= dc.filing_symbols(page, d.day)[0]
        return found | dc.listed_symbols(record.tickers)
    except (RuntimeError, ValidationError, ValueError, KeyError) as e:
        dropped("scripts.probe_delisted_coverage.submissions", f"CIK {d.cik}: {type(e).__name__}", logger)
        return set()


async def monthly_bars(session: aiohttp.ClientSession, headers: Dict[str, str], symbols: List[str], asof: Optional[date],
                       failed: List[str]) -> Dict[str, Set[int]]:
    """Months with a bar per symbol. A chunk the venue refuses is split until the refused symbol stands alone, which is counted."""
    params = {"symbols": ",".join(symbols), "timeframe": "1Month", "start": "2016-01-01",
              "end": (datetime.now(timezone.utc) - timedelta(days=2)).date().isoformat(), "limit": "10000", "feed": "sip",
              "adjustment": "raw"}
    if asof is not None:
        params["asof"] = asof.isoformat()
    out: Dict[str, Set[int]] = {}
    token: Optional[str] = None
    retries = 0
    while True:
        await asyncio.sleep(ALPACA_GAP_SEC)
        async with session.get(BARS_URL, headers=headers, params={**params, **({"page_token": token} if token else {})}) as resp:
            status = resp.status
            body = await resp.read() if status == 200 else b""
        if status == 429 and retries < 5:
            retries += 1
            await asyncio.sleep(30)
            continue
        if status in (400, 422):
            if len(symbols) == 1:
                failed.append(symbols[0])
                return {}
            half = len(symbols) // 2
            out = await monthly_bars(session, headers, symbols[:half], asof, failed)
            out.update(await monthly_bars(session, headers, symbols[half:], asof, failed))
            return out
        if status != 200:
            raise RuntimeError(f"Alpaca bars answered {status}")
        page = _BarsPage.model_validate_json(body)
        for symbol, bars in (page.bars or {}).items():
            out.setdefault(symbol.upper(), set()).update(dc.month_index(b.t.date()) for b in bars)
        token = page.next_page_token
        if not token:
            return out


def asset_rows(raw: List[Any]) -> List[dc.AssetRow]:
    out = []
    for a in raw:
        try:
            out.append(dc.AssetRow.model_validate(a))
        except ValidationError:
            dropped("scripts.probe_delisted_coverage.asset", "an asset row without a symbol", logger)
    return out


async def run(out: Path, from_filings: bool) -> None:
    from shared.db import get_timescale

    agent = os.getenv("SEC_USER_AGENT")
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not agent or not key or not secret:
        raise RuntimeError("SEC_USER_AGENT and the Alpaca keys must be in the environment")
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}
    today = datetime.now(timezone.utc).date()
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=180)) as session:
        book, index_rows = await read_indexes(session, agent, today)
        still = dc.listed_today(json.loads(await sec_get(session, TICKERS_URL, agent)))
        operating = book.operating()
        departures = [d for d in operating if d.cik not in still]
        active = asset_rows(await fetch_assets(session, headers, "active"))
        inactive = asset_rows(await fetch_assets(session, headers, "inactive"))
        if len(active) < 1000 or len(inactive) < 1000 or len(still) < 1000:
            raise RuntimeError(f"a list is too short to trust: active {len(active)}, inactive {len(inactive)}, listed CIKs {len(still)}")
        trading = {a.symbol.upper() for a in active if a.exchange != "OTC"}
        candidates = dc.candidate_symbols(inactive + active)
        matched = {d.cik: dc.match(d, candidates) for d in departures}
        added = 0
        if from_filings:
            for n, d in enumerate(departures, 1):
                got = await symbols_from_filings(session, agent, d)
                added += bool(got - matched[d.cik])
                matched[d.cik] = matched[d.cik] | got
                if n % 500 == 0:
                    print(f"filing records read: {n} of {len(departures)}; departures given a new symbol: {added}", flush=True)
        symbols = sorted(set().union(*matched.values())) if matched else []
        print(f"departures {len(departures)} of {len(operating)} operating ({len(book.delisted)} CIKs with a Form 25); "
              f"matched {sum(1 for s in matched.values() if s)}; symbols {len(symbols)}", flush=True)

        db = await get_timescale()
        stored: Dict[str, Set[int]] = {}
        for k in range(0, len(symbols), DB_BATCH):
            for r in await db.query(_STORED_SQL, symbols[k:k + DB_BATCH]) or []:
                stored.setdefault(str(r["ticker"]).upper(), set()).add(dc.month_index(r["month"]))
            await asyncio.sleep(0.2)
        print(f"stored bars found for {len(stored)} symbols", flush=True)

        failed: List[str] = []
        plain = [s for s in symbols if s not in trading]
        by_symbol: Dict[str, Set[int]] = {}
        for k in range(0, len(plain), CHUNK):
            by_symbol.update(await monthly_bars(session, headers, plain[k:k + CHUNK], None, failed))
        fetched: Dict[Tuple[str, int], Set[int]] = {}
        reused: List[Tuple[str, dc.Departure]] = []
        for d in departures:
            for s in matched[d.cik]:
                if s in trading:
                    reused.append((s, d))
                else:
                    fetched[(s, d.cik)] = by_symbol.get(s, set())
        print(f"monthly bars: {len(by_symbol)} of {len(plain)} symbols served; {len(reused)} reused-symbol requests", flush=True)
        for n, (s, d) in enumerate(reused, 1):
            fetched[(s, d.cik)] = (await monthly_bars(session, headers, [s], d.day, failed)).get(s, set())
            if n % 100 == 0:
                print(f"reused symbols asked: {n} of {len(reused)}", flush=True)

    results = [dc.assess(d, matched[d.cik], stored, fetched) for d in departures]
    summary = dc.summarise(results)
    new = sorted((r.obtainable, r.departure.day.isoformat(), r.departure.cik, r.obtainable in trading)
                 for r in results if r.obtainable and not r.stored)
    short = sum(1 for r in results if r.departure.day.year in dc.YEARS and r.stored and r.obtainable == r.stored
                and min(stored[r.stored]) > min(fetched[(r.stored, r.departure.cik)]) + 12)
    summary.update({"symbol_source": "assets+filings" if from_filings else "assets", "departures_given_a_filing_symbol": added,
                    "stored_but_short": short, "run_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "index_rows": index_rows,
                    "ciks_with_form25": len(book.delisted), "operating": len(operating), "listed_today_removed": len(operating) - len(departures),
                    "departures_all_years": len(departures), "assets": {"active": len(active), "inactive": len(inactive)},
                    "symbols": len(symbols), "symbols_reused_today": len({s for s, _ in reused}), "symbols_refused": len(set(failed)),
                    "new_all_years": len(new), "new_list_sha256": hashlib.sha256(json.dumps(new).encode()).hexdigest(),
                    "unmatched_examples": [r.departure.names[0] for r in results if not r.symbols and r.departure.names][::25][:40]})
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    (out / "new_symbols.json").write_text(json.dumps(new, indent=1))
    (out / "results.json").write_text(json.dumps([asdict(r) for r in results], default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "unmatched_examples"}, indent=1, default=str), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/out")
    ap.add_argument("--from-filings", action="store_true", help="Probe 2: also take symbols from SEC submissions records")
    args = ap.parse_args()
    asyncio.run(run(Path(args.out), args.from_filings))


if __name__ == "__main__":
    main()
