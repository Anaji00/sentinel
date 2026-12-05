"""Probe 3 of the departed-company coverage series ("Delisted coverage pre-registration - 4 Dec.md"): stock issuers only, with the symbol their
last annual report states as one more source. Read-only: it writes nothing to any table or key; results go to --out. Free sources only (EDGAR
with SEC_USER_AGENT and sec_slot, Alpaca with the existing keys, never printed, and `daily_bars` in small batches). Run in its own container:

    MSYS_NO_PATHCONV=1 docker run -d --name sentinel-delist-probe3 --memory 1500m --network sentinel-network --env-file .env \
        -v <repo>/shared:/app/shared:ro -v <repo>/services:/app/services:ro -v <repo>/scripts:/app/scripts:ro -v <out>:/out \
        -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/probe_delisted_coverage_stock.py --out /out --db-not-before <ISO UTC>
"""
import argparse
import asyncio
import gzip
import hashlib
import json
import logging
import os
import sys
from collections import Counter
from dataclasses import asdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import aiohttp
from pydantic import ValidationError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import probe_delisted_coverage as base  # noqa: E402
from shared.utils import delisting_coverage as dc  # noqa: E402
from shared.utils import delisting_coverage_stock as ds  # noqa: E402
from shared.utils.asset_universe import fetch_assets  # noqa: E402
from shared.utils.quiet_failures import dropped  # noqa: E402

logger = logging.getLogger("scripts.probe_delisted_coverage_stock")
DOCUMENT_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/{document}"
ARCHIVE_URL = "https://www.sec.gov/Archives/{path}"
SEC_EXTRA_PAUSE_SEC = 0.25        # on top of sec_slot: the live collectors keep most of the allowance
MAX_FAILURES_IN_A_ROW = 25        # a block or an outage: stop instead of asking thousands of times


class Sec:
    """SEC reads with the extra pause, retries for dropped connections, and a stop when everything fails."""

    def __init__(self, session: aiohttp.ClientSession, agent: str) -> None:
        self.session, self.agent = session, agent
        self.asked = self.failed = self._in_a_row = 0

    async def get(self, url: str) -> Optional[bytes]:
        self.asked += 1
        for attempt in range(3):
            await asyncio.sleep(SEC_EXTRA_PAUSE_SEC)
            try:
                body = await base.sec_get(self.session, url, self.agent)
            except (aiohttp.ClientError, asyncio.TimeoutError):
                await asyncio.sleep(10 * (attempt + 1))
                continue
            except RuntimeError as e:
                dropped("scripts.probe_delisted_coverage_stock.sec_status", str(e), logger)
                break
            self._in_a_row = 0
            return body
        self.failed += 1
        self._in_a_row += 1
        dropped("scripts.probe_delisted_coverage_stock.sec_unread", url, logger)
        if self._in_a_row >= MAX_FAILURES_IN_A_ROW:
            raise RuntimeError(f"{self._in_a_row} SEC reads failed in a row; stopping")
        return None


async def read_indexes(sec: Sec, today: date) -> Tuple[dc.FilingBook, Dict[int, List[Tuple[date, str]]]]:
    book = dc.FilingBook()
    removals: Dict[int, List[Tuple[date, str]]] = {}
    for year in range(base.FIRST_INDEX_YEAR, today.year + 1):
        for quarter in range(1, 5):
            if date(year, 3 * quarter - 2, 1) > today:
                break
            raw = await sec.get(base.INDEX_URL.format(year=year, quarter=quarter))
            if raw is None:
                raise RuntimeError(f"{year} Q{quarter}: the index could not be read")
            lines = await asyncio.to_thread(lambda: gzip.decompress(raw).decode("latin-1").splitlines())
            if await asyncio.to_thread(book.add, dc.parse_master(lines)) == 0:
                raise RuntimeError(f"{year} Q{quarter}: the index parsed to no rows")
            for cik, filed, path in ds.parse_removals(lines):
                removals.setdefault(cik, []).append((filed, path))
        print(f"indexes read to {year}: {len(book.delisted)} companies with a Form 25", flush=True)
    return book, removals


async def company_record(sec: Sec, d: dc.Departure) -> Tuple[Set[str], Optional[str], Optional[Tuple[str, str, str]]]:
    """(Probe 2's filing symbols, SIC code, latest annual report). An unreadable record is counted and yields nothing."""
    raw = await sec.get(base.SUBMISSIONS_URL.format(name=f"CIK{d.cik:010d}.json"))
    if raw is None:
        return set(), None, None
    try:
        record = json.loads(raw)
        pages = [ds.AnnualPage.model_validate(record["filings"]["recent"])]
        found, seen = dc.filing_symbols(pages[0], d.day)
        if not seen or ds.latest_annual(pages, d.day) is None:
            for older in record["filings"].get("files", []):
                if str(older.get("filingTo", "")) >= (d.day - dc.ANNUAL_WITHIN).isoformat() and str(older.get("filingFrom", "")) <= d.day.isoformat():
                    body = await sec.get(base.SUBMISSIONS_URL.format(name=older["name"]))
                    if body is None:
                        continue
                    page = ds.AnnualPage.model_validate_json(body)
                    pages.append(page)
                    if not seen:                                             # Probe 2 read older pages only in this case
                        found |= dc.filing_symbols(page, d.day)[0]
        return found | dc.listed_symbols(record.get("tickers") or []), str(record.get("sic") or ""), ds.latest_annual(pages, d.day)
    except (ValidationError, ValueError, KeyError, TypeError) as e:
        dropped("scripts.probe_delisted_coverage_stock.record", f"CIK {d.cik}: {type(e).__name__}", logger)
        return set(), None, None


async def removal_classes(sec: Sec, paths: List[str]) -> List[str]:
    found: List[str] = []
    for path in paths:
        body = await sec.get(ARCHIVE_URL.format(path=path))
        if body is not None:
            found += ds.class_descriptions(body.decode("utf-8", "replace"))
    return found


class Prices:
    """Stored months and fetched monthly bars, gathered for whichever (symbol, departure) pairs have not been asked yet."""

    def __init__(self, session: aiohttp.ClientSession, headers: Dict[str, str], trading: Set[str]) -> None:
        self.session, self.headers, self.trading = session, headers, trading
        self.stored: Dict[str, Set[int]] = {}
        self.fetched: Dict[Tuple[str, int], Set[int]] = {}
        self.failed: List[str] = []
        self._asked_stored: Set[str] = set()
        self._by_symbol: Dict[str, Set[int]] = {}
        self._asked_plain: Set[str] = set()

    async def gather(self, departures: List[dc.Departure], symbols: Dict[int, Set[str]]) -> None:
        from shared.db import get_timescale

        wanted = set().union(set(), *(symbols[d.cik] for d in departures))
        db = await get_timescale()
        ask = sorted(wanted - self._asked_stored)
        for k in range(0, len(ask), base.DB_BATCH):
            for r in await db.query(base._STORED_SQL, ask[k:k + base.DB_BATCH]) or []:
                self.stored.setdefault(str(r["ticker"]).upper(), set()).add(dc.month_index(r["month"]))
            await asyncio.sleep(0.2)
        self._asked_stored |= set(ask)
        plain = sorted(wanted - self.trading - self._asked_plain)
        for k in range(0, len(plain), base.CHUNK):
            self._by_symbol.update(await base.monthly_bars(self.session, self.headers, plain[k:k + base.CHUNK], None, self.failed))
        self._asked_plain |= set(plain)
        reused = 0
        for d in departures:
            for s in sorted(symbols[d.cik]):
                if (s, d.cik) in self.fetched:
                    continue
                if s in self.trading:
                    self.fetched[(s, d.cik)] = (await base.monthly_bars(self.session, self.headers, [s], d.day, self.failed)).get(s, set())
                    reused += 1
                    if reused % 100 == 0:
                        print(f"reused symbols asked: {reused}", flush=True)
                else:
                    self.fetched[(s, d.cik)] = self._by_symbol.get(s, set())
        print(f"prices gathered: {len(self.stored)} symbols stored, {len(self._by_symbol)} of {len(self._asked_plain)} served, {reused} reused asked",
              flush=True)

    def assess(self, departures: List[dc.Departure], symbols: Dict[int, Set[str]]) -> List[dc.Result]:
        return [dc.assess(d, symbols[d.cik], self.stored, self.fetched) for d in departures]


async def wait_until(moment: datetime) -> None:
    """By the wall clock, so a sleeping host does not stretch the wait."""
    if datetime.now(timezone.utc) < moment:
        print(f"waiting until {moment.isoformat()} before reading the database", flush=True)
    while datetime.now(timezone.utc) < moment:
        await asyncio.sleep(60)


async def run(out: Path, db_not_before: datetime) -> None:
    agent = os.getenv("SEC_USER_AGENT")
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not agent or not key or not secret:
        raise RuntimeError("SEC_USER_AGENT and the Alpaca keys must be in the environment")
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}
    today = datetime.now(timezone.utc).date()
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=180)) as session:
        sec = Sec(session, agent)
        book, removals = await read_indexes(sec, today)
        raw = await sec.get(base.TICKERS_URL)
        if raw is None:
            raise RuntimeError("the listed-company file could not be read")
        still = dc.listed_today(json.loads(raw))
        departures = [d for d in book.operating() if d.cik not in still and d.day.year in dc.YEARS]
        active = base.asset_rows(await fetch_assets(session, headers, "active"))
        inactive = base.asset_rows(await fetch_assets(session, headers, "inactive"))
        if len(active) < 1000 or len(inactive) < 1000 or len(still) < 1000:
            raise RuntimeError(f"a list is too short to trust: active {len(active)}, inactive {len(inactive)}, listed CIKs {len(still)}")
        candidates = dc.candidate_symbols(inactive + active)
        symbols: Dict[int, Set[str]] = {}
        kinds: Dict[int, str] = {}
        annual: Dict[int, Tuple[str, str, str]] = {}
        for n, d in enumerate(departures, 1):
            found, sic, report = await company_record(sec, d)
            symbols[d.cik] = dc.match(d, candidates) | found
            kinds[d.cik] = ds.classify_departure(await removal_classes(sec, ds.removals_near(removals, d.cik, d.day)), sic)
            if report:
                annual[d.cik] = report
            if n % 500 == 0:
                print(f"company records read: {n} of {len(departures)}; SEC reads {sec.asked}, failed {sec.failed}", flush=True)
        print(f"departures {len(departures)}; classes {dict(Counter(kinds.values()))}", flush=True)

        await wait_until(db_not_before)
        prices = Prices(session, headers, {a.symbol.upper() for a in active if a.exchange != "OTC"})
        await prices.gather(departures, symbols)
        second = prices.assess(departures, symbols)

        uncovered = [r.departure for r in second if not (r.stored or r.obtainable)]
        third = {cik: set(s) for cik, s in symbols.items()}
        added = 0
        for n, d in enumerate(uncovered, 1):
            if d.cik in annual:
                _, accession, document = annual[d.cik]
                body = await sec.get(DOCUMENT_URL.format(cik=d.cik, accession=accession.replace("-", ""), document=document))
                if body is not None:
                    stated = await asyncio.to_thread(ds.document_symbols, body.decode("utf-8", "replace"))
                    extra = ds.new_symbols(stated, third[d.cik])
                    added += bool(extra)
                    third[d.cik] |= extra
            if n % 200 == 0:
                print(f"annual reports read for uncovered departures: {n} of {len(uncovered)}; given a new symbol: {added}", flush=True)
        await prices.gather(uncovered, third)
        final = prices.assess(departures, third)

    def stock(results: List[dc.Result]) -> List[dc.Result]:
        return [r for r in results if ds.is_stock(kinds[r.departure.cik])]

    summary = dc.summarise(stock(final))
    new = sorted((r.obtainable, r.departure.day.isoformat(), r.departure.cik, r.obtainable in prices.trading)
                 for r in stock(final) if r.obtainable and not r.stored)
    summary.update({"probe": 3, "run_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "classes": dict(Counter(kinds.values())), "uncovered_after_probe2_symbols": len(uncovered),
                    "given_a_symbol_by_annual_report": added, "sec_reads": sec.asked, "sec_failed": sec.failed,
                    "symbols_refused": len(set(prices.failed)), "new_count": len(new),
                    "new_list_sha256": hashlib.sha256(json.dumps(new).encode()).hexdigest(),
                    "beside": {"all_departures_probe2_symbols": dc.summarise(second), "stock_departures_probe2_symbols": dc.summarise(stock(second)),
                               "all_departures_three_sources": dc.summarise(final)}})
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, indent=1, default=str))
    (out / "new_symbols.json").write_text(json.dumps(new, indent=1))
    (out / "results.json").write_text(json.dumps([{**asdict(r), "kind": kinds[r.departure.cik]} for r in final], default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "beside"}, indent=1, default=str), flush=True)
    for label, table in summary["beside"].items():
        print(label, {k: table[k] for k in ("departures", "matched", "stored", "new", "coverage", "placebo")}, flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/out")
    ap.add_argument("--db-not-before", default="1970-01-01T00:00:00+00:00", help="ISO time with offset; no database read before it")
    args = ap.parse_args()
    asyncio.run(run(Path(args.out), datetime.fromisoformat(args.db_not_before)))


if __name__ == "__main__":
    main()
