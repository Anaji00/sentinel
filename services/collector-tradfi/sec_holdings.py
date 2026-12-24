"""
services/collector-tradfi/sec_holdings.py

Loads the free SEC sets parsed in shared/utils/sec_holdings.py: fails-to-deliver from
FTD_START_YEAR, every quarter of N-PORT, and every quarter of Form 13F from F13_FIRST_PERIOD (totals per stock for all of them, each
institution's own positions for the newest F13_POSITION_QUARTERS); and the watched ETFs' own N-PORT reports
(shared/utils/etf_flows.py): small files, one per fund and quarter, each read once. Each file is recorded in sec_bulk_files,
so a restart resumes, and one that keeps failing is parked rather than retried forever.

N-PORT zips are about 440 MB. They are streamed to disk and read a row at a time, and
only outside the session, because reading one holds the interpreter from the live pollers.
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import tempfile
import zipfile
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import aiohttp

from shared.utils import etf_flows as etf
from shared.utils import sec_holdings as sh
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.retry_sleep import next_delay
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.sec_holdings")

NY = ZoneInfo("America/New_York")
POLL_SEC = 6 * 3600
BUSY_WAIT_SEC = 20 * 60
TIMEOUT = aiohttp.ClientTimeout(total=3600, sock_read=300)

_FILES_SQL = "SELECT name, loaded_at, attempts FROM sec_bulk_files WHERE kind = $1"
_ATTEMPT_SQL = """
    INSERT INTO sec_bulk_files (name, kind, attempts, last_error) VALUES ($1, $2, 1, $3)
    ON CONFLICT (name) DO UPDATE SET attempts = sec_bulk_files.attempts + 1, last_error = EXCLUDED.last_error"""
_DONE_SQL = """
    INSERT INTO sec_bulk_files (name, kind, attempts, rows_stored, loaded_at) VALUES ($1, $2, 1, $3, NOW())
    ON CONFLICT (name) DO UPDATE SET rows_stored = EXCLUDED.rows_stored, loaded_at = NOW(), last_error = NULL"""
_FTD_SQL = """
    INSERT INTO fails_to_deliver (settle_day, ticker, cusip, quantity, price) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (settle_day, ticker) DO UPDATE SET cusip = EXCLUDED.cusip, quantity = EXCLUDED.quantity, price = EXCLUDED.price"""
_CUSIP_SQL = "SELECT cusip, ticker FROM cusip_tickers"
_CUSIP_UPSERT_SQL = """
    INSERT INTO cusip_tickers (cusip, ticker, last_day) VALUES ($1, $2, $3)
    ON CONFLICT (cusip) DO UPDATE SET ticker = EXCLUDED.ticker, last_day = EXCLUDED.last_day
    WHERE cusip_tickers.last_day <= EXCLUDED.last_day"""
_NPORT_SQL = """
    INSERT INTO fund_holdings_monthly (quarter, report_month, ticker, positions, shares, value_usd, first_public)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (quarter, report_month, ticker) DO UPDATE SET positions = EXCLUDED.positions, shares = EXCLUDED.shares,
        value_usd = EXCLUDED.value_usd, first_public = EXCLUDED.first_public"""


def _session() -> aiohttp.ClientSession:
    # SEC asks for its contact agent; a compressed response would only be unpacked here.
    return aiohttp.ClientSession(timeout=TIMEOUT, connector=aiohttp.TCPConnector(ttl_dns_cache=300), headers={
        "User-Agent": os.getenv("SEC_USER_AGENT", ""), "Accept-Encoding": "identity"})


async def _page(session: aiohttp.ClientSession, url: str) -> str:
    await sec_slot()
    async with session.get(url) as resp:
        resp.raise_for_status()
        return await resp.text(errors="ignore")


async def _todo(db: Any, kind: str, names: List[str]) -> List[str]:
    known = {r["name"]: r for r in await db.query(_FILES_SQL, kind) or []}
    return [n for n in names if n not in known or (not known[n]["loaded_at"] and sh.retry_allowed(known[n]["attempts"]))]


def _read_ftd_zip(body: bytes) -> List[sh.FtdRow]:
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        return sh.parse_ftd(z.read(z.namelist()[0]).decode("latin-1"))


async def load_ftd(session: aiohttp.ClientSession, db: Any) -> int:
    links = [u for u in sh.file_links(await _page(session, sh.FTD_PAGE), "cnsfails")
             if (sh.ftd_year(u) or 0) >= sh.FTD_START_YEAR]
    by_name = {u.rsplit("/", 1)[-1]: u for u in links}
    stored = 0
    for name in await _todo(db, "ftd", sorted(by_name)):
        try:
            await sec_slot()
            async with session.get(by_name[name]) as resp:
                resp.raise_for_status()
                body = await resp.read()
            rows = await asyncio.to_thread(_read_ftd_zip, body)
            if rows:
                await db.execute_many(_FTD_SQL, rows)
                latest = {}
                for day, ticker, cusip, _, _ in sorted(rows, key=lambda x: x[0]):
                    latest[cusip] = (cusip, ticker, day)
                await db.execute_many(_CUSIP_UPSERT_SQL, list(latest.values()))
            await db.execute(_DONE_SQL, name, "ftd", len(rows))
            stored += len(rows)
        except Exception as e:
            swallowed("collector.sec_holdings.ftd_file", e, logger, detail=name)
            await db.execute(_ATTEMPT_SQL, name, "ftd", str(e)[:300])
    return stored


def _read_nport(path: str, tickers: Dict[str, str]) -> Dict[Tuple[Any, str], List]:
    with zipfile.ZipFile(path) as z:
        def rows(name: str):
            with z.open(name) as raw:
                yield from sh.tsv(io.TextIOWrapper(raw, "utf-8", errors="replace", newline=""))
        filings = sh.latest_filings(rows("SUBMISSION.tsv"), rows("FUND_REPORTED_INFO.tsv"))
        return sh.aggregate_holdings(rows("FUND_REPORTED_HOLDING.tsv"), filings, tickers)


_13F_SQL = """
    INSERT INTO inst_holdings_13f (period, ticker, holders, shares, filers, public_day, top5_share, hhi) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (period, ticker) DO UPDATE SET holders = EXCLUDED.holders, shares = EXCLUDED.shares, filers = EXCLUDED.filers,
        public_day = EXCLUDED.public_day, top5_share = EXCLUDED.top5_share, hhi = EXCLUDED.hhi"""
_13F_FILER_SQL = "INSERT INTO inst_filers_13f (cik, name) VALUES ($1, $2) ON CONFLICT (cik) DO UPDATE SET name = EXCLUDED.name"
_13F_POSITION_SQL = """
    INSERT INTO inst_positions_13f (period, ticker, cik, shares) VALUES ($1, $2, $3, $4)
    ON CONFLICT (period, ticker, cik) DO UPDATE SET shares = EXCLUDED.shares"""
_13F_PRUNE_SQL = "DELETE FROM inst_positions_13f WHERE period < $1"
_13F_BATCH = 20_000


def _read_13f_zip(path: str, period: Any, tickers: Dict[str, str]) -> Tuple[sh.F13Quarter, Dict[int, str]]:
    with zipfile.ZipFile(path) as z:
        names = {n.rsplit("/", 1)[-1].upper(): n for n in z.namelist()}

        def rows(name: str):
            with z.open(names[name]) as raw:
                yield from sh.tsv(io.TextIOWrapper(raw, "utf-8", errors="replace", newline=""))
        filings = sh.f13_filings(rows("SUBMISSION.TSV"), rows("COVERPAGE.TSV"), period)
        return sh.aggregate_13f(rows("INFOTABLE.TSV"), filings, tickers), sh.f13_names(rows("COVERPAGE.TSV"), filings)


def _peak_mb() -> Optional[int]:
    """This process's highest memory use so far. A container stopped at its memory limit logs nothing, so the last figure here is the evidence."""
    try:
        with open("/proc/self/status", encoding="ascii", errors="replace") as f:
            return next((int(line.split()[1]) // 1024 for line in f if line.startswith("VmHWM")), None)
    except OSError:
        return None         # not Linux


def _in_session(now: Optional[datetime] = None) -> bool:
    now = (now or datetime.now(NY)).astimezone(NY)
    return now.weekday() < 5 and 9 <= now.hour < 17


async def load_nport(session: aiohttp.ClientSession, db: Any) -> int:
    links = [u for u in sh.file_links(await _page(session, sh.NPORT_PAGE), r"nport\.zip") if sh.nport_quarter(u)]
    by_name = {sh.nport_quarter(u): u for u in links}
    tickers = {r["cusip"]: r["ticker"] for r in await db.query(_CUSIP_SQL) or []}
    if not tickers:
        return 0        # no fails loaded yet, so nothing to match against: not "no holdings"
    stored = 0
    for quarter in await _todo(db, "nport", sorted(by_name, reverse=True)):
        while _in_session():
            await asyncio.sleep(BUSY_WAIT_SEC)
        path = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as f:
                path = f.name
                await sec_slot()
                async with session.get(by_name[quarter]) as resp:
                    resp.raise_for_status()
                    async for chunk in resp.content.iter_chunked(1 << 20):
                        await asyncio.to_thread(f.write, chunk)
            held = await asyncio.to_thread(_read_nport, path, tickers)
            await db.execute_many(_NPORT_SQL, [(quarter, m, t, v[0], v[1], v[2], v[3]) for (m, t), v in held.items()])
            await db.execute(_DONE_SQL, quarter, "nport", len(held))
            stored += len(held)
            logger.info("N-PORT %s: %s month-stock rows", quarter, len(held))
        except Exception as e:
            swallowed("collector.sec_holdings.nport_file", e, logger, detail=quarter)
            await db.execute(_ATTEMPT_SQL, quarter, "nport", str(e)[:300])
        finally:
            if path and os.path.exists(path):
                os.remove(path)
    return stored


async def load_13f(session: aiohttp.ClientSession, db: Any) -> int:
    links = [u for u in sh.file_links(await _page(session, sh.F13_PAGE), r"form13f\.zip") if sh.f13_period(u)]
    by_period = {sh.f13_period(u): u for u in links}
    periods = sorted((p for p in by_period if p >= sh.F13_FIRST_PERIOD), reverse=True)
    kept = periods[:sh.F13_POSITION_QUARTERS]
    tickers = {r["cusip"]: r["ticker"] for r in await db.query(_CUSIP_SQL) or []}
    if not tickers:
        return 0        # no fails loaded yet, so nothing to match against
    by_name = {f"13f-v3-{p.isoformat()}": p for p in periods}      # v3: who holds each stock is read too, so each quarter is read again
    stored = 0
    for name in await _todo(db, "13f", sorted(by_name, reverse=True)):
        while _in_session():
            await asyncio.sleep(BUSY_WAIT_SEC)
        period, path = by_name[name], None
        try:
            with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as f:
                path = f.name
                await sec_slot()
                async with session.get(by_period[period]) as resp:
                    resp.raise_for_status()
                    async for chunk in resp.content.iter_chunked(1 << 20):
                        await asyncio.to_thread(f.write, chunk)
            quarter, names = await asyncio.to_thread(_read_13f_zip, path, period, tickers)
            held = await asyncio.to_thread(lambda: list(quarter.stocks()))
            if not held:
                raise ValueError("no on-time holdings found for the quarter")      # a changed format must not read as "nobody holds anything"
            public = sh.f13_public_day(period)
            if period in kept:
                await db.execute_many(_13F_FILER_SQL, sorted(names.items()))
                for batch in quarter.positions(_13F_BATCH):
                    await db.execute_many(_13F_POSITION_SQL, [(period, *p) for p in batch])
                await db.execute(_13F_PRUNE_SQL, kept[-1])
            await db.execute_many(_13F_SQL, [(period, t, n, s, len(quarter.filers), public, top5, hhi) for t, n, s, top5, hhi in held])
            await db.execute(_DONE_SQL, name, "13f", len(held))
            stored += len(held)
            logger.info("13F %s: %s stocks held by %s institutions, %s positions; process peak %s MB", period, len(held), len(quarter.filers),
                        len(quarter.shares), _peak_mb())
        except Exception as e:
            swallowed("collector.sec_holdings.f13_file", e, logger, detail=name)
            await db.execute(_ATTEMPT_SQL, name, "13f", str(e)[:300])
        finally:
            quarter = held = names = None       # a quarter is about 50 MB; it stayed in memory while the next one was read
            if path and os.path.exists(path):
                os.remove(path)
    return stored


_ETF_HAVE_SQL = "SELECT accession FROM etf_reports"
_ETF_REPORT_SQL = """
    INSERT INTO etf_reports (etf, accession, report_date, filed, net_assets) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (etf, accession) DO NOTHING"""
_ETF_HOLDING_SQL = """
    INSERT INTO etf_holdings (etf, accession, ticker, weight) VALUES ($1, $2, $3, $4)
    ON CONFLICT (etf, accession, ticker) DO UPDATE SET weight = EXCLUDED.weight"""


async def load_etf_reports(session: aiohttp.ClientSession, db: Any) -> int:
    """Each watched fund's reports not yet stored. The holdings are written first and the report row last, so a report on record is complete."""
    tickers = {r["cusip"]: r["ticker"] for r in await db.query(_CUSIP_SQL) or []}
    if not tickers:
        return 0
    funds = etf.series_ids(json.loads(await _page(session, etf.FUND_LIST_URL)))
    for missing in sorted(set(etf.WATCHED) - set(funds)):
        dropped("collector.sec_holdings.etf_unlisted", "a watched fund is not in the SEC fund list", logger, detail=missing)
        _collector_metrics("collector-tradfi").rejected("etf_unlisted")
    have = {str(r["accession"]) for r in await db.query(_ETF_HAVE_SQL) or []}
    stored = 0
    for fund, (cik, series) in sorted(funds.items()):
        try:
            listed = etf.listed_reports(await _page(session, etf.REPORTS_URL.format(series=series)))
            for filed, accession in listed:
                if accession in have or not await _todo(db, "etf", [accession]):
                    continue
                try:
                    xml = await _page(session, etf.REPORT_DOC_URL.format(cik=cik, accession=accession.replace("-", "")))
                    report = await asyncio.to_thread(etf.parse_report, xml)
                    if report is None or report.series_id != series:
                        raise ValueError("the report lacks its size or belongs to another fund")
                    held = [(fund, accession, tickers[c], w) for c, w in report.holdings if c in tickers] if fund in etf.HOLDING_ETFS else []
                    if fund in etf.HOLDING_ETFS and not held:
                        raise ValueError("no holding matched a ticker")
                    if held:
                        await db.execute_many(_ETF_HOLDING_SQL, held)
                    await db.execute(_ETF_REPORT_SQL, fund, accession, report.report_date, filed, report.net_assets)
                    await db.execute(_DONE_SQL, accession, "etf", len(held))
                    stored += 1
                except Exception as e:
                    swallowed("collector.sec_holdings.etf_report", e, logger, detail=f"{fund} {accession}")
                    await db.execute(_ATTEMPT_SQL, accession, "etf", str(e)[:300])
        except Exception as e:
            swallowed("collector.sec_holdings.etf_fund", e, logger, detail=fund)
    if stored:
        logger.info("ETF reports: %s new fund reports stored", stored)
    return stored


async def run_forever() -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    failures = 0
    while True:
        try:
            async with _session() as session:
                n = await load_ftd(session, db)
                if n:
                    logger.info("Fails-to-deliver: %s rows stored", n)
                await load_etf_reports(session, db)
                await load_13f(session, db)
                await load_nport(session, db)
            failures = 0
        except Exception as e:
            failures += 1
            logger.error("SEC holdings pass failed: %s", e, exc_info=True)
        # A failed pass retries in 15 minutes, up to four times, instead of waiting the full interval (shared/utils/retry_sleep.py).
        await asyncio.sleep(next_delay(failures, POLL_SEC))


__all__ = ["load_13f", "load_etf_reports", "load_ftd", "load_nport", "run_forever"]
