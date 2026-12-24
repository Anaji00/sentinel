"""
services/collector-filings/public_corp_wave4.py

Async Wave 4-6 corporate credit, accounting red-flag, biotech clinical trial,
and federal grant/loan subsidy passes for `collector-filings`:
  - FDIC BankFind Call Reports & Failures (keyless)
  - SEC Accounting Red Flags (`NT 10-K/Q`, `8-K 4.01/4.02/3.01` strictly via `sec_slot()`)
  - ClinicalTrials.gov v2 Phase 2/3 catalysts & terminations (keyless)
  - USAspending Federal Grants & Direct Loans (CHIPS Act, IRA, DOE — keyless POST JSON)
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Tuple

import aiohttp

import red_flag_feeds
from shared.db import get_timescale
from shared.utils import collection_switches
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_liquidity_credit as plc
from shared.utils import public_subsidies_trade as pst
from shared.utils import public_wave7 as pw7
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.retry_sleep import next_delay
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.filings.wave4")

PASS_INTERVAL_SEC = 12 * 3600
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"

FDIC_FINANCIALS_URL = "https://banks.data.fdic.gov/api/financials"
FDIC_FAILURES_URL = "https://banks.data.fdic.gov/api/failures"
SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
CLINICAL_TRIALS_URL = "https://clinicaltrials.gov/api/v2/studies"
USASPENDING_AWARDS_URL = "https://api.usaspending.gov/api/v2/search/spending_by_award/"

TRACKED_BIOTECH_SPONSORS: Tuple[str, ...] = (
    "Eli Lilly",
    "Novo Nordisk",
    "Pfizer",
    "Moderna",
    "Vertex Pharmaceuticals",
    "Regeneron",
    "Amgen",
    "AbbVie",
    "Bristol-Myers Squibb",
    "Merck",
)

# Call reports are sorted newest first: 80 rows is about four quarters of the listed banks, 300 the three years bank_change compares.
FDIC_ROWS_READ, FDIC_ROWS_STORED = 300, 80
_UPSERT_FDIC = """
    INSERT INTO fdic_bank_stress (
        cert, report_date, ticker, bank_name, state, assets_m, deposits_m,
        uninsured_dep_pct, cre_to_equity_pct, stress_flag, change_flag, change_reasons
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
    ON CONFLICT (cert, report_date) DO UPDATE SET
        uninsured_dep_pct = COALESCE(EXCLUDED.uninsured_dep_pct, fdic_bank_stress.uninsured_dep_pct),
        cre_to_equity_pct = EXCLUDED.cre_to_equity_pct,
        stress_flag = EXCLUDED.stress_flag,
        change_flag = EXCLUDED.change_flag,
        change_reasons = EXCLUDED.change_reasons,
        ingested_at = NOW()
"""

_UPSERT_CAPITAL = """
    INSERT INTO sec_capital_events (
        accession, ticker, cik, form, event_kind, filed_date, summary, source_url
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
    ON CONFLICT (accession) DO UPDATE SET
        summary = EXCLUDED.summary,
        ingested_at = NOW()
"""

_UPSERT_TRIAL = """
    INSERT INTO clinical_trial_catalysts (
        nct_id, ticker, sponsor, title, phase, status, condition, enrollment, primary_completion_date
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (nct_id) DO UPDATE SET
        status = EXCLUDED.status,
        primary_completion_date = COALESCE(EXCLUDED.primary_completion_date, clinical_trial_catalysts.primary_completion_date),
        ingested_at = NOW()
"""

_UPSERT_GRANT = """
    INSERT INTO federal_grants_loans (
        award_id, recipient, ticker, agency, award_kind, amount_usd, start_date, description
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
    ON CONFLICT (award_id) DO UPDATE SET
        amount_usd = COALESCE(EXCLUDED.amount_usd, federal_grants_loans.amount_usd),
        ticker = COALESCE(EXCLUDED.ticker, federal_grants_loans.ticker),
        ingested_at = NOW()
"""


def _record_drop(site: str, reason: str) -> None:
    dropped(site, reason, logger)
    _collector_metrics("collector-filings").rejected(site)


async def poll_fdic_bank_stress(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    certs = list(plc.FDIC_CERT_TICKERS.keys())
    cert_filter = " OR ".join(f"CERT:{c}" for c in certs)
    try:
        params = {
            "filters": cert_filter,
            "fields": "CERT,NAME,STALP,REPDTE,ASSET,DEP,DEPUNA,LNRECONS,LNREMULT,LNRENRES,EQ",
            "sort_by": "REPDTE",
            "sort_order": "DESC",
            "limit": str(FDIC_ROWS_READ),
        }
        async with session.get(FDIC_FINANCIALS_URL, params=params, timeout=timeout) as resp:
            if resp.status == 200:
                history = plc.parse_fdic_financials(await resp.json(content_type=None))
                change = plc.bank_change(history)
                own = collection_switches.on(collection_switches.FDIC_OWN_HISTORY)
                # The older quarters are read for the comparison only: storing them would date them today for the readers of ingested_at.
                rows = history[:FDIC_ROWS_STORED]
                for r in rows:
                    r["change_flag"], r["change_reasons"] = change.get((r["cert"], r["report_date"]), (None, None))
                    if own:
                        r["stress_flag"] = r["change_flag"] or "normal"
                if rows:
                    await db.execute_many(
                        _UPSERT_FDIC,
                        [
                            (
                                r["cert"], r["report_date"], r["ticker"], r["bank_name"],
                                r["state"], r["assets_m"], r["deposits_m"],
                                r["uninsured_dep_pct"], r["cre_to_equity_pct"], r["stress_flag"],
                                r.get("change_flag"), r.get("change_reasons"),
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            else:
                _record_drop("collector_filings.fdic_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_filings.fdic_financials", exc, logger)

    try:
        async with session.get(
            FDIC_FAILURES_URL,
            params={"sort_by": "FAILDATE", "sort_order": "DESC", "limit": "25"},
            timeout=timeout,
        ) as resp:
            if resp.status == 200:
                rows = plc.parse_fdic_failures(await resp.json(content_type=None))
                if rows:
                    await db.execute_many(
                        _UPSERT_FDIC,
                        [
                            (
                                r["cert"], r["report_date"], r["ticker"], r["bank_name"],
                                r["state"], r["assets_m"], r["deposits_m"],
                                r["uninsured_dep_pct"], r["cre_to_equity_pct"], r["stress_flag"],
                                r.get("change_flag"), r.get("change_reasons"),
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            else:
                _record_drop("collector_filings.fdic_failures_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_filings.fdic_failures", exc, logger)

    return stored


_PRIORITY_TICKERS: Tuple[str, ...] = (
    "NVDA", "AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "JPM", "BAC", "WFC",
    "GS", "MS", "UNH", "LLY", "PFE", "XOM", "CVX", "BA", "LMT", "RTX",
    "NOC", "GD", "INTC", "AMD", "AVGO", "NFLX", "DIS", "WMT", "COST", "PLTR",
    "AXON", "COIN", "HOOD", "WAL", "ZION", "KEY", "CFG", "FITB", "HBAN", "MSI",
)
_PRIORITY_SET = frozenset(_PRIORITY_TICKERS)
_RED_FLAG_CURSOR_KEY = "sentinel:cursor:sec_red_flags"
_RED_FLAG_CURSOR = 0
_CAPITAL_CURSOR = 0


async def _load_cursor(raw_redis: Any, key: str, fallback: int) -> int:
    if raw_redis is None:
        return fallback
    try:
        val = await raw_redis.get(key)
        if val is None:
            return fallback
        if isinstance(val, bytes):
            val = val.decode("utf-8", "replace")
        return int(val)
    except Exception as exc:
        swallowed("collector_filings.wave4_cursor_load", exc, logger)
        return fallback


async def _save_cursor(raw_redis: Any, key: str, value: int) -> None:
    if raw_redis is None:
        return
    try:
        await raw_redis.set(key, str(int(value)))
    except Exception as exc:
        swallowed("collector_filings.wave4_cursor_save", exc, logger)


def _select_rotating_ciks(
    cik_ticker_map: Dict[str, str],
    max_companies: int,
    cursor: int,
) -> Tuple[List[Tuple[str, str]], int]:
    if not cik_ticker_map or max_companies <= 0:
        return ([], 0)
    priority: List[Tuple[str, str]] = []
    rest: List[Tuple[str, str]] = []
    for raw_cik, tk in sorted(cik_ticker_map.items(), key=lambda kv: str(kv[1]).upper()):
        pair = (str(raw_cik), str(tk).upper())
        (priority if pair[1] in _PRIORITY_SET else rest).append(pair)
    ordered = priority + rest
    n = len(ordered)
    if n <= max_companies:
        return (ordered, 0)
    start = cursor % n
    return ([ordered[(start + i) % n] for i in range(max_companies)], (start + max_companies) % n)


async def poll_sec_red_flags(
    db: Any,
    session: aiohttp.ClientSession,
    sec_headers: Dict[str, str],
    cik_ticker_map: Dict[str, str],
    max_companies: int = 40,
    raw_redis: Any = None,
) -> int:
    """Scan SEC submissions for NT 10-K/10-Q late filings, 8-K 4.01/4.02/3.01 red flags & capital events via `sec_slot()`."""
    global _RED_FLAG_CURSOR
    timeout = aiohttp.ClientTimeout(total=25)
    stored = 0
    cursor = await _load_cursor(raw_redis, _RED_FLAG_CURSOR_KEY, _RED_FLAG_CURSOR)
    batch, _RED_FLAG_CURSOR = _select_rotating_ciks(cik_ticker_map, max_companies, cursor)
    await _save_cursor(raw_redis, _RED_FLAG_CURSOR_KEY, _RED_FLAG_CURSOR)
    for raw_cik, ticker in batch:
        cik = str(raw_cik).strip().zfill(10)
        if not cik.isdigit():
            continue
        try:
            await sec_slot()
            async with session.get(
                SEC_SUBMISSIONS_URL.format(cik=cik),
                headers=sec_headers,
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.sec_submissions_http", f"{ticker}:HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            rows = await asyncio.to_thread(pchi.parse_sec_red_flags, payload, ticker=ticker, cik=cik)
            if rows:
                await db.execute_many(
                    red_flag_feeds.UPSERT,
                    [
                        (
                            r["accession"], r["ticker"], r["cik"], r["form"], r["flag_type"],
                            r["severity"], r["filed_date"], r["summary"], r["source_url"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
            cap_rows = await asyncio.to_thread(pw7.parse_sec_capital_events, payload, ticker=ticker, cik=cik)
            if cap_rows:
                await db.execute_many(
                    _UPSERT_CAPITAL,
                    [
                        (
                            r["accession"], r["ticker"], r["cik"], r["form"],
                            r["event_kind"], r["filed_date"], r["summary"], r["source_url"],
                        )
                        for r in cap_rows
                    ],
                )
                stored += len(cap_rows)
        except Exception as exc:
            swallowed("collector_filings.sec_red_flags", exc, logger)
    return stored


async def poll_sec_capital_events(
    db: Any,
    session: aiohttp.ClientSession,
    sec_headers: Dict[str, str],
    cik_ticker_map: Dict[str, str],
    max_companies: int = 40,
) -> int:
    """Standalone SEC Form D / S-1 / 424B / SC 13E-3 capital-event poller strictly gated by `sec_slot()`."""
    global _CAPITAL_CURSOR
    timeout = aiohttp.ClientTimeout(total=25)
    stored = 0
    batch, _CAPITAL_CURSOR = _select_rotating_ciks(cik_ticker_map, max_companies, _CAPITAL_CURSOR)
    for raw_cik, ticker in batch:
        cik = str(raw_cik).strip().zfill(10)
        if not cik.isdigit():
            continue
        try:
            await sec_slot()
            async with session.get(
                SEC_SUBMISSIONS_URL.format(cik=cik),
                headers=sec_headers,
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.sec_capital_http", f"{ticker}:HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            cap_rows = await asyncio.to_thread(pw7.parse_sec_capital_events, payload, ticker=ticker, cik=cik)
            if cap_rows:
                await db.execute_many(
                    _UPSERT_CAPITAL,
                    [
                        (
                            r["accession"], r["ticker"], r["cik"], r["form"],
                            r["event_kind"], r["filed_date"], r["summary"], r["source_url"],
                        )
                        for r in cap_rows
                    ],
                )
                stored += len(cap_rows)
        except Exception as exc:
            swallowed("collector_filings.sec_capital_events", exc, logger)
    return stored


async def poll_clinical_trials(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    for sponsor in TRACKED_BIOTECH_SPONSORS:
        try:
            params = {
                "query.spons": sponsor,
                "filter.overallStatus": "RECRUITING,ACTIVE_NOT_RECRUITING,TERMINATED,SUSPENDED",
                "sort": "LastUpdatePostDate:desc",      # a large sponsor has hundreds; the changed ones are the news
                "pageSize": "50",
            }
            async with session.get(CLINICAL_TRIALS_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.clinical_trials_http", f"HTTP {resp.status}")
                    continue
                rows = pchi.parse_clinical_trials_v2(await resp.json(content_type=None))
            if rows:
                await db.execute_many(
                    _UPSERT_TRIAL,
                    [
                        (
                            r["nct_id"], r["ticker"], r["sponsor"], r["title"], r["phase"],
                            r["status"], r["condition"], r["enrollment"], r["primary_completion_date"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_filings.clinical_trials", exc, logger)
        await asyncio.sleep(0.5)
    return stored


async def poll_usaspending_grants(db: Any, session: aiohttp.ClientSession) -> int:
    """Fetch large federal grants & direct loans (CHIPS Act, DOE, IRA) from USAspending (split by award group)."""
    timeout = aiohttp.ClientTimeout(total=35)
    since = (datetime.now(timezone.utc) - timedelta(days=365)).strftime("%Y-%m-%d")
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stored = 0
    # USAspending rejects mixing Grant codes (02-05) and Loan codes (07-08) in one request (HTTP 422),
    # and Loans require `Loan Value` instead of `Award Amount`.
    batches = (
        ("grants", ["02", "03", "04", "05"], "Award Amount"),
        ("loans", ["07", "08"], "Loan Value"),
    )
    for label, codes, amt_field in batches:
        body = {
            "fields": ["Award ID", "Recipient Name", "Start Date", amt_field, "Awarding Agency", "Award Type", "Description"],
            "filters": {
                "award_type_codes": codes,
                "time_period": [{"start_date": since, "end_date": today}],
                "award_amounts": [{"lower_bound": 10_000_000}],
                # Without this the forty largest are Medicaid and highway money to state governments.
                "recipient_type_names": ["category_business"],
            },
            "limit": 40,
            "page": 1,
            "sort": amt_field,
            "order": "desc",
        }
        try:
            async with session.post(USASPENDING_AWARDS_URL, json=body, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop(f"collector_filings.usaspending_{label}_http", f"HTTP {resp.status}")
                    continue
                rows = pst.parse_usaspending_grants(await resp.json(content_type=None))
            if rows:
                await db.execute_many(
                    _UPSERT_GRANT,
                    [
                        (
                            r["award_id"], r["recipient"], r["ticker"], r["agency"],
                            r["award_kind"], r["amount_usd"], r["start_date"], r["description"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed(f"collector_filings.usaspending_{label}", exc, logger)
        await asyncio.sleep(0.4)
    return stored


async def run_forever(
    sec_headers: Dict[str, str],
    cik_ticker_fn: Callable[[], Dict[str, str]],
    redis_client: Any = None,
) -> None:
    failures = 0
    raw_redis = getattr(redis_client, "raw", redis_client) if redis_client else None
    while True:
        try:
            db = await get_timescale()
            connector = aiohttp.TCPConnector(limit=10, force_close=True)
            async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}, connector=connector) as session:
                total = 0
                total += await poll_fdic_bank_stress(db, session)
                total += await red_flag_feeds.poll_late_filing_notices(db, session, sec_headers, cik_ticker_fn(), raw_redis)
                total += await poll_sec_red_flags(db, session, sec_headers, cik_ticker_fn(), raw_redis=raw_redis)
                total += await poll_clinical_trials(db, session)
                total += await poll_usaspending_grants(db, session)
            if total:
                _collector_metrics("collector-filings").ingested(count=total, source="public_corp_wave4")
            logger.info("Public corporate Wave 4-6 pass complete: %s records stored.", total)
            failures = 0
        except Exception as exc:
            failures += 1
            swallowed("collector_filings.wave4", exc, logger)
        await asyncio.sleep(next_delay(failures, PASS_INTERVAL_SEC))
