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
from typing import Any, Callable, Dict, Tuple

import aiohttp

from shared.db import get_timescale
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_liquidity_credit as plc
from shared.utils import public_subsidies_trade as pst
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

_UPSERT_FDIC = """
    INSERT INTO fdic_bank_stress (
        cert, report_date, ticker, bank_name, state, assets_m, deposits_m,
        uninsured_dep_pct, cre_to_equity_pct, stress_flag
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (cert, report_date) DO UPDATE SET
        uninsured_dep_pct = COALESCE(EXCLUDED.uninsured_dep_pct, fdic_bank_stress.uninsured_dep_pct),
        cre_to_equity_pct = COALESCE(EXCLUDED.cre_to_equity_pct, fdic_bank_stress.cre_to_equity_pct),
        stress_flag = EXCLUDED.stress_flag,
        ingested_at = NOW()
"""

_UPSERT_RED_FLAG = """
    INSERT INTO sec_accounting_red_flags (
        accession, ticker, cik, form, flag_type, severity, filed_date, summary, source_url
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (accession) DO UPDATE SET
        severity = EXCLUDED.severity,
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
    dropped(site, logger, reason=reason)
    _collector_metrics("collector-filings").rejected(site)


async def poll_fdic_bank_stress(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    certs = list(plc.FDIC_CERT_TICKERS.keys())
    cert_filter = " OR ".join(f"CERT:{c}" for c in certs)
    try:
        params = {
            "filters": cert_filter,
            "fields": "CERT,NAME,STALP,REPDTE,ASSET,DEP,DEPUNA,LNRECONS,LNRE,EQ",
            "sort_by": "REPDTE",
            "sort_order": "DESC",
            "limit": "80",
        }
        async with session.get(FDIC_FINANCIALS_URL, params=params, timeout=timeout) as resp:
            if resp.status == 200:
                rows = plc.parse_fdic_financials(await resp.json(content_type=None))
                if rows:
                    await db.execute_many(
                        _UPSERT_FDIC,
                        [
                            (
                                r["cert"], r["report_date"], r["ticker"], r["bank_name"],
                                r["state"], r["assets_m"], r["deposits_m"],
                                r["uninsured_dep_pct"], r["cre_to_equity_pct"], r["stress_flag"],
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
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
    except Exception as exc:
        swallowed("collector_filings.fdic_failures", exc, logger)

    return stored


async def poll_sec_red_flags(
    db: Any,
    session: aiohttp.ClientSession,
    sec_headers: Dict[str, str],
    cik_ticker_map: Dict[str, str],
    max_companies: int = 40,
) -> int:
    """Scan SEC submissions for NT 10-K/10-Q late filings & 8-K 4.01/4.02/3.01 red flags via `sec_slot()`."""
    timeout = aiohttp.ClientTimeout(total=25)
    stored = 0
    for raw_cik, ticker in list(cik_ticker_map.items())[:max_companies]:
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
                    continue
                payload = await resp.json(content_type=None)
            rows = await asyncio.to_thread(pchi.parse_sec_red_flags, payload, ticker=ticker, cik=cik)
            if rows:
                await db.execute_many(
                    _UPSERT_RED_FLAG,
                    [
                        (
                            r["accession"], r["ticker"], r["cik"], r["form"], r["flag_type"],
                            r["severity"], r["filed_date"], r["summary"], r["source_url"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_filings.sec_red_flags", exc, logger)
    return stored


async def poll_clinical_trials(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    for sponsor in TRACKED_BIOTECH_SPONSORS:
        try:
            params = {
                "query.spons": sponsor,
                "filter.overallStatus": "RECRUITING,ACTIVE_NOT_RECRUITING,TERMINATED,SUSPENDED",
                "pageSize": "20",
            }
            async with session.get(CLINICAL_TRIALS_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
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
    """Fetch large federal grants & direct loans (CHIPS Act, DOE, IRA) from USAspending."""
    timeout = aiohttp.ClientTimeout(total=35)
    since = (datetime.now(timezone.utc) - timedelta(days=365)).strftime("%Y-%m-%d")
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    body = {
        "fields": ["Award ID", "Recipient Name", "Start Date", "Award Amount", "Awarding Agency", "Award Type", "Description"],
        "filters": {
            "award_type_codes": ["02", "03", "04", "05", "07", "08"],
            "time_period": [{"start_date": since, "end_date": today}],
            "award_amounts": [{"lower_bound": 10_000_000}],
        },
        "limit": 60,
        "page": 1,
        "sort": "Award Amount",
        "order": "desc",
    }
    try:
        async with session.post(USASPENDING_AWARDS_URL, json=body, timeout=timeout) as resp:
            if resp.status != 200:
                _record_drop("collector_filings.usaspending_grants_http", f"HTTP {resp.status}")
                return 0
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
        return len(rows)
    except Exception as exc:
        swallowed("collector_filings.usaspending_grants", exc, logger)
        return 0


async def run_forever(
    sec_headers: Dict[str, str],
    cik_ticker_fn: Callable[[], Dict[str, str]],
) -> None:
    failures = 0
    while True:
        try:
            db = await get_timescale()
            async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}) as session:
                total = 0
                total += await poll_fdic_bank_stress(db, session)
                total += await poll_sec_red_flags(db, session, sec_headers, cik_ticker_fn())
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
