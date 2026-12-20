"""
services/collector-civic/public_wave4.py

Async Wave 4-6 accountability, cybersecurity, aviation, healthcare money,
sanctions, legislation, and labor passes for `collector-civic`:
  - cyber_breaches_pass: CISA KEV catalog (keyless) + optional HHS HIPAA breach CSV
  - aviation_intel_pass: Airplanes.live military & corporate jet sightings (keyless)
  - healthcare_money_pass: CMS Open Payments & Medicare Part D drug spend (keyless)
  - trade_bills_labor_pass: Trade.gov Screening List (optional key), Congress.gov Bills (optional key),
    and optional NLRB union election CSV
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timezone
from typing import Any, Tuple

import aiohttp

from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_subsidies_trade as pst
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.civic.wave4")

CYBER_PASS_SEC = 12 * 3600
AVIATION_PASS_SEC = 6 * 3600
CMS_PASS_SEC = 7 * 24 * 3600
TRADE_LABOR_PASS_SEC = 24 * 3600

CISA_KEV_URL = "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json"
AIRPLANES_MIL_URL = "https://api.airplanes.live/v2/mil"
AIRPLANES_REG_URL = "https://api.airplanes.live/v2/reg/{tail}"
CMS_MEDICARE_PARTD_URL = "https://data.cms.gov/data-api/v1/dataset/7e0b4365-fd63-4a29-8f5e-e0ac9f66a81b/data"
TRADE_CSL_URL = "https://data.trade.gov/consolidated_screening_list/v1/search"
CONGRESS_BILLS_URL = "https://api.congress.gov/v3/bill"

_UPSERT_CYBER = """
    INSERT INTO cyber_breach_events (
        event_id, source, ticker, entity_name, event_date, due_date,
        individuals_affected, severity, summary
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (event_id) DO UPDATE SET
        severity = EXCLUDED.severity,
        individuals_affected = COALESCE(EXCLUDED.individuals_affected, cyber_breach_events.individuals_affected),
        summary = EXCLUDED.summary,
        ingested_at = NOW()
"""

_UPSERT_AVIATION = """
    INSERT INTO aviation_intel_sightings (
        sighting_id, kind, icao_hex, tail_number, callsign, aircraft_type,
        ticker, operator, lat, lon, alt_ft, observed_date
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
    ON CONFLICT (sighting_id) DO UPDATE SET
        lat = COALESCE(EXCLUDED.lat, aviation_intel_sightings.lat),
        lon = COALESCE(EXCLUDED.lon, aviation_intel_sightings.lon),
        alt_ft = COALESCE(EXCLUDED.alt_ft, aviation_intel_sightings.alt_ft),
        ingested_at = NOW()
"""

_UPSERT_HEALTH_MONEY = """
    INSERT INTO healthcare_money_flows (
        record_id, source, ticker, manufacturer, drug_or_product,
        program_year, amount_usd, beneficiaries, summary
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (record_id) DO UPDATE SET
        amount_usd = EXCLUDED.amount_usd,
        beneficiaries = COALESCE(EXCLUDED.beneficiaries, healthcare_money_flows.beneficiaries),
        ingested_at = NOW()
"""

_UPSERT_TRADE_LABOR = """
    INSERT INTO trade_labor_policy_events (
        event_id, source, ticker, entity_or_subject, category,
        jurisdiction, event_date, summary, url
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (event_id) DO UPDATE SET
        summary = EXCLUDED.summary,
        event_date = COALESCE(EXCLUDED.event_date, trade_labor_policy_events.event_date),
        ingested_at = NOW()
"""


def _record_drop(site: str, reason: str) -> None:
    dropped(site, logger, reason=reason)
    _collector_metrics("collector-civic").rejected(site)


async def cyber_breaches_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Ingest CISA Known Exploited Vulnerabilities (keyless) & optional HHS HIPAA breach CSV."""
    timeout = aiohttp.ClientTimeout(total=35)
    stored = 0
    calls = 1
    try:
        async with session.get(CISA_KEV_URL, timeout=timeout) as resp:
            if resp.status == 200:
                rows = await asyncio.to_thread(pchi.parse_cisa_kev, await resp.json(content_type=None))
                # Keep newest 300 KEV entries to stay lean and high-signal.
                rows = sorted(rows, key=lambda r: r["event_date"] or datetime(1970, 1, 1).date(), reverse=True)[:300]
                if rows:
                    await db.execute_many(
                        _UPSERT_CYBER,
                        [
                            (
                                r["event_id"], r["source"], r["ticker"], r["entity_name"],
                                r["event_date"], r["due_date"], r["individuals_affected"],
                                r["severity"], r["summary"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            else:
                _record_drop("collector_civic.cisa_kev_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_civic.cisa_kev", exc, logger)

    hhs_url = os.getenv("HHS_BREACH_CSV_URL", "").strip()
    if hhs_url:
        calls += 1
        try:
            async with session.get(hhs_url, timeout=timeout) as resp:
                if resp.status == 200:
                    rows = (await asyncio.to_thread(pchi.parse_hhs_breaches_csv, await resp.text()))[:250]
                    if rows:
                        await db.execute_many(
                            _UPSERT_CYBER,
                            [
                                (
                                    r["event_id"], r["source"], r["ticker"], r["entity_name"],
                                    r["event_date"], r["due_date"], r["individuals_affected"],
                                    r["severity"], r["summary"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.hhs_breaches", exc, logger)

    return (stored, calls)


async def aviation_intel_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Track live military aircraft clusters and known corporate jet N-numbers via Airplanes.live."""
    timeout = aiohttp.ClientTimeout(total=25)
    today = datetime.now(timezone.utc).date()
    stored = 0
    calls = 0

    calls += 1
    try:
        async with session.get(AIRPLANES_MIL_URL, timeout=timeout) as resp:
            if resp.status == 200:
                rows = pchi.parse_airplanes_live(await resp.json(content_type=None), kind="military", observed_on=today)[:120]
                if rows:
                    await db.execute_many(
                        _UPSERT_AVIATION,
                        [
                            (
                                r["sighting_id"], r["kind"], r["icao_hex"], r["tail_number"],
                                r["callsign"], r["aircraft_type"], r["ticker"], r["operator"],
                                r["lat"], r["lon"], r["alt_ft"], r["observed_date"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            else:
                _record_drop("collector_civic.airplanes_mil_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_civic.airplanes_mil", exc, logger)

    for tail in list(pchi.KNOWN_CORPORATE_TAILS.keys())[:10]:
        calls += 1
        try:
            async with session.get(AIRPLANES_REG_URL.format(tail=tail), timeout=timeout) as resp:
                if resp.status != 200:
                    continue
                rows = pchi.parse_airplanes_live(await resp.json(content_type=None), kind="corporate_jet", observed_on=today)
            if rows:
                await db.execute_many(
                    _UPSERT_AVIATION,
                    [
                        (
                            r["sighting_id"], r["kind"], r["icao_hex"], r["tail_number"],
                            r["callsign"], r["aircraft_type"], r["ticker"], r["operator"],
                            r["lat"], r["lon"], r["alt_ft"], r["observed_date"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.airplanes_corp", exc, logger)
        await asyncio.sleep(0.5)

    return (stored, calls)


async def healthcare_money_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch CMS Medicare Part D top drug spending (keyless) & optional Open Payments JSON."""
    timeout = aiohttp.ClientTimeout(total=35)
    stored = 0
    calls = 1
    try:
        async with session.get(CMS_MEDICARE_PARTD_URL, params={"size": "150"}, timeout=timeout) as resp:
            if resp.status == 200:
                rows = await asyncio.to_thread(pst.parse_cms_medicare_drugs, await resp.json(content_type=None))
                if rows:
                    await db.execute_many(
                        _UPSERT_HEALTH_MONEY,
                        [
                            (
                                r["record_id"], r["source"], r["ticker"], r["manufacturer"],
                                r["drug_or_product"], r["program_year"], r["amount_usd"],
                                r["beneficiaries"], r["summary"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            else:
                _record_drop("collector_civic.cms_medicare_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_civic.cms_medicare", exc, logger)

    op_url = os.getenv("CMS_OPEN_PAYMENTS_JSON_URL", "").strip()
    if op_url:
        calls += 1
        try:
            async with session.get(op_url, timeout=timeout) as resp:
                if resp.status == 200:
                    rows = (await asyncio.to_thread(pst.parse_cms_open_payments, await resp.json(content_type=None)))[:200]
                    if rows:
                        await db.execute_many(
                            _UPSERT_HEALTH_MONEY,
                            [
                                (
                                    r["record_id"], r["source"], r["ticker"], r["manufacturer"],
                                    r["drug_or_product"], r["program_year"], r["amount_usd"],
                                    r["beneficiaries"], r["summary"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.cms_open_payments", exc, logger)

    return (stored, calls)


async def trade_bills_labor_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Ingest Trade.gov BIS/OFAC Screening List, Congress.gov active bills, and optional NLRB union CSV."""
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    calls = 0

    trade_key = os.getenv("TRADE_GOV_API_KEY", "").strip()
    if trade_key:
        calls += 1
        try:
            async with session.get(
                TRADE_CSL_URL,
                params={"sources": "EL,SDN", "size": "50"},
                headers={"subscription-key": trade_key},
                timeout=timeout,
            ) as resp:
                if resp.status == 200:
                    rows = pst.parse_trade_screening_list(await resp.json(content_type=None))
                    if rows:
                        await db.execute_many(
                            _UPSERT_TRADE_LABOR,
                            [
                                (
                                    r["event_id"], r["source"], r["ticker"], r["entity_or_subject"],
                                    r["category"], r["jurisdiction"], r["event_date"], r["summary"], r["url"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.trade_csl", exc, logger)
    else:
        _record_drop("collector_civic.trade_missing_key", "TRADE_GOV_API_KEY unset")

    congress_key = os.getenv("CONGRESS_API_KEY", "").strip()
    if congress_key:
        calls += 1
        try:
            async with session.get(
                CONGRESS_BILLS_URL,
                params={"api_key": congress_key, "format": "json", "limit": "50", "sort": "updateDate+desc"},
                timeout=timeout,
            ) as resp:
                if resp.status == 200:
                    rows = pst.parse_congress_bills(await resp.json(content_type=None))
                    if rows:
                        await db.execute_many(
                            _UPSERT_TRADE_LABOR,
                            [
                                (
                                    r["event_id"], r["source"], r["ticker"], r["entity_or_subject"],
                                    r["category"], r["jurisdiction"], r["event_date"], r["summary"], r["url"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.congress_bills", exc, logger)
    else:
        _record_drop("collector_civic.congress_missing_key", "CONGRESS_API_KEY unset")

    nlrb_url = os.getenv("NLRB_CASES_CSV_URL", "").strip()
    if nlrb_url:
        calls += 1
        try:
            async with session.get(nlrb_url, timeout=timeout) as resp:
                if resp.status == 200:
                    rows = (await asyncio.to_thread(pst.parse_nlrb_cases_csv, await resp.text()))[:250]
                    if rows:
                        await db.execute_many(
                            _UPSERT_TRADE_LABOR,
                            [
                                (
                                    r["event_id"], r["source"], r["ticker"], r["entity_or_subject"],
                                    r["category"], r["jurisdiction"], r["event_date"], r["summary"], r["url"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.nlrb", exc, logger)

    return (stored, calls)
