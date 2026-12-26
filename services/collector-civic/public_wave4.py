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
import heapq
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, Tuple

import aiohttp

from shared.kafka import Topics
from shared.utils import collection_switches
from shared.utils import house_ptr
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_event_bridge as peb
from shared.utils import public_graph_proposals as pgp
from shared.utils import public_subsidies_trade as pst
from shared.utils import public_wave7 as pw7
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.civic.wave4")

CYBER_PASS_SEC = 12 * 3600
AVIATION_PASS_SEC = 6 * 3600
CMS_PASS_SEC = 7 * 24 * 3600
TRADE_LABOR_PASS_SEC = 24 * 3600
BRIDGE_PASS_SEC = 6 * 3600

CISA_KEV_URL = "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json"
ADSB_LOL_MIL_URL = "https://api.adsb.lol/v2/mil"
ADSB_LOL_REG_URL = "https://api.adsb.lol/v2/reg/{tail}"
AIRPLANES_MIL_URL = "https://api.airplanes.live/v2/mil"
AIRPLANES_REG_URL = "https://api.airplanes.live/v2/reg/{tail}"
CMS_PAGE_ROWS, CMS_MAX_PAGES, CMS_TOP_DRUGS = 1000, 30, 500
CMS_MEDICARE_PARTD_URL = "https://data.cms.gov/data-api/v1/dataset/7e0b4365-fd63-4a29-8f5e-e0ac9f66a81b/data"
TRADE_CSL_URL = "https://data.trade.gov/consolidated_screening_list/v1/search"
CONGRESS_BILLS_URL = "https://api.congress.gov/v3/bill"
DOJ_ANTITRUST_RSS_URL = "https://www.justice.gov/feeds/justice-news.xml"

_UPSERT_CYBER = """
    INSERT INTO cyber_breach_events (
        event_id, source, ticker, entity_name, event_date, due_date,
        individuals_affected, severity, summary
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (event_id) DO UPDATE SET
        ticker = EXCLUDED.ticker,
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
        alt_ft = GREATEST(EXCLUDED.alt_ft, aviation_intel_sightings.alt_ft),
        ingested_at = NOW()
"""

_UNTRACKED_JETS_SQL = ("UPDATE aviation_intel_sightings SET ticker = NULL "
                       "WHERE kind = 'corporate_jet' AND ticker IS NOT NULL AND NOT (tail_number = ANY($1::text[]))")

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
    dropped(site, reason, logger)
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
                else:
                    _record_drop("collector_civic.hhs_breaches_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_civic.hhs_breaches", exc, logger)

    return (stored, calls)


async def aviation_intel_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Track live military aircraft clusters and known corporate jet N-numbers via Airplanes.live."""
    timeout = aiohttp.ClientTimeout(total=25)
    today = datetime.now(timezone.utc).date()
    stored = 0
    calls = 0

    mil_loaded = False
    for mil_url in (ADSB_LOL_MIL_URL, AIRPLANES_MIL_URL):
        calls += 1
        try:
            async with session.get(mil_url, timeout=timeout) as resp:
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
                    mil_loaded = True
                    break
                else:
                    _record_drop("collector_civic.airplanes_mil_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_civic.airplanes_mil", exc, logger)
    if not mil_loaded:
        _record_drop("collector_civic.aviation_mil_exhausted", "all military ADS-B endpoints failed")

    try:                                        # sightings stored under a tail that turned out not to be the company's
        await db.execute_many(_UNTRACKED_JETS_SQL, [(list(pchi.KNOWN_CORPORATE_TAILS),)])
    except Exception as exc:
        swallowed("collector_civic.untracked_jets", exc, logger)
    for tail in pchi.KNOWN_CORPORATE_TAILS:
        calls += 1
        try:
            payload = None
            for reg_tpl in (ADSB_LOL_REG_URL, AIRPLANES_REG_URL):
                async with session.get(reg_tpl.format(tail=tail), timeout=timeout) as resp:
                    if resp.status == 200:
                        payload = await resp.json(content_type=None)
                        break
                    else:
                        _record_drop("collector_civic.airplanes_corp_http", f"HTTP {resp.status}")
            if payload is None:
                continue
            rows = pchi.parse_airplanes_live(payload, kind="corporate_jet", observed_on=today)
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
    calls = 0
    try:
        # The file is alphabetical by drug, so it is read to the end and the largest are kept. One page is held at a time: all 14,000 rows
        # together peaked at 139 MB, and this container has 160.
        top: Dict[str, Dict[str, Any]] = {}
        for page in range(CMS_MAX_PAGES):
            calls += 1
            params = {"size": str(CMS_PAGE_ROWS), "offset": str(page * CMS_PAGE_ROWS)}
            async with session.get(CMS_MEDICARE_PARTD_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_civic.cms_medicare_http", f"HTTP {resp.status}")
                    top = {}                    # part of the alphabet is not a ranking
                    break
                batch = await resp.json(content_type=None)
            for r in await asyncio.to_thread(pst.parse_cms_medicare_drugs, batch):
                if r["record_id"] not in top or r["amount_usd"] > top[r["record_id"]]["amount_usd"]:
                    top[r["record_id"]] = r
            top = {r["record_id"]: r for r in heapq.nlargest(CMS_TOP_DRUGS, top.values(), key=lambda r: r["amount_usd"])}
            if len(batch) < CMS_PAGE_ROWS:
                break
        else:
            _record_drop("collector_civic.cms_medicare_unread", f"more than {CMS_MAX_PAGES * CMS_PAGE_ROWS} rows")
        if top:
            rows = list(top.values())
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
                else:
                    _record_drop("collector_civic.cms_open_payments_http", f"HTTP {resp.status}")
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
                else:
                    _record_drop("collector_civic.trade_csl_http", f"HTTP {resp.status}")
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
                else:
                    _record_drop("collector_civic.congress_bills_http", f"HTTP {resp.status}")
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
                else:
                    _record_drop("collector_civic.nlrb_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_civic.nlrb", exc, logger)

    # Wave 7: Keyless DOJ Office of Public Affairs / Antitrust Press Releases RSS
    calls += 1
    try:
        async with session.get(DOJ_ANTITRUST_RSS_URL, timeout=timeout) as resp:
            if resp.status == 200:
                rows = (await asyncio.to_thread(pw7.parse_doj_antitrust_rss, await resp.text()))[:60]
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
            else:
                _record_drop("collector_civic.doj_rss_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_civic.doj_rss", exc, logger)

    return (stored, calls)


async def _dedupe_once(raw_redis: Any, key: str, ttl_sec: int) -> bool:
    """Return True if `key` has not been emitted recently; gracefully returns True if Redis is absent."""
    if raw_redis is None:
        return True
    try:
        return bool(await raw_redis.set(key, "1", nx=True, ex=ttl_sec))
    except Exception as exc:
        swallowed("collector_civic.bridge_dedupe", exc, logger)
        return True


async def _unmark_dedupe(raw_redis: Any, key: str) -> None:
    if raw_redis is None:
        return
    try:
        await raw_redis.delete(key)
    except Exception as exc:
        swallowed("collector_civic.bridge_dedupe_rollback", exc, logger)


def _proposal_dedupe_key(prop: dict) -> str:
    import hashlib
    data = prop.get("data") or {}
    raw = json.dumps(
        {
            "entity_id": prop.get("entity_id"),
            "relation_type": data.get("relation_type"),
            "target_id": data.get("target_id"),
            "source": prop.get("source"),
            "properties": data.get("properties") or {},
        },
        sort_keys=True,
        default=str,
    )
    digest = hashlib.sha256(raw.encode("utf-8", "replace")).hexdigest()[:24]
    return f"sentinel:pub_bridge:prop:{prop.get('entity_id')}:{data.get('relation_type')}:{digest}"


BRIDGE_SEEN_SEC = peb.SEEN_SEC


async def _is_marked(raw_redis: Any, key: str) -> bool:
    try:
        return bool(raw_redis is not None and await raw_redis.exists(key))
    except Exception as exc:
        swallowed("collector_civic.bridge_dedupe", exc, logger)
        return False


async def public_bridge_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    producer: Any = None,
    raw_redis: Any = None,
) -> Tuple[int, int]:
    """Emit threshold-gated Kafka events (Layer 1) and Neo4j ONTOLOGY_PROPOSALS (Layer 2)
    from already-persisted Waves 1-7 TimescaleDB tables (strict persist-before-publish)."""
    if producer is None:
        return (0, 0)

    async def _q(sql: str) -> list:
        try:
            return [dict(r) for r in (await db.query(sql) or [])]
        except Exception as exc:
            swallowed("collector_civic.bridge_query", exc, logger)
            return []

    sec_rf = await _q("SELECT accession, ticker, form, flag_type, severity, filed_date, summary, source_url FROM sec_accounting_red_flags WHERE filed_date >= CURRENT_DATE - 7 ORDER BY filed_date DESC, accession DESC")
    cyber = await _q("SELECT event_id, source, ticker, entity_name, event_date, due_date, individuals_affected, severity, summary FROM cyber_breach_events WHERE event_date >= CURRENT_DATE - 7 ORDER BY event_date DESC, event_id DESC")
    cloud = await _q("SELECT outage_id, provider, ticker, indicator, active_incidents, headline, observed_date FROM cloud_infra_outages WHERE observed_date >= CURRENT_DATE - 2 ORDER BY observed_date DESC, outage_id DESC")
    recalls = await _q("SELECT recall_id, source, ticker, category, hazard_summary, affected_units, recall_date, severity FROM product_safety_recalls WHERE recall_date >= CURRENT_DATE - 7 ORDER BY recall_date DESC, recall_id DESC")
    grants = await _q("SELECT award_id, recipient, ticker, agency, award_kind, amount_usd, start_date FROM federal_grants_loans WHERE start_date >= CURRENT_DATE - 30 ORDER BY start_date DESC, award_id DESC")
    cfpb = await _q("SELECT day, ticker, product, complaint_count, velocity_z FROM cfpb_complaints_daily WHERE day >= CURRENT_DATE - 28 AND velocity_z >= 3.0 ORDER BY day DESC, velocity_z DESC")
    fdic = await _q("SELECT cert, report_date, ticker, bank_name, uninsured_dep_pct, cre_to_equity_pct, stress_flag FROM fdic_bank_stress WHERE stress_flag IN ('elevated', 'failed') AND report_date >= CURRENT_DATE - 120 ORDER BY report_date DESC, cert DESC")
    congress = await _q("SELECT doc_id, member, chamber, party, ticker, side, amount_range, traded_date, filed_date, committee_conflict FROM congress_trades WHERE filed_date >= CURRENT_DATE - 14 AND ticker IS NOT NULL "
                        f"AND {house_ptr.live_rows_sql()} ORDER BY filed_date DESC, doc_id DESC")
    fec = await _q("SELECT committee_id, ticker, recipient_name, amount_usd, cycle FROM fec_pac_contributions WHERE contribution_date >= CURRENT_DATE - 30 AND ticker IS NOT NULL ORDER BY contribution_date DESC, amount_usd DESC LIMIT 500")
    fara = await _q("SELECT reg_num, registrant_name, foreign_principal, country, terminated_date FROM fara_foreign_agents WHERE terminated_date IS NULL AND reg_date >= CURRENT_DATE - 60 ORDER BY reg_date DESC, reg_num DESC LIMIT 500")
    muni = await _q("SELECT source, city, state, agency, ticker, amount_usd FROM municipal_surveillance_contracts WHERE ticker IS NOT NULL AND award_date >= CURRENT_DATE - 60 ORDER BY award_date DESC, amount_usd DESC LIMIT 500")
    aviation = await _q("SELECT sighting_id, kind, icao_hex, tail_number, aircraft_type, ticker, operator, lat, lon, alt_ft, observed_date FROM aviation_intel_sightings WHERE observed_date >= CURRENT_DATE - 3 AND ticker IS NOT NULL ORDER BY observed_date DESC, sighting_id DESC")
    hazards = await _q("SELECT hazard_id, source, title, region, lat, lon, severity, event_date, details FROM physical_hazard_events WHERE source = 'nhc_hurricane' AND event_date >= CURRENT_DATE - 3 ORDER BY event_date DESC, hazard_id DESC")
    sanctions = await _q("SELECT event_id, source, ticker, category, jurisdiction FROM trade_labor_policy_events WHERE source = 'trade_sanctions' AND ticker IS NOT NULL AND event_date >= CURRENT_DATE - 30 ORDER BY event_date DESC, event_id DESC")

    emissions = []
    emissions.extend(peb.build_sec_red_flag_emissions(sec_rf))
    emissions.extend(peb.build_cyber_breach_emissions(cyber))
    emissions.extend(peb.build_cloud_outage_emissions(cloud))
    emissions.extend(peb.build_recall_and_grant_emissions(recalls=recalls, grants=grants))
    emissions.extend(peb.build_alt_reading_emissions(cfpb_rows=cfpb, fdic_rows=fdic, congress_rows=congress))
    emissions.extend(peb.build_aviation_and_hazard_emissions(aviation_rows=aviation, hazard_rows=hazards))

    sent_events = 0
    for topic, key, payload in emissions:
        if sent_events >= 200:
            break
        eid = str(payload.get("event_id") or "")
        dkey = peb.seen_key(eid) if eid else ""
        if dkey and not await _dedupe_once(raw_redis, dkey, BRIDGE_SEEN_SEC):
            continue
        # Only once it is marked as sent: unmarked it is sent again next pass, and a new time each pass would store it as a new row.
        if collection_switches.on(collection_switches.BRIDGE_LIVE_TIMES) and dkey and await _is_marked(raw_redis, dkey):
            payload = peb.stamp_today(payload, datetime.now(timezone.utc))
        try:
            await producer.send(topic, payload, key=key)
            sent_events += 1
        except Exception as exc:
            if dkey:
                await _unmark_dedupe(raw_redis, dkey)
            swallowed("collector_civic.bridge_event_send", exc, logger)

    proposals = []
    proposals.extend(pgp.proposals_from_congress_trades(congress))
    proposals.extend(pgp.proposals_from_fec_pacs(fec))
    proposals.extend(pgp.proposals_from_fara(fara))
    proposals.extend(pgp.proposals_from_muni_contracts_and_grants(muni_contracts=muni, federal_grants=grants))
    proposals.extend(pgp.proposals_from_aviation_and_cyber(aviation=aviation, cyber=cyber, sanctions=sanctions))

    sent_props = 0
    for prop in proposals:
        if sent_props >= 300:
            break
        dkey = _proposal_dedupe_key(prop)
        if not await _dedupe_once(raw_redis, dkey, BRIDGE_SEEN_SEC):
            continue
        try:
            await producer.send(Topics.ONTOLOGY_PROPOSALS, prop, key=str(prop.get("entity_id") or ""))
            sent_props += 1
        except Exception as exc:
            await _unmark_dedupe(raw_redis, dkey)
            swallowed("collector_civic.bridge_prop_send", exc, logger)

    return (sent_events, sent_props)
