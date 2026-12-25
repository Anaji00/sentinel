"""
services/api_gateway/routes/public_data.py

Read-only API Gateway endpoints exposing all 29 free public data expansion feeds
(Waves 1–3 + Waves 4–6):
  - GET /api/v1/public-data/overview
  - GET /api/v1/public-data/ticker/{ticker}
  - GET /api/v1/public-data/civic
  - GET /api/v1/public-data/macro
  - GET /api/v1/public-data/risk-radar
"""
from __future__ import annotations

import asyncio
import logging
import re
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from services.api_gateway.dependencies import get_db, get_redis_optional
from shared.utils.public_liquidity_credit import compute_net_dollar_liquidity_b
from shared.utils.public_physical_dev import USGS_RIVER_GAUGES
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json

logger = logging.getLogger("api_gateway.public_data")

router = APIRouter(prefix="/api/v1/public-data", tags=["Public Data Expansion"])

_TICKER_RE = re.compile(r"^[A-Z0-9.\-]{1,12}$")

_ALL_SERIES_FEEDS = [
    "eia_grid", "eia_natgas", "hf_models", "pypi_downloads",
    "github_stars", "usgs_water", "usda_crops", "defillama_stables", "defillama_fees",
    "treasury_dts", "nyfed_liquidity", "nrc_nuclear", "housing_markets", "space_weather",
    "tsa_travel", "stb_rail", "lmp_power", "steam_players", "consumer_apps",
]


def _clean_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, (date, datetime)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


async def _query_or_none(db: Any, sql: str, *args: Any, site: str) -> Optional[List[Dict[str, Any]]]:
    """Rows, or None when they could not be read, so a caller can tell an outage from an empty table."""
    if db is None:
        return None
    try:
        rows = await db.query(sql, *args) or []
        return [_clean_row(dict(r)) for r in rows]
    except Exception as exc:
        swallowed(site, exc, logger)
        return None


async def _safe_query(db: Any, sql: str, *args: Any, site: str) -> List[Dict[str, Any]]:
    return await _query_or_none(db, sql, *args, site=site) or []


async def _safe_count(db: Any, table: str, site: str) -> int:
    rows = await _safe_query(db, f"SELECT COUNT(*) AS n FROM {table}", site=site)
    if not rows:
        return 0
    try:
        return int(rows[0].get("n") or 0)
    except (TypeError, ValueError):
        return 0


@router.get("/overview")
async def get_public_data_overview(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_optional),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Coverage counts across all 29 free public data expansion feeds."""
    async def _compute() -> Dict[str, Any]:
        tables = (
            ("congress_trades", "congress_trades"),
            ("fec_pac_contributions", "fec_pac"),
            ("fara_foreign_agents", "fara"),
            ("cfpb_complaints_daily", "cfpb"),
            ("executive_comp_proxy", "exec_comp"),
            ("product_safety_recalls", "safety_recalls"),
            ("workforce_signals", "workforce"),
            ("innovation_filings", "innovation"),
            ("municipal_surveillance_contracts", "municipal_surveillance"),
            ("environmental_safety_violations", "env_safety"),
            ("nonprofit_990_links", "nonprofit_990"),
            ("fdic_bank_stress", "fdic_bank_stress"),
            ("sec_accounting_red_flags", "sec_red_flags"),
            ("cyber_breach_events", "cyber_breaches"),
            ("clinical_trial_catalysts", "clinical_trials"),
            ("aviation_intel_sightings", "aviation_intel"),
            ("physical_hazard_events", "physical_hazards"),
            ("cloud_infra_outages", "cloud_outages"),
            ("federal_grants_loans", "federal_grants"),
            ("healthcare_money_flows", "healthcare_money"),
            ("trade_labor_policy_events", "trade_labor_policy"),
            ("sec_capital_events", "sec_capital_events"),
        )
        union_sql = " UNION ALL ".join(
            f"SELECT '{key}' AS k, COUNT(*)::bigint AS n FROM {table}"
            for table, key in tables
        )
        count_rows, alt_rows = await asyncio.gather(
            _safe_query(db, union_sql, site="api_gateway.public_data.count.union"),
            _safe_query(
                db,
                """
                SELECT feed, COUNT(*) AS n, MAX(obs_date) AS latest_date
                FROM alt_series
                WHERE feed = ANY($1)
                GROUP BY feed
                """,
                _ALL_SERIES_FEEDS,
                site="api_gateway.public_data.alt_counts",
            ),
        )
        if count_rows and all(r.get("k") for r in count_rows):
            counts: Dict[str, int] = {key: 0 for _, key in tables}
            for r in count_rows:
                k = str(r.get("k") or "")
                if k in counts:
                    try:
                        counts[k] = int(r.get("n") or 0)
                    except (TypeError, ValueError):
                        counts[k] = 0
        else:
            # Fallback if any table has not been migrated yet: run individual safe counts concurrently.
            vals = await asyncio.gather(
                *(_safe_count(db, table, site=f"api_gateway.public_data.count.{key}") for table, key in tables)
            )
            counts = {key: val for (_, key), val in zip(tables, vals)}
        series_feeds = {
            r["feed"]: {"count": int(r.get("n") or 0), "latest_date": r.get("latest_date")}
            for r in alt_rows
        }
        return {
            "counts": counts,
            "series_feeds": series_feeds,
            "total_records": sum(counts.values()) + sum(v["count"] for v in series_feeds.values()),
        }

    raw = getattr(redis, "raw", redis) if redis is not None else None
    if raw is not None and hasattr(raw, "get") and hasattr(raw, "set"):
        return await cached_json(raw, cache_key("public_data_overview"), _compute, ttl=60, max_stale=300)
    return await _compute()


@router.get("/ticker/{ticker}")
async def get_ticker_public_data(
    ticker: str,
    limit: int = Query(15, ge=1, le=100),
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_optional),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Unified public-record dossier for a single stock ticker across Waves 1–6."""
    sym = str(ticker or "").strip().upper()
    if not _TICKER_RE.match(sym):
        raise HTTPException(status_code=400, detail="Invalid stock ticker.")

    raw = getattr(redis, "raw", redis) if redis is not None else None
    if raw is not None and hasattr(raw, "get") and hasattr(raw, "set"):
        return await cached_json(
            raw,
            cache_key("public_data_ticker", ticker=sym, limit=limit),
            lambda: _compute_ticker_public_data(sym, limit, db),
            ttl=60,
            max_stale=300,
        )
    return await _compute_ticker_public_data(sym, limit, db)


async def _compute_ticker_public_data(sym: str, limit: int, db: Any) -> Dict[str, Any]:

    (
        congress_trades,
        pac_contributions,
        exec_comp,
        cfpb,
        recalls,
        workforce,
        innovation,
        muni_contracts,
        env_safety,
        foundations,
        dev_adoption,
        sec_red_flags,
        fdic_stress,
        cyber_breaches,
        clinical_trials,
        federal_grants,
        healthcare_money,
        cloud_outages,
        trade_labor,
        aviation,
        sec_capital_events,
    ) = await asyncio.gather(
        _safe_query(
            db,
            """
            SELECT doc_id, member, chamber, party, state, asset_description, asset_type, side, amount_range,
                   traded_date, filed_date, committee_conflict, source_url
            FROM congress_trades
            WHERE ticker = $1
            ORDER BY traded_date DESC, filed_date DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.congress",
        ),
        _safe_query(
            db,
            """
            SELECT committee_name, recipient_name, recipient_party, recipient_office,
                   amount_usd, contribution_date, cycle
            FROM fec_pac_contributions
            WHERE ticker = $1
            ORDER BY contribution_date DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.fec",
        ),
        _safe_query(
            db,
            """
            SELECT fiscal_year, ceo_name, ceo_comp_usd, median_worker_usd,
                   pay_ratio, say_on_pay_for_pct, filed_date
            FROM executive_comp_proxy
            WHERE ticker = $1
            ORDER BY fiscal_year DESC
            LIMIT 5
            """,
            sym,
            site="api_gateway.public_data.ticker.exec_comp",
        ),
        _safe_query(
            db,
            """
            SELECT day, product, complaint_count, timely_pct, velocity_z
            FROM cfpb_complaints_daily
            WHERE ticker = $1
            ORDER BY day DESC, complaint_count DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.cfpb",
        ),
        _safe_query(
            db,
            """
            SELECT recall_id, source, category, hazard_summary, affected_units, recall_date, severity
            FROM product_safety_recalls
            WHERE ticker = $1
            ORDER BY recall_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.recalls",
        ),
        _safe_query(
            db,
            """
            SELECT source, state, city, headcount, wage_median_usd, effective_date, kind
            FROM workforce_signals
            WHERE ticker = $1
            ORDER BY effective_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.workforce",
        ),
        _safe_query(
            db,
            """
            SELECT filing_id, source, title, category, filed_date
            FROM innovation_filings
            WHERE ticker = $1
            ORDER BY filed_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.innovation",
        ),
        _safe_query(
            db,
            """
            SELECT source, city, state, agency, vendor, amount_usd, award_date, description, url
            FROM municipal_surveillance_contracts
            WHERE ticker = $1
            ORDER BY award_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.muni",
        ),
        _safe_query(
            db,
            """
            SELECT source, facility_name, state, penalty_usd, violation_date, summary
            FROM environmental_safety_violations
            WHERE ticker = $1
            ORDER BY violation_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.env",
        ),
        _safe_query(
            db,
            """
            SELECT ein, org_name, tax_year, revenue_usd, assets_usd, grants_usd, city, state
            FROM nonprofit_990_links
            WHERE linked_ticker = $1
            ORDER BY assets_usd DESC NULLS LAST
            LIMIT 8
            """,
            sym,
            site="api_gateway.public_data.ticker.990",
        ),
        _safe_query(
            db,
            """
            SELECT DISTINCT ON (feed, series) feed, series, obs_date, value
            FROM alt_series
            WHERE feed IN ('hf_models', 'pypi_downloads', 'github_stars', 'nrc_nuclear', 'steam_players', 'consumer_apps', 'stb_rail')
              AND series LIKE $1
            ORDER BY feed, series, obs_date DESC, first_seen_at DESC
            LIMIT 20
            """,
            f"%:{sym}:%",
            site="api_gateway.public_data.ticker.dev",
        ),
        _safe_query(
            db,
            """
            SELECT accession, form, flag_type, severity, filed_date, summary, source_url
            FROM sec_accounting_red_flags
            WHERE ticker = $1
            ORDER BY filed_date DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.red_flags",
        ),
        _safe_query(
            db,
            """
            SELECT cert, report_date, bank_name, state, assets_m, deposits_m,
                   uninsured_dep_pct, cre_to_equity_pct, stress_flag
            FROM fdic_bank_stress
            WHERE ticker = $1
            ORDER BY report_date DESC
            LIMIT 4
            """,
            sym,
            site="api_gateway.public_data.ticker.fdic",
        ),
        _safe_query(
            db,
            """
            SELECT event_id, source, entity_name, event_date, due_date,
                   individuals_affected, severity, summary
            FROM cyber_breach_events
            WHERE ticker = $1
            ORDER BY event_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.cyber",
        ),
        _safe_query(
            db,
            """
            SELECT nct_id, sponsor, title, phase, status, condition, enrollment, primary_completion_date
            FROM clinical_trial_catalysts
            WHERE ticker = $1
            ORDER BY primary_completion_date ASC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.trials",
        ),
        _safe_query(
            db,
            """
            SELECT award_id, recipient, agency, award_kind, amount_usd, start_date, description
            FROM federal_grants_loans
            WHERE ticker = $1
            ORDER BY amount_usd DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.grants",
        ),
        _safe_query(
            db,
            """
            SELECT record_id, source, manufacturer, drug_or_product, program_year, amount_usd, beneficiaries, summary
            FROM healthcare_money_flows
            WHERE ticker = $1
            ORDER BY amount_usd DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.cms",
        ),
        _safe_query(
            db,
            """
            SELECT outage_id, provider, indicator, active_incidents, headline, observed_date
            FROM cloud_infra_outages
            WHERE ticker = $1
            ORDER BY observed_date DESC
            LIMIT 6
            """,
            sym,
            site="api_gateway.public_data.ticker.cloud",
        ),
        _safe_query(
            db,
            """
            SELECT event_id, source, entity_or_subject, category, jurisdiction, event_date, summary, url
            FROM trade_labor_policy_events
            WHERE ticker = $1
            ORDER BY event_date DESC NULLS LAST
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.trade_labor",
        ),
        _safe_query(
            db,
            """
            SELECT sighting_id, kind, tail_number, callsign, aircraft_type, operator, lat, lon, alt_ft, observed_date
            FROM aviation_intel_sightings
            WHERE ticker = $1
            ORDER BY observed_date DESC
            LIMIT 8
            """,
            sym,
            site="api_gateway.public_data.ticker.aviation",
        ),
        _safe_query(
            db,
            """
            SELECT accession, form, event_kind, filed_date, summary, source_url
            FROM sec_capital_events
            WHERE ticker = $1
            ORDER BY filed_date DESC
            LIMIT $2
            """,
            sym, limit,
            site="api_gateway.public_data.ticker.capital_events",
        ),
    )

    total_hits = sum(
        len(x)
        for x in (
            congress_trades, pac_contributions, exec_comp, cfpb, recalls,
            workforce, innovation, muni_contracts, env_safety, foundations, dev_adoption,
            sec_red_flags, fdic_stress, cyber_breaches, clinical_trials,
            federal_grants, healthcare_money, cloud_outages, trade_labor, aviation,
            sec_capital_events,
        )
    )
    return {
        "ticker": sym,
        "total_hits": total_hits,
        "congress_trades": congress_trades,
        "pac_contributions": pac_contributions,
        "executive_comp": exec_comp,
        "cfpb_complaints": cfpb,
        "safety_recalls": recalls,
        "workforce": workforce,
        "innovation": innovation,
        "municipal_surveillance": muni_contracts,
        "environmental_safety": env_safety,
        "foundations_990": foundations,
        "dev_adoption": dev_adoption,
        "sec_red_flags": sec_red_flags,
        "fdic_bank_stress": fdic_stress,
        "cyber_breaches": cyber_breaches,
        "clinical_trials": clinical_trials,
        "federal_grants": federal_grants,
        "healthcare_money": healthcare_money,
        "cloud_outages": cloud_outages,
        "trade_labor_policy": trade_labor,
        "aviation_sightings": aviation,
        "sec_capital_events": sec_capital_events,
    }


@router.get("/civic")
async def get_public_civic_feed(
    limit: int = Query(25, ge=1, le=100),
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Latest records across political money, foreign agents, city police contracts, grants, CMS, cyber, and red flags."""
    (
        congress_trades,
        pac_contributions,
        fara,
        municipal_contracts,
        exec_comp,
        env_safety,
        foundations,
        cfpb_spikes,
        safety_recalls,
        federal_grants,
        healthcare_money,
        cyber_breaches,
        sec_red_flags,
        trade_labor,
        sec_capital_events,
    ) = await asyncio.gather(
        _safe_query(
            db,
            """
            SELECT doc_id, member, chamber, party, state, ticker, asset_description, asset_type,
                   side, amount_range, traded_date, filed_date, committee_conflict, source_url
            FROM congress_trades
            ORDER BY filed_date DESC, traded_date DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.congress",
        ),
        _safe_query(
            db,
            """
            SELECT committee_name, ticker, recipient_name, recipient_party, recipient_office,
                   amount_usd, contribution_date, cycle
            FROM fec_pac_contributions
            ORDER BY contribution_date DESC, amount_usd DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.fec",
        ),
        _safe_query(
            db,
            """
            SELECT reg_num, registrant_name, foreign_principal, country, reg_date, terminated_date
            FROM fara_foreign_agents
            WHERE terminated_date IS NULL
            ORDER BY reg_date DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.fara",
        ),
        _safe_query(
            db,
            """
            SELECT record_id, source, city, state, agency, vendor, ticker,
                   amount_usd, award_date, description, url
            FROM municipal_surveillance_contracts
            ORDER BY award_date DESC NULLS LAST, amount_usd DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.muni",
        ),
        _safe_query(
            db,
            """
            SELECT ticker, fiscal_year, ceo_comp_usd, median_worker_usd, pay_ratio, say_on_pay_for_pct, filed_date
            FROM executive_comp_proxy
            ORDER BY pay_ratio DESC NULLS LAST, ceo_comp_usd DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.exec_comp",
        ),
        _safe_query(
            db,
            """
            SELECT case_id, source, ticker, company_name, facility_name, state,
                   penalty_usd, violation_date, summary
            FROM environmental_safety_violations
            ORDER BY penalty_usd DESC NULLS LAST, violation_date DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.env",
        ),
        _safe_query(
            db,
            """
            SELECT ein, org_name, linked_ticker, tax_year, revenue_usd, assets_usd, grants_usd, city, state
            FROM nonprofit_990_links
            ORDER BY assets_usd DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.990",
        ),
        _safe_query(
            db,
            """
            SELECT day, ticker, company_name, product, complaint_count, timely_pct, velocity_z
            FROM cfpb_complaints_daily
            ORDER BY velocity_z DESC NULLS LAST, complaint_count DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.cfpb",
        ),
        _safe_query(
            db,
            """
            SELECT recall_id, source, ticker, company_name, category, hazard_summary,
                   affected_units, recall_date, severity
            FROM product_safety_recalls
            ORDER BY recall_date DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.recalls",
        ),
        _safe_query(
            db,
            """
            SELECT award_id, recipient, ticker, agency, award_kind, amount_usd, start_date, description
            FROM federal_grants_loans
            ORDER BY amount_usd DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.grants",
        ),
        _safe_query(
            db,
            """
            SELECT record_id, source, ticker, manufacturer, drug_or_product, program_year, amount_usd, beneficiaries, summary
            FROM healthcare_money_flows
            ORDER BY amount_usd DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.cms",
        ),
        _safe_query(
            db,
            """
            SELECT event_id, source, ticker, entity_name, event_date, due_date, individuals_affected, severity, summary
            FROM cyber_breach_events
            ORDER BY event_date DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.cyber",
        ),
        _safe_query(
            db,
            """
            SELECT accession, ticker, form, flag_type, severity, filed_date, summary, source_url
            FROM sec_accounting_red_flags
            ORDER BY filed_date DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.red_flags",
        ),
        _safe_query(
            db,
            """
            SELECT event_id, source, ticker, entity_or_subject, category, jurisdiction, event_date, summary, url
            FROM trade_labor_policy_events
            ORDER BY event_date DESC NULLS LAST
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.trade_labor",
        ),
        _safe_query(
            db,
            """
            SELECT accession, ticker, form, event_kind, filed_date, summary, source_url
            FROM sec_capital_events
            ORDER BY filed_date DESC
            LIMIT $1
            """,
            limit,
            site="api_gateway.public_data.civic.capital_events",
        ),
    )
    return {
        "congress_trades": congress_trades,
        "pac_contributions": pac_contributions,
        "fara_agents": fara,
        "municipal_surveillance": municipal_contracts,
        "executive_comp": exec_comp,
        "environmental_safety": env_safety,
        "foundations_990": foundations,
        "cfpb_spikes": cfpb_spikes,
        "safety_recalls": safety_recalls,
        "federal_grants": federal_grants,
        "healthcare_money": healthcare_money,
        "cyber_breaches": cyber_breaches,
        "sec_red_flags": sec_red_flags,
        "trade_labor_policy": trade_labor,
        "sec_capital_events": sec_capital_events,
    }


@router.get("/macro")
async def get_public_macro_feed(
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Latest physical-world, liquidity, nuclear, housing, space-weather, cloud, AI-dev, and DeFi snapshots."""
    latest, cloud_outages, physical_hazards = await asyncio.gather(
        _safe_query(
            db,
            """
            SELECT DISTINCT ON (feed, series) feed, series, obs_date, value
            FROM alt_series
            WHERE feed = ANY($1)
            ORDER BY feed, series, obs_date DESC, first_seen_at DESC
            """,
            _ALL_SERIES_FEEDS,
            site="api_gateway.public_data.macro.latest",
        ),
        _safe_query(
            db,
            """
            SELECT DISTINCT ON (provider) outage_id, provider, ticker, indicator, active_incidents, headline, observed_date
            FROM cloud_infra_outages
            ORDER BY provider, observed_date DESC
            """,
            site="api_gateway.public_data.macro.cloud",
        ),
        _safe_query(
            db,
            """
            SELECT hazard_id, source, title, region, lat, lon, severity, event_date, details
            FROM physical_hazard_events
            WHERE source = 'nhc_hurricane'
            ORDER BY event_date DESC
            LIMIT 12
            """,
            site="api_gateway.public_data.macro.hazards",
        ),
    )
    by_feed: Dict[str, List[Dict[str, Any]]] = {}
    for row in latest:
        by_feed.setdefault(row["feed"], []).append(row)

    gauge_thresholds = {series: (label, low_ft) for _, series, label, low_ft in USGS_RIVER_GAUGES}
    water_alerts: List[Dict[str, Any]] = []
    for row in by_feed.get("usgs_water", []):
        meta = gauge_thresholds.get(row["series"])
        if meta:
            label, low_ft = meta
            val = float(row["value"])
            water_alerts.append({
                "series": row["series"],
                "label": label,
                "obs_date": row["obs_date"],
                "stage_ft": val,
                "low_water_threshold_ft": low_ft,
                "low_water_alert": val <= low_ft,
            })

    # Compute live US Dollar liquidity plumbing snapshot (TGA + ON RRP - SRF).
    series_val = {r["series"]: float(r["value"]) for r in latest if r.get("value") is not None}
    dollar_liquidity = compute_net_dollar_liquidity_b(
        tga_millions=series_val.get("tga:closing_balance_m"),
        rrp_billions=series_val.get("nyfed:on_rrp_b"),
        srf_billions=series_val.get("nyfed:srf_b", 0.0),
    )

    return {
        "dollar_liquidity": dollar_liquidity,
        "treasury_dts": by_feed.get("treasury_dts", []),
        "nyfed_liquidity": by_feed.get("nyfed_liquidity", []),
        "nrc_nuclear": by_feed.get("nrc_nuclear", []),
        "housing_markets": by_feed.get("housing_markets", []),
        "space_weather": by_feed.get("space_weather", []),
        "cloud_outages": cloud_outages,
        "physical_hazards": physical_hazards,
        "eia_grid": by_feed.get("eia_grid", []),
        "eia_natgas": by_feed.get("eia_natgas", []),
        "hf_models": by_feed.get("hf_models", []),
        "pypi_downloads": by_feed.get("pypi_downloads", []),
        "github_stars": by_feed.get("github_stars", []),
        "usgs_water": water_alerts or by_feed.get("usgs_water", []),
        "usda_crops": by_feed.get("usda_crops", []),
        "defillama_stables": by_feed.get("defillama_stables", []),
        "defillama_fees": by_feed.get("defillama_fees", []),
        "tsa_travel": by_feed.get("tsa_travel", []),
        "stb_rail": by_feed.get("stb_rail", []),
        "lmp_power": by_feed.get("lmp_power", []),
        "steam_players": by_feed.get("steam_players", []),
        "consumer_apps": by_feed.get("consumer_apps", []),
    }


# What counts as current on the risk radar, by domain. Without a window every domain is lit for good: 25 past bank failures sort
# first, an outage day keeps its last row, and a trial whose date has passed is the earliest one there is (review, 23 Dec 2026).
_RADAR_SQL: Dict[str, str] = {
    # Call reports are quarterly and land about two months after the quarter ends, hence 180 days. The newest report per bank
    # decides, so one that has recovered drops off.
    "fdic_bank_stress": """
        SELECT * FROM (
            SELECT DISTINCT ON (cert) cert, report_date, ticker, bank_name, state, assets_m, deposits_m,
                   uninsured_dep_pct, cre_to_equity_pct, stress_flag
            FROM fdic_bank_stress
            WHERE report_date >= CURRENT_DATE - 180
            ORDER BY cert, report_date DESC
        ) latest
        WHERE stress_flag IN ('elevated', 'failed')
        ORDER BY CASE WHEN stress_flag = 'failed' THEN 0 ELSE 1 END, uninsured_dep_pct DESC NULLS LAST
        LIMIT $1
    """,
    "sec_red_flags": """
        SELECT accession, ticker, form, flag_type, severity, filed_date, summary, source_url
        FROM sec_accounting_red_flags
        WHERE filed_date >= CURRENT_DATE - 30
        ORDER BY filed_date DESC
        LIMIT $1
    """,
    "cyber_breaches": """
        SELECT event_id, source, ticker, entity_name, event_date, due_date, individuals_affected, severity, summary
        FROM cyber_breach_events
        WHERE event_date >= CURRENT_DATE - 30
        ORDER BY event_date DESC
        LIMIT $1
    """,
    "clinical_trials": """
        SELECT nct_id, ticker, sponsor, title, phase, status, condition, enrollment, primary_completion_date
        FROM clinical_trial_catalysts
        WHERE primary_completion_date BETWEEN CURRENT_DATE AND CURRENT_DATE + 90
        ORDER BY primary_completion_date ASC
        LIMIT $1
    """,
    "aviation_sightings": """
        SELECT sighting_id, kind, tail_number, callsign, aircraft_type, ticker, operator, lat, lon, alt_ft, observed_date
        FROM aviation_intel_sightings
        WHERE observed_date >= CURRENT_DATE - 3
        ORDER BY observed_date DESC
        LIMIT $1
    """,
    # One row per provider and day, rewritten on every four-hourly pass. The newest row per provider is its state now; one not
    # refreshed for two passes says nothing about now.
    "active_cloud_outages": """
        SELECT * FROM (
            SELECT DISTINCT ON (provider) outage_id, provider, ticker, indicator, active_incidents, headline, observed_date,
                   ingested_at
            FROM cloud_infra_outages
            ORDER BY provider, observed_date DESC, ingested_at DESC
        ) latest
        WHERE (active_incidents > 0 OR indicator <> 'none') AND ingested_at >= NOW() - INTERVAL '9 hours'
        ORDER BY active_incidents DESC, provider
        LIMIT $1
    """,
}


@router.get("/risk-radar")
async def get_public_risk_radar(
    limit: int = Query(15, ge=1, le=50),
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Cross-domain early-warning radar: bank stress, accounting red flags, cyber KEVs, trials, outages & jets.

    Current rows only. `unavailable` names the domains that could not be read, whose empty list says nothing about risk."""
    names = list(_RADAR_SQL)
    results = await asyncio.gather(
        *(_query_or_none(db, _RADAR_SQL[n], limit, site=f"api_gateway.public_data.radar.{n}") for n in names)
    )
    out: Dict[str, Any] = {n: rows or [] for n, rows in zip(names, results)}
    out["unavailable"] = [n for n, rows in zip(names, results) if rows is None]
    return out
