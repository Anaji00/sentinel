"""
services/api_gateway/routes/public_data.py

Read-only API Gateway endpoints exposing the 15 free public data expansion feeds:
  - GET /api/v1/public-data/overview
  - GET /api/v1/public-data/ticker/{ticker}
  - GET /api/v1/public-data/civic
  - GET /api/v1/public-data/macro
"""
from __future__ import annotations

import logging
import re
from datetime import date, datetime
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException, Query

from services.api_gateway.dependencies import get_db
from shared.utils.public_physical_dev import USGS_RIVER_GAUGES
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role

logger = logging.getLogger("api_gateway.public_data")

router = APIRouter(prefix="/api/v1/public-data", tags=["Public Data Expansion"])

_TICKER_RE = re.compile(r"^[A-Z0-9.\-]{1,12}$")


def _clean_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, (date, datetime)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


async def _safe_query(db: Any, sql: str, *args: Any, site: str) -> List[Dict[str, Any]]:
    if db is None:
        return []
    try:
        rows = await db.query(sql, *args) or []
        return [_clean_row(dict(r)) for r in rows]
    except Exception as exc:
        swallowed(site, exc, logger)
        return []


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
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Coverage counts across all 15 public data expansion feeds."""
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
    )
    counts: Dict[str, int] = {}
    for table, key in tables:
        counts[key] = await _safe_count(db, table, site=f"api_gateway.public_data.count.{key}")

    alt_rows = await _safe_query(
        db,
        """
        SELECT feed, COUNT(*) AS n, MAX(obs_date) AS latest_date
        FROM alt_series
        WHERE feed = ANY($1)
        GROUP BY feed
        """,
        [
            "eia_grid", "eia_natgas", "hf_models", "pypi_downloads",
            "github_stars", "usgs_water", "usda_crops", "defillama_stables", "defillama_fees",
        ],
        site="api_gateway.public_data.alt_counts",
    )
    series_feeds = {
        r["feed"]: {"count": int(r.get("n") or 0), "latest_date": r.get("latest_date")}
        for r in alt_rows
    }
    return {
        "counts": counts,
        "series_feeds": series_feeds,
        "total_records": sum(counts.values()) + sum(v["count"] for v in series_feeds.values()),
    }


@router.get("/ticker/{ticker}")
async def get_ticker_public_data(
    ticker: str,
    limit: int = Query(15, ge=1, le=100),
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Unified public-record dossier for a single stock ticker."""
    sym = str(ticker or "").strip().upper()
    if not _TICKER_RE.match(sym):
        raise HTTPException(status_code=400, detail="Invalid stock ticker.")

    congress_trades = await _safe_query(
        db,
        """
        SELECT doc_id, member, chamber, party, state, side, amount_range,
               traded_date, filed_date, committee_conflict, source_url
        FROM congress_trades
        WHERE ticker = $1
        ORDER BY traded_date DESC, filed_date DESC
        LIMIT $2
        """,
        sym, limit,
        site="api_gateway.public_data.ticker.congress",
    )
    pac_contributions = await _safe_query(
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
    )
    exec_comp = await _safe_query(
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
    )
    cfpb = await _safe_query(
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
    )
    recalls = await _safe_query(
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
    )
    workforce = await _safe_query(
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
    )
    innovation = await _safe_query(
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
    )
    muni_contracts = await _safe_query(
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
    )
    env_safety = await _safe_query(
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
    )
    foundations = await _safe_query(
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
    )
    dev_adoption = await _safe_query(
        db,
        """
        SELECT DISTINCT ON (feed, series) feed, series, obs_date, value
        FROM alt_series
        WHERE feed IN ('hf_models', 'pypi_downloads', 'github_stars')
          AND series LIKE $1
        ORDER BY feed, series, obs_date DESC, first_seen_at DESC
        LIMIT 20
        """,
        f"%:{sym}:%",
        site="api_gateway.public_data.ticker.dev",
    )

    total_hits = sum(
        len(x)
        for x in (
            congress_trades, pac_contributions, exec_comp, cfpb, recalls,
            workforce, innovation, muni_contracts, env_safety, foundations, dev_adoption,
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
    }


@router.get("/civic")
async def get_public_civic_feed(
    limit: int = Query(25, ge=1, le=100),
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Latest records across political money, foreign agents, city police contracts, CEO pay, and violations."""
    congress_trades = await _safe_query(
        db,
        """
        SELECT doc_id, member, chamber, party, state, ticker, asset_description,
               side, amount_range, traded_date, filed_date, committee_conflict, source_url
        FROM congress_trades
        ORDER BY filed_date DESC, traded_date DESC
        LIMIT $1
        """,
        limit,
        site="api_gateway.public_data.civic.congress",
    )
    pac_contributions = await _safe_query(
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
    )
    fara = await _safe_query(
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
    )
    municipal_contracts = await _safe_query(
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
    )
    exec_comp = await _safe_query(
        db,
        """
        SELECT ticker, fiscal_year, ceo_comp_usd, median_worker_usd, pay_ratio, say_on_pay_for_pct, filed_date
        FROM executive_comp_proxy
        ORDER BY pay_ratio DESC NULLS LAST, ceo_comp_usd DESC NULLS LAST
        LIMIT $1
        """,
        limit,
        site="api_gateway.public_data.civic.exec_comp",
    )
    env_safety = await _safe_query(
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
    )
    foundations = await _safe_query(
        db,
        """
        SELECT ein, org_name, linked_ticker, tax_year, revenue_usd, assets_usd, grants_usd, city, state
        FROM nonprofit_990_links
        ORDER BY assets_usd DESC NULLS LAST
        LIMIT $1
        """,
        limit,
        site="api_gateway.public_data.civic.990",
    )
    cfpb_spikes = await _safe_query(
        db,
        """
        SELECT day, ticker, company_name, product, complaint_count, timely_pct, velocity_z
        FROM cfpb_complaints_daily
        ORDER BY velocity_z DESC NULLS LAST, complaint_count DESC
        LIMIT $1
        """,
        limit,
        site="api_gateway.public_data.civic.cfpb",
    )
    safety_recalls = await _safe_query(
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
    }


@router.get("/macro")
async def get_public_macro_feed(
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Latest physical-world, AI-developer adoption, and stablecoin liquidity snapshots from `alt_series`."""
    latest = await _safe_query(
        db,
        """
        SELECT DISTINCT ON (feed, series) feed, series, obs_date, value
        FROM alt_series
        WHERE feed = ANY($1)
        ORDER BY feed, series, obs_date DESC, first_seen_at DESC
        """,
        [
            "eia_grid", "eia_natgas", "hf_models", "pypi_downloads",
            "github_stars", "usgs_water", "usda_crops", "defillama_stables", "defillama_fees",
        ],
        site="api_gateway.public_data.macro.latest",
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

    return {
        "eia_grid": by_feed.get("eia_grid", []),
        "eia_natgas": by_feed.get("eia_natgas", []),
        "hf_models": by_feed.get("hf_models", []),
        "pypi_downloads": by_feed.get("pypi_downloads", []),
        "github_stars": by_feed.get("github_stars", []),
        "usgs_water": water_alerts or by_feed.get("usgs_water", []),
        "usda_crops": by_feed.get("usda_crops", []),
        "defillama_stables": by_feed.get("defillama_stables", []),
        "defillama_fees": by_feed.get("defillama_fees", []),
    }
