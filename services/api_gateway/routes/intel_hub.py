"""
services/api_gateway/routes/intel_hub.py

User-facing Desk Hub endpoints wrapping pure builders in `shared/utils/user_intel.py`:
  - GET /api/v1/intel/blast-radius?tickers=NVDA,XOM,TSM
  - GET /api/v1/intel/ripple?node=fab:tsmc_hsinchu
  - GET /api/v1/intel/morning-brief
  - GET /api/v1/intel/timeline/{ticker}
  - GET /api/v1/intel/energy-freight
  - GET /api/v1/intel/catalysts
  - GET /api/v1/intel/receipts?include_context=false
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Query

from services.api_gateway.dependencies import get_db, get_redis_client
from services.api_gateway.routes.places import PlaceCard, place_cards, read_counts
from shared.utils import feed_status
from shared.utils import measured_moves as mm
from shared.utils import place_exposure
from shared.utils import sensitive_places as sp
from shared.utils import switches
from shared.utils import user_intel as ui
from shared.utils import tracker_watch
from shared.utils.ais_area_store import read_not_heard
from shared.utils.ais_areas import last_busy_day
from shared.utils.asset_universe import load_asset_kinds
from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
from shared.utils.conflict_zones import FEED_STATUS_KEY
from shared.utils.country_risk import COUNTRY_RISK_KEY
from shared.utils.development_calls import as_time
from shared.utils.filing_items import normalise
from shared.utils.infra_assets import get_asset_index
from shared.utils.heartbeat import get_all_heartbeats_status, read_feed_window
from shared.utils.kalshi_consensus import KALSHI_CONSENSUS_KEY
from shared.utils.house_ptr import live_rows_sql
from shared.utils.osint_features import OSINT_EVIDENCE_KEY
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.status_keys import DRIFT_REPORT_KEY, HAWKES_SECTOR_SUMMARY_KEY, ML_MODEL_INVENTORY_KEY
from shared.utils.ownership import group_holders, regrouped_managers
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role

logger = logging.getLogger("api_gateway.intel_hub")
_NY = ZoneInfo("America/New_York")

router = APIRouter(prefix="/api/v1/intel", tags=["Intel Hub"])


def _loads(raw: Any) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
    except (ValueError, TypeError):
        return None


async def _safe_query(db: Any, sql: str, *args: Any, site: str) -> List[Dict[str, Any]]:
    if db is None:
        return []
    try:
        rows = await db.query(sql, *args) or []
        return [dict(r) for r in rows]
    except Exception as exc:
        swallowed(site, exc, logger)
        return []


def newest(order: str) -> str:
    """Puts a stock's newest rows first once the owner switches it on: which rows are read moves the policy score of a stock with more than 20."""
    return f" ORDER BY {order}" if switches.set_on(switches.POLICY_NEWEST_ROWS) else ""


# One read, so a failed one cannot pass for "no filing": `newest` is when any company's filing last arrived.
_RECENT_8K_SQL = """
    SELECT s.newest, f.filed_at, f.items FROM (SELECT max(first_seen_at) AS newest FROM eight_k_filings) s
    LEFT JOIN eight_k_filings f ON f.ticker = ANY($1::text[]) AND f.filed_at >= NOW() - INTERVAL '45 days'
"""


# The periodic reports filed since a late notice could last count. Balance-sheet totals only: a cover page is dated weeks after the period ends.
_REPORTS_SQL = """
    SELECT f.form, f.filed, max(f.period_end) AS period_end FROM fundamental_facts f JOIN issuer_ticker i ON i.cik = f.cik
    WHERE i.ticker = $1 AND f.concept = 'Assets' AND f.filed >= CURRENT_DATE - 95 GROUP BY 1, 2
"""


async def _measured_notes(db: Any, redis: Any, sym: str, bars: List[Dict[str, Any]]) -> List[str]:
    """What the platform's own prices say followed moves and filings like this stock's latest ones, in sentences. Display only.

    Counted on companies, so a fund gets none, and neither does anything while the asset list is missing. A company the list doesn't hold (the
    broker lists no such stock) gets what it filed, without the counts."""
    raw = getattr(redis, "raw", redis) if redis is not None else None
    kinds = await load_asset_kinds(raw) if raw is not None else {}
    if not kinds or kinds.get(sym, "stock") != "stock":
        return []
    if sym not in kinds:
        bars = []
    filed, notices, reports = await asyncio.gather(
        _safe_query(db, _RECENT_8K_SQL, sorted({sym, sym.replace(".", "-")}), site="api_gateway.intel_hub.recent_8k"),
        _safe_query(db, "SELECT form, filed_date FROM sec_accounting_red_flags WHERE ticker = $1 AND flag_type = 'late_filing_nt'", sym,
                    site="api_gateway.intel_hub.late_notices"),
        _safe_query(db, _REPORTS_SQL, sym, site="api_gateway.intel_hub.reports_filed"),
    )
    # The database layer returns times as text.
    filings = [{"filed_at": as_time(r["filed_at"]), "items": [normalise(i) for i in r["items"] or ()]} for r in filed if r.get("filed_at")]
    read_until = as_time(filed[0]["newest"]) if filed and filed[0].get("newest") else None
    today = datetime.now(_NY).date()
    notes = (mm.big_move(bars, filings, read_until), mm.share_sale(filings, today, bars), mm.late_notice(notices, today, reports))
    return [n for n in notes if n]


async def _read_osint_packets(redis: Any, tickers: Optional[List[str]] = None) -> Dict[str, List[Dict[str, Any]]]:
    if redis is None:
        return {}
    raw = getattr(redis, "raw", redis)
    out: Dict[str, List[Dict[str, Any]]] = {}
    try:
        if tickers:
            blobs = await raw.hmget(OSINT_EVIDENCE_KEY, *tickers) or ()
            for t, blob in zip(tickers, blobs):
                parsed = _loads(blob)
                if isinstance(parsed, list):
                    out[t] = parsed
        else:
            all_map = await raw.hgetall(OSINT_EVIDENCE_KEY) or {}
            for k, v in all_map.items():
                key = k.decode("utf-8") if isinstance(k, bytes) else str(k)
                parsed = _loads(v)
                if isinstance(parsed, list):
                    out[key] = parsed
    except Exception as exc:
        swallowed("api_gateway.intel_hub.osint_packets", exc, logger)
    return out


async def _read_json_key(redis: Any, key: str, site: str) -> Any:
    if redis is None:
        return None
    raw = getattr(redis, "raw", redis)
    try:
        return _loads(await raw.get(key))
    except Exception as exc:
        swallowed(site, exc, logger)
        return None


@router.get("/blast-radius")
async def get_blast_radius(
    tickers: str = Query("NVDA,XOM,TSM,AAPL,LMT", description="Comma-separated tickers"),
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    raw_list = [t.strip().upper() for t in tickers.split(",") if t.strip()][:25]
    assets = get_asset_index().assets
    osint_packets = await _read_osint_packets(redis, raw_list)
    dockets = await _safe_query(
        db,
        "SELECT docket_id, case_name, date_filed, nos_code, is_enforcement, parent_ticker, url "
        "FROM corporate_court_dockets WHERE parent_ticker = ANY($1::text[]) AND date_filed >= CURRENT_DATE - 90 "
        "ORDER BY date_filed DESC LIMIT 50",
        raw_list,
        site="api_gateway.intel_hub.blast_dockets",
    )
    rules = await _safe_query(
        db,
        "SELECT document_number, title, publication_date, html_url, affected_tickers "
        "FROM federal_register_inspection WHERE is_material AND updated_at >= NOW() - INTERVAL '45 days' "
        "ORDER BY updated_at DESC LIMIT 60",
        site="api_gateway.intel_hub.blast_rules",
    )
    contracts = await _safe_query(
        db,
        "SELECT award_id, parent_ticker, awarding_agency, award_usd, revenue_ratio, start_date "
        "FROM material_federal_contracts WHERE parent_ticker = ANY($1::text[]) AND start_date >= CURRENT_DATE - 180 "
        "ORDER BY start_date DESC LIMIT 50",
        raw_list,
        site="api_gateway.intel_hub.blast_contracts",
    )
    customers = await _safe_query(
        db,
        "SELECT DISTINCT ON (supplier, customer_ticker) supplier, customer_ticker, pct FROM customer_links "
        "WHERE customer_ticker IS NOT NULL AND (supplier = ANY($1::text[]) OR customer_ticker = ANY($1::text[])) "
        "ORDER BY supplier, customer_ticker, filed DESC LIMIT 80",
        raw_list,
        site="api_gateway.intel_hub.blast_customers",
    )
    return ui.compute_blast_radius(
        raw_list,
        assets=assets,
        osint_packets=osint_packets,
        dockets=dockets,
        rules=rules,
        contracts=contracts,
        customers=customers,
    )


@router.get("/ripple")
async def get_shock_ripple(
    node: str = Query("fab:tsmc_hsinchu", description="Infra asset_id (e.g. fab:tsmc_hsinchu, chokepoint:hormuz) or ticker"),
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    assets = get_asset_index().assets
    customers = await _safe_query(
        db,
        "SELECT DISTINCT ON (supplier, customer_ticker) supplier, customer_ticker, pct FROM customer_links "
        "WHERE customer_ticker IS NOT NULL ORDER BY supplier, customer_ticker, filed DESC LIMIT 300",
        site="api_gateway.intel_hub.ripple_customers",
    )
    sector_summary = await _read_json_key(redis, HAWKES_SECTOR_SUMMARY_KEY, "api_gateway.intel_hub.sector_summary") or {}
    return ui.simulate_shock_ripple(
        node,
        assets=assets,
        customers=customers,
        sector_summary=sector_summary,
    )


@router.get("/morning-brief")
async def get_morning_brief(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    osint_packets = await _read_osint_packets(redis)
    country_risk = await _read_json_key(redis, COUNTRY_RISK_KEY, "api_gateway.intel_hub.country_risk")
    sector_summary = await _read_json_key(redis, HAWKES_SECTOR_SUMMARY_KEY, "api_gateway.intel_hub.sector_summary")
    model_inventory = await _read_json_key(redis, ML_MODEL_INVENTORY_KEY, "api_gateway.intel_hub.model_inventory")
    drift_report = await _read_json_key(redis, DRIFT_REPORT_KEY, "api_gateway.intel_hub.drift_report")
    portwatch = await _read_json_key(redis, PORTWATCH_CHOKEPOINTS_KEY, "api_gateway.intel_hub.portwatch")
    patterns = await _safe_query(
        db,
        "SELECT rule_name, primary_entity_id, summary_headline, detected_at FROM correlations "
        "WHERE rule_id LIKE 'PATTERN\\_%' AND rule_id <> 'PATTERN_DIGEST' "
        "AND detected_at >= NOW() - INTERVAL '72 hours' ORDER BY detected_at DESC LIMIT 12",
        site="api_gateway.intel_hub.patterns",
    )
    brief = ui.build_morning_brief(
        osint_packets=osint_packets,
        country_risk=country_risk,
        sector_summary=sector_summary,
        model_inventory=model_inventory,
        drift_report=drift_report,
        patterns=patterns,
        portwatch=portwatch,
    )
    # An empty hotspot list means "none is hot" only when the readings were there to look at.
    brief["hotspots_read"] = bool(country_risk)
    return brief


@router.get("/timeline/{ticker}")
async def get_ticker_timeline(
    ticker: str,
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    sym = ticker.strip().upper()
    bars = await _safe_query(
        db,
        "SELECT day, close, volume FROM daily_bars WHERE ticker = $1 AND day >= CURRENT_DATE - 120 ORDER BY day ASC",
        sym,
        site="api_gateway.intel_hub.timeline_bars",
    )
    osint_packets = (await _read_osint_packets(redis, [sym])).get(sym, [])
    dockets = await _safe_query(
        db,
        "SELECT docket_id, case_name, date_filed, nos_code, url FROM corporate_court_dockets "
        "WHERE parent_ticker = $1 AND date_filed >= CURRENT_DATE - 120 ORDER BY date_filed DESC LIMIT 15",
        sym,
        site="api_gateway.intel_hub.timeline_dockets",
    )
    rules = await _safe_query(
        db,
        "SELECT document_number, title, publication_date, filed_at, html_url FROM federal_register_inspection "
        "WHERE $1 = ANY(affected_tickers) AND updated_at >= NOW() - INTERVAL '120 days' ORDER BY updated_at DESC LIMIT 15",
        sym,
        site="api_gateway.intel_hub.timeline_rules",
    )
    contracts = await _safe_query(
        db,
        "SELECT award_id, awarding_agency, revenue_ratio, start_date FROM material_federal_contracts "
        "WHERE parent_ticker = $1 AND start_date >= CURRENT_DATE - 120 ORDER BY start_date DESC LIMIT 15",
        sym,
        site="api_gateway.intel_hub.timeline_contracts",
    )
    filings = await _safe_query(
        db,
        "SELECT event_id::text AS event_id, occurred_at, headline, summary FROM events "
        "WHERE type IN ('filing', 'insider_trade', 'insider_cluster', 'earnings_report') "
        "AND upper(coalesce(financial_data->>'ticker', primary_entity_id)) = $1 "
        "AND occurred_at >= NOW() - INTERVAL '120 days' ORDER BY occurred_at DESC LIMIT 20",
        sym,
        site="api_gateway.intel_hub.timeline_filings",
    )
    return ui.build_ticker_timeline(
        sym,
        bars=bars,
        osint_packets=osint_packets,
        dockets=dockets,
        rules=rules,
        contracts=contracts,
        filings=filings,
    )


@router.get("/energy-freight")
async def get_energy_freight(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    portwatch = await _read_json_key(redis, PORTWATCH_CHOKEPOINTS_KEY, "api_gateway.intel_hub.portwatch")
    country_risk = await _read_json_key(redis, COUNTRY_RISK_KEY, "api_gateway.intel_hub.country_risk")
    firms_events = await _safe_query(
        db,
        "SELECT occurred_at, headline, region AS iso3, tags FROM events "
        "WHERE source = 'nasa_firms' AND occurred_at >= NOW() - INTERVAL '14 days' "
        "ORDER BY occurred_at DESC LIMIT 25",
        site="api_gateway.intel_hub.firms",
    )
    if isinstance(portwatch, dict):
        levels: Dict[str, sp.Count] = {}
        for key in sorted(set(sp.CHOKEPOINT_PLACE.values())):
            try:
                counts, _history = await read_counts(db, sp.PLACES[key], datetime.now(timezone.utc).date())
                levels[key] = counts[0]
            except Exception as exc:
                swallowed("api_gateway.intel_hub.chokepoint_level", exc, logger, detail=key)
        portwatch = {**portwatch, "chokepoints": sp.with_levels(portwatch.get("chokepoints") or [], levels)}
    return ui.build_energy_freight_dashboard(
        portwatch=portwatch,
        firms_events=firms_events,
        assets=get_asset_index().assets,
        country_risk=country_risk,
    )


@router.get("/catalysts")
async def get_catalyst_calendar(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    rules = await _safe_query(
        db,
        "SELECT document_number, title, publication_date, filed_at, html_url, affected_tickers "
        "FROM federal_register_inspection WHERE is_material AND updated_at >= NOW() - INTERVAL '30 days' "
        "ORDER BY publication_date DESC NULLS LAST LIMIT 30",
        site="api_gateway.intel_hub.cat_rules",
    )
    sec_actions = await _safe_query(
        db,
        "SELECT doc_id, kind, title, link, published, candidate_ticker, credited_ticker "
        "FROM sec_enforcement_actions WHERE published >= NOW() - INTERVAL '30 days' "
        "ORDER BY published DESC LIMIT 25",
        site="api_gateway.intel_hub.cat_sec",
    )
    dockets = await _safe_query(
        db,
        "SELECT docket_id, case_name, date_filed, nos_code, parent_ticker, url "
        "FROM corporate_court_dockets WHERE date_filed >= CURRENT_DATE - 30 "
        "ORDER BY date_filed DESC LIMIT 25",
        site="api_gateway.intel_hub.cat_dockets",
    )
    kalshi_markets: List[Dict[str, Any]] = []
    if redis is not None:
        raw = getattr(redis, "raw", redis)
        try:
            snaps = await raw.hgetall(KALSHI_CONSENSUS_KEY) or {}
            for val in snaps.values():
                parsed = _loads(val)
                if isinstance(parsed, dict):
                    kalshi_markets.append(parsed)
        except Exception as exc:
            swallowed("api_gateway.intel_hub.kalshi", exc, logger)

    option_surfaces = await _safe_query(
        db,
        "SELECT DISTINCT ON (ticker) ticker, atm_iv FROM option_surface_indicative "
        "WHERE ticker = ANY(ARRAY['SPY','TLT','QQQ','XLE']) ORDER BY ticker, day DESC",
        site="api_gateway.intel_hub.cat_iv",
    )
    return ui.build_catalyst_calendar(
        fedreg_rules=rules,
        sec_actions=sec_actions,
        dockets=dockets,
        kalshi_markets=kalshi_markets,
        option_surfaces=option_surfaces,
    )


@router.get("/receipts")
async def get_receipts(
    include_context: bool = Query(False),
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    scorecards: List[Dict[str, Any]] = []
    if redis is not None:
        raw = getattr(redis, "raw", redis)
        try:
            cursor = 0
            while True:
                cursor, keys = await raw.scan(cursor=cursor, match="sentinel:agent:scorecard:*", count=50)
                if keys:
                    vals = await raw.mget(keys)
                    for v in vals:
                        parsed = _loads(v)
                        if isinstance(parsed, dict):
                            scorecards.append(parsed)
                if cursor == 0:
                    break
        except Exception as exc:
            swallowed("api_gateway.intel_hub.scorecards", exc, logger)

    followups = await _safe_query(
        db,
        "SELECT family, sessions, count(*) AS n, count(*) FILTER (WHERE held) AS held "
        "FROM pattern_followups WHERE checked_at IS NOT NULL AND held IS NOT NULL "
        "GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 30",
        site="api_gateway.intel_hub.followups",
    )
    return ui.build_receipts_summary(
        scorecards=scorecards,
        pattern_followups=followups,
        include_context=include_context,
    )


@router.get("/osint-feeds")
async def get_global_osint_feeds(
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Latest global OSINT feed snapshot (IODA outages, GPSJam EW, GDACS, NOAA SWPC, NASA EONET, ReliefWeb)."""
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY

    snap = await _read_json_key(redis, OSINT_FEEDS_REDIS_KEY, "api_gateway.intel_hub.osint_feeds")
    if isinstance(snap, dict) and snap:
        return snap
    return {
        "updated_at": None,
        "feeds": {},
        "ioda_outages": [],
        "gdacs_disasters": [],
        "space_weather": {"scales": {"G": 0, "R": 0, "S": 0}, "kp": {}, "alerts": [], "geomagnetic_gnss_interference": False},
        "eonet_events": [],
        "reliefweb_disasters": [],
        "gpsjam": {"date": None, "elevated_hexes": [], "red_count": 0, "yellow_count": 0, "solar_confounder_active": False},
        "counts": {"ioda": None, "gdacs": None, "eonet": None, "reliefweb": None, "gpsjam_elevated": None, "swpc_alerts": None},
    }


@router.get("/stock-signals/{ticker}")
async def get_stock_signals(
    ticker: str,
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Unified Stock-Domain Signal Pack: Event Stack, Squeeze Stress, Options Skew, Insider Clusters,
    13F Crowding, PEAD Revisions, Revenue-at-Risk, and Earnings Vol Crush."""
    from shared.utils import civic_intel as ci
    from shared.utils import stock_signals as ss
    from shared.utils.corporate_dossier import compute_corporate_pressure
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY

    sym = ticker.strip().upper()
    if not sym or len(sym) > 12:
        raise HTTPException(status_code=400, detail="Invalid ticker")

    def _opt_float(val: Any) -> Optional[float]:
        try:
            f = float(val)
            return f if math.isfinite(f) else None
        except (TypeError, ValueError):
            return None

    def _as_date(val: Any) -> Optional[date]:
        if isinstance(val, datetime):
            return val.date()
        if isinstance(val, date):
            return val
        if isinstance(val, str) and val.strip():
            try:
                return date.fromisoformat(val.strip()[:10])
            except ValueError:
                return None
        return None

    def _spans(surface: Dict[str, Any], report: Optional[date]) -> bool:
        """Whether the nearest options read run past the next earnings report. Unknown is no."""
        read_on, left = _as_date(surface.get("day")), _opt_float(surface.get("expiry_days"))
        return bool(report and read_on and left and read_on <= report <= read_on + timedelta(days=int(left)))

    async def _compute() -> Dict[str, Any]:
        (
            short_rows,
            borrow_rows,
            opt_rows,
            insider_rows,
            h13f_rows,
            dockets,
            subs,
            country_risk,
            portwatch,
            raw_osint,
            lobby_rows,
            contract_rows,
            rule_rows,
            bar_rows,
            sympathy_rows,
            congress_rows,
            rf_rows,
            fdic_rows,
            cyber_rows,
            cfpb_rows,
            recall_rows,
            earnings_rows,
            exit_rows,
            top_holder_rows,
            insider_filed_rows,
        ) = await asyncio.gather(
            _safe_query(
                db,
                "SELECT settlement_date, days_to_cover, change_pct FROM short_interest WHERE ticker = $1 ORDER BY settlement_date DESC LIMIT 1",
                sym,
                site="api_gateway.intel_hub.stock_short",
            ),
            _safe_query(
                db,
                "SELECT fee_rate FROM borrow_rates WHERE ticker = $1 ORDER BY day DESC, taken_at DESC LIMIT 1",
                sym,
                site="api_gateway.intel_hub.stock_borrow",
            ),
            _safe_query(
                db,
                "SELECT day, atm_iv, iv30, skew_25d, pcr_oi, expiry_days FROM option_surface_indicative WHERE ticker = $1 ORDER BY day DESC LIMIT 1",
                sym,
                site="api_gateway.intel_hub.stock_opt",
            ),
            _safe_query(
                db,
                "SELECT ticker, code AS side, owner_name AS insider_name, traded AS trade_date, "
                "COALESCE(shares * price, 0) AS value_usd, planned AS is_10b5_1 "
                "FROM insider_transactions WHERE ticker = $1 AND traded >= CURRENT_DATE - 30 LIMIT 100",
                sym,
                site="api_gateway.intel_hub.stock_insiders",
            ),
            _safe_query(
                db,
                "SELECT period, public_day, holders, shares, filers, top5_share, hhi FROM inst_holdings_13f WHERE ticker = $1 ORDER BY period DESC LIMIT 2",
                sym,
                site="api_gateway.intel_hub.stock_13f",
            ),
            _safe_query(
                db,
                "SELECT docket_id, case_name, nos_code AS nature_of_suit, date_filed, is_enforcement, materiality_score "
                "FROM corporate_court_dockets WHERE parent_ticker = $1 ORDER BY date_filed DESC LIMIT 50",
                sym,
                site="api_gateway.intel_hub.stock_dockets",
            ),
            _safe_query(
                db,
                "SELECT subsidiary_name, relationship, ownership_pct, sanction_tier FROM entity_subsidiary_links WHERE parent_ticker = $1 LIMIT 50",
                sym,
                site="api_gateway.intel_hub.stock_subs",
            ),
            _read_json_key(redis, COUNTRY_RISK_KEY, "api_gateway.intel_hub.stock_cr"),
            _read_json_key(redis, PORTWATCH_CHOKEPOINTS_KEY, "api_gateway.intel_hub.stock_pw"),
            _read_json_key(redis, OSINT_FEEDS_REDIS_KEY, "api_gateway.intel_hub.stock_osint"),
            _safe_query(db, f"SELECT current_spend_usd FROM lobbying_shocks WHERE parent_ticker = $1{newest('year DESC, quarter DESC, entity')} LIMIT 20", sym, site="api_gateway.intel_hub.stock_lobby"),
            _safe_query(db, f"SELECT award_usd FROM material_federal_contracts WHERE parent_ticker = $1{newest('start_date DESC NULLS LAST, award_id')} LIMIT 20", sym, site="api_gateway.intel_hub.stock_contracts"),
            _safe_query(db, f"SELECT is_material FROM federal_register_inspection WHERE $1 = ANY(affected_tickers){newest('publication_date DESC NULLS LAST, document_number')} LIMIT 20", sym, site="api_gateway.intel_hub.stock_rules"),
            _safe_query(
                db,
                "SELECT day, open, close, volume FROM daily_bars WHERE ticker = $1 ORDER BY day DESC LIMIT 65",
                sym,
                site="api_gateway.intel_hub.stock_bars",
            ),
            _safe_query(
                db,
                "SELECT p.peer, p.corr, p.n, (b.c[1] / NULLIF(b.c[6], 0) - 1) * 100 AS move_5d_pct FROM sympathy_peers p "
                "LEFT JOIN LATERAL (SELECT array_agg(close ORDER BY day DESC) AS c FROM (SELECT day, close FROM daily_bars "
                "WHERE ticker = p.peer AND day >= CURRENT_DATE - 14 ORDER BY day DESC LIMIT 6) last6) b ON TRUE "
                "WHERE p.ticker = $1 ORDER BY p.corr DESC LIMIT 10",
                sym,
                site="api_gateway.intel_hub.stock_sympathy",
            ),
            _safe_query(
                db,
                f"""
                SELECT member, chamber, party, side, amount_range, traded_date, filed_date, committee_conflict
                FROM congress_trades
                WHERE ticker = $1 AND {live_rows_sql()} AND traded_date >= CURRENT_DATE - INTERVAL '90 days'
                ORDER BY traded_date DESC
                LIMIT 30
                """,
                sym,
                site="api_gateway.intel_hub.congress_trades",
            ),
            _safe_query(
                db,
                "SELECT form, flag_type, severity, filed_date, summary FROM sec_accounting_red_flags WHERE ticker = $1 AND filed_date >= CURRENT_DATE - INTERVAL '90 days' ORDER BY filed_date DESC LIMIT 5",
                sym,
                site="api_gateway.intel_hub.sec_red_flags",
            ),
            _safe_query(
                db,
                "SELECT bank_name, uninsured_dep_pct, stress_flag FROM fdic_bank_stress WHERE ticker = $1 AND stress_flag IN ('elevated', 'failed') ORDER BY report_date DESC LIMIT 2",
                sym,
                site="api_gateway.intel_hub.fdic_stress",
            ),
            _safe_query(
                db,
                "SELECT source, severity, summary FROM cyber_breach_events WHERE ticker = $1 AND event_date >= CURRENT_DATE - INTERVAL '30 days' ORDER BY event_date DESC LIMIT 3",
                sym,
                site="api_gateway.intel_hub.cyber_breaches",
            ),
            _safe_query(
                db,
                "SELECT product, complaint_count, velocity_z FROM cfpb_complaints_daily WHERE ticker = $1 AND velocity_z >= 2.5 AND day >= CURRENT_DATE - INTERVAL '30 days' ORDER BY velocity_z DESC LIMIT 2",
                sym,
                site="api_gateway.intel_hub.cfpb_spikes",
            ),
            _safe_query(
                db,
                "SELECT category, severity, hazard_summary FROM product_safety_recalls WHERE ticker = $1 AND severity = 'high' AND recall_date >= CURRENT_DATE - INTERVAL '60 days' ORDER BY recall_date DESC LIMIT 3",
                sym,
                site="api_gateway.intel_hub.safety_recalls",
            ),
            _safe_query(
                db,
                "SELECT report_date FROM earnings_estimates WHERE ticker = $1 AND report_date >= CURRENT_DATE "
                "ORDER BY snap_day DESC, report_date LIMIT 1",
                sym,
                site="api_gateway.intel_hub.next_earnings",
            ),
            _safe_query(
                db,
                "SELECT value, pct FROM (SELECT ticker, value, percent_rank() OVER (ORDER BY value) AS pct FROM stock_features_daily "
                "WHERE feature = 'inst_days_adv_13f' AND day = (SELECT max(day) FROM stock_features_daily "
                "WHERE feature = 'inst_days_adv_13f' AND day > CURRENT_DATE - 8)) ranked WHERE ticker = $1",
                sym,
                site="api_gateway.intel_hub.days_to_exit",
            ),
            _safe_query(
                db,
                "SELECT f.cik, f.name, p.shares / NULLIF(h.shares, 0) AS share FROM inst_positions_13f p "
                "JOIN inst_holdings_13f h USING (period, ticker) JOIN inst_filers_13f f USING (cik) "
                "WHERE p.ticker = $1 AND p.period = (SELECT max(period) FROM inst_holdings_13f WHERE ticker = $1) ORDER BY p.shares DESC LIMIT 100",
                sym,
                site="api_gateway.intel_hub.top_holders",
            ),
            _safe_query(
                db,
                "SELECT max(filed) AS filed FROM insider_transactions WHERE ticker = $1",
                sym,
                site="api_gateway.intel_hub.insider_filed",
            ),
        )

        sr = short_rows[0] if short_rows else {}
        br = borrow_rows[0] if borrow_rows else {}
        op = opt_rows[0] if opt_rows else {}

        raw_atm = _opt_float(op.get("atm_iv"))
        raw_iv30 = _opt_float(op.get("iv30"))
        raw_skew = _opt_float(op.get("skew_25d"))
        atm_iv = (raw_atm * 100.0 if raw_atm <= 3.0 else raw_atm) if raw_atm is not None else None
        put_25d = (raw_atm + 0.5 * raw_skew) if (raw_atm is not None and raw_skew is not None) else None
        call_25d = (raw_atm - 0.5 * raw_skew) if (raw_atm is not None and raw_skew is not None) else None

        corp_profile = compute_corporate_pressure(sym, dockets=dockets, subsidiaries=subs)
        squeeze = ss.compute_squeeze_stress_score(
            sym,
            days_to_cover=_opt_float(sr.get("days_to_cover")),
            borrow_fee_pct=_opt_float(br.get("fee_rate")),
        )
        skew = ss.compute_options_skew_regime(
            sym,
            put_25d_iv=put_25d,
            call_25d_iv=call_25d,
            front_atm_iv=raw_atm,
            back_atm_iv=raw_iv30,
            spans_earnings=switches.set_on(switches.SKEW_KNOWS_EARNINGS) and _spans(op, _as_date(earnings_rows[0].get("report_date")) if earnings_rows else None),
        )
        insiders = ss.detect_insider_clusters(insider_rows)
        managers: Dict[str, Dict[str, Any]] = {}
        if redis is not None and top_holder_rows:
            try:
                managers = await regrouped_managers(getattr(redis, "raw", redis))
            except Exception as exc:
                swallowed("api_gateway.intel_hub.regrouped_managers", exc, logger)
        crowding = ss.summarize_13f_crowding(
            sym,
            latest=h13f_rows[0] if h13f_rows else None,
            previous=h13f_rows[1] if len(h13f_rows) > 1 else None,
            days_to_exit=exit_rows[0].get("value") if exit_rows else None,
            exit_percentile=exit_rows[0].get("pct") if exit_rows else None,
            top_holders=group_holders(top_holder_rows, managers),
        )
        matched_assets = [
            {"asset_id": a.asset_id, "name": a.name, "iso3": a.iso3, "global_capacity_share_pct": a.global_capacity_share_pct}
            for a in get_asset_index().assets
            if sym in [t.upper() for t in a.operator_tickers]
        ]
        osint_snap = raw_osint if isinstance(raw_osint, dict) else {}
        lobby_roi = ui.compute_lobbying_contract_roi(sym, lobbying_shocks=lobby_rows, contracts=contract_rows, fedreg_rules=rule_rows)
        by_level = switches.set_on(switches.STRAITS_BELOW_NORMAL)
        cards = await _place_cards(db, redis) if by_level else []
        phys_beta = ui.compute_physical_disruption_beta(
            sym,
            assets=matched_assets,
            portwatch=portwatch,
            gdacs_disasters=osint_snap.get("gdacs_disasters") or [],
            ioda_outages=osint_snap.get("ioda_outages") or [],
            hazards_need_assets=switches.set_on(switches.HAZARDS_NEED_ASSETS),
            straits_need_ties=switches.set_on(switches.STRAITS_NEED_TIES),
            low_straits=low_waters(cards),
            only_falls=switches.set_on(switches.STRAITS_ONLY_FALLS),
        )
        rar = ss.compute_revenue_at_risk(sym, assets=matched_assets, country_risk=country_risk, portwatch=portwatch,
                                         stressed_straits=phys_beta["stressed_chokepoints"])
        # False when the levels were asked for and none came back, so a gap is not taken for open straits.
        phys_beta["straits_read"] = not by_level or any(sp.highest(c.counts) is not None for c in cards)
        bar_rows_asc = list(reversed(bar_rows))
        trend_regime = ss.detect_stock_trend_and_regime(
            sym,
            closes=[r.get("close") for r in bar_rows_asc],
            volumes=[r.get("volume") for r in bar_rows_asc],
        )
        event_stack = ui.build_stock_event_stack(
            sym, corporate_profile=corp_profile, atm_iv_pct=atm_iv, realized_vol_20d_pct=trend_regime["realized_vol_20d_pct"],
        )
        today = date.today()
        report_day = _as_date(earnings_rows[0].get("report_date")) if earnings_rows else None
        catalysts = [{"kind": "earnings", "days_until": (report_day - today).days}] if report_day else []
        sympathy_shocks = ss.scan_leader_sympathy_shocks(
            sym,
            leader_move_pct=float(trend_regime.get("ret_5d_pct") or 0.0),
            sympathy_peer_rows=sympathy_rows,
            peer_moves_pct={str(r.get("peer")).strip().upper(): r.get("move_5d_pct") for r in sympathy_rows if r.get("move_5d_pct") is not None},
        )
        policy_convergence = ss.detect_policy_catalyst_convergence(
            sym,
            congress_trades=() if switches.set_on(switches.POLICY_NO_CONGRESS_POINTS) else ss.one_trade_per_day(congress_rows) if switches.set_on(switches.POLICY_LOTS_AS_ONE_TRADE) else congress_rows,
            fedreg_rules=rule_rows,
            lobby_roi=lobby_roi,
            options_skew=skew,
            insider_clusters=insiders,
        )
        cross_domain = ui.synthesize_cross_domain_context(
            sym,
            corporate_profile=corp_profile,
            stock_signals={"squeeze": squeeze, "options_skew": skew},
            osint_feeds=osint_snap,
            lobby_roi=lobby_roi,
            physical_beta=phys_beta,
        )
        # Both sets of votes, from one reading: the page shows the first, lean_log.py stores both so that they are compared on the same days.
        by_measured = switches.set_on(switches.LEAN_MEASURED_VOTES)
        conviction, lean_on_trial = (ss.synthesize_stock_conviction(
            sym,
            trend=trend_regime,
            squeeze=squeeze,
            options_skew=skew,
            insider_clusters=insiders,
            corporate_profile=corp_profile,
            physical_beta=phys_beta,
            cross_domain=cross_domain,
            measured_votes=measured,
        ) for measured in (by_measured, not by_measured))

        playbooks = ui.evaluate_crisis_playbooks(
            osint_feeds=osint_snap,
            portwatch=portwatch,
            stock_signals={"squeeze": squeeze, "options_skew": skew, "insider_clusters": insiders},
            ticker=sym,
            low_waters=await _crisis_waters(db, redis),
        )
        by_place = switches.set_on(switches.CRISIS_PLACE_LEVELS)
        crises, gains = int(playbooks["active_count"]), 0
        if by_place:
            crises, gains = place_exposure.range_steps(playbooks, sym)
            playbooks = place_exposure.for_stock(place_exposure.with_listed_stocks(playbooks), sym)
        causal_brief = ui.build_causal_intelligence_brief(
            sym,
            conviction=conviction,
            trend_regime=trend_regime,
            cross_domain=cross_domain,
            sympathy_shocks=sympathy_shocks,
            policy_convergence=policy_convergence,
            playbooks=playbooks,
        )
        early_warning = ss.compute_early_warning_radar(
            sym,
            trend_regime=trend_regime,
            insider_clusters=insiders,
            options_skew=skew,
            policy_convergence=policy_convergence,
            physical_beta=phys_beta,
        )
        public_risk_flags: List[Dict[str, Any]] = []
        for rf in rf_rows:
            public_risk_flags.append({"kind": "sec_red_flag", "severity": rf.get("severity") or "high", "label": f"SEC {rf.get('form')}: {rf.get('summary') or rf.get('flag_type')}"})
        for fb in fdic_rows:
            public_risk_flags.append({"kind": "fdic_stress", "severity": "critical" if fb.get("stress_flag") == "failed" else "high", "label": f"FDIC {fb.get('stress_flag')}: {fb.get('bank_name')} ({fb.get('uninsured_dep_pct') or '?'}% uninsured)"})
        for cb in cyber_rows:
            public_risk_flags.append({"kind": "cyber_breach", "severity": cb.get("severity") or "high", "label": f"{str(cb.get('source') or 'Cyber').upper()}: {cb.get('summary')}"})
        for cp in cfpb_rows:
            public_risk_flags.append({"kind": "cfpb_spike", "severity": "medium", "label": f"CFPB spike ({cp.get('product')}): +{float(cp.get('velocity_z') or 0):.1f}σ"})
        for rc in recall_rows:
            public_risk_flags.append({"kind": "safety_recall", "severity": "high", "label": f"High-severity {rc.get('category')} recall: {rc.get('hazard_summary')}"})
        if public_risk_flags and isinstance(early_warning, dict):
            precursors = list(early_warning.get("precursor_signals") or [])
            seen_labels = set(precursors)
            for flag in public_risk_flags[:6]:
                if flag["label"] not in seen_labels:
                    precursors.append(flag["label"])
                    seen_labels.add(flag["label"])
            early_warning["precursor_signals"] = precursors[:10]
            early_warning["public_risk_flags"] = public_risk_flags
        historical_precedents = ui.match_historical_precedents(
            active_playbook_ids=causal_brief.get("active_playbook_ids") or [],
            options_skew_regime=skew.get("regime"),
            squeeze_veto=bool(squeeze.get("short_veto_recommended")),
            physical_disruption_score=float(phys_beta.get("disruption_score") or 0.0),
            insider_sell_cluster=any(str(c.get("side") or "").lower() == "sell" for c in insiders),
        )

        smart_money = ss.compute_smart_money_divergence(
            sym,
            insider_clusters=insiders,
            crowding_13f=crowding,
            options_skew=skew,
            squeeze=squeeze,
        )
        composite_patterns = ss.detect_cross_domain_lead_lag_anomalies(
            sym,
            insider_clusters=insiders,
            crowding_13f=crowding,
            options_skew=skew,
            squeeze=squeeze,
            trend_regime=trend_regime,
            lobby_roi=lobby_roi,
            catalysts=catalysts,
            iv_rv_spread_pts=event_stack["iv_rv_spread_pts"],
        )

        expected_move_band = ss.compute_regime_conditioned_move_band(
            sym,
            realized_vol_pct=trend_regime["realized_vol_20d_pct"],
            atm_iv_pct=atm_iv,
            horizon_days=5,
            options_skew_regime=skew.get("regime") if isinstance(skew, dict) else None,
            active_crisis_count=crises,
            upside_crisis_count=gains,
            past_multiple=mm.swing_multiple(mm.daily_volatility([r.get("close") for r in bar_rows_asc])),
        )
        cutoff_90 = today - timedelta(days=90)
        cutoff_360 = today - timedelta(days=360)
        recent_90d_cases: List[Dict[str, Any]] = []
        prior_270d_case_count = 0
        for d in dockets:
            if not isinstance(d, dict):
                continue
            fd = _as_date(d.get("date_filed"))
            if fd is None or fd >= cutoff_90:
                recent_90d_cases.append(d)
            elif fd >= cutoff_360:
                prior_270d_case_count += 1
        governance_velocity = ci.compute_governance_litigation_velocity(
            sym,
            recent_90d_cases=recent_90d_cases,
            prior_270d_case_count=prior_270d_case_count,
            recent_lobbying_usd=float(lobby_roi.get("lobbying_usd") or 0.0) if isinstance(lobby_roi, dict) else 0.0,
            recent_awards_usd=float(lobby_roi.get("federal_contracts_usd") or 0.0) if isinstance(lobby_roi, dict) else 0.0,
        )
        days = {
            "options_surface": _as_date(op.get("day")) if raw_atm is not None else None,
            "short_interest": _as_date(sr.get("settlement_date")),
            # The newest trade stored for this stock at any age; that nobody traded in the last 30 days is an answer, not a gap.
            "insider_transactions": _as_date(insider_filed_rows[0].get("filed")) if insider_filed_rows else None,
        }
        osint_age = _snapshot_age_sec(osint_snap, "updated_at")
        # Options are read after each session, so Friday's stand until Tuesday after a holiday. Short interest is published about 10 days after
        # its settlement day, twice a month.
        data_health = ui.compute_data_health_and_confidence_haircut(
            {**{source: max(0, (today - day).days) * 86400.0 if day else None for source, day in days.items()}, "osint_feeds": osint_age},
            freshness_sla_sec={"options_surface": 4 * 86400.0, "short_interest": 30 * 86400.0},
        )
        data_health["as_of"] = {**{source: day.isoformat() if day else None for source, day in days.items()},
                                "osint_feeds": osint_snap.get("updated_at") if osint_age is not None else None}

        return {
            "ticker": sym,
            "causal_brief": causal_brief,
            "early_warning": early_warning,
            "smart_money_divergence": smart_money,
            "composite_patterns": composite_patterns,
            "expected_move_band": expected_move_band,
            "measured_notes": await _measured_notes(db, redis, sym, bar_rows_asc),
            "place_exposure": _place_exposure(sym, playbooks if by_place else None),
            "governance_velocity": governance_velocity,
            "data_health": data_health,
            "historical_precedents": historical_precedents,
            "active_playbooks": playbooks,
            "conviction": conviction,
            "lean_on_trial": {k: lean_on_trial[k] for k in ("conviction_score", "direction", "drivers")},
            "trend_regime": trend_regime,
            "sympathy_shocks": sympathy_shocks,
            "policy_convergence": policy_convergence,
            "event_stack": event_stack,
            "squeeze": squeeze,
            "options_skew": skew,
            "insider_clusters": insiders,
            "crowding_13f": crowding,
            "revenue_at_risk": rar,
            "lobbying_contract_roi": lobby_roi,
            "physical_disruption": phys_beta,
            "cross_domain": cross_domain,
        }

    raw = getattr(redis, "raw", redis) if redis is not None else None
    if raw is not None and hasattr(raw, "get") and hasattr(raw, "set"):
        return await cached_json(raw, cache_key("intel_hub_stock_signals", ticker=sym), _compute, ttl=120, max_stale=600)
    return await _compute()


# The company registry writes a share class as BRK-B and the page may ask for BRK.B.
_EIGHT_K_SQL = """
    SELECT accession, form, items, filed_at, text_status, item_text, release_text, release_truncated, release_url, document_url, index_url
    FROM eight_k_filings WHERE ticker = ANY($1::text[]) AND text_status IN ('stored', 'pending', 'no_text', 'parked')
    ORDER BY filed_at DESC NULLS LAST LIMIT $2
"""


@router.get("/eight-k/{ticker}")
async def get_eight_k_text(
    ticker: str,
    limit: int = Query(5, ge=1, le=20),
    db: Any = Depends(get_db),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """A company's latest 8-K filings in its own words (services/collector-filings/eight_k_text.py). For reading only."""
    sym = ticker.strip().upper()
    if not sym or len(sym) > 12:
        raise HTTPException(status_code=400, detail="Invalid ticker")
    try:
        rows = await db.query(_EIGHT_K_SQL, sorted({sym, sym.replace(".", "-")}), limit) or []
    except Exception as exc:
        swallowed("api_gateway.intel_hub.eight_k", exc, logger)
        raise HTTPException(status_code=503, detail="The company's filings could not be read.")
    filings = []
    for r in rows:
        said = r["item_text"] if isinstance(r["item_text"], dict) else _loads(r["item_text"]) or {}
        filings.append({
            "accession": r["accession"],
            "form": r["form"],
            "filed_at": r["filed_at"],
            "text_status": r["text_status"],
            "items": [{"item": n, "text": said.get(n)} for n in dict.fromkeys(normalise(i) for i in r["items"] or []) if n and n != "9.01"],
            "release_text": r["release_text"],
            "release_cut": bool(r["release_truncated"]),
            "url": r["document_url"] or r["index_url"],
            "release_url": r["release_url"],
        })
    return {"ticker": sym, "filings": filings}


@router.get("/stock-lean/record")
async def get_stock_lean_record(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Whether the stock page's lean has been right, or how many days are stored until that can be said."""
    from services.api_gateway.lean_log import lean_record

    return await cached_json(getattr(redis, "raw", None), cache_key("stock_lean_record"), lambda: lean_record(db), ttl=1800, max_stale=86400)


# Inputs behind "calm" and "no crisis": each data-health source and each live feed the crisis playbooks look at,
# in the words the pages use. The agents' consensus only ever raises the posture, so its absence is not listed.
_CALM_SOURCES = {"osint_feeds": "outage, jamming and disaster feeds", "realised_vol": "market volatility"}
_CALM_FEEDS = {"ioda": "internet outages", "gpsjam": "GPS jamming", "gdacs": "disasters", "swpc": "space weather"}
_CONFLICT_FEEDS = {"gdelt": "conflict news", "nga_warnings": "warnings to ships"}
_POSTURES = ("CALM", "GUARDED", "ELEVATED", "CRITICAL")


def _snapshot_age_sec(snapshot: Any, key: str) -> Optional[float]:
    """Seconds since the time a stored snapshot carries. None when there is no snapshot or no readable time."""
    stamp = snapshot.get(key) if isinstance(snapshot, dict) else None
    try:
        at = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except ValueError:
        return None
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return max(0.0, (datetime.now(timezone.utc) - at).total_seconds())


def _calm_not_read(data_health: Dict[str, Any], osint_snap: Dict[str, Any]) -> List[str]:
    """What a page must name instead of claiming calm: inputs that are missing, out of date or not answering."""
    unread = set(data_health["missing_sources"]) | {s["source"] for s in data_health["stale_sources"]}
    names = [label for source, label in _CALM_SOURCES.items() if source in unread]
    if "osint_feeds" not in unread:
        feeds = osint_snap.get("feeds")
        feeds = feeds if isinstance(feeds, dict) else {}
        names += [label for feed, label in _CALM_FEEDS.items() if (feeds.get(feed) or {}).get("state") != "ok"]
    return names


# Positions are kept 90 days (shared/db/migrate.py).
_SHIP_DAYS_SQL = """
    SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day, count(*) AS n FROM vessel_positions
    WHERE occurred_at > now() - INTERVAL '90 days' AND occurred_at <= now() GROUP BY 1
"""


async def _ship_feed_last_worked(db: Any, redis: Any) -> Optional[date]:
    """The last day with a real number of stored ship positions, or None when that cannot be told."""
    if db is None:
        return None

    async def compute() -> Optional[str]:
        day = last_busy_day({r["day"]: int(r["n"]) for r in await db.query(_SHIP_DAYS_SQL) or []})
        return day.isoformat() if day else None

    try:
        found = await cached_json(getattr(redis, "raw", None), cache_key("ship_feed_last_worked"), compute, ttl=6 * 3600, max_stale=86400)
        return date.fromisoformat(found) if found else None
    except Exception as exc:
        swallowed("api_gateway.intel_hub.ship_feed_last_worked", exc, logger)
        return None


async def _ship_feed_not_read(db: Any, redis: Any) -> Optional[str]:
    """Our own ship positions, when the collector is down or its feed has gone quiet, with the last day it delivered."""
    state = (await get_all_heartbeats_status(redis, custom_components=["collector-ais"]))["components"]["collector-ais"]
    if state["status"] in ("HEALTHY", "DEGRADED") and not state.get("impediment"):
        return None
    window = await read_feed_window(redis, "collector-ais")
    if window is None:
        return "live ship positions"
    last = datetime.fromtimestamp(window.last_message_at, timezone.utc).date()
    # 26 Dec 2026: a stray message that day made a feed dead since the 23rd read "none since 26 Dec".
    worked = await _ship_feed_last_worked(db, redis)
    if worked is not None and worked < last:
        return f"live ship positions (almost none since {worked.day} {worked:%b})"
    return f"live ship positions (none since {last.day} {last:%b})"


async def _place_cards(db: Any, redis: Any) -> List[PlaceCard]:
    if db is None:
        return []
    try:
        return await place_cards(db, redis)
    except Exception as exc:
        swallowed("api_gateway.intel_hub.sitroom_places", exc, logger)
        return []


def low_waters(cards: List[PlaceCard]) -> Dict[str, float]:
    """Each water below the level its page calls open, with its share of normal traffic. Not the one off Cuba: no listed stock is tied to it, and
    without STRAITS_NEED_TIES every stock's score would be charged with it."""
    return {c.key: sp.highest(c.counts) or 0.0 for c in cards if c.key != "cuba" and sp.is_low(c.counts)}


def _place_exposure(ticker: str, playbooks: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The places a stock depends on, with the reason, and whether a crisis there widened its range. `playbooks` is None while that is switched off."""
    active = {place_exposure.PLAYBOOK_PLACE.get(p["playbook_id"]) for p in (playbooks or {}).get("playbooks", []) if p["status"] == "active"}
    return [{**e.model_dump(mode="json"), "place_name": sp.PLACES[e.place].name,
             "range_widened": e.place in active} for e in place_exposure.of_stock(ticker)]


async def _crisis_waters(db: Any, redis: Any) -> Dict[str, float]:
    """What the crisis playbooks may use of the place pages: nothing until the owner switches it on, because it moves every stock's range."""
    return low_waters(await _place_cards(db, redis)) if switches.set_on(switches.CRISIS_PLACE_LEVELS) else {}


def _places_not_read(cards: List[PlaceCard], playbooks_had_ships: bool) -> List[str]:
    """Waters with no usable ship count, by the place pages' own rule for how old a count may be, and the summary the playbooks read."""
    uncounted = [c.name for c in cards if sp.highest(c.counts) is None]
    if len(uncounted) == len(cards):
        names = ["ship traffic"]
    else:
        names = ([f"ship traffic at {', '.join(uncounted)}"] if uncounted else []) + ([] if playbooks_had_ships else ["ship traffic summary"])
    if any(c.attacks_7d is None and sp.PLACES[c.key].attack_reports for c in cards):
        names.append("attacks on ships")
    return names


@router.get("/situation-room")
async def get_situation_room(
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Live Multi-Domain Situation Room: active crisis playbooks (with debunked false alarms
    separated), macro market regime barometer, historical precedents, and geopolitical-to-market exposures."""
    from shared.utils import stock_signals as ss
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
    from shared.utils.volatility import REALISED_VOL_KEY

    raw_osint = await _read_json_key(redis, OSINT_FEEDS_REDIS_KEY, "api_gateway.intel_hub.sitroom_osint")
    osint_snap = raw_osint if isinstance(raw_osint, dict) else {}
    portwatch = await _read_json_key(redis, PORTWATCH_CHOKEPOINTS_KEY, "api_gateway.intel_hub.sitroom_pw")
    raw_vol = await _read_json_key(redis, REALISED_VOL_KEY, "api_gateway.intel_hub.sitroom_vol")
    vol_pct = float(raw_vol) if isinstance(raw_vol, (int, float)) and math.isfinite(float(raw_vol)) else None
    raw_consensus = await _read_json_key(redis, "sentinel:consensus:latest", "api_gateway.intel_hub.sitroom_consensus")
    consensus_snap = raw_consensus if isinstance(raw_consensus, dict) else {}

    playbooks = ui.evaluate_crisis_playbooks(osint_feeds=osint_snap, portwatch=portwatch, low_waters=await _crisis_waters(db, redis))
    if switches.set_on(switches.CRISIS_PLACE_LEVELS):
        playbooks = place_exposure.with_listed_stocks(playbooks)
    macro_regime = ss.compute_macro_market_regime(
        realized_vol_pct=vol_pct,
        active_geo_flashpoints=playbooks["active_count"],
    )
    active_ids = [p["playbook_id"] for p in playbooks["playbooks"] if p.get("status") == "active"]
    precedents = ui.match_historical_precedents(
        active_playbook_ids=active_ids,
        macro_regime=macro_regime["regime"],
    )
    executive_digest = ui.synthesize_intelligence_digest(
        playbooks=playbooks,
        macro_regime=macro_regime,
        consensus_report=consensus_snap,
        historical_precedents=precedents,
    )
    # The crisis playbooks compare a strait with its own last 30 days, so one that has been empty for a month looks normal to them. They stay
    # as they are; the posture shown may not fall below what the place pages say (25 Dec 2026: Home was calm with Hormuz at 4% of normal).
    cards = await _place_cards(db, redis)
    for card in cards:
        floor = sp.tension(card.verdict, card.counts, card.attacks_7d)
        if floor and _POSTURES.index(floor) > _POSTURES.index(executive_digest["threat_posture"]):
            executive_digest["threat_posture"] = floor
    summary_age = _snapshot_age_sec(portwatch, "generated_at")
    counted = [c.newest for card in cards for c in card.counts if c.fresh and c.newest]
    # Dated by the newest day counted, not by when a summary of it was written. PortWatch publishes about a week late.
    counted_to = max(counted, default=None)
    ship_feed = await _ship_feed_not_read(db, redis)
    conflict = await _read_json_key(redis, FEED_STATUS_KEY, "api_gateway.intel_hub.sitroom_conflict_feeds")
    conflict = conflict if isinstance(conflict, dict) else {}
    silent = {feed for feed in _CONFLICT_FEEDS if (conflict.get(feed) or {}).get("state") != feed_status.OK}
    data_health = ui.compute_data_health_and_confidence_haircut({
        "osint_feeds": _snapshot_age_sec(osint_snap, "updated_at"),
        "portwatch": (datetime.now(timezone.utc).date() - counted_to).days * 86400.0 if counted_to else None,
        "realised_vol": 0.0 if vol_pct is not None else None,
        "swarm_consensus": 0.0 if consensus_snap else None,
        "ship_positions": None if ship_feed else 0.0,
        **{feed: None if feed in silent else 0.0 for feed in _CONFLICT_FEEDS},
    }, freshness_sla_sec={"portwatch": max(sp.MAX_AGE_DAYS.values()) * 86400.0})
    not_read = _calm_not_read(data_health, osint_snap) + _places_not_read(cards, summary_age is not None and summary_age <= 36 * 3600)
    not_read += ([ship_feed] if ship_feed else []) + [label for feed, label in _CONFLICT_FEEDS.items() if feed in silent]
    unheard = [str(a["area"]) for a in await read_not_heard(redis) or []]
    tracker = [tracker_watch.words(low) for low in await tracker_watch.read_low(redis) or []]
    feeds = osint_snap.get("feeds")
    aid = (feeds.get("reliefweb") or {}).get("state") if isinstance(feeds, dict) else None
    return {
        "executive_digest": executive_digest,
        "data_health": data_health,
        "macro_regime": macro_regime,
        "playbooks": playbooks,
        "historical_precedents": precedents,
        "osint_connected": bool(osint_snap),
        "not_read": not_read,
        # Named on the page but no bar to calm: disasters are also read from GDACS.
        "also_not_read": ([] if aid == feed_status.OK else ["ReliefWeb (not set up)" if aid == feed_status.NOT_SET_UP else "ReliefWeb"])
        + ([f"live ship positions ({', '.join(unheard)} not heard)"] if unheard and not ship_feed else [])
        + ([f"most names of ships ({'; '.join(tracker)})"] if tracker else []),
        "places": [{"key": c.key, "name": c.name, "verdict": c.verdict, "headline": c.headline, "level": sp.highest(c.counts),
                    "attacks_7d": c.attacks_7d, "counted_to": day.isoformat() if (day := sp.counted_to(c.counts)) else None}
                   for c in cards if c.verdict != "open"],
        "ship_traffic_to": counted_to.isoformat() if counted_to else None,
    }


@router.get("/portfolio-radar")
async def get_portfolio_radar(
    tickers: str = Query(..., description="Comma-separated watchlist/portfolio tickers (e.g. NVDA,TSM,XOM,LMT)"),
    db: Any = Depends(get_db),
    redis: Any = Depends(get_redis_client),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Cross-Domain Portfolio Intelligence Scanner: detects hidden shared geopolitical chokepoints,
    veto-exposed portfolio weight %, and natural hedges across a user's watchlist."""
    syms = [t.strip().upper() for t in (tickers or "").split(",") if t.strip()][:15]
    if not syms:
        raise HTTPException(status_code=400, detail="At least one ticker is required")

    results = await asyncio.gather(
        get_situation_room(db=db, redis=redis, _user=_user),
        *(get_stock_signals(sym, db=db, redis=redis, _user=_user) for sym in syms),
        return_exceptions=True,
    )
    sit = results[0]
    if isinstance(sit, BaseException):
        raise sit
    convs: Dict[str, Any] = {}
    snaps: List[Dict[str, Any]] = []
    for sym, sig in zip(syms, results[1:]):
        if isinstance(sig, BaseException):
            swallowed("api_gateway.intel_hub.portfolio_radar_ticker", sig, logger)
            continue
        convs[sym] = sig.get("conviction") or {}
        snaps.append(sig)

    holdings = [{"ticker": s, "weight": 1.0 / len(syms)} for s in syms]
    report = ui.analyze_portfolio_intelligence(
        holdings,
        ticker_convictions=convs,
        playbooks=sit["playbooks"],
        macro_regime=sit["macro_regime"],
    )
    # With no volatility reading the regime is only the fallback, not a market mood.
    if _CALM_SOURCES["realised_vol"] in sit.get("not_read", []) and report["macro_regime"] == "risk_on_expansion":
        report["macro_regime"] = "unknown"
    # So the page can say what its "no crisis" rests on. They change no number above.
    report["places"], report["not_read"] = sit.get("places", []), sit.get("not_read", [])
    report["opportunity_buckets"] = ui.scan_cross_domain_opportunities(snaps)
    return report


@router.get("/shock-simulator")
async def get_shock_simulator(
    shock: str = Query(..., description="Chokepoint or company shock to simulate (e.g. 'Strait of Hormuz', 'Taiwan Strait', 'NVDA')"),
    severity: float = Query(0.75, ge=0.05, le=1.0, description="Shock intensity from 0.05 to 1.0"),
    _user: Any = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Interactive 1st->2nd->3rd hop supply-chain & chokepoint contagion simulator
    returning directional beta, lag windows, most exposed tickers, and natural hedges."""
    return ui.simulate_multi_hop_contagion(shock, severity=severity)
