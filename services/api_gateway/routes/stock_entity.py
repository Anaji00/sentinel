"""
services/api_gateway/routes/stock_entity.py

Per-stock deep slices for Wave 4:
1. GET /api/v1/stocks/{ticker}/entity-graph ("Follow the Entity")
   Joins `entity_canonical_registry`, `entity_subsidiary_links`, `ship_register`,
   `aviation_intel_sightings`, `material_federal_contracts`, `federal_grants_loans`,
   and sourced maritime/chokepoint exposures (`shared/utils/place_exposure.py`, incl.
   d0d67e6 helped/hurt/both ship-owner entries).
2. GET /api/v1/stocks/{ticker}/squeeze ("Short-Squeeze & Settlement-Stress Cockpit")
   Joins `cusip_tickers`, `fails_to_deliver`, `reg_sho_threshold`, `borrow_rates`,
   `borrow_rates`, and `finra_short_volume`.

Every sub-query degrades independently via `unavailable` so a missing table or
empty feed never crashes the panel or mimics "zero activity".
"""
from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence

from fastapi import APIRouter, Depends, HTTPException

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils import place_exposure
from shared.utils import sensitive_places as sp
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.stock_peers import clean_ticker

logger = logging.getLogger("api.stock_entity")
router = APIRouter(prefix="/api/v1/stocks", tags=["Stock entity & squeeze"])

_ENTITY_SQL = """
    SELECT canonical_id, name, entity_type, cik, lei, imo, icao24, uei, duns,
           ticker, parent_ticker, sanctioned, sanction_programs, source, updated_at
    FROM entity_canonical_registry
    WHERE ticker = $1 OR parent_ticker = $1
    ORDER BY (COALESCE(ticker, '') = $1) DESC, updated_at DESC
    LIMIT 25
"""

_SUBSIDIARIES_SQL = """
    SELECT subsidiary_name, jurisdiction, relationship, child_lei, source, confidence
    FROM entity_subsidiary_links
    WHERE parent_ticker = $1
    ORDER BY confidence DESC, subsidiary_name ASC
    LIMIT 20
"""

_SHIPS_BY_IMO_SQL = """
    SELECT ship_key, imo, mmsi, name, vessel_type, flag, length_m, dwt,
           destination, last_seen, last_speed, last_source
    FROM ship_register
    WHERE imo = ANY($1::text[])
    ORDER BY last_seen DESC NULLS LAST
    LIMIT 20
"""

_AVIATION_SQL = """
    SELECT sighting_id, kind, icao_hex, tail_number, callsign, aircraft_type,
           operator, lat, lon, alt_ft, observed_date
    FROM aviation_intel_sightings
    WHERE ticker = $1 OR (cardinality($2::text[]) > 0 AND LOWER(icao_hex) = ANY($2::text[]))
    ORDER BY observed_date DESC
    LIMIT 15
"""

_CONTRACTS_SQL = """
    SELECT award_id, recipient_name, awarding_agency, sub_agency, award_usd,
           revenue_pct, tier, start_date, description
    FROM material_federal_contracts
    WHERE parent_ticker = $1
    ORDER BY start_date DESC NULLS LAST, award_usd DESC
    LIMIT 12
"""

_GRANTS_SQL = """
    SELECT award_id, recipient, agency, award_kind, amount_usd, start_date, description
    FROM federal_grants_loans
    WHERE ticker = $1
    ORDER BY start_date DESC NULLS LAST, amount_usd DESC NULLS LAST
    LIMIT 12
"""

_CUSIPS_SQL = """
    SELECT cusip, last_day
    FROM cusip_tickers
    WHERE ticker = $1
    ORDER BY last_day DESC
    LIMIT 5
"""

_FTD_SQL = """
    SELECT settle_day, ticker, cusip, quantity, price
    FROM fails_to_deliver
    WHERE settle_day >= CURRENT_DATE - 180
      AND (ticker = $1 OR (cardinality($2::text[]) > 0 AND cusip = ANY($2::text[])))
    ORDER BY settle_day DESC
    LIMIT 20
"""

_REG_SHO_SQL = """
    SELECT list_date, symbol, security_name, market_category, exchange
    FROM reg_sho_threshold
    WHERE symbol = $1
      AND list_date >= CURRENT_DATE - 90
    ORDER BY list_date DESC
    LIMIT 30
"""

_BORROW_SQL = """
    SELECT day, fee_rate, rebate_rate, available, taken_at
    FROM borrow_rates
    WHERE ticker = $1
      AND day >= CURRENT_DATE - 90
    ORDER BY day DESC
    LIMIT 20
"""

_SHORT_VOL_SQL = """
    SELECT day, short_volume, exempt_volume, total_volume
    FROM finra_short_volume
    WHERE ticker = $1
      AND day >= CURRENT_DATE - 90
    ORDER BY day DESC
    LIMIT 20
"""


def _iso(val: Any) -> Optional[str]:
    if val is None:
        return None
    if isinstance(val, (date, datetime)):
        return val.isoformat()
    return str(val)


def _float_or_none(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        import math

        out = float(val)
        return out if math.isfinite(out) else None
    except (TypeError, ValueError):
        return None


def _int_or_none(val: Any) -> Optional[int]:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def build_place_exposures(ticker: str) -> List[Dict[str, Any]]:
    """Return sourced maritime/chokepoint exposures for `ticker` (helped / hurt / both)."""
    out: List[Dict[str, Any]] = []
    for exp in place_exposure.of_stock(ticker):
        place_obj = sp.PLACES.get(exp.place)
        out.append(
            {
                "place": exp.place,
                "place_name": place_obj.name if place_obj else exp.place,
                "side": exp.side,
                "reason": exp.reason,
                "source": str(exp.source),
                "checked": exp.checked.isoformat(),
            }
        )
    return out


def summarize_squeeze_metrics(
    *,
    ftd_rows: Sequence[Dict[str, Any]],
    reg_sho_rows: Sequence[Dict[str, Any]],
    borrow_rows: Sequence[Dict[str, Any]],
    short_vol_rows: Sequence[Dict[str, Any]],
    retail_rows: Sequence[Dict[str, Any]],
) -> Dict[str, Any]:
    """Pure aggregation for the Short-Squeeze & Settlement-Stress Cockpit."""
    # FTDs (sorted newest-first)
    ftd_clean: List[Dict[str, Any]] = []
    for r in ftd_rows:
        qty = _int_or_none(r.get("quantity")) or 0
        px = _float_or_none(r.get("price"))
        ftd_clean.append(
            {
                "settle_day": _iso(r.get("settle_day")),
                "cusip": r.get("cusip"),
                "quantity": qty,
                "price": px,
                "notional_usd": round(qty * px, 2) if px is not None else None,
            }
        )
    latest_ftd = ftd_clean[0] if ftd_clean else None
    max_ftd_qty = max((r["quantity"] for r in ftd_clean), default=0)

    # Reg SHO consecutive/recent days
    sho_dates = sorted({str(_iso(r.get("list_date"))) for r in reg_sho_rows if r.get("list_date")}, reverse=True)
    latest_sho = reg_sho_rows[0] if reg_sho_rows else None
    reg_sho_summary = {
        "on_list_recent": len(sho_dates) > 0,
        "days_in_window": len(sho_dates),
        "latest_date": sho_dates[0] if sho_dates else None,
        "exchange": latest_sho.get("exchange") if latest_sho else None,
        "security_name": latest_sho.get("security_name") if latest_sho else None,
    }

    # Borrow rates (newest-first)
    borrow_clean: List[Dict[str, Any]] = []
    for r in borrow_rows:
        borrow_clean.append(
            {
                "day": _iso(r.get("day")),
                "fee_rate": _float_or_none(r.get("fee_rate")),
                "rebate_rate": _float_or_none(r.get("rebate_rate")),
                "available": _int_or_none(r.get("available")),
            }
        )
    latest_borrow = borrow_clean[0] if borrow_clean else None

    # FINRA short volume (newest-first)
    short_vol_clean: List[Dict[str, Any]] = []
    for r in short_vol_rows:
        sv = _float_or_none(r.get("short_volume"))
        ev = _float_or_none(r.get("exempt_volume"))
        tv = _float_or_none(r.get("total_volume"))
        short_ratio = (sv / tv) if (sv is not None and tv and tv > 0) else None
        exempt_ratio = (ev / tv) if (ev is not None and tv and tv > 0) else None
        short_vol_clean.append(
            {
                "day": _iso(r.get("day")),
                "short_volume": sv,
                "exempt_volume": ev,
                "total_volume": tv,
                "short_ratio": round(short_ratio, 4) if short_ratio is not None else None,
                "exempt_ratio": round(exempt_ratio, 4) if exempt_ratio is not None else None,
            }
        )
    latest_short_vol = short_vol_clean[0] if short_vol_clean else None

    # Retail attention (newest-first, keep latest per source + series)
    retail_clean: List[Dict[str, Any]] = []
    for r in retail_rows:
        m = r.get("metrics") or {}
        if isinstance(m, str):
            import json
            try:
                m = json.loads(m)
            except Exception as exc:
                swallowed("api_gateway.stock_squeeze.retail_json", exc, logger)
                m = {}
        mentions_raw = next((m[k] for k in ("mentions", "mention_count", "total_mentions") if m.get(k) is not None), None)
        sentiment_raw = next((m[k] for k in ("sentiment", "sentiment_score", "buzz_score") if m.get(k) is not None), None)
        retail_clean.append(
            {
                "day": _iso(r.get("day")),
                "source": str(r.get("source") or "unknown"),
                "mentions": _int_or_none(mentions_raw),
                "rank": _int_or_none(m.get("rank")),
                "upvotes": _int_or_none(m.get("upvotes")),
                "sentiment": _float_or_none(sentiment_raw),
                "bullish_pct": _float_or_none(m.get("bullish_pct")),
            }
        )

    return {
        "reg_sho": reg_sho_summary,
        "latest_ftd": latest_ftd,
        "max_ftd_quantity": max_ftd_qty if ftd_clean else None,
        "ftds": ftd_clean[:12],
        "latest_borrow": latest_borrow,
        "borrow_history": borrow_clean[:14],
        "latest_short_volume": latest_short_vol,
        "short_volume_history": short_vol_clean[:14],
        "retail_attention": retail_clean[:10],
    }


@router.get("/{ticker}/entity-graph")
async def get_stock_entity_graph(
    ticker: str,
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Follow the Entity: canonical IDs, subsidiaries, linked ships/aircraft, federal awards, and maritime exposures."""
    t = clean_ticker(ticker)
    if not t:
        raise HTTPException(status_code=422, detail="Not a ticker.")
    if db is None:
        raise HTTPException(status_code=503, detail="Entity registry is temporarily unavailable.")
    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        unavailable: List[str] = []
        entities: List[Dict[str, Any]] = []
        subsidiaries: List[Dict[str, Any]] = []
        vessels: List[Dict[str, Any]] = []
        aircraft: List[Dict[str, Any]] = []
        contracts: List[Dict[str, Any]] = []
        grants: List[Dict[str, Any]] = []

        imos: List[str] = []
        icao_hexes: List[str] = []

        try:
            rows = await db.query(_ENTITY_SQL, t) or []
            for r in rows:
                imo = (r.get("imo") or "").strip()
                icao24 = (r.get("icao24") or "").strip().lower()
                if imo:
                    imos.append(imo)
                if icao24:
                    icao_hexes.append(icao24)
                entities.append(
                    {
                        "canonical_id": r["canonical_id"],
                        "name": r["name"],
                        "entity_type": r["entity_type"],
                        "cik": r.get("cik"),
                        "lei": r.get("lei"),
                        "imo": imo or None,
                        "icao24": icao24 or None,
                        "uei": r.get("uei"),
                        "duns": r.get("duns"),
                        "ticker": r.get("ticker"),
                        "parent_ticker": r.get("parent_ticker"),
                        "sanctioned": bool(r.get("sanctioned")),
                        "sanction_programs": list(r.get("sanction_programs") or []),
                        "source": r.get("source"),
                        "updated_at": _iso(r.get("updated_at")),
                    }
                )
        except Exception as exc:
            swallowed("api_gateway.stock_entity.registry", exc, logger)
            unavailable.append("entity_canonical_registry")

        try:
            sub_rows = await db.query(_SUBSIDIARIES_SQL, t) or []
            for r in sub_rows:
                subsidiaries.append(
                    {
                        "name": r["subsidiary_name"],
                        "jurisdiction": r.get("jurisdiction"),
                        "relationship": r.get("relationship"),
                        "lei": r.get("child_lei"),
                        "source": r.get("source"),
                        "confidence": _float_or_none(r.get("confidence")),
                    }
                )
        except Exception as exc:
            swallowed("api_gateway.stock_entity.subsidiaries", exc, logger)
            unavailable.append("entity_subsidiary_links")

        if imos:
            try:
                ship_rows = await db.query(_SHIPS_BY_IMO_SQL, list(dict.fromkeys(imos))) or []
                for r in ship_rows:
                    vessels.append(
                        {
                            "ship_key": r["ship_key"],
                            "imo": r.get("imo"),
                            "mmsi": r.get("mmsi"),
                            "name": r.get("name"),
                            "vessel_type": r.get("vessel_type"),
                            "flag": r.get("flag"),
                            "length_m": _float_or_none(r.get("length_m")),
                            "dwt": _float_or_none(r.get("dwt")),
                            "destination": r.get("destination"),
                            "last_seen": _iso(r.get("last_seen")),
                            "last_speed": _float_or_none(r.get("last_speed")),
                            "last_source": r.get("last_source"),
                        }
                    )
            except Exception as exc:
                swallowed("api_gateway.stock_entity.ships", exc, logger)
                unavailable.append("ship_register")

        try:
            av_rows = await db.query(_AVIATION_SQL, t, list(dict.fromkeys(icao_hexes))) or []
            for r in av_rows:
                aircraft.append(
                    {
                        "sighting_id": r["sighting_id"],
                        "kind": r["kind"],
                        "icao_hex": r["icao_hex"],
                        "tail_number": r.get("tail_number"),
                        "callsign": r.get("callsign"),
                        "aircraft_type": r.get("aircraft_type"),
                        "operator": r.get("operator"),
                        "alt_ft": _int_or_none(r.get("alt_ft")),
                        "observed_date": _iso(r.get("observed_date")),
                    }
                )
        except Exception as exc:
            swallowed("api_gateway.stock_entity.aviation", exc, logger)
            unavailable.append("aviation_intel_sightings")

        try:
            c_rows = await db.query(_CONTRACTS_SQL, t) or []
            for r in c_rows:
                contracts.append(
                    {
                        "award_id": r["award_id"],
                        "recipient_name": r["recipient_name"],
                        "awarding_agency": r["awarding_agency"],
                        "sub_agency": r.get("sub_agency"),
                        "award_usd": _float_or_none(r.get("award_usd")),
                        "revenue_pct": _float_or_none(r.get("revenue_pct")),
                        "tier": r.get("tier"),
                        "start_date": _iso(r.get("start_date")),
                        "description": r.get("description"),
                    }
                )
        except Exception as exc:
            swallowed("api_gateway.stock_entity.contracts", exc, logger)
            unavailable.append("material_federal_contracts")

        try:
            g_rows = await db.query(_GRANTS_SQL, t) or []
            for r in g_rows:
                grants.append(
                    {
                        "award_id": r["award_id"],
                        "recipient": r["recipient"],
                        "agency": r["agency"],
                        "award_kind": r["award_kind"],
                        "amount_usd": _float_or_none(r.get("amount_usd")),
                        "start_date": _iso(r.get("start_date")),
                        "description": r.get("description"),
                    }
                )
        except Exception as exc:
            swallowed("api_gateway.stock_entity.grants", exc, logger)
            unavailable.append("federal_grants_loans")

        sanctioned_any = any(e["sanctioned"] for e in entities)
        sanction_programs = sorted({p for e in entities for p in e["sanction_programs"]})

        return {
            "ticker": t,
            "entities": entities,
            "subsidiaries": subsidiaries,
            "vessels": vessels,
            "aircraft": aircraft,
            "contracts": contracts,
            "grants": grants,
            "place_exposures": build_place_exposures(t),
            "sanctioned": sanctioned_any,
            "sanction_programs": sanction_programs,
            "unavailable": unavailable,
        }

    ck = cache_key("stock_entity_graph_v1", ticker=t)
    res = await cached_json(raw, ck, compute, ttl=120, max_stale=1800)
    if isinstance(res, dict) and res.get("unavailable") and raw is not None and hasattr(raw, "delete"):
        try:
            await raw.delete(ck)
        except Exception as exc:
            swallowed("api_gateway.stock_entity.cache_evict", exc, logger)
    return res


@router.get("/{ticker}/squeeze")
async def get_stock_squeeze(
    ticker: str,
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Short-Squeeze & Settlement-Stress Cockpit: FTDs, Reg SHO, borrow rates, and FINRA short volume."""
    t = clean_ticker(ticker)
    if not t:
        raise HTTPException(status_code=422, detail="Not a ticker.")
    if db is None:
        raise HTTPException(status_code=503, detail="Short-squeeze data is temporarily unavailable.")
    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        unavailable: List[str] = []
        cusips: List[str] = []
        ftd_rows: List[Dict[str, Any]] = []
        reg_sho_rows: List[Dict[str, Any]] = []
        borrow_rows: List[Dict[str, Any]] = []
        short_vol_rows: List[Dict[str, Any]] = []
        # Retail attention remains record-only until a pre-registered trial graduates it (tests/test_retail_attention.py).
        retail_rows: List[Dict[str, Any]] = []

        try:
            c_rows = await db.query(_CUSIPS_SQL, t) or []
            cusips = [str(r["cusip"]) for r in c_rows if r.get("cusip")]
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.cusips", exc, logger)
            unavailable.append("cusip_tickers")

        try:
            ftd_rows = await db.query(_FTD_SQL, t, cusips) or []
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.ftd", exc, logger)
            unavailable.append("fails_to_deliver")

        try:
            reg_sho_rows = await db.query(_REG_SHO_SQL, t) or []
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.reg_sho", exc, logger)
            unavailable.append("reg_sho_threshold")

        try:
            borrow_rows = await db.query(_BORROW_SQL, t) or []
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.borrow", exc, logger)
            unavailable.append("borrow_rates")

        try:
            short_vol_rows = await db.query(_SHORT_VOL_SQL, t) or []
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.short_vol", exc, logger)
            unavailable.append("finra_short_volume")

        summary = summarize_squeeze_metrics(
            ftd_rows=ftd_rows,
            reg_sho_rows=reg_sho_rows,
            borrow_rows=borrow_rows,
            short_vol_rows=short_vol_rows,
            retail_rows=retail_rows,
        )
        return {
            "ticker": t,
            "cusips": cusips,
            **summary,
            "unavailable": unavailable,
        }

    ck = cache_key("stock_squeeze_v1", ticker=t)
    res = await cached_json(raw, ck, compute, ttl=120, max_stale=1800)
    if isinstance(res, dict) and res.get("unavailable") and raw is not None and hasattr(raw, "delete"):
        try:
            await raw.delete(ck)
        except Exception as exc:
            swallowed("api_gateway.stock_squeeze.cache_evict", exc, logger)
    return res
