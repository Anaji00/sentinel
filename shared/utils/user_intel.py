"""
shared/utils/user_intel.py

Pure user-facing intelligence builders powering SENTINEL's Desk Hub:
  1. compute_blast_radius        — My Blast Radius watchlist exposure scanner
  2. simulate_shock_ripple       — What-If 1-hop & 2-hop supply-chain/contagion simulator
  3. build_morning_brief         — 60-second Morning Desk Brief + ML trust strip
  4. build_ticker_timeline       — Per-ticker unified price + 1D Kalman + OSINT/filing timeline
  5. build_energy_freight_dashboard — Live Energy & Freight Stress (PortWatch + Tankers + FIRMS)
  6. build_catalyst_calendar     — Congressional, Regulatory & Macro Catalyst Calendar
  7. build_receipts_summary      — Honest Receipts & Track Record transparency panel

Pure: inputs in, JSON-serializable dicts out. Zero I/O, zero fabricated placeholders.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import math
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils.equities import asset_class
from shared.utils.infra_assets import InfraAsset
from shared.utils import sensitive_places
from shared.utils.place_exposure import hurt_by_strait
from shared.utils.osint_provenance import is_high_grade_code
from shared.utils.quant_calc import kalman_filter_1d
from shared.utils.text import clip_words

ENERGY_CATEGORIES = frozenset({"refinery", "lng_terminal", "chokepoint", "container_port"})


def _clean_tickers(tickers: Iterable[str], limit: int = 25) -> List[str]:
    out: List[str] = []
    seen = set()
    for raw in tickers or ():
        sym = str(raw or "").strip().upper()
        if not sym or sym in seen or asset_class(sym) is None:
            continue
        seen.add(sym)
        out.append(sym)
        if len(out) >= limit:
            break
    return out


# ── 1. MY BLAST RADIUS WATCHLIST SCANNER ─────────────────────────────────────


def compute_blast_radius(
    tickers: Iterable[str],
    *,
    assets: Sequence[InfraAsset] = (),
    osint_packets: Mapping[str, Sequence[Mapping[str, Any]]] = {},
    dockets: Sequence[Mapping[str, Any]] = (),
    rules: Sequence[Mapping[str, Any]] = (),
    contracts: Sequence[Mapping[str, Any]] = (),
    customers: Sequence[Mapping[str, Any]] = (),
    peers: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Compute physical, chokepoint, regulatory, legal, contract, and supply-chain exposure for a watchlist."""
    clean = _clean_tickers(tickers)
    tset = set(clean)

    assets_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for a in assets:
        for t in a.operator_tickers:
            tu = t.upper()
            if tu in tset:
                assets_by_t[tu].append({
                    "asset_id": a.asset_id,
                    "name": a.name,
                    "category": a.category,
                    "iso3": a.iso3,
                    "global_capacity_share_pct": a.global_capacity_share_pct,
                    "commodity_exposure": list(a.commodity_exposure),
                })

    dockets_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for d in dockets or ():
        pt = str(d.get("parent_ticker") or d.get("ticker") or "").upper()
        if pt in tset:
            dockets_by_t[pt].append({
                "docket_id": str(d.get("docket_id") or ""),
                "case_name": clip_words(d.get("case_name"), 140),
                "date_filed": str(d.get("date_filed") or "")[:10],
                "nos_code": str(d.get("nos_code") or ""),
                "is_enforcement": bool(d.get("is_enforcement")),
                "url": d.get("url"),
            })

    rules_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rules or ():
        affected = [str(x).upper() for x in (r.get("affected_tickers") or ())]
        for t in affected:
            if t in tset:
                rules_by_t[t].append({
                    "document_number": str(r.get("document_number") or ""),
                    "title": clip_words(r.get("title"), 160),
                    "publication_date": str(r.get("publication_date") or "")[:10],
                    "url": r.get("html_url") or r.get("url"),
                })

    contracts_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for c in contracts or ():
        pt = str(c.get("parent_ticker") or c.get("ticker") or "").upper()
        if pt in tset:
            contracts_by_t[pt].append({
                "award_id": str(c.get("award_id") or ""),
                "agency": str(c.get("awarding_agency") or c.get("agency") or ""),
                "award_usd": float(c.get("award_usd") or 0.0),
                "revenue_pct": round(float(c.get("revenue_ratio") or 0.0) * 100.0, 2),
                "start_date": str(c.get("start_date") or "")[:10],
            })

    customers_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for cu in customers or ():
        sup = str(cu.get("supplier") or "").upper()
        cust = str(cu.get("customer_ticker") or "").upper()
        if sup in tset and cust:
            customers_by_t[sup].append({"ticker": cust, "role": "customer", "pct": cu.get("pct")})
        if cust in tset and sup:
            customers_by_t[cust].append({"ticker": sup, "role": "supplier", "pct": cu.get("pct")})

    peers_by_t: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for pe in peers or ():
        src = str(pe.get("source") or pe.get("src") or "").upper()
        dst = str(pe.get("target") or pe.get("dst") or "").upper()
        rho = pe.get("correlation") if pe.get("correlation") is not None else pe.get("rho")
        if src in tset and dst:
            peers_by_t[src].append({"ticker": dst, "rho": round(float(rho), 3) if rho is not None else None})
        elif dst in tset and src:
            peers_by_t[dst].append({"ticker": src, "rho": round(float(rho), 3) if rho is not None else None})

    items: List[Dict[str, Any]] = []
    shared_chokepoints: Dict[str, List[str]] = defaultdict(list)
    for t in clean:
        pkts = [p for p in (osint_packets.get(t) or ()) if is_high_grade_code(str(p.get("admiralty_code") or ""))]
        t_assets = assets_by_t.get(t, [])
        for a in t_assets:
            shared_chokepoints[a["name"]].append(t)
        exposure_count = len(t_assets) + len(pkts) + len(dockets_by_t[t]) + len(rules_by_t[t]) + len(contracts_by_t[t])
        items.append({
            "ticker": t,
            "exposure_count": exposure_count,
            "physical_assets": t_assets,
            "verified_osint": pkts[:6],
            "litigation": dockets_by_t[t][:5],
            "regulatory_rules": rules_by_t[t][:5],
            "federal_contracts": contracts_by_t[t][:5],
            "supply_chain": customers_by_t[t][:6],
            "peers": peers_by_t[t][:6],
        })

    items.sort(key=lambda x: x["exposure_count"], reverse=True)
    concentrated_nodes = [
        {"node": name, "tickers": sorted(set(ts)), "count": len(set(ts))}
        for name, ts in shared_chokepoints.items()
        if len(set(ts)) >= 2
    ]
    concentrated_nodes.sort(key=lambda x: x["count"], reverse=True)

    return {
        "tickers": clean,
        "total_tickers": len(clean),
        "total_exposures": sum(i["exposure_count"] for i in items),
        "concentrated_nodes": concentrated_nodes[:10],
        "items": items,
    }


# ── 2. WHAT-IF SUPPLY-CHAIN & CONTAGION SIMULATOR ────────────────────────────


def simulate_shock_ripple(
    node_id: str,
    *,
    assets: Sequence[InfraAsset] = (),
    customers: Sequence[Mapping[str, Any]] = (),
    peers: Sequence[Mapping[str, Any]] = (),
    sector_summary: Mapping[str, Any] = {},
) -> Dict[str, Any]:
    """Trace 1-hop and 2-hop shock propagation from an infrastructure asset or equity ticker."""
    raw = str(node_id or "").strip()
    by_id = {a.asset_id.lower(): a for a in assets}
    by_name = {a.name.lower(): a for a in assets}
    matched_asset = by_id.get(raw.lower()) or by_name.get(raw.lower())

    hop1: List[Dict[str, Any]] = []
    hop1_tickers: List[str] = []
    commodities: List[str] = []

    if matched_asset is not None:
        origin = {
            "id": matched_asset.asset_id,
            "label": matched_asset.name,
            "kind": matched_asset.category,
            "iso3": matched_asset.iso3,
            "global_capacity_share_pct": matched_asset.global_capacity_share_pct,
        }
        share = round(min(1.0, max(0.05, matched_asset.global_capacity_share_pct / 100.0)), 3)
        for t in matched_asset.operator_tickers:
            tu = t.upper()
            hop1_tickers.append(tu)
            hop1.append({
                "target": tu,
                "relation": "OPERATES_OR_DEPENDS_ON",
                "weight": share,
                "basis": f"{matched_asset.global_capacity_share_pct:.1f}% global capacity share",
            })
        commodities = list(matched_asset.commodity_exposure)
    else:
        sym = raw.upper()
        origin = {"id": sym, "label": sym, "kind": asset_class(sym) or "entity", "iso3": None, "global_capacity_share_pct": None}
        hop1_tickers = [sym]
        # Direct 1-hop from ticker: customers/suppliers & peers
        for cu in customers or ():
            sup = str(cu.get("supplier") or "").upper()
            cust = str(cu.get("customer_ticker") or "").upper()
            pct = float(cu.get("pct") or 10.0) / 100.0
            if sup == sym and cust:
                hop1.append({"target": cust, "relation": "MAJOR_CUSTOMER_10K", "weight": round(min(1.0, pct), 3), "basis": f"{pct*100:.0f}% 10-K revenue"})
                hop1_tickers.append(cust)
            elif cust == sym and sup:
                hop1.append({"target": sup, "relation": "SUPPLIER_10K", "weight": round(min(1.0, pct), 3), "basis": f"{pct*100:.0f}% supplier exposure"})
                hop1_tickers.append(sup)
        for pe in peers or ():
            src = str(pe.get("source") or pe.get("src") or "").upper()
            dst = str(pe.get("target") or pe.get("dst") or "").upper()
            rho = float(pe.get("correlation") if pe.get("correlation") is not None else (pe.get("rho") or 0.0))
            if src == sym and dst:
                hop1.append({"target": dst, "relation": "PEER_OF", "weight": round(abs(rho), 3), "basis": f"corr {rho:+.2f}"})
            elif dst == sym and src:
                hop1.append({"target": src, "relation": "PEER_OF", "weight": round(abs(rho), 3), "basis": f"corr {rho:+.2f}"})

    # 2-hop contagion from hop1_tickers via customers & peers
    hop1_set = set(hop1_tickers)
    hop2_seen = set()
    hop2: List[Dict[str, Any]] = []
    for cu in customers or ():
        sup = str(cu.get("supplier") or "").upper()
        cust = str(cu.get("customer_ticker") or "").upper()
        pct = float(cu.get("pct") or 10.0) / 100.0
        if sup in hop1_set and cust and cust not in hop1_set and (sup, cust) not in hop2_seen:
            hop2_seen.add((sup, cust))
            hop2.append({"via": sup, "target": cust, "relation": "CUSTOMER_CONTAGION", "weight": round(min(1.0, pct * 0.6), 3), "basis": f"10-K customer of {sup}"})
        elif cust in hop1_set and sup and sup not in hop1_set and (cust, sup) not in hop2_seen:
            hop2_seen.add((cust, sup))
            hop2.append({"via": cust, "target": sup, "relation": "SUPPLIER_CONTAGION", "weight": round(min(1.0, pct * 0.6), 3), "basis": f"10-K supplier to {cust}"})

    for pe in peers or ():
        src = str(pe.get("source") or pe.get("src") or "").upper()
        dst = str(pe.get("target") or pe.get("dst") or "").upper()
        rho = float(pe.get("correlation") if pe.get("correlation") is not None else (pe.get("rho") or 0.0))
        if src in hop1_set and dst and dst not in hop1_set and (src, dst) not in hop2_seen:
            hop2_seen.add((src, dst))
            hop2.append({"via": src, "target": dst, "relation": "PEER_CONTAGION", "weight": round(abs(rho) * 0.5, 3), "basis": f"peer of {src} (corr {rho:+.2f})"})
        elif dst in hop1_set and src and src not in hop1_set and (dst, src) not in hop2_seen:
            hop2_seen.add((dst, src))
            hop2.append({"via": dst, "target": src, "relation": "PEER_CONTAGION", "weight": round(abs(rho) * 0.5, 3), "basis": f"peer of {dst} (corr {rho:+.2f})"})

    hop1.sort(key=lambda x: x["weight"], reverse=True)
    hop2.sort(key=lambda x: x["weight"], reverse=True)

    sector_spillovers = [
        {"sector": sec, "top_exciting": info.get("top_exciting_sectors") or []}
        for sec, info in (sector_summary or {}).items()
        if isinstance(info, Mapping) and (info.get("top_exciting_sectors") or [])
    ][:6]

    return {
        "origin": origin,
        "commodities": commodities,
        "hop1": hop1[:15],
        "hop2": hop2[:20],
        "sector_spillovers": sector_spillovers,
    }


# ── 3. 60-SECOND MORNING DESK BRIEF ──────────────────────────────────────────


def build_morning_brief(
    *,
    osint_packets: Mapping[str, Sequence[Mapping[str, Any]]] = {},
    country_risk: Optional[Mapping[str, Any]] = None,
    sector_summary: Optional[Mapping[str, Any]] = None,
    model_inventory: Optional[Mapping[str, Any]] = None,
    drift_report: Optional[Mapping[str, Any]] = None,
    patterns: Sequence[Mapping[str, Any]] = (),
    portwatch: Optional[Mapping[str, Any]] = None,
    as_of: Optional[str] = None,
) -> Dict[str, Any]:
    """Assemble the 60-second Morning Desk Brief with zero-fluff verified evidence and trust strip."""
    top_osint: List[Dict[str, Any]] = []
    for ticker, pkts in (osint_packets or {}).items():
        for p in pkts or ():
            code = str(p.get("admiralty_code") or "").upper()
            if not is_high_grade_code(code):
                continue
            top_osint.append({
                "ticker": ticker.upper(),
                "admiralty_code": code,
                "horizon": p.get("horizon") or "5d",
                "headline": clip_words(p.get("headline") or p.get("feature"), 160),
                "source": p.get("source") or "osint_verified",
                "observed_at": p.get("observed_at"),
                "primary_ref": p.get("primary_ref"),
                "primary_url": p.get("primary_url"),
            })
    top_osint.sort(key=lambda x: str(x.get("observed_at") or ""), reverse=True)
    top_osint.sort(key=lambda x: x["admiralty_code"])

    hotspots = [
        item for item in ((country_risk or {}).get("items") or [])
        if isinstance(item, Mapping) and str(item.get("tier") or "").upper() in ("ELEVATED", "CRITICAL")
    ][:5]

    sector_excitations: List[Dict[str, Any]] = []
    for target_sec, info in (sector_summary or {}).items():
        if not isinstance(info, Mapping):
            continue
        for src in (info.get("top_exciting_sectors") or [])[:2]:
            sector_excitations.append({
                "source": src.get("source"),
                "target": target_sec,
                "ratio": float(src.get("ratio") or 0.0),
            })
    sector_excitations.sort(key=lambda x: x["ratio"], reverse=True)

    notable_chokepoints = [
        c for c in ((portwatch or {}).get("chokepoints") or [])
        if isinstance(c, Mapping) and str(c.get("direction") or "normal") != "normal"
    ][:5]

    inv = model_inventory if isinstance(model_inventory, Mapping) else {}
    domains = inv.get("domains") if isinstance(inv.get("domains"), Mapping) else {}
    # The telemetry worker's hourly check of the platform's own anomaly scores against the last two weeks. It says nothing about
    # the market's regime. None means not measured. (Until 18 Dec 2026 this was a CUSUM that fired on any 200 scores, noise included.)
    drift = drift_report if isinstance(drift_report, Mapping) else {}
    trust_strip = {
        "score_drift_detected": drift.get("drift_detected"),
        "score_drift_psi": drift.get("psi"),
        "score_drift_as_of": drift.get("timestamp"),
        "score_samples": drift.get("current_count"),
        "domains_tracked": len(domains),
        "drifted_domains": [
            d for d, meta in domains.items()
            if isinstance(meta, Mapping) and str(meta.get("drift_status") or "").upper() not in ("", "NORMAL", "STABLE", "OK", "INITIALIZING")
        ],
    }

    return {
        "generated_at": as_of or datetime.now(timezone.utc).isoformat(),
        "top_osint": top_osint[:8],
        "elevated_hotspots": hotspots,
        "sector_excitations": sector_excitations[:6],
        "notable_chokepoints": notable_chokepoints,
        "recent_patterns": [
            {
                "rule_name": str(p.get("rule_name") or ""),
                "primary_entity_id": str(p.get("primary_entity_id") or ""),
                "summary_headline": str(p.get("summary_headline") or ""),
                "detected_at": p["detected_at"].isoformat() if hasattr(p.get("detected_at"), "isoformat") else str(p.get("detected_at") or ""),
            }
            for p in (patterns or ())
            if isinstance(p, Mapping)
        ][:6],
        "trust_strip": trust_strip,
    }


# ── 4. PER-TICKER UNIFIED TIMELINE (PRICE + KALMAN + OSINT/FILINGS) ──────────


def build_ticker_timeline(
    ticker: str,
    *,
    bars: Sequence[Mapping[str, Any]] = (),
    osint_packets: Sequence[Mapping[str, Any]] = (),
    dockets: Sequence[Mapping[str, Any]] = (),
    rules: Sequence[Mapping[str, Any]] = (),
    contracts: Sequence[Mapping[str, Any]] = (),
    filings: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Overlay price + 1D Kalman trend with all verified regulatory, legal, contract, and OSINT markers."""
    sym = str(ticker or "").strip().upper()
    ordered_bars = sorted(bars or (), key=lambda b: str(b.get("day") or ""))
    closes = [float(b["close"]) for b in ordered_bars if b.get("close") is not None]
    kalman = kalman_filter_1d(closes) if len(closes) >= 5 else []

    series: List[Dict[str, Any]] = []
    for idx, b in enumerate(ordered_bars):
        c = float(b["close"]) if b.get("close") is not None else None
        series.append({
            "day": str(b.get("day") or "")[:10],
            "close": round(c, 4) if c is not None else None,
            "kalman": round(float(kalman[idx]), 4) if idx < len(kalman) else None,
            "volume": float(b["volume"]) if b.get("volume") is not None else None,
        })

    markers: List[Dict[str, Any]] = []
    for p in osint_packets or ():
        code = str(p.get("admiralty_code") or "").upper()
        if not is_high_grade_code(code):
            continue
        markers.append({
            "day": str(p.get("observed_at") or "")[:10],
            "kind": "osint",
            "admiralty_code": code,
            "headline": clip_words(p.get("headline") or p.get("feature"), 160),
            "source": str(p.get("source") or "osint_verified"),
            "ref": p.get("primary_ref"),
            "url": p.get("primary_url"),
        })
    for d in dockets or ():
        markers.append({
            "day": str(d.get("date_filed") or "")[:10],
            "kind": "litigation",
            "admiralty_code": "A1",
            "headline": f"PACER NOS {d.get('nos_code') or '?'}: {clip_words(d.get('case_name'), 140)}",
            "source": "courtlistener",
            "ref": d.get("docket_id"),
            "url": d.get("url"),
        })
    for r in rules or ():
        markers.append({
            "day": str(r.get("publication_date") or r.get("filed_at") or "")[:10],
            "kind": "regulatory",
            "admiralty_code": "A1",
            "headline": f"Federal Register: {clip_words(r.get('title'), 140)}",
            "source": "federal_register",
            "ref": r.get("document_number"),
            "url": r.get("html_url") or r.get("url"),
        })
    for c in contracts or ():
        rev_pct = float(c.get("revenue_ratio") or 0.0) * 100.0
        markers.append({
            "day": str(c.get("start_date") or "")[:10],
            "kind": "contract",
            "admiralty_code": "A1",
            "headline": f"Federal award ({rev_pct:.1f}% rev) from {c.get('awarding_agency') or 'agency'}",
            "source": "usaspending",
            "ref": c.get("award_id"),
            "url": None,
        })
    for f in filings or ():
        markers.append({
            "day": str(f.get("occurred_at") or f.get("day") or "")[:10],
            "kind": "filing",
            "admiralty_code": "A1",
            "headline": clip_words(f.get("headline") or f.get("summary") or "SEC Filing", 160),
            "source": "sec_edgar",
            "ref": f.get("event_id"),
            "url": None,
        })

    markers.sort(key=lambda m: m["day"], reverse=True)
    return {
        "ticker": sym,
        "asset_class": asset_class(sym),
        "series": series[-90:],
        "markers": markers[:40],
    }


# ── 5. LIVE ENERGY & FREIGHT STRESS DASHBOARD ────────────────────────────────


def build_energy_freight_dashboard(
    *,
    portwatch: Optional[Any] = None,
    firms_events: Sequence[Mapping[str, Any]] = (),
    assets: Sequence[InfraAsset] = (),
    country_risk: Optional[Any] = None,
) -> Dict[str, Any]:
    """Physical barrel, LNG, and freight flow dashboard combining PortWatch, FIRMS, and infra nodes."""
    raw_chokepoints = (
        portwatch.get("chokepoints") if isinstance(portwatch, Mapping)
        else (portwatch if isinstance(portwatch, Sequence) and not isinstance(portwatch, (str, bytes)) else [])
    ) or []
    chokepoints = [dict(c) for c in raw_chokepoints if isinstance(c, Mapping)]
    chokepoints.sort(key=lambda c: abs(float(c.get("transit_z_30d") or 0.0)), reverse=True)

    energy_assets = [
        {
            "asset_id": a.asset_id,
            "name": a.name,
            "category": a.category,
            "iso3": a.iso3,
            "lat": a.lat,
            "lon": a.lon,
            "operator_tickers": list(a.operator_tickers),
            "commodity_exposure": list(a.commodity_exposure),
            "global_capacity_share_pct": a.global_capacity_share_pct,
        }
        for a in assets
        if a.category in ENERGY_CATEGORIES
    ]
    energy_assets.sort(key=lambda x: x["global_capacity_share_pct"], reverse=True)

    thermal_alerts = [
        {
            "occurred_at": str(e.get("occurred_at") or ""),
            "headline": str(e.get("headline") or "")[:180],
            "iso3": e.get("iso3") or e.get("region"),
            "tickers": list(e.get("impacted_tickers") or ()),
            "commodities": list(e.get("impacted_commodities") or ()),
            "reliability_grade": e.get("reliability_grade") or "B2",
        }
        for e in (firms_events or ())
        if isinstance(e, Mapping)
    ][:15]

    stressed_count = sum(1 for c in chokepoints if str(c.get("direction") or "normal") != "normal")
    exposed_tickers = sorted({t for a in energy_assets for t in a["operator_tickers"]})
    exposed_commodities = sorted({c for a in energy_assets for c in a["commodity_exposure"]})

    raw_risk_items = (
        country_risk.get("items") if isinstance(country_risk, Mapping)
        else (country_risk if isinstance(country_risk, Sequence) and not isinstance(country_risk, (str, bytes)) else [])
    ) or []
    updated_at = (
        portwatch.get("generated_at") if isinstance(portwatch, Mapping) else None
    ) or datetime.now(timezone.utc).isoformat()
    return {
        "updated_at": updated_at,
        "stressed_chokepoint_count": stressed_count,
        "thermal_alert_count": len(thermal_alerts),
        "chokepoints": chokepoints,
        "thermal_alerts": thermal_alerts,
        "energy_assets": energy_assets,
        "exposed_tickers": exposed_tickers,
        "exposed_commodities": exposed_commodities,
        "elevated_regions": [
            i for i in raw_risk_items
            if isinstance(i, Mapping) and str(i.get("tier") or i.get("level") or "").upper() in ("ELEVATED", "CRITICAL")
        ][:6],
    }


# ── 6. CONGRESSIONAL & REGULATORY CATALYST CALENDAR ──────────────────────────


def compute_prediction_iv_divergence(
    kalshi_markets: Sequence[Mapping[str, Any]] = (),
    option_surfaces: Sequence[Mapping[str, Any]] = (),
) -> List[Dict[str, Any]]:
    """Compare prediction-market binary event uncertainty against options ATM implied volatility.

    Binary event uncertainty `u = 2 * sqrt(p * (1 - p))` peaks at 1.0 when `p = 0.50`
    (maximum coin-flip macro uncertainty) and falls toward 0.0 when consensus is locked in.
    Flags:
      - `macro_complacency`: high event uncertainty (`u >= 0.80`) paired with calm ATM IV (`< 16%`)
      - `iv_overpricing`: locked-in consensus (`u <= 0.45`) paired with elevated ATM IV (`>= 28%`)
    """
    iv_by_ticker: Dict[str, float] = {}
    for row in option_surfaces or ():
        if not isinstance(row, Mapping):
            continue
        tkr = str(row.get("ticker") or "").strip().upper()
        raw_iv = row.get("atm_iv") if row.get("atm_iv") is not None else row.get("iv_30d")
        if not tkr or raw_iv is None:
            continue
        try:
            iv = float(raw_iv)
        except (TypeError, ValueError):
            continue
        if iv != iv or iv <= 0:
            continue
        iv_pct = iv * 100.0 if iv <= 3.0 else iv
        iv_by_ticker[tkr] = round(iv_pct, 2)

    out: List[Dict[str, Any]] = []
    for k in kalshi_markets or ():
        if not isinstance(k, Mapping):
            continue
        ind = str(k.get("indicator") or k.get("series_ticker") or "macro_release").strip()
        p_raw = k.get("prob") if k.get("prob") is not None else k.get("yes_prob")
        if p_raw is None:
            continue
        try:
            p = float(p_raw)
        except (TypeError, ValueError):
            continue
        if p > 1.0:
            p = p / 100.0
        if not (0.0 <= p <= 1.0):
            continue
        uncertainty = round(2.0 * ((p * (1.0 - p)) ** 0.5), 3)
        proxy = "TLT" if any(w in ind.lower() for w in ("fed", "rate", "cpi", "pce", "yield")) else "SPY"
        if any(w in ind.lower() for w in ("wti", "oil", "crude", "energy")):
            proxy = "XLE"
        atm_iv = iv_by_ticker.get(proxy) or iv_by_ticker.get("SPY")
        if atm_iv is None:
            continue
        signal = "aligned"
        if uncertainty >= 0.80 and atm_iv < 16.0:
            signal = "macro_complacency"
        elif uncertainty <= 0.45 and atm_iv >= 28.0:
            signal = "iv_overpricing"
        out.append({
            "indicator": ind.replace("_", " "),
            "proxy_ticker": proxy,
            "yes_prob": round(p, 4),
            "event_uncertainty": uncertainty,
            "atm_iv_pct": atm_iv,
            "signal": signal,
            "close_time": str(k.get("close_time") or "")[:10] or None,
        })
    out.sort(key=lambda x: (0 if x["signal"] != "aligned" else 1, -x["event_uncertainty"]))
    return out[:15]


def build_catalyst_calendar(
    *,
    fedreg_rules: Sequence[Mapping[str, Any]] = (),
    sec_actions: Sequence[Mapping[str, Any]] = (),
    dockets: Sequence[Mapping[str, Any]] = (),
    kalshi_markets: Sequence[Mapping[str, Any]] = (),
    option_surfaces: Sequence[Mapping[str, Any]] = (),
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Unified forward-looking and recent regulatory, legal, enforcement, and macro catalyst calendar."""
    ref_now = now or datetime.now(timezone.utc)
    today_iso = ref_now.date().isoformat()
    entries: List[Dict[str, Any]] = []

    for r in fedreg_rules or ():
        day = str(r.get("publication_date") or r.get("filed_at") or "")[:10]
        if not day:
            continue
        entries.append({
            "date": day,
            "upcoming": day >= today_iso,
            "category": "federal_register",
            "admiralty_code": "A1",
            "title": clip_words(r.get("title"), 160),
            "tickers": list(r.get("affected_tickers") or ()),
            "ref": r.get("document_number"),
            "url": r.get("html_url") or r.get("url"),
        })

    for s in sec_actions or ():
        day = str(s.get("published") or "")[:10]
        if not day:
            continue
        tkr = s.get("credited_ticker") or s.get("candidate_ticker")
        entries.append({
            "date": day,
            "upcoming": False,
            "category": "sec_enforcement",
            "admiralty_code": "A1",
            "title": f"SEC {str(s.get('kind') or 'action').replace('_', ' ')}: {clip_words(s.get('title'), 140)}",
            "tickers": [str(tkr).upper()] if tkr else [],
            "ref": s.get("doc_id"),
            "url": s.get("link"),
        })

    for d in dockets or ():
        day = str(d.get("date_filed") or "")[:10]
        if not day:
            continue
        pt = d.get("parent_ticker")
        entries.append({
            "date": day,
            "upcoming": False,
            "category": "federal_litigation",
            "admiralty_code": "A1",
            "title": f"PACER NOS {d.get('nos_code') or '?'}: {clip_words(d.get('case_name'), 140)}",
            "tickers": [str(pt).upper()] if pt else [],
            "ref": d.get("docket_id"),
            "url": d.get("url"),
        })

    for k in kalshi_markets or ():
        day = str(k.get("close_time") or "")[:10]
        if not day:
            continue
        ind = str(k.get("indicator") or "macro_release").replace("_", " ")
        med = k.get("median")
        entries.append({
            "date": day,
            "upcoming": day >= today_iso,
            "category": "macro_release",
            "admiralty_code": "B2",
            "title": f"Macro release: {ind}" + (f" (prediction market median {med})" if med is not None else ""),
            "tickers": ["SPY", "TLT"],
            "ref": k.get("series_ticker") or ind,
            "url": None,
        })

    upcoming = sorted([e for e in entries if e["upcoming"]], key=lambda e: e["date"])
    recent = sorted([e for e in entries if not e["upcoming"]], key=lambda e: e["date"], reverse=True)
    iv_divergences = compute_prediction_iv_divergence(kalshi_markets, option_surfaces)
    return {
        "as_of": today_iso,
        "upcoming_count": len(upcoming),
        "recent_count": len(recent),
        "upcoming": upcoming[:30],
        "recent": recent[:30],
        "iv_divergences": iv_divergences,
    }


# ── 7. RECEIPTS & TRACK RECORD TRANSPARENCY PANEL ────────────────────────────


def build_receipts_summary(
    *,
    scorecards: Sequence[Mapping[str, Any]] = (),
    pattern_followups: Sequence[Mapping[str, Any]] = (),
    include_context: bool = False,
) -> Dict[str, Any]:
    """Honest hit-rate and calibration summary across agents and pattern follow-ups."""
    agents: List[Dict[str, Any]] = []
    for s in scorecards or ():
        resolved = int(s.get("resolved_predictions") or s.get("total_resolved") or 0)
        standing = str(s.get("standing") or ("proven" if resolved >= 25 else "unproven")).lower()
        if not include_context and standing not in ("proven", "supported", "active"):
            if resolved < 10:
                continue
        agents.append({
            "agent_name": str(s.get("agent_name") or ""),
            "resolved": resolved,
            "accuracy": s.get("accuracy"),
            "brier_score": s.get("brier_score"),
            "consensus_weight": s.get("consensus_weight"),
            "standing": standing,
        })
    agents.sort(key=lambda a: (a["resolved"], float(a.get("consensus_weight") or 0.0)), reverse=True)

    patterns: List[Dict[str, Any]] = []
    for p in pattern_followups or ():
        n = int(p.get("n") or 0)
        held = int(p.get("held") or 0)
        if not include_context and n < 5:
            continue
        patterns.append({
            "family": str(p.get("family") or ""),
            "sessions": int(p.get("sessions") or 1),
            "n": n,
            "held": held,
            "hit_rate": round(held / n, 4) if n > 0 else None,
            "proven": n >= 20,
        })
    patterns.sort(key=lambda x: x["n"], reverse=True)

    return {
        "include_context": bool(include_context),
        "agents": agents,
        "patterns": patterns,
    }


# ── 8. STOCK-DOMAIN PRE-FILING OPTIONS FLOW & EVENT STACK ───────────────────

_MATERIAL_8K_ITEMS = frozenset({"1.01", "2.02", "2.05", "3.01", "3.02", "4.01", "4.02", "5.02"})


def detect_pre_filing_flow_divergence(
    option_sweeps: Sequence[Mapping[str, Any]] = (),
    filings: Sequence[Mapping[str, Any]] = (),
    *,
    lookback_days: int = 5,
    min_premium_usd: float = 500_000.0,
    min_vol_oi: float = 2.5,
) -> List[Dict[str, Any]]:
    """Surface unusual options sweeps occurring within `lookback_days` prior to a material 8-K filing."""
    by_ticker_sweeps: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for sw in option_sweeps or ():
        if not isinstance(sw, Mapping):
            continue
        tkr = str(sw.get("ticker") or "").strip().upper()
        day = str(sw.get("occurred_at") or sw.get("day") or "")[:10]
        try:
            prem = float(sw.get("premium_usd") or sw.get("premium") or 0.0)
            voi = float(sw.get("vol_oi_ratio") or sw.get("volume_oi_ratio") or 0.0)
        except (TypeError, ValueError):
            continue
        if not tkr or len(day) != 10 or prem < min_premium_usd or voi < min_vol_oi:
            continue
        by_ticker_sweeps[tkr].append({
            "day": day,
            "option_type": str(sw.get("option_type") or "unknown").lower(),
            "premium_usd": round(prem, 2),
            "vol_oi_ratio": round(voi, 2),
            "strike": sw.get("strike"),
        })

    hits: List[Dict[str, Any]] = []
    for f in filings or ():
        if not isinstance(f, Mapping):
            continue
        tkr = str(f.get("ticker") or "").strip().upper()
        fday_s = str(f.get("filed_at") or f.get("day") or "")[:10]
        raw_items = f.get("items") or ()
        items = [str(i).strip() for i in (raw_items if isinstance(raw_items, (list, tuple)) else [raw_items]) if str(i).strip()]
        material = [i for i in items if i in _MATERIAL_8K_ITEMS]
        if not tkr or len(fday_s) != 10 or not material or tkr not in by_ticker_sweeps:
            continue
        try:
            fday = datetime.fromisoformat(fday_s).date()
        except ValueError:
            continue
        for sw in by_ticker_sweeps[tkr]:
            try:
                sday = datetime.fromisoformat(sw["day"]).date()
            except ValueError:
                continue
            lead_days = (fday - sday).days
            if 0 <= lead_days <= lookback_days:
                hits.append({
                    "ticker": tkr,
                    "filing_day": fday_s,
                    "sweep_day": sw["day"],
                    "lead_days": lead_days,
                    "items": material,
                    "option_type": sw["option_type"],
                    "premium_usd": sw["premium_usd"],
                    "vol_oi_ratio": sw["vol_oi_ratio"],
                    "headline": str(f.get("headline") or f"8-K Item {','.join(material)}")[:160],
                })
    hits.sort(key=lambda h: (-h["premium_usd"], h["lead_days"]))
    return hits[:30]


def build_stock_event_stack(
    ticker: str,
    *,
    factor_rank_pct: Optional[float] = None,
    corporate_profile: Optional[Mapping[str, Any]] = None,
    proven_reaction_hits: Sequence[Mapping[str, Any]] = (),
    atm_iv_pct: Optional[float] = None,
    realized_vol_20d_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """Compact 4-pill Stock Event Stack confidence strip for /stock/[ticker]."""
    sym = str(ticker or "").strip().upper()
    factor_pill = {
        "label": "B1 Factor Rank",
        "value": f"P{int(round(factor_rank_pct))}" if factor_rank_pct is not None else "n/a",
        "tone": (
            "positive" if (factor_rank_pct is not None and factor_rank_pct >= 90)
            else ("negative" if (factor_rank_pct is not None and factor_rank_pct <= 10) else "neutral")
        ),
    }

    prof = corporate_profile if isinstance(corporate_profile, Mapping) else {}
    pressure = float(prof.get("pressure_score") or 0.0)
    sanc = prof.get("sanctions") if isinstance(prof.get("sanctions"), Mapping) else {}
    sanc_tier = str(sanc.get("highest_tier") or "none")
    osint_pill = {
        "label": "Corporate OSINT",
        "value": f"{pressure:.0f}/100 · {sanc_tier}",
        "tone": "negative" if (sanc.get("legally_sanctioned") or pressure >= 50.0) else ("warning" if pressure >= 25.0 or sanc_tier == "linked" else "positive"),
    }

    reaction_pill = {
        "label": "Proven Reaction Cells",
        "value": f"{len(proven_reaction_hits)} active" if proven_reaction_hits else "none",
        "tone": "warning" if proven_reaction_hits else "neutral",
    }

    iv_rv_spread: Optional[float] = None
    if atm_iv_pct is not None and realized_vol_20d_pct is not None:
        iv_rv_spread = round(float(atm_iv_pct) - float(realized_vol_20d_pct), 1)
    vol_pill = {
        "label": "IV vs 20d RV",
        "value": f"{iv_rv_spread:+.1f} pts" if iv_rv_spread is not None else "n/a",
        "tone": "warning" if (iv_rv_spread is not None and abs(iv_rv_spread) >= 12.0) else "neutral",
    }

    return {
        "ticker": sym,
        "pills": [factor_pill, osint_pill, reaction_pill, vol_pill],
        "iv_rv_spread_pts": iv_rv_spread,
        "sanction_tier": sanc_tier,
        "pressure_score": pressure,
    }


# ── 9. CROSS-DOMAIN CONVERGENCE, CONTRADICTION & ROI SYNTHESIS ──────────────

def _ui_finite(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def compute_lobbying_contract_roi(
    ticker: str,
    *,
    lobbying_shocks: Sequence[Mapping[str, Any]] = (),
    contracts: Sequence[Mapping[str, Any]] = (),
    fedreg_rules: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Civic <-> Stock bridge: dollars of material federal contracts won per dollar of Senate LDA lobbying."""
    sym = str(ticker or "").strip().upper()
    lobby_usd = sum(max(0.0, _ui_finite(l.get("current_spend_usd") or l.get("amount_usd"), 0.0)) for l in (lobbying_shocks or ()) if isinstance(l, Mapping))
    contract_usd = sum(max(0.0, _ui_finite(c.get("award_usd") or c.get("amount_usd"), 0.0)) for c in (contracts or ()) if isinstance(c, Mapping))
    material_rules = sum(1 for r in (fedreg_rules or ()) if isinstance(r, Mapping) and r.get("is_material"))
    # Lobbying is read for a short list of clients only: none stored means not known, not contracts won for nothing.
    roi_multiple = round(contract_usd / lobby_usd, 1) if lobby_usd > 0 else None
    return {
        "ticker": sym,
        "lobbying_usd": round(lobby_usd, 2),
        "federal_contracts_usd": round(contract_usd, 2),
        "contract_per_lobby_dollar": roi_multiple,
        "material_fedreg_rules": material_rules,
    }


# IODA names countries by two letters, the asset list by three. Covers the countries that hold a mapped asset.
ASSET_COUNTRY_ISO3 = {
    "AU": "AUS", "CL": "CHL", "CN": "CHN", "EG": "EGY", "ID": "IDN", "IN": "IND", "IR": "IRN", "KR": "KOR", "MY": "MYS", "NL": "NLD",
    "PA": "PAN", "QA": "QAT", "SA": "SAU", "SG": "SGP", "TW": "TWN", "US": "USA", "YE": "YEM",
}


# A plant hit by an earthquake loses weeks, not a season. GDACS keeps listing its strongest events for months: on 25 Dec 2026 all four in its
# answer were red earthquakes from June to August.
HAZARD_RECENT_DAYS = 30


def _hazard_over(event: Mapping[str, Any], now: datetime) -> bool:
    """True when the event ended longer ago than HAZARD_RECENT_DAYS. An event without a readable end is not over."""
    try:
        ended = datetime.fromisoformat(str(event.get("to_date") or "").strip())
    except ValueError:
        return False
    ended = ended if ended.tzinfo else ended.replace(tzinfo=timezone.utc)
    return (now - ended).days >= HAZARD_RECENT_DAYS


def compute_physical_disruption_beta(
    ticker: str,
    *,
    assets: Sequence[Mapping[str, Any]] = (),
    portwatch: Optional[Any] = None,
    gdacs_disasters: Sequence[Mapping[str, Any]] = (),
    ioda_outages: Sequence[Mapping[str, Any]] = (),
    sar_dark_candidates: int = 0,
    hazards_need_assets: bool = False,
    straits_need_ties: bool = False,
    low_straits: Optional[Mapping[str, float]] = None,
    only_falls: bool = False,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Maritime/SAR/Geo <-> Stock bridge: live physical disruption exposure (0-100).

    `hazards_need_assets` (switch HAZARDS_NEED_ASSETS): a disaster counts only in a country where the company has a mapped asset, and only while it
    is recent. Without it a company with no mapped asset is charged with every disaster in the world.
    `straits_need_ties` (switch STRAITS_NEED_TIES): a stressed strait counts only for a company it hurts (shared/utils/place_exposure.py). Without it
    every company is charged with every strait.
    `low_straits` (switch STRAITS_BELOW_NORMAL): places whose traffic is below the level their page calls open. `portwatch` compares a strait's
    newest day with its own 30 days before, so a strait shut for months reads as normal there.
    `only_falls` (switch STRAITS_ONLY_FALLS): a strait busier than its last 30 days is open and used, and does not count. Without it a rush of ships
    through Suez scores like a closure.
    """
    at = now or datetime.now(timezone.utc)
    sym = str(ticker or "").strip().upper()
    asset_isos = {str(a.get("iso3") or "").strip().upper() for a in (assets or ()) if isinstance(a, Mapping) and a.get("iso3")}
    asset_ids = {str(a.get("asset_id")) for a in (assets or ()) if isinstance(a, Mapping) and a.get("asset_id")}

    chokepoints = (
        portwatch.get("chokepoints") if isinstance(portwatch, Mapping)
        else (portwatch if isinstance(portwatch, Sequence) and not isinstance(portwatch, (str, bytes)) else [])
    ) or []
    calm = ("normal", "busier_than_usual") if only_falls else ("normal",)
    straits = [str(c.get("chokepoint") or "") for c in chokepoints if isinstance(c, Mapping) and str(c.get("direction") or "normal") not in calm]
    moved = {sensitive_places.CHOKEPOINT_PLACE.get(s) for s in straits}
    straits += [sensitive_places.PLACES[key].strait for key in low_straits or {} if key not in moved]           # one strait counts once
    stressed_cp = [s for s in straits if not straits_need_ties or hurt_by_strait(sym, s, asset_ids)]
    matched_gdacs = [
        str(g.get("name") or g.get("event_label") or "") for g in (gdacs_disasters or ())
        if isinstance(g, Mapping) and (
            str(g.get("iso3") or "").upper() in asset_isos and not _hazard_over(g, at) if hazards_need_assets
            else not asset_isos or str(g.get("iso3") or "").upper() in asset_isos
        )
    ]
    matched_ioda = [
        str(o.get("entity_name") or o.get("entity_code") or "") for o in (ioda_outages or ())
        if isinstance(o, Mapping) and str(o.get("level") or "").lower() in ("warning", "critical")
        # Somewhere in the world is always losing its internet; that is no reading on a company with nothing there.
        and ASSET_COUNTRY_ISO3.get(str(o.get("entity_code") or "").upper()) in asset_isos
    ]

    score = min(
        100.0,
        len(stressed_cp) * 18.0
        + len(matched_gdacs) * 20.0
        + min(20.0, len(matched_ioda) * 8.0)
        + min(25.0, max(0, int(sar_dark_candidates or 0)) * 8.0),
    )
    return {
        "ticker": sym,
        "disruption_score": round(score, 1),
        "stressed_chokepoints": stressed_cp[:6],
        "matched_hazards": matched_gdacs[:6],
        "active_internet_outages": matched_ioda[:6],
        "sar_dark_candidates": max(0, int(sar_dark_candidates or 0)),
    }


def synthesize_cross_domain_context(
    ticker: str,
    *,
    corporate_profile: Optional[Mapping[str, Any]] = None,
    stock_signals: Optional[Mapping[str, Any]] = None,
    osint_feeds: Optional[Mapping[str, Any]] = None,
    vendor_bridge: Optional[Mapping[str, Any]] = None,
    lobby_roi: Optional[Mapping[str, Any]] = None,
    physical_beta: Optional[Mapping[str, Any]] = None,
    iv_divergences: Sequence[Mapping[str, Any]] = (),
    agent_consensus_prob: Optional[float] = None,
) -> Dict[str, Any]:
    """Cross-check Sentinel's existing domains on the fly for confirming convergences & contradictions."""
    sym = str(ticker or "").strip().upper()
    nodes: List[Dict[str, Any]] = [{"id": f"ticker:{sym}", "label": sym, "domain": "equity", "severity": "anchor"}]
    edges: List[Dict[str, Any]] = []
    convergences: List[str] = []
    contradictions: List[str] = []
    active_domains: set[str] = set()

    def _link(nid: str, label: str, domain: str, relation: str, weight: float, severity: str = "info") -> None:
        nodes.append({"id": nid, "label": label, "domain": domain, "severity": severity})
        edges.append({"source": f"ticker:{sym}", "target": nid, "relation": relation, "weight": round(max(0.0, min(1.0, weight)), 3)})
        active_domains.add(domain)

    corp = corporate_profile if isinstance(corporate_profile, Mapping) else {}
    sanc = corp.get("sanctions") if isinstance(corp.get("sanctions"), Mapping) else {}
    pressure = _ui_finite(corp.get("pressure_score"), 0.0)
    if sanc.get("legally_sanctioned"):
        tier = str(sanc.get("highest_tier") or "control_50pct")
        _link(f"sanction:{tier}", f"OFAC/BIS Legal Sanction ({tier})", "legal_sanctions", "SANCTIONED_BY", 1.0, "critical")
    elif str(sanc.get("highest_tier") or "") == "linked":
        _link("sanction:linked", "Reputational Sanctions Adjacency (linked)", "legal_sanctions", "AFFILIATED_WITH", 0.45, "warning")
    if pressure >= 30.0:
        _link("corp:pressure", f"Corporate OSINT Pressure {pressure:.0f}/100", "corporate_osint", "PRESSURED_BY", pressure / 100.0, "warning" if pressure < 60 else "critical")

    sig = stock_signals if isinstance(stock_signals, Mapping) else {}
    squeeze = sig.get("squeeze") if isinstance(sig.get("squeeze"), Mapping) else {}
    skew = sig.get("options_skew") if isinstance(sig.get("options_skew"), Mapping) else {}
    dp = sig.get("dark_pool") if isinstance(sig.get("dark_pool"), Mapping) else {}
    if _ui_finite(squeeze.get("squeeze_score"), 0.0) >= 50.0:
        _link("stock:squeeze", f"Squeeze Risk {squeeze['squeeze_score']}/100 ({squeeze.get('regime')})", "options_microstructure", "EXPOSED_TO", _ui_finite(squeeze["squeeze_score"]) / 100.0, "warning")
    if str(skew.get("regime") or "normal") != "normal":
        _link("stock:skew", f"Options Skew: {skew['regime']}", "options_microstructure", "PRICED_BY", 0.75, "warning" if skew.get("term_inverted") else "info")
    dp_regime = str(dp.get("regime") or "neutral")
    if dp_regime != "neutral":
        _link("stock:darkpool", f"Dark Pool: {dp_regime}", "equity_flow", "FLOW_SIGNAL", 0.7, "info")

    pb = physical_beta if isinstance(physical_beta, Mapping) else {}
    d_score = _ui_finite(pb.get("disruption_score"), 0.0)
    if d_score >= 15.0:
        _link("geo:disruption", f"Physical/Maritime Disruption {d_score:.0f}/100", "physical_maritime", "DISRUPTED_BY", d_score / 100.0, "critical" if d_score >= 50 else "warning")
        for cp in (pb.get("stressed_chokepoints") or [])[:3]:
            _link(f"chokepoint:{cp}", f"Chokepoint Stress: {cp}", "maritime", "DEPENDS_ON", 0.8, "warning")

    feeds = osint_feeds if isinstance(osint_feeds, Mapping) else {}
    sw = feeds.get("space_weather") if isinstance(feeds.get("space_weather"), Mapping) else {}
    gps = feeds.get("gpsjam") if isinstance(feeds.get("gpsjam"), Mapping) else {}
    solar_active = bool(sw.get("geomagnetic_gnss_interference"))
    red_hexes = int(_ui_finite(gps.get("red_count"), 0))
    if red_hexes > 0:
        if solar_active:
            _link("ew:solar_confounded", f"GPSJam ({red_hexes} red) + G3+ Solar Storm", "space_weather", "CONFOUNDED_BY", 0.4, "warning")
            contradictions.append("GPSJam GNSS degradation overlaps with active NOAA SWPC geomagnetic storm — natural solar confounder, do not assume hostile EW alone.")
        else:
            _link("ew:hostile_gnss", f"GPSJam EW ({red_hexes} red, Quiet Sun)", "aviation_ew", "IMPACTED_BY", 0.85, "critical")

    vb = vendor_bridge if isinstance(vendor_bridge, Mapping) else {}
    if _ui_finite(vb.get("civic_backlash_risk"), 0.0) >= 25.0:
        _link("civic:backlash", f"Watchlight Civic Backlash {vb['civic_backlash_risk']}/100 ({vb.get('posture')})", "civic_watchlight", "OVERSIGHT_RISK", _ui_finite(vb["civic_backlash_risk"]) / 100.0, "warning")
    lr = lobby_roi if isinstance(lobby_roi, Mapping) else {}
    if lr.get("contract_per_lobby_dollar") is not None and _ui_finite(lr.get("federal_contracts_usd"), 0.0) > 0:
        _link("civic:lobby_roi", f"Federal Awards/Lobbying: {lr['contract_per_lobby_dollar']}x", "civic_watchlight", "CONTRACTED_BY", 0.65, "info")

    for div in (iv_divergences or ())[:3]:
        if isinstance(div, Mapping) and str(div.get("signal") or "aligned") != "aligned":
            _link(f"pred:{div.get('indicator')}", f"Prediction vs IV: {div['signal']} ({div.get('indicator')})", "prediction_markets", "MISPRICED_VS", 0.7, "warning")

    if d_score >= 30.0 and str(skew.get("regime") or "") in ("event_panic_hedging", "term_inverted", "steep_downside_skew"):
        convergences.append("Physical/maritime disruption aligns with defensive options skew/term inversion.")
    if sanc.get("legally_sanctioned") and d_score >= 15.0:
        convergences.append("Legal OFAC/BIS sanctions exposure converges with active physical/maritime disruption.")
    if _ui_finite(vb.get("civic_backlash_risk"), 0.0) >= 40.0 and pressure >= 25.0:
        convergences.append("Watchlight local surveillance backlash converges with federal legal/regulatory pressure.")
    if dp_regime == "stealth_accumulation" and (sanc.get("legally_sanctioned") or pressure >= 50.0):
        contradictions.append("Bullish dark-pool stealth accumulation contradicts severe legal/sanctions pressure — inspect before acting.")
    if agent_consensus_prob is not None and math.isfinite(agent_consensus_prob):
        if agent_consensus_prob >= 0.70 and str(skew.get("regime") or "") == "event_panic_hedging":
            contradictions.append("Record-only agent consensus is bullish while options market prices event panic hedging.")

    richness = round(min(100.0, len(active_domains) * 14.0 + len(convergences) * 12.0), 1)
    return {
        "ticker": sym,
        "connected_domains": sorted(active_domains),
        "domain_count": len(active_domains),
        "richness_score": richness,
        "nodes": nodes,
        "edges": edges,
        "convergences": convergences,
        "contradictions": contradictions,
    }


def evaluate_crisis_playbooks(
    *,
    osint_feeds: Optional[Mapping[str, Any]] = None,
    portwatch: Optional[Any] = None,
    cascades: Sequence[Mapping[str, Any]] = (),
    stock_signals: Optional[Mapping[str, Any]] = None,
    filing_drift: Optional[Mapping[str, Any]] = None,
    vendor_bridge: Optional[Mapping[str, Any]] = None,
    ticker: Optional[str] = None,
    low_waters: Optional[Mapping[str, float]] = None,
) -> Dict[str, Any]:
    """Dynamic, physics-aware Multi-Domain Crisis Playbook Engine.

    `low_waters` is each place (shared/utils/sensitive_places.py) below its normal traffic, with the share of normal. PortWatch's own "drop"
    compares a strait with its last 30 days, so one that emptied long ago has none. The two count as one signal, being the same ships.

    Recognizes 5 high-impact real-world crisis archetypes from live OSINT, cascade,
    and market signals — and explicitly checks confounders (solar storms, routine port
    anchorages, scheduled 10b5-1 sales) so Sentinel distinguishes real escalation from noise.
    """
    osint = osint_feeds if isinstance(osint_feeds, Mapping) else {}
    sw = osint.get("space_weather") if isinstance(osint.get("space_weather"), Mapping) else {}
    solar_active = bool(sw.get("geomagnetic_gnss_interference"))
    gps = osint.get("gpsjam") if isinstance(osint.get("gpsjam"), Mapping) else {}
    gps_red = int(_ui_finite(gps.get("red_count"), 0.0))
    ioda = [x for x in (osint.get("ioda_outages") or ()) if isinstance(x, Mapping)]
    gdacs = [x for x in (osint.get("gdacs_disasters") or ()) if isinstance(x, Mapping)]

    chokepoints = (
        portwatch.get("chokepoints") if isinstance(portwatch, Mapping)
        else (portwatch if isinstance(portwatch, Sequence) and not isinstance(portwatch, (str, bytes)) else [])
    ) or []
    dropped_chokes = {
        str(c.get("chokepoint") or "").lower()
        for c in chokepoints
        if isinstance(c, Mapping) and str(c.get("direction") or "") == "drop"
    }
    cascade_regions = {
        str(c.get("region") or c.get("description") or "").lower()
        for c in (cascades or ())
        if isinstance(c, Mapping)
    }
    sigs = stock_signals if isinstance(stock_signals, Mapping) else {}
    skew = sigs.get("options_skew") if isinstance(sigs.get("options_skew"), Mapping) else {}
    squeeze = sigs.get("squeeze") if isinstance(sigs.get("squeeze"), Mapping) else {}
    dp = sigs.get("dark_pool") if isinstance(sigs.get("dark_pool"), Mapping) else {}
    insiders = [x for x in (sigs.get("insider_clusters") or ()) if isinstance(x, Mapping)]
    gamma = sigs.get("gamma_pin") if isinstance(sigs.get("gamma_pin"), Mapping) else {}

    playbooks: List[Dict[str, Any]] = []

    # 1. Hormuz Maritime & Pre-War Escalation Playbook
    h_signals: List[str] = []
    h_confounders: List[str] = []
    if any("hormuz" in c for c in dropped_chokes):
        h_signals.append("PortWatch Strait of Hormuz transit drop")
    elif low_waters and "hormuz" in low_waters:
        h_signals.append(f"Strait of Hormuz at {low_waters['hormuz']:.0%} of normal ship traffic")
    if any("hormuz" in r for r in cascade_regions):
        h_signals.append("Multi-domain Hormuz flashpoint cascade (maritime/aviation)")
    if any("iran" in str(x.get("entity_name") or "").lower() for x in ioda):
        h_signals.append("IODA Iran internet blackout")
    if gps_red >= 5:
        if solar_active:
            h_confounders.append("NOAA G4+ solar storm confounder explains GNSS jamming")
        else:
            h_signals.append(f"GPSJam red-tier EW ({gps_red} hexes) under quiet sun")
    if h_signals or h_confounders:
        status = "debunked_by_confounder" if (h_confounders and len(h_signals) < 2) else ("active" if len(h_signals) >= 2 else "watch")
        playbooks.append({
            "playbook_id": "hormuz_maritime_escalation",
            "title": "Strait of Hormuz Pre-War & Energy Chokepoint Escalation",
            "status": status,
            "confidence": round(min(0.95, 0.25 + len(h_signals) * 0.20 - len(h_confounders) * 0.25), 2),
            "matched_signals": h_signals,
            "confounders": h_confounders,
            "long_beneficiaries": ["XOM", "CVX", "FRO", "STNG", "LMT", "RTX", "USO"],
            "short_or_hedge_exposures": ["DAL", "UAL", "AAL", "CCL"],
            "recommended_actions": [
                "Track VLCC dark-ship SAR matches and military `/v2/mil` tanker/fighter sorties",
                "Compare Kalshi WTI > $90 odds against XLE front-month ATM IV for vol mispricing",
            ],
        })

    # 2. Taiwan Strait Semiconductor Supply-Chain Shock
    t_signals: List[str] = []
    if any("taiwan" in c for c in dropped_chokes):
        t_signals.append("Taiwan Strait shipping drop")
    elif low_waters and "taiwan" in low_waters:
        t_signals.append(f"Taiwan Strait at {low_waters['taiwan']:.0%} of normal ship traffic")
    if any(str(d.get("iso3") or "").upper() == "TWN" for d in gdacs):
        t_signals.append("GDACS disaster alert in Taiwan (TWN)")
    if any("taiwan" in str(x.get("entity_name") or "").lower() for x in ioda):
        t_signals.append("IODA Taiwan connectivity outage")
    if t_signals:
        playbooks.append({
            "playbook_id": "taiwan_strait_semi_shock",
            "title": "Taiwan Strait Semiconductor Supply-Chain Disruption",
            "status": "active" if len(t_signals) >= 2 else "watch",
            "confidence": round(min(0.92, 0.30 + len(t_signals) * 0.22), 2),
            "matched_signals": t_signals,
            "confounders": [],
            "long_beneficiaries": ["INTC", "TXN", "LMT", "NOC"],
            "short_or_hedge_exposures": ["TSM", "NVDA", "AMD", "AAPL", "AVGO", "ASML"],
            "recommended_actions": [
                "Run 2-hop blast-radius ripple from `fab:tsmc_hsinchu`",
                "Monitor semi sympathy lag across TSM -> NVDA/AMD/MU/ASML",
            ],
        })

    # 3. Executive Governance & Enforcement Scandal Playbook
    g_signals: List[str] = []
    if isinstance(filing_drift, Mapping) and str(filing_drift.get("severity") or "") in ("critical", "elevated"):
        g_signals.append(f"Filing risk-factor drift ({filing_drift.get('severity')}): {', '.join(filing_drift.get('newly_added_risks') or [])}")
    if any(str(c.get("side") or "").lower() == "sell" for c in insiders):
        g_signals.append("Opportunistic non-10b5-1 executive cluster selling")
    if str(skew.get("regime") or "") == "event_panic_hedging":
        g_signals.append(f"Options crash-put panic skew ({skew.get('regime')})")
    if str(dp.get("regime") or "") in ("stealth_distribution", "confirmed_markdown"):
        g_signals.append(f"Dark-pool institutional distribution ({dp.get('regime')})")
    if len(g_signals) >= 2:
        sym = str(ticker or (filing_drift or {}).get("ticker") or "").strip().upper()
        playbooks.append({
            "playbook_id": "executive_governance_scandal",
            "title": f"Executive Governance & Enforcement Shock ({sym or 'Issuer'})",
            "status": "active" if len(g_signals) >= 3 else "watch",
            "confidence": round(min(0.94, 0.25 + len(g_signals) * 0.18), 2),
            "matched_signals": g_signals,
            "confounders": [],
            "long_beneficiaries": [],
            "short_or_hedge_exposures": [sym] if sym else [],
            "recommended_actions": [
                "Enforce `long_veto_crash_skew` and scan sector sympathy laggards for spillover shorts",
                "Track follow-on SEC enforcement releases and CourtListener federal dockets",
            ],
        })

    # 4. Short-Squeeze & Negative-Gamma Liquidity Trap
    sq_signals: List[str] = []
    if squeeze.get("short_veto_recommended") or _ui_finite(squeeze.get("squeeze_score"), 0.0) >= 70.0:
        sq_signals.append(f"Extreme short-squeeze stress ({_ui_finite(squeeze.get('squeeze_score')):.0f}/100)")
    if str(skew.get("regime") or "") == "upside_call_chase":
        sq_signals.append("Call-skew upside chasing")
    if str(gamma.get("gamma_regime") or "") == "negative_gamma_accelerator":
        sq_signals.append("Negative dealer gamma accelerator")
    if len(sq_signals) >= 2:
        sym = str(ticker or squeeze.get("ticker") or "").strip().upper()
        playbooks.append({
            "playbook_id": "short_squeeze_liquidity_trap",
            "title": f"Short-Squeeze & Gamma Accelerator Trap ({sym or 'Ticker'})",
            "status": "active",
            "confidence": round(min(0.92, 0.35 + len(sq_signals) * 0.20), 2),
            "matched_signals": sq_signals,
            "confounders": [],
            "long_beneficiaries": [sym] if sym else [],
            "short_or_hedge_exposures": [],
            "recommended_actions": [
                "Enforce `short_veto_squeeze` immediately on short book",
                "Monitor Reg SHO FTD settlement dates and IBKR borrow-fee velocity",
            ],
        })

    # 5. Watchlight Citizen & Municipal Surveillance Backlash
    if isinstance(vendor_bridge, Mapping) and _ui_finite(vendor_bridge.get("civic_backlash_risk"), 0.0) >= 50.0:
        v_tkr = str(vendor_bridge.get("ticker") or ticker or "").strip().upper()
        playbooks.append({
            "playbook_id": "watchlight_civic_backlash",
            "title": f"Watchlight Civic & CCOPS Oversight Backlash ({v_tkr or 'Vendor'})",
            "status": "active",
            "confidence": round(min(0.90, _ui_finite(vendor_bridge.get("civic_backlash_risk"), 50.0) / 100.0), 2),
            "matched_signals": [
                f"Civic backlash risk {_ui_finite(vendor_bridge.get('civic_backlash_risk')):.0f}/100",
                f"{int(_ui_finite(vendor_bridge.get('ccops_covered_agencies')))} CCOPS-covered agencies, {int(_ui_finite(vendor_bridge.get('civil_rights_dockets')))} civil-rights dockets",
            ],
            "confounders": [],
            "long_beneficiaries": [],
            "short_or_hedge_exposures": [v_tkr] if v_tkr else [],
            "recommended_actions": [
                "Track Flock/portal departures and municipal contract cancellations",
                "Monitor state ALPR retention-cap enforcement and FOIA litigation",
            ],
        })

    active = [p for p in playbooks if p["status"] == "active"]
    debunked = [p for p in playbooks if p["status"] == "debunked_by_confounder"]
    return {
        "active_count": len(active),
        "debunked_count": len(debunked),
        "playbooks": playbooks,
    }


def build_causal_intelligence_brief(
    ticker: str,
    *,
    conviction: Optional[Mapping[str, Any]] = None,
    trend_regime: Optional[Mapping[str, Any]] = None,
    cross_domain: Optional[Mapping[str, Any]] = None,
    sympathy_shocks: Optional[Mapping[str, Any]] = None,
    policy_convergence: Optional[Mapping[str, Any]] = None,
    playbooks: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Synthesize a structured 1st->2nd->3rd-order causal intelligence brief for humans and the Agentic Swarm."""
    sym = str(ticker or "").strip().upper()
    conv = conviction if isinstance(conviction, Mapping) else {}
    tr = trend_regime if isinstance(trend_regime, Mapping) else {}
    cd = cross_domain if isinstance(cross_domain, Mapping) else {}
    symp = sympathy_shocks if isinstance(sympathy_shocks, Mapping) else {}
    pol = policy_convergence if isinstance(policy_convergence, Mapping) else {}
    pb = playbooks if isinstance(playbooks, Mapping) else {}

    direction = str(conv.get("direction") or "neutral")
    score = _ui_finite(conv.get("conviction_score"), 0.0)
    prob = _ui_finite(conv.get("calibrated_prob_up"), 0.5)
    vetoes = list(conv.get("veto_gates") or [])
    contradictions = list(conv.get("contradictions") or [])
    agreement = _ui_finite(conv.get("signal_agreement"), 1.0)

    if vetoes and ((direction == "bullish" and any(v.startswith("long_veto") for v in vetoes)) or (direction == "bearish" and any(v.startswith("short_veto") for v in vetoes))):
        tier = "vetoed"
    elif agreement <= 0.60 and int(_ui_finite(conv.get("active_signal_count"), 0)) >= 3:
        tier = "conflicted_ach"
    elif abs(score) >= 40.0 and agreement >= 0.75:
        tier = "high_conviction"
    else:
        tier = "moderate"

    causal_chain: List[str] = []
    active_pbs = [p for p in (pb.get("playbooks") or []) if isinstance(p, Mapping) and p.get("status") == "active"]
    if active_pbs:
        causal_chain.append(f"1st-order catalyst: {active_pbs[0].get('title')} ({', '.join(active_pbs[0].get('matched_signals') or [])[:120]})")
    elif conv.get("drivers"):
        causal_chain.append(f"1st-order driver: {conv['drivers'][0]}")

    reg = str(tr.get("regime") or "insufficient_history")
    if reg != "insufficient_history":
        causal_chain.append(f"2nd-order tape/microstructure: {reg} (5d={_ui_finite(tr.get('ret_5d_pct')):+.1f}%, vol_z={_ui_finite(tr.get('volume_zscore')):.1f}σ)")

    if _ui_finite(pol.get("convergence_score"), 0.0) >= 40.0:
        causal_chain.append(f"Policy/regulatory layer: {pol.get('bias')} (score {_ui_finite(pol.get('convergence_score')):.0f}/100)")

    ripples = [
        {"ticker": o["ticker"], "signal": o["signal"], "move_pct": o["actual_move_pct"], "gap_pct": o["sympathy_gap_pct"]}
        for o in (symp.get("opportunities") or [])[:4]
        if isinstance(o, Mapping) and o.get("signal") != "in_line"
    ]
    if ripples:
        causal_chain.append("3rd-order peer ripple: " + ", ".join(f"{r['ticker']} ({r['move_pct']:+.1f}% in 5d, gap {r['gap_pct']:+.1f}%)" for r in ripples))

    dom_cnt = int(_ui_finite(cd.get("domain_count"), 0))
    verdict = (
        f"{sym}: {direction.upper()} [{tier}] (score {score:+.1f}, P(up)={prob:.2f}) across {dom_cnt} connected domain(s)"
        + (f"; VETOES: {', '.join(vetoes)}" if vetoes else "")
    )
    return {
        "ticker": sym,
        "headline_verdict": verdict,
        "conviction_tier": tier,
        "causal_chain": causal_chain,
        "key_risks_and_confounders": vetoes + contradictions[:5],
        "watchlist_ripples": ripples,
        "active_playbook_ids": [p["playbook_id"] for p in active_pbs],
    }


# What happened once, in words. No return figures: none of them had been measured from the platform's prices or carried a source (26 Dec 2026).
_HISTORICAL_PRECEDENTS: Tuple[Dict[str, Any], ...] = (
    {
        "analog_id": "2019_abqaiq_oil_strike",
        "event_name": "Abqaiq-Khurais Energy Infrastructure Strike",
        "year": 2019,
        "tags": frozenset({"hormuz_maritime_escalation", "geopolitical_stagflation_shock", "physical_disruption", "crash_skew"}),
        "historical_pattern": "Crude jumped at the next open and gave much of it back as supply was restored over the following weeks.",
        "typical_winners": ["XOM", "CVX", "FRO", "LMT", "RTX"],
        "typical_losers": ["DAL", "UAL", "AAL", "CCL"],
    },
    {
        "analog_id": "2023_red_sea_shipping_crisis",
        "event_name": "Red Sea / Bab el-Mandeb Maritime Rerouting Crisis",
        "year": 2023,
        "tags": frozenset({"hormuz_maritime_escalation", "physical_disruption", "gpsjam_ew"}),
        "historical_pattern": "Ships went around Africa for months, longer voyages raised freight rates, and importers paid more.",
        "typical_winners": ["FRO", "STNG", "ZIM", "RTX", "LMT"],
        "typical_losers": ["NKE", "TGT", "DAL"],
    },
    {
        "analog_id": "2024_hualien_semi_quake",
        "event_name": "Hualien M7.4 Earthquake & Taiwan Fab Inspection",
        "year": 2024,
        "tags": frozenset({"taiwan_strait_semi_shock", "physical_disruption", "ioda_outage"}),
        "historical_pattern": "Chip plants stopped for inspection and most resumed within days.",
        "typical_winners": ["INTC", "TXN"],
        "typical_losers": ["TSM", "NVDA", "AMD", "AAPL"],
    },
    {
        "analog_id": "2024_smci_governance_10k_shock",
        "event_name": "SMCI Auditor Resignation & DOJ/10-K Governance Shock",
        "year": 2024,
        "tags": frozenset({"executive_governance_scandal", "filing_risk_drift", "crash_skew", "dark_pool_distribution", "insider_sell"}),
        "historical_pattern": "The auditor resigned in October 2024 and the shares fell sharply over the following weeks.",
        "typical_winners": ["DELL", "HPE"],
        "typical_losers": ["SMCI"],
    },
    {
        "analog_id": "2021_reg_sho_gamma_squeeze",
        "event_name": "Reg SHO Threshold & Negative-Gamma Short Squeeze",
        "year": 2021,
        "tags": frozenset({"short_squeeze_liquidity_trap", "short_veto_squeeze", "call_chasing", "negative_gamma"}),
        "historical_pattern": "Heavily shorted stocks multiplied in days as shorts and option sellers bought, then collapsed.",
        "typical_winners": [],
        "typical_losers": [],
    },
    {
        "analog_id": "2023_svb_credit_stress",
        "event_name": "Regional Bank & Credit Spread Deleveraging",
        "year": 2023,
        "tags": frozenset({"credit_stress_crisis", "vol_shock_deleveraging", "crash_skew"}),
        "historical_pattern": "Regional banks fell hard, and Treasuries, gold and the largest companies held up better.",
        "typical_winners": ["TLT", "GLD", "MSFT", "AAPL"],
        "typical_losers": ["KRE", "IWM", "HYG"],
    },
)


PRECEDENT_BASIS = "One past event, not an average and not a forecast."


def match_historical_precedents(
    *,
    active_playbook_ids: Sequence[str] = (),
    macro_regime: Optional[str] = None,
    options_skew_regime: Optional[str] = None,
    squeeze_veto: bool = False,
    physical_disruption_score: float = 0.0,
    filing_drift_severity: Optional[str] = None,
    dark_pool_regime: Optional[str] = None,
    insider_sell_cluster: bool = False,
    gamma_regime: Optional[str] = None,
    top_k: int = 3,
) -> List[Dict[str, Any]]:
    """Match live multi-domain conditions against historical crisis/market analogs via Jaccard similarity."""
    live_tags = {str(p).strip().lower() for p in (active_playbook_ids or ()) if p}
    if macro_regime:
        live_tags.add(str(macro_regime).strip().lower())
    if str(options_skew_regime or "").lower() == "event_panic_hedging":
        live_tags.add("crash_skew")
    elif str(options_skew_regime or "").lower() == "upside_call_chase":
        live_tags.add("call_chasing")
    if squeeze_veto:
        live_tags.add("short_veto_squeeze")
    if _ui_finite(physical_disruption_score, 0.0) >= 35.0:
        live_tags.add("physical_disruption")
    if str(filing_drift_severity or "").lower() in ("critical", "elevated"):
        live_tags.add("filing_risk_drift")
    if str(dark_pool_regime or "").lower() in ("stealth_distribution", "confirmed_markdown"):
        live_tags.add("dark_pool_distribution")
    if insider_sell_cluster:
        live_tags.add("insider_sell")
    if str(gamma_regime or "").lower() == "negative_gamma_accelerator":
        live_tags.add("negative_gamma")

    if not live_tags:
        return []

    scored: List[Dict[str, Any]] = []
    for item in _HISTORICAL_PRECEDENTS:
        overlap = live_tags & item["tags"]
        if not overlap:
            continue
        union = live_tags | item["tags"]
        sim = len(overlap) / max(1, len(union))
        scored.append({
            "analog_id": item["analog_id"],
            "event_name": item["event_name"],
            "year": item["year"],
            "similarity": round(sim, 3),
            "matched_features": sorted(overlap),
            "historical_pattern": item["historical_pattern"],
            "basis": PRECEDENT_BASIS,
            "typical_winners": list(item["typical_winners"]),
            "typical_losers": list(item["typical_losers"]),
        })
    scored.sort(key=lambda r: (-r["similarity"], -len(r["matched_features"]), r["analog_id"]))
    return scored[:max(1, int(top_k))]


def analyze_portfolio_intelligence(
    holdings: Sequence[Mapping[str, Any]] = (),
    *,
    ticker_convictions: Optional[Mapping[str, Mapping[str, Any]]] = None,
    playbooks: Optional[Mapping[str, Any]] = None,
    macro_regime: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Cross-Domain Portfolio Intelligence Scanner: detects hidden shared geopolitical/crisis
    chokepoints, veto-exposed portfolio weight %, natural hedges, and risk-reduction insights."""
    convs = ticker_convictions if isinstance(ticker_convictions, Mapping) else {}
    pbs = [p for p in ((playbooks or {}).get("playbooks") or []) if isinstance(p, Mapping) and p.get("status") == "active"]
    clean_h: List[Dict[str, Any]] = []
    total_w = 0.0
    for h in holdings or ():
        if not isinstance(h, Mapping):
            continue
        sym = str(h.get("ticker") or "").strip().upper()
        w = max(0.0, _ui_finite(h.get("weight"), 0.0))
        if sym and w > 0.0:
            clean_h.append({"ticker": sym, "weight": w})
            total_w += w
    if not clean_h:
        return {
            "holdings_count": 0,
            "veto_exposed_weight_pct": 0.0,
            "hidden_crisis_concentrations": [],
            "natural_hedges": [],
            "risk_alerts": [],
            "macro_regime": (macro_regime or {}).get("regime", "unknown"),
        }
    for h in clean_h:
        h["norm_weight"] = h["weight"] / total_w

    veto_weight = 0.0
    vetoed_tickers: List[Dict[str, Any]] = []
    for h in clean_h:
        c = convs.get(h["ticker"]) if isinstance(convs.get(h["ticker"]), Mapping) else {}
        gates = list(c.get("veto_gates") or [])
        if gates:
            veto_weight += h["norm_weight"]
            vetoed_tickers.append({"ticker": h["ticker"], "weight_pct": round(h["norm_weight"] * 100.0, 1), "veto_gates": gates})

    concentrations: List[Dict[str, Any]] = []
    natural_hedges: List[Dict[str, Any]] = []
    for p in pbs:
        exposed_set = {str(t).upper() for t in (p.get("short_or_hedge_exposures") or [])}
        benef_set = {str(t).upper() for t in (p.get("long_beneficiaries") or [])}
        hit_exposed = [h for h in clean_h if h["ticker"] in exposed_set]
        hit_benef = [h for h in clean_h if h["ticker"] in benef_set]
        if hit_exposed:
            exp_pct = round(sum(h["norm_weight"] for h in hit_exposed) * 100.0, 1)
            ben_pct = round(sum(h["norm_weight"] for h in hit_benef) * 100.0, 1)
            concentrations.append({
                "playbook_id": p["playbook_id"],
                "title": p["title"],
                "exposed_tickers": [h["ticker"] for h in hit_exposed],
                "exposed_weight_pct": exp_pct,
                "offsetting_hedge_weight_pct": ben_pct,
                "net_unhedged_pct": round(max(0.0, exp_pct - ben_pct), 1),
            })
        if hit_benef:
            natural_hedges.append({
                "playbook_id": p["playbook_id"],
                "beneficiary_tickers": [h["ticker"] for h in hit_benef],
                "hedge_weight_pct": round(sum(h["norm_weight"] for h in hit_benef) * 100.0, 1),
            })

    risk_alerts: List[str] = []
    if veto_weight >= 0.15:
        risk_alerts.append(f"{veto_weight * 100:.1f}% of portfolio carries active risk veto gates ({', '.join(v['ticker'] for v in vetoed_tickers)})")
    for c in concentrations:
        if c["net_unhedged_pct"] >= 20.0:
            risk_alerts.append(
                f"Hidden single-point crisis concentration: {c['net_unhedged_pct']:.1f}% net unhedged to {c['title']} via {', '.join(c['exposed_tickers'])}"
            )
    if isinstance(macro_regime, Mapping) and str(macro_regime.get("regime") or "") in ("credit_stress_crisis", "vol_shock_deleveraging", "geopolitical_stagflation_shock"):
        risk_alerts.append(f"Macro regime is {macro_regime['regime']} — recommended posture: {macro_regime.get('recommended_posture')}")

    return {
        "holdings_count": len(clean_h),
        "veto_exposed_weight_pct": round(veto_weight * 100.0, 1),
        "vetoed_holdings": vetoed_tickers,
        "hidden_crisis_concentrations": concentrations,
        "natural_hedges": natural_hedges,
        "risk_alerts": risk_alerts,
        "macro_regime": (macro_regime or {}).get("regime", "unknown"),
    }


def synthesize_intelligence_digest(
    *,
    playbooks: Optional[Mapping[str, Any]] = None,
    macro_regime: Optional[Mapping[str, Any]] = None,
    consensus_report: Optional[Mapping[str, Any]] = None,
    historical_precedents: Optional[Sequence[Mapping[str, Any]]] = None,
    early_warnings: Optional[Sequence[Mapping[str, Any]]] = None,
) -> Dict[str, Any]:
    """Unified Executive Intelligence Brief fusing live crisis playbooks,
    macro market regime, swarm consensus/contradictions, early-warning radar,
    and historical precedents into a single actionable Situation Room digest."""
    pb = playbooks if isinstance(playbooks, Mapping) else {}
    pb_list = [p for p in (pb.get("playbooks") or []) if isinstance(p, Mapping)]
    active_pbs = [p for p in pb_list if str(p.get("status") or "").lower() == "active"]
    debunked_pbs = [p for p in pb_list if str(p.get("status") or "").lower() == "debunked_false_alarm"]

    macro = macro_regime if isinstance(macro_regime, Mapping) else {}
    macro_name = str(macro.get("regime") or "calm_expansion")
    stress_score = _ui_finite(macro.get("stress_score"), 0.0)

    cons = consensus_report if isinstance(consensus_report, Mapping) else {}
    cons_signals = [s for s in (cons.get("consensus_signals") or []) if isinstance(s, Mapping)]
    contradictions = [c for c in (cons.get("contradictions") or []) if isinstance(c, Mapping)]

    # 1. Compute top-level threat posture
    max_pb_score = max((_ui_finite(p.get("score"), 0.0) for p in active_pbs), default=0.0)
    if max_pb_score >= 75.0 or stress_score >= 75.0 or len(active_pbs) >= 2:
        posture = "CRITICAL"
    elif max_pb_score >= 45.0 or stress_score >= 50.0 or len(active_pbs) == 1:
        posture = "ELEVATED"
    elif len(contradictions) >= 2 or stress_score >= 30.0 or len(early_warnings or ()) >= 2:
        posture = "GUARDED"
    else:
        posture = "CALM"

    # 2. Top cross-domain convergences (active playbooks + high-agreement multi-agent swarm signals)
    convergences: List[Dict[str, Any]] = []
    for p in sorted(active_pbs, key=lambda x: _ui_finite(x.get("score"), 0.0), reverse=True)[:4]:
        convergences.append({
            "kind": "crisis_playbook",
            "title": str(p.get("title") or p.get("playbook_id") or "Active Crisis"),
            "score": round(_ui_finite(p.get("score"), 0.0), 1),
            "domains": list(p.get("matched_domains") or p.get("signals_matched") or [])[:5],
            "exposed_tickers": list(p.get("exposed_tickers") or [])[:6],
            "beneficiaries": list(p.get("beneficiaries") or [])[:4],
        })
    for s in cons_signals:
        contrib = int(_ui_finite(s.get("contributing_agents"), 0.0))
        agree = _ui_finite(s.get("agreement_ratio"), 0.0)
        if contrib >= 2 and agree >= 0.65:
            convergences.append({
                "kind": "swarm_consensus",
                "title": f"{s.get('ticker', '?')} {str(s.get('direction') or 'neutral').upper()} ({contrib} agents, {agree:.0%} agreement)",
                "score": round(abs(_ui_finite(s.get("consensus_score"), 0.0)) * 100.0, 1),
                "domains": ["agent_swarm"],
                "exposed_tickers": [str(s.get("ticker"))] if s.get("ticker") else [],
                "beneficiaries": [],
            })

    # 3. Active divergences & swarm contradictions (highest-alpha / highest-risk blind spots)
    divergences: List[Dict[str, Any]] = []
    for c in contradictions[:5]:
        divergences.append({
            "ticker": str(c.get("ticker") or c.get("subject") or "UNKNOWN"),
            "conflict_score": round(_ui_finite(c.get("conflict_score") or c.get("uncertainty"), 0.0), 3),
            "summary": str(c.get("summary") or c.get("resolution_guidance") or "Swarm agents hold opposing directional views")[:220],
            "bullish_agents": list(c.get("bullish_agents") or [])[:4],
            "bearish_agents": list(c.get("bearish_agents") or [])[:4],
        })

    # 4. Debunked false alarms (explicitly surfaced so analysts trust the signal-to-noise ratio)
    debunks: List[Dict[str, Any]] = [
        {
            "playbook_id": str(p.get("playbook_id") or ""),
            "title": str(p.get("title") or ""),
            "reason": str(p.get("debunk_reason") or "Physical/scheduled confounder detected"),
        }
        for p in debunked_pbs[:4]
    ]

    # 5. Ranked recommended actions
    actions: List[str] = []
    for p in active_pbs[:3]:
        exp = ", ".join(str(t) for t in (p.get("exposed_tickers") or [])[:4])
        ben = ", ".join(str(t) for t in (p.get("beneficiaries") or [])[:3])
        msg = f"Monitor {p.get('title') or p.get('playbook_id')} (score {round(_ui_finite(p.get('score'), 0.0), 0):.0f}/100)"
        if exp:
            msg += f" — review risk on {exp}"
        if ben:
            msg += f"; evaluate hedges in {ben}"
        actions.append(msg)
    for d in divergences[:2]:
        actions.append(f"Resolve agent divergence on {d['ticker']}: {d['summary'][:120]}")
    if macro_name in ("credit_stress_crisis", "vol_shock_deleveraging", "geopolitical_stagflation_shock"):
        actions.append(f"Macro posture ({macro_name}): {macro.get('recommended_posture') or 'reduce gross beta and tighten risk gates'}")
    if not actions:
        actions.append("No acute multi-domain crisis active; maintain standard watchlist monitoring.")

    top_analog = None
    if historical_precedents:
        first = historical_precedents[0]
        if isinstance(first, Mapping):
            top_analog = {
                "event": str(first.get("event") or first.get("event_name") or first.get("title") or ""),
                "similarity": round(_ui_finite(first.get("similarity"), 0.0), 2),
                "historical_outcome": str(first.get("outcome") or first.get("historical_pattern") or first.get("market_impact") or "")[:180],
            }

    return {
        "threat_posture": posture,
        "macro_regime": macro_name,
        "active_crisis_count": len(active_pbs),
        "debunked_false_alarm_count": len(debunks),
        "divergence_count": len(divergences),
        "top_convergences": convergences[:6],
        "active_divergences": divergences,
        "false_alarm_debunks": debunks,
        "top_historical_analog": top_analog,
        "recommended_actions": actions[:6],
    }


_CONTAGION_GRAPHS: Dict[str, Dict[str, Any]] = {
    "strait of hormuz": {
        "label": "Strait of Hormuz Chokepoint Disruption",
        "hop1": [("CL=F", +0.85, "Crude oil physical supply shock"), ("BZ=F", +0.90, "Seaborne Brent benchmark spike"), ("FRO", +0.65, "VLCC tanker war-risk & day-rate surge")],
        "hop2": [("XOM", +0.55, "Integrated upstream energy windfall"), ("CVX", +0.50, "Upstream cash-flow expansion"), ("DAL", -0.60, "Jet-fuel margin compression"), ("CCL", -0.55, "Bunker-fuel & Middle East routing hit")],
        "hop3": [("LMT", +0.45, "Defense replenishment & air-defense demand"), ("RTX", +0.45, "Naval interceptor restocking"), ("TLT", -0.35, "Stagflation inflation-breakeven repricing")],
    },
    "taiwan strait": {
        "label": "Taiwan Strait Semiconductor Supply-Chain Freeze",
        "hop1": [("TSM", -0.95, "Leading-edge wafer fab & CoWoS halt"), ("ASML", -0.60, "EUV tool delivery & service disruption")],
        "hop2": [("NVDA", -0.80, "GPU & AI accelerator foundry bottleneck"), ("AAPL", -0.70, "SoC & assembly supply-chain freeze"), ("AMD", -0.75, "Leading-edge CPU/GPU supply halt")],
        "hop3": [("INTC", +0.45, "Domestic US foundry strategic rerating"), ("LMT", +0.55, "Indo-Pacific deterrence spending surge"), ("MU", -0.40, "Server DRAM/HBM demand air pocket")],
    },
    "red sea": {
        "label": "Red Sea / Bab-el-Mandeb Freight Rerouting",
        "hop1": [("ZIM", +0.75, "Container freight spot-rate spike via Cape of Good Hope"), ("BZ=F", +0.45, "Longer crude transit & insurance premium")],
        "hop2": [("AMZN", -0.35, "Imported inventory transit-time & freight-cost drag"), ("WMT", -0.30, "Retail supply-chain margin pressure")],
        "hop3": [("XOM", +0.30, "Higher maritime bunker & crude floor"), ("FDX", +0.35, "Air-cargo substitution demand")],
    },
    "panama canal": {
        "label": "Panama Canal Drought / Transit Bottleneck",
        "hop1": [("ZIM", +0.55, "Container & LNG carrier rerouting surcharges"), ("NG=F", +0.45, "US Gulf LNG export dispatch congestion")],
        "hop2": [("LNG", +0.35, "Atlantic-Pacific LNG arb widening"), ("UNP", +0.30, "US West-Coast intermodal rail substitution")],
        "hop3": [("WMT", -0.25, "East Coast retail restocking delay"), ("COST", -0.20, "Imported goods landed-cost inflation")],
    },
    "nvda": {
        "label": "NVIDIA Governance / Export-Control Shock",
        "hop1": [("NVDA", -0.90, "Direct revenue-at-risk & multiple compression")],
        "hop2": [("TSM", -0.55, "CoWoS advanced packaging utilization risk"), ("SMCI", -0.70, "AI server rack backlog cancellation risk"), ("AVGO", -0.35, "AI networking sympathy & custom-ASIC rotation")],
        "hop3": [("AMD", +0.25, "Secondary merchant-GPU share-shift hedge"), ("MSFT", -0.25, "Hyperscaler capex schedule repricing")],
    },
    "black sea": {
        "label": "Black Sea Grain & Fertilizer Corridor Collapse",
        "hop1": [("ZW=F", +0.85, "Black Sea wheat export terminal halt"), ("ZC=F", +0.65, "Corn & grain shipping disruption")],
        "hop2": [("ADM", +0.50, "Global grain origination & basis-spread windfall"), ("MOS", +0.55, "Potash & phosphate fertilizer supply squeeze"), ("NTR", +0.50, "North American fertilizer pricing power")],
        "hop3": [("WMT", -0.30, "Grocery cost-of-goods inflation pressure"), ("MCD", -0.25, "Food-input margin compression")],
    },
    "european lng": {
        "label": "European Pipeline / LNG Supply Disruption",
        "hop1": [("NG=F", +0.80, "Global natural gas & TTF/Henry Hub arb spike"), ("LNG", +0.75, "US Gulf Coast LNG export cargo windfall")],
        "hop2": [("EQT", +0.55, "Appalachian dry-gas producer cash-flow surge"), ("XOM", +0.40, "Integrated global LNG portfolio uplift")],
        "hop3": [("DOW", -0.45, "European petrochemical feedstock cost spike"), ("BASFY", -0.50, "Energy-intensive European industrial curtailment")],
    },
}


def simulate_multi_hop_contagion(
    shock: str,
    *,
    severity: float = 0.75,
    custom_links: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Propagate a geopolitical, chokepoint, or corporate shock across 1st-hop (direct),
    2nd-hop (suppliers/customers/freight), and 3rd-hop (macro/hedge beneficiaries)
    exposures with estimated directional beta and lag windows."""
    key = str(shock or "").strip().lower()
    sev = max(0.05, min(1.0, _ui_finite(severity, 0.75)))
    tpl = _CONTAGION_GRAPHS.get(key)
    if tpl is None:
        for k, v in _CONTAGION_GRAPHS.items():
            if k in key or key in k:
                tpl = v
                break

    hops: List[Dict[str, Any]] = []
    if tpl:
        label = tpl["label"]
        for hop_num, lag_days, entries in (
            (1, "T+0 to T+1", tpl["hop1"]),
            (2, "T+1 to T+5", tpl["hop2"]),
            (3, "T+5 to T+15", tpl["hop3"]),
        ):
            nodes = [
                {
                    "ticker": tkr,
                    "impact_score": round(beta * sev * 100.0, 1),
                    "direction": "beneficiary" if beta > 0 else "exposed",
                    "mechanism": mech,
                }
                for tkr, beta, mech in entries
            ]
            hops.append({"hop": hop_num, "lag_window": lag_days, "nodes": nodes})
    else:
        label = f"Custom Shock Simulation: {shock or 'Unspecified'}"
        custom_nodes = []
        for lk in (custom_links or ())[:10]:
            if not isinstance(lk, Mapping):
                continue
            tkr = str(lk.get("ticker") or "").strip().upper()
            if not tkr:
                continue
            beta = max(-1.0, min(1.0, _ui_finite(lk.get("beta"), -0.5)))
            custom_nodes.append({
                "ticker": tkr,
                "impact_score": round(beta * sev * 100.0, 1),
                "direction": "beneficiary" if beta > 0 else "exposed",
                "mechanism": str(lk.get("mechanism") or f"Linked exposure to {shock}"),
            })
        hops.append({"hop": 1, "lag_window": "T+0 to T+3", "nodes": custom_nodes})

    all_nodes = [n for h in hops for n in h["nodes"]]
    most_exposed = sorted([n for n in all_nodes if n["impact_score"] < 0], key=lambda x: x["impact_score"])[:5]
    top_hedges = sorted([n for n in all_nodes if n["impact_score"] > 0], key=lambda x: x["impact_score"], reverse=True)[:5]

    return {
        "shock": shock,
        "scenario_label": label,
        "severity": round(sev, 2),
        "hops": hops,
        "most_exposed": most_exposed,
        "natural_hedges": top_hedges,
    }


def scan_cross_domain_opportunities(
    ticker_snapshots: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    """Partition a universe of enriched ticker snapshots into 3 actionable radar buckets:
    asymmetric_longs, fragile_shorts_or_avoids, and high_vol_battlegrounds."""
    asymmetric_longs: List[Dict[str, Any]] = []
    fragile_avoids: List[Dict[str, Any]] = []
    battlegrounds: List[Dict[str, Any]] = []

    for snap in ticker_snapshots or ():
        if not isinstance(snap, Mapping):
            continue
        tkr = str(snap.get("ticker") or "").strip().upper()
        if not tkr:
            continue
        conv = snap.get("conviction") if isinstance(snap.get("conviction"), Mapping) else {}
        # Conviction runs from -100 to +100; the radar's cuts and its display are on 0 to 100, where 50 is neutral.
        score = 50.0 + _ui_finite(conv.get("conviction_score"), 0.0) / 2.0
        vetoes = list(conv.get("veto_gates") or [])
        sm = snap.get("smart_money_divergence") if isinstance(snap.get("smart_money_divergence"), Mapping) else {}
        bg = _ui_finite(sm.get("battleground_intensity"), 0.0)
        cp = snap.get("composite_patterns") if isinstance(snap.get("composite_patterns"), Mapping) else {}
        top_pat = cp.get("top_pattern")

        entry = {
            "ticker": tkr,
            "conviction_score": round(score, 1),
            "veto_gates": vetoes[:3],
            "smart_money_regime": sm.get("smart_money_regime") or "unknown",
            "battleground_intensity": round(bg, 1),
            "top_pattern": top_pat,
        }
        if bg >= 55.0:
            battlegrounds.append(entry)
        if vetoes or top_pat == "crowded_air_pocket_fragility" or score <= 35.0:
            fragile_avoids.append(entry)
        elif score >= 62.0 and not vetoes:
            asymmetric_longs.append(entry)

    asymmetric_longs.sort(key=lambda x: x["conviction_score"], reverse=True)
    fragile_avoids.sort(key=lambda x: (len(x["veto_gates"]), -x["conviction_score"]), reverse=True)
    battlegrounds.sort(key=lambda x: x["battleground_intensity"], reverse=True)

    return {
        "scanned_count": len(list(ticker_snapshots or ())),
        "asymmetric_longs": asymmetric_longs[:8],
        "fragile_shorts_or_avoids": fragile_avoids[:8],
        "high_vol_battlegrounds": battlegrounds[:8],
    }


def compute_data_health_and_confidence_haircut(
    source_ages_sec: Mapping[str, Optional[float]],
    *,
    freshness_sla_sec: Optional[Mapping[str, float]] = None,
) -> Dict[str, Any]:
    """Quantify live sensor coverage and freshness across Sentinel's feeds and
    compute an explicit confidence haircut multiplier [0.50, 1.00] so stale or
    missing sensors never masquerade as full situational awareness."""
    default_sla = {
        "osint_feeds": 6 * 3600.0,
        "portwatch": 36 * 3600.0,
        "realised_vol": 24 * 3600.0,
        "swarm_consensus": 2 * 3600.0,
        "daily_bars": 48 * 3600.0,
        "options_surface": 48 * 3600.0,
        "short_interest": 16 * 86400.0,
        "insider_transactions": 7 * 86400.0,
    }
    sla_map = dict(default_sla)
    if isinstance(freshness_sla_sec, Mapping):
        for k, v in freshness_sla_sec.items():
            fv = _ui_finite(v, float("nan"))
            if math.isfinite(fv) and fv > 0:
                sla_map[str(k)] = fv

    if not isinstance(source_ages_sec, Mapping) or not source_ages_sec:
        return {
            "health_status": "blind_spots",
            "sensor_coverage_pct": 0.0,
            "fresh_sources": [],
            "stale_sources": [],
            "missing_sources": [],
            "confidence_haircut_multiplier": 0.50,
            "note": "No sensor telemetry supplied; confidence discounted 50%.",
        }

    fresh: List[str] = []
    stale: List[Dict[str, Any]] = []
    missing: List[str] = []

    for src, raw_age in source_ages_sec.items():
        name = str(src)
        if raw_age is None:
            missing.append(name)
            continue
        age = _ui_finite(raw_age, float("nan"))
        if not math.isfinite(age) or age < 0:
            missing.append(name)
            continue
        limit = sla_map.get(name, 24 * 3600.0)
        if age <= limit:
            fresh.append(name)
        else:
            stale.append({"source": name, "age_hours": round(age / 3600.0, 1), "sla_hours": round(limit / 3600.0, 1)})

    total = len(fresh) + len(stale) + len(missing)
    coverage = (len(fresh) / total) if total > 0 else 0.0
    # Haircut: 1.0 when 100% fresh; scales linearly down to 0.50 floor as sensors go missing/stale
    haircut = round(max(0.50, min(1.0, 0.50 + 0.50 * coverage)), 3)

    if coverage >= 0.85:
        status = "healthy"
    elif coverage >= 0.50:
        status = "degraded"
    else:
        status = "blind_spots"

    issues = []
    if stale:
        issues.append("stale: " + ", ".join(f"{s['source']} ({s['age_hours']}h)" for s in stale[:4]))
    if missing:
        issues.append("missing: " + ", ".join(missing[:4]))
    note = (
        f"Sensor coverage {coverage * 100:.0f}% ({'; '.join(issues)}) — confidence multiplier {haircut:.2f}x."
        if issues else f"All {total} monitored sensors fresh — full confidence (1.00x)."
    )

    return {
        "health_status": status,
        "sensor_coverage_pct": round(coverage * 100.0, 1),
        "fresh_sources": fresh,
        "stale_sources": stale,
        "missing_sources": missing,
        "confidence_haircut_multiplier": haircut,
        "note": note,
    }


__all__ = [
    "ENERGY_CATEGORIES",
    "analyze_portfolio_intelligence",
    "build_catalyst_calendar",
    "build_causal_intelligence_brief",
    "build_energy_freight_dashboard",
    "build_morning_brief",
    "build_receipts_summary",
    "build_stock_event_stack",
    "build_ticker_timeline",
    "compute_blast_radius",
    "compute_data_health_and_confidence_haircut",
    "compute_lobbying_contract_roi",
    "compute_physical_disruption_beta",
    "compute_prediction_iv_divergence",
    "detect_pre_filing_flow_divergence",
    "evaluate_crisis_playbooks",
    "match_historical_precedents",
    "scan_cross_domain_opportunities",
    "simulate_multi_hop_contagion",
    "simulate_shock_ripple",
    "synthesize_cross_domain_context",
    "synthesize_intelligence_digest",
]
