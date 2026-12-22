"""
shared/utils/osint_evidence.py

Stored court dockets, federal contracts and pre-publication rules, in the shape shared/utils/osint_features.py reads.
Pure: database rows in, event dicts out.

Only these three are mapped. Their tables name a ticker and a public date. The fire, chokepoint, company-jet and
country-risk families have no stored row that does both, so they stay empty rather than being guessed.
"""
from __future__ import annotations

from typing import Any, Dict, List, Mapping, Sequence

EVIDENCE_LOOKBACK_DAYS = 21
MAX_PACKETS_PER_TICKER = 5
# A rule matched to a whole industry code says little about any one company in it.
MAX_TICKERS_PER_RULE = 25


def _iso(value: Any) -> str:
    """A date or time as text; the database helper already returns some as text."""
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def docket_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "courtlistener_docket", "feature": "osint_litigation_shock_5d", "source": "courtlistener",
        "ticker": r["parent_ticker"], "occurred_at": _iso(r["date_filed"]), "nos_code": r.get("nos_code") or "",
        "enforcement_action": bool(r.get("is_enforcement")), "material": True,
        "severity": float(r.get("materiality_score") or 0.0), "value": float(r.get("materiality_score") or 0.0),
        **({"materiality_score": float(r["materiality_score"])} if r.get("materiality_score") is not None else {}),
        "horizon": "5d", "headline": f"Federal case filed: {r.get('case_name') or 'unnamed'}",
        "primary_url": r.get("url"), "primary_ref": str(r.get("docket_id") or ""),
    } for r in rows if r.get("parent_ticker") and r.get("date_filed")]


def contract_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "federal_contract", "feature": "osint_contract_rev_pct", "source": "usaspending",
        "ticker": r["parent_ticker"], "occurred_at": _iso(r["start_date"]),
        "contract_rev_pct": float(r["revenue_ratio"]), "value": float(r["revenue_ratio"]), "horizon": "21d",
        "headline": f"Federal contract of ${float(r.get('award_usd') or 0.0) / 1e6:,.0f}m from "
                    f"{r.get('awarding_agency') or 'a federal agency'}, {100 * float(r['revenue_ratio']):.1f}% of a year's revenue",
        "primary_ref": str(r.get("award_id") or ""),
    } for r in rows if r.get("parent_ticker") and r.get("start_date") and r.get("revenue_ratio")]


def rule_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "federal_register", "feature": "osint_fedreg_exposure_5d", "source": "federal_register",
        "ticker": ticker, "public_inspection_at": _iso(r.get("filed_at") or r["publication_date"]),
        "occurred_at": _iso(r.get("filed_at") or r["publication_date"]),
        "impact_score": float(r.get("materiality_score") or 0.0), "value": float(r.get("materiality_score") or 0.0),
        **({"materiality_score": float(r["materiality_score"])} if r.get("materiality_score") is not None else {}),
        "horizon": "5d", "headline": f"Federal Register: {r.get('title') or 'untitled'}",
        "primary_url": r.get("html_url"), "primary_ref": str(r.get("document_number") or ""),
    } for r in rows if (r.get("filed_at") or r.get("publication_date"))
       and len(r.get("affected_tickers") or []) <= MAX_TICKERS_PER_RULE
       for ticker in (r.get("affected_tickers") or [])]


def sec_red_flag_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "sec_accounting_red_flag", "feature": "pub_accounting_red_flag_21d", "source": "sec_edgar",
        "ticker": r["ticker"], "occurred_at": _iso(r["filed_date"]), "filing_date": _iso(r["filed_date"]),
        "value": 2.0 if str(r.get("severity") or "").lower() == "critical" else 1.0,
        "direction": -1, "horizon": "21d",
        "headline": f"SEC {r.get('form') or 'red flag'}: {r.get('summary') or r.get('flag_type')}",
        "primary_url": r.get("source_url"), "primary_ref": str(r.get("accession") or ""),
    } for r in rows if r.get("ticker") and r.get("filed_date")]


def fdic_stress_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "fdic_bank_stress", "feature": "pub_fdic_stress_60d", "source": "fdic",
        "ticker": r["ticker"], "occurred_at": _iso(r["report_date"]),
        "value": 2.0 if str(r.get("stress_flag") or "").lower() == "failed" else 1.0,
        "direction": -1, "horizon": "60d",
        "headline": f"FDIC {r.get('stress_flag')}: {r.get('bank_name')} ({r.get('uninsured_dep_pct') or '?'}% uninsured)",
        "primary_ref": str(r.get("cert") or ""),
    } for r in rows if r.get("ticker") and r.get("report_date") and str(r.get("stress_flag") or "").lower() in ("elevated", "failed")]


def cfpb_spike_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "cfpb_complaint_spike", "feature": "pub_cfpb_velocity_z_21d", "source": "cfpb",
        "ticker": r["ticker"], "occurred_at": _iso(r["day"]),
        "value": float(r["velocity_z"]), "direction": -1, "horizon": "21d",
        "headline": f"CFPB complaint spike in {r.get('product') or 'products'}: {r.get('complaint_count')} (+{float(r['velocity_z']):.1f}σ)",
        "primary_ref": f"{r['ticker']}:{_iso(r['day'])}",
    } for r in rows if r.get("ticker") and r.get("day") and r.get("velocity_z") is not None and float(r["velocity_z"]) >= 2.5]


def cyber_breach_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "cyber_breach", "feature": "pub_cyber_breach_5d", "source": str(r.get("source") or "cisa_kev"),
        "ticker": r["ticker"], "occurred_at": _iso(r["event_date"]),
        "value": 2.0 if str(r.get("severity") or "").lower() == "critical" else 1.0,
        "direction": -1, "horizon": "5d",
        "headline": f"{str(r.get('source') or 'Cyber').upper()}: {r.get('summary') or r.get('entity_name')}",
        "primary_ref": str(r.get("event_id") or ""),
    } for r in rows if r.get("ticker") and r.get("event_date")]


def recall_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "safety_recall", "feature": "pub_safety_recall_21d", "source": str(r.get("source") or "nhtsa"),
        "ticker": r["ticker"], "occurred_at": _iso(r["recall_date"]),
        "value": 2.0 if str(r.get("severity") or "").lower() == "high" else 1.0,
        "direction": -1, "horizon": "21d",
        "headline": f"{str(r.get('category') or 'Product').title()} recall: {r.get('hazard_summary') or r.get('recall_id')}",
        "primary_ref": str(r.get("recall_id") or ""),
    } for r in rows if r.get("ticker") and r.get("recall_date")]


def congress_trade_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in rows:
        ticker = r.get("ticker")
        fdate = r.get("filed_date") or r.get("traded_date")
        side = str(r.get("side") or "").lower()
        if not ticker or not fdate or side not in ("buy", "sell"):
            continue
        sign = 1.0 if side == "buy" else -1.0
        out.append({
            "family": "congress_trade", "feature": "pub_congress_net_buys_21d", "source": "stock_act",
            "ticker": ticker, "occurred_at": _iso(fdate), "filing_date": _iso(fdate),
            "value": sign, "direction": 1 if sign > 0 else -1, "horizon": "21d",
            "headline": f"Congress {side} by {r.get('member') or 'Member'}" + (f" ({r['committee_conflict']})" if r.get("committee_conflict") else ""),
            "primary_url": r.get("source_url"), "primary_ref": str(r.get("doc_id") or ""),
        })
    return out


def federal_grant_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{
        "family": "federal_grant", "feature": "pub_federal_grant_21d", "source": "usaspending",
        "ticker": r["ticker"], "occurred_at": _iso(r["start_date"]), "award_date": _iso(r["start_date"]),
        "value": round(float(r["amount_usd"]) / 1e6, 2), "direction": 1, "horizon": "21d",
        "headline": f"Federal {r.get('award_kind') or 'grant'} of ${float(r['amount_usd']) / 1e6:,.1f}M from {r.get('agency') or 'US Gov'}",
        "primary_ref": str(r.get("award_id") or ""),
    } for r in rows if r.get("ticker") and r.get("start_date") and r.get("amount_usd") and float(r["amount_usd"]) >= 10_000_000]


def corpjet_events(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Feeds the pre-existing `osint_corpjet_cluster_21d` feature in `osint_features.py`."""
    return [{
        "family": "corpjet_cluster", "feature": "osint_corpjet_cluster_21d", "source": "airplanes_live",
        "ticker": r["ticker"], "occurred_at": _iso(r["observed_date"]),
        "jet_count": 1.0, "value": 1.0, "direction": 0, "horizon": "21d",
        "headline": f"Corporate jet {r.get('tail_number') or r.get('icao_hex')} ({r.get('operator') or r['ticker']}) tracked",
        "primary_ref": str(r.get("sighting_id") or ""),
    } for r in rows if r.get("ticker") and r.get("observed_date") and str(r.get("kind") or "") == "corporate_jet"]


def newest_packets(packets: Mapping[str, List[Dict[str, Any]]], limit: int = MAX_PACKETS_PER_TICKER) -> Dict[str, List[Dict[str, Any]]]:
    """The most recent `limit` packets per ticker, so one busy name cannot swell a case file."""
    return {t: sorted(items, key=lambda p: str(p.get("observed_at") or ""), reverse=True)[:limit]
            for t, items in packets.items()}
