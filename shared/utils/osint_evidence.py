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
        "horizon": "5d", "headline": f"Federal Register: {r.get('title') or 'untitled'}",
        "primary_url": r.get("html_url"), "primary_ref": str(r.get("document_number") or ""),
    } for r in rows if (r.get("filed_at") or r.get("publication_date"))
       and len(r.get("affected_tickers") or []) <= MAX_TICKERS_PER_RULE
       for ticker in (r.get("affected_tickers") or [])]


def newest_packets(packets: Mapping[str, List[Dict[str, Any]]], limit: int = MAX_PACKETS_PER_TICKER) -> Dict[str, List[Dict[str, Any]]]:
    """The most recent `limit` packets per ticker, so one busy name cannot swell a case file."""
    return {t: sorted(items, key=lambda p: str(p.get("observed_at") or ""), reverse=True)[:limit]
            for t, items in packets.items()}
