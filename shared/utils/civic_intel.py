"""Pure Watchlight civic surveillance analytics. No I/O.

Strictly public-record agency and vendor accountability metrics — never tracks
individuals, licence plates, or user-queried coordinates.
"""
from __future__ import annotations

import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence


# High-intrusion surveillance tech classes weighted for transparent agency oversight grading
_TECH_WEIGHTS: Dict[str, float] = {
    "cell-site simulator": 24.0,
    "face recognition": 22.0,
    "facial recognition": 22.0,
    "automated license plate readers": 18.0,
    "alpr": 18.0,
    "gunshot detection": 15.0,
    "drones": 12.0,
    "predictive policing": 16.0,
    "real-time crime center": 14.0,
    "camera registry": 10.0,
    "video analytics": 14.0,
    "body-worn cameras": 4.0,
}


def compute_agency_oversight_score(
    agency: str,
    state: str,
    *,
    technologies: Sequence[str] = (),
    vendors: Sequence[str] = (),
    has_ice_287g: bool = False,
    audit_log_present: bool = False,
    out_of_state_shares: int = 0,
    state_has_alpr_retention_cap: Optional[bool] = None,
    state_requires_audit: Optional[bool] = None,
) -> Dict[str, Any]:
    """Compute a transparent public-oversight risk & transparency scorecard for a law-enforcement agency.

    Higher `footprint_score` = broader surveillance footprint.
    Higher `transparency_score` = stronger statutory/audit guardrails.
    """
    norm_techs = sorted({str(t).strip() for t in technologies if str(t).strip()})
    norm_vendors = sorted({str(v).strip() for v in vendors if str(v).strip()})

    footprint = 0.0
    for tech in norm_techs:
        low = tech.lower()
        matched = next((w for k, w in _TECH_WEIGHTS.items() if k in low), 8.0)
        footprint += matched
    if has_ice_287g:
        footprint += 15.0
    if out_of_state_shares > 0:
        footprint += min(20.0, 5.0 + out_of_state_shares * 0.5)
    footprint_score = round(min(100.0, footprint), 1)

    transparency = 30.0  # baseline public-record visibility
    if audit_log_present:
        transparency += 30.0
    if state_has_alpr_retention_cap:
        transparency += 20.0
    if state_requires_audit:
        transparency += 20.0
    if out_of_state_shares > 0 and not audit_log_present:
        transparency -= 15.0
    transparency_score = round(max(0.0, min(100.0, transparency)), 1)

    # Letter grade on oversight posture (transparency minus unmitigated footprint risk)
    gap = transparency_score - (footprint_score * 0.6)
    grade = (
        "A" if gap >= 40 else
        "B" if gap >= 20 else
        "C" if gap >= 0 else
        "D" if gap >= -20 else
        "F"
    )

    flags: List[str] = []
    if has_ice_287g:
        flags.append("Active ICE 287(g) agreement")
    if out_of_state_shares > 0:
        flags.append(f"{out_of_state_shares} out-of-state ALPR sharing partner(s)")
    if not audit_log_present and any("plate" in t.lower() or "alpr" in t.lower() for t in norm_techs):
        flags.append("No public ALPR transparency/audit log found")
    if state_has_alpr_retention_cap is False:
        flags.append(f"{state.upper()} has no statutory ALPR data-retention limit")

    return {
        "agency": agency,
        "state": state.upper(),
        "oversight_grade": grade,
        "footprint_score": footprint_score,
        "transparency_score": transparency_score,
        "technology_count": len(norm_techs),
        "technologies": norm_techs,
        "vendor_count": len(norm_vendors),
        "vendors": norm_vendors,
        "has_ice_287g": has_ice_287g,
        "audit_log_present": audit_log_present,
        "out_of_state_shares": int(out_of_state_shares),
        "flags": flags,
    }


def compute_device_velocity(
    rows: Sequence[Mapping[str, Any]],
    *,
    now: Optional[datetime] = None,
    stale_days: int = 30,
) -> Dict[str, Any]:
    """Summarize active vs. stale/removed mapped surveillance devices by kind and manufacturer."""
    ref = now or datetime.now(timezone.utc)
    cutoff = ref - timedelta(days=stale_days)
    active = 0
    stale_or_removed = 0
    by_kind: Dict[str, Dict[str, int]] = {}
    by_manufacturer: Dict[str, Dict[str, int]] = {}

    for r in rows:
        kind = str(r.get("kind") or "unknown").strip() or "unknown"
        maker = str(r.get("manufacturer") or "unknown").strip() or "unknown"
        last_seen = r.get("last_seen")
        is_active = True
        if isinstance(last_seen, str):
            try:
                dt = datetime.fromisoformat(last_seen.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                is_active = dt >= cutoff
            except ValueError:
                is_active = True
        elif isinstance(last_seen, datetime):
            dt = last_seen if last_seen.tzinfo else last_seen.replace(tzinfo=timezone.utc)
            is_active = dt >= cutoff

        bucket_k = by_kind.setdefault(kind, {"active": 0, "stale_or_removed": 0})
        bucket_m = by_manufacturer.setdefault(maker, {"active": 0, "stale_or_removed": 0})
        if is_active:
            active += 1
            bucket_k["active"] += 1
            bucket_m["active"] += 1
        else:
            stale_or_removed += 1
            bucket_k["stale_or_removed"] += 1
            bucket_m["stale_or_removed"] += 1

    top_makers = sorted(
        ({"manufacturer": k, **v, "total": v["active"] + v["stale_or_removed"]} for k, v in by_manufacturer.items()),
        key=lambda x: -x["total"],
    )[:15]
    return {
        "as_of": ref.isoformat(),
        "stale_threshold_days": stale_days,
        "total": active + stale_or_removed,
        "active": active,
        "stale_or_removed": stale_or_removed,
        "retention_rate": round(active / max(1, active + stale_or_removed), 4),
        "by_kind": by_kind,
        "top_manufacturers": top_makers,
    }


def summarize_vendor_footprint(
    vendor: str,
    *,
    device_count: int = 0,
    agency_rows: Sequence[Mapping[str, Any]] = (),
    federal_contracts: Sequence[Mapping[str, Any]] = (),
    lobbying_rows: Sequence[Mapping[str, Any]] = (),
    court_rows: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Combine public-record Watchlight & federal footprints for a surveillance vendor."""
    states = sorted({str(r.get("state") or "").upper() for r in agency_rows if r.get("state")})
    agencies = sorted({(str(r.get("agency") or ""), str(r.get("state") or "").upper()) for r in agency_rows if r.get("agency")})
    techs = sorted({str(r.get("technology") or "") for r in agency_rows if r.get("technology")})
    contract_usd = sum(float(c.get("amount_usd") or c.get("award_usd") or 0.0) for c in federal_contracts)
    lobbying_usd = sum(float(l.get("amount_usd") or l.get("current_spend_usd") or 0.0) for l in lobbying_rows)
    return {
        "vendor": vendor,
        "mapped_devices": int(device_count),
        "agency_count": len(agencies),
        "state_count": len(states),
        "states": states,
        "technologies": techs,
        "federal_contracts_count": len(federal_contracts),
        "federal_contracts_usd": round(contract_usd, 2),
        "lobbying_filings_count": len(lobbying_rows),
        "lobbying_usd": round(lobbying_usd, 2),
        "court_cases_count": len(court_rows),
        "sample_agencies": [{"agency": a, "state": s} for a, s in agencies[:20]],
        "sample_contracts": [dict(c) for c in federal_contracts[:10]],
        "sample_courts": [dict(c) for c in court_rows[:10]],
    }


def compute_surveillance_vendor_alpha_bridge(
    ticker: str,
    vendor_name: str,
    *,
    agency_count: int = 0,
    ccops_covered_agencies: int = 0,
    federal_contracts_usd: float = 0.0,
    lobbying_usd: float = 0.0,
    civil_rights_dockets: int = 0,
    device_retention_rate: Optional[float] = None,
    federal_contracts_scope: Optional[str] = None,
) -> Dict[str, Any]:
    """Anti-Palantir Cross-Domain Citizen & Market Bridge (strictly public agencies & vendors, zero personal data).

    Connects civic surveillance transparency directly to public-market vendor exposure:
      - `civic_backlash_risk` (0-100): CCOPS oversight ordinances + civil-rights litigation + device removals
      - `public_contract_momentum` (0-100): federal surveillance awards + agency spread + lobbying intensity
    """
    sym = str(ticker or "").strip().upper()
    ag = max(0, int(agency_count or 0))
    ccops = max(0, int(ccops_covered_agencies or 0))
    dockets = max(0, int(civil_rights_dockets or 0))
    removal_drag = max(0.0, (1.0 - float(device_retention_rate)) * 40.0) if device_retention_rate is not None else 0.0

    backlash = round(min(100.0, ccops * 6.0 + dockets * 18.0 + removal_drag), 1)
    contract_score = round(min(100.0, (ag * 0.4) + min(45.0, max(0.0, float(federal_contracts_usd or 0.0)) / 2_000_000.0) + min(20.0, max(0.0, float(lobbying_usd or 0.0)) / 100_000.0)), 1)

    posture = (
        "high_oversight_headwind" if backlash >= 50.0 else
        # Contract money with no known deployment is a supplier's record, not evidence that anything is expanding.
        "federal_supplier" if (contract_score >= 40.0 and ag == 0) else
        "expanding_with_scrutiny" if (contract_score >= 40.0 and backlash >= 20.0) else
        "rapid_public_expansion" if contract_score >= 40.0 else
        "low_visibility"
    )
    return {
        "ticker": sym,
        "vendor": vendor_name,
        "civic_backlash_risk": backlash,
        "public_contract_momentum": contract_score,
        "posture": posture,
        "agency_count": ag,
        "ccops_covered_agencies": ccops,
        "civil_rights_dockets": dockets,
        "federal_contracts_usd": round(max(0.0, float(federal_contracts_usd or 0.0)), 2),
        "federal_contracts_scope": federal_contracts_scope,
        "lobbying_usd": round(max(0.0, float(lobbying_usd or 0.0)), 2),
    }


def build_surveillance_vendor_watchlist(
    vendor_metrics: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """P2 #7: Watchlight Multi-Vendor Public-Procurement & Civic Backlash Tracker
    across public surveillance vendors (PLTR, AXON, MSI, SSTI, LDOS, BAH, CACI, SAIC)."""
    ranked: List[Dict[str, Any]] = []
    for row in vendor_metrics or ():
        if not isinstance(row, Mapping):
            continue
        tkr = str(row.get("ticker") or "").strip().upper()
        name = str(row.get("vendor") or tkr).strip()
        if not tkr:
            continue
        bridge = compute_surveillance_vendor_alpha_bridge(
            tkr,
            name,
            agency_count=int(row.get("agency_count") or 0),
            ccops_covered_agencies=int(row.get("ccops_covered_agencies") or 0),
            federal_contracts_usd=float(row.get("federal_contracts_usd") or 0.0),
            lobbying_usd=float(row.get("lobbying_usd") or 0.0),
            civil_rights_dockets=int(row.get("civil_rights_dockets") or 0),
            device_retention_rate=row.get("device_retention_rate"),
            federal_contracts_scope=row.get("federal_contracts_scope"),
        )
        departures = max(0, int(row.get("departed_portals") or 0))
        if departures > 0:
            bridge["civic_backlash_risk"] = round(min(100.0, bridge["civic_backlash_risk"] + departures * 4.0), 1)
        bridge["departed_portals"] = departures
        ranked.append(bridge)

    ranked.sort(key=lambda r: (-r["civic_backlash_risk"], -r["public_contract_momentum"], r["ticker"]))
    return {
        "vendor_count": len(ranked),
        "high_backlash_count": sum(1 for r in ranked if r["civic_backlash_risk"] >= 50.0),
        "vendors": ranked,
    }


_ENFORCEMENT_RE = re.compile(r"\b(?:sec|doj|ftc|cfpb|ofac|bis|cftc|fda|epa|antitrust)\b", re.IGNORECASE)


def compute_governance_litigation_velocity(
    ticker: str,
    *,
    recent_90d_cases: Sequence[Mapping[str, Any]] = (),
    prior_270d_case_count: int = 0,
    recent_lobbying_usd: float = 0.0,
    prior_lobbying_usd: float = 0.0,
    recent_awards_usd: float = 0.0,
) -> Dict[str, Any]:
    """Detect corporate governance, litigation, and regulatory escalation velocity
    from court_cases, lobbying_filings, and federal_awards — distinguishing organic
    contract lobbying from defensive regulatory-crisis lobbying."""
    sym = str(ticker or "").strip().upper()
    cases = [c for c in (recent_90d_cases or ()) if isinstance(c, Mapping)]
    recent_n = len(cases)
    baseline_qtr = max(0.5, max(0, int(prior_270d_case_count or 0)) / 3.0)
    velocity_ratio = round(recent_n / baseline_qtr, 2) if recent_n > 0 else 0.0

    enforcement_n = 0
    class_action_n = 0
    for c in cases:
        blob = f"{c.get('case_name', '')} {c.get('nature_of_suit', '')} {c.get('court', '')}".lower()
        if _ENFORCEMENT_RE.search(blob):
            enforcement_n += 1
        if "class action" in blob or "securities" in blob or "shareholder" in blob:
            class_action_n += 1

    rec_lob = max(0.0, float(recent_lobbying_usd or 0.0)) if math.isfinite(float(recent_lobbying_usd or 0.0)) else 0.0
    pri_lob = max(0.0, float(prior_lobbying_usd or 0.0)) if math.isfinite(float(prior_lobbying_usd or 0.0)) else 0.0
    rec_awd = max(0.0, float(recent_awards_usd or 0.0)) if math.isfinite(float(recent_awards_usd or 0.0)) else 0.0

    defensive_lobbying = pri_lob > 0 and rec_lob >= pri_lob * 1.5 and rec_awd < 1_000_000.0
    risk = 0.0
    red_flags: List[str] = []

    if enforcement_n > 0:
        risk += min(50.0, enforcement_n * 25.0)
        red_flags.append(f"{enforcement_n} federal regulatory/enforcement docket(s) in last 90d")
    if class_action_n > 0:
        risk += min(30.0, class_action_n * 15.0)
        red_flags.append(f"{class_action_n} securities/shareholder class-action filing(s) in last 90d")
    if velocity_ratio >= 2.0 and recent_n >= 2:
        risk += min(25.0, (velocity_ratio - 1.0) * 10.0)
        red_flags.append(f"Litigation velocity {velocity_ratio:.1f}x quarterly baseline ({recent_n} vs {baseline_qtr:.1f}/qtr)")
    if defensive_lobbying:
        risk += 20.0
        red_flags.append(
            f"Defensive lobbying spike (${rec_lob / 1e6:.2f}M vs ${pri_lob / 1e6:.2f}M prior) with negligible federal contract awards"
        )

    risk = round(min(100.0, risk), 1)
    if enforcement_n >= 2 or risk >= 70.0:
        regime = "acute_regulatory_crisis"
    elif class_action_n >= 1 or (velocity_ratio >= 2.0 and recent_n >= 2):
        regime = "litigation_cluster_building"
    elif defensive_lobbying:
        regime = "defensive_lobbying_spike"
    else:
        regime = "normal"

    return {
        "ticker": sym,
        "governance_risk_score": risk,
        "escalation_regime": regime,
        "recent_90d_cases": recent_n,
        "enforcement_cases": enforcement_n,
        "class_action_cases": class_action_n,
        "litigation_velocity_ratio": velocity_ratio,
        "defensive_lobbying_spike": defensive_lobbying,
        "red_flags": red_flags,
    }


__all__ = [
    "build_surveillance_vendor_watchlist",
    "compute_agency_oversight_score",
    "compute_device_velocity",
    "compute_governance_litigation_velocity",
    "compute_surveillance_vendor_alpha_bridge",
    "summarize_vendor_footprint",
]
