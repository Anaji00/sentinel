"""Pure Corporate OSINT multi-front dossier & pressure-scoring logic. No I/O.

Synthesizes public-record corporate intelligence collected by `collector-civic`:
  - Federal court dockets & enforcement actions (`corporate_court_dockets`)
  - SEC enforcement releases (`sec_enforcement_actions`)
  - Federal Register public-inspection rules (`federal_register_inspection`)
  - Senate LDA lobbying spend spikes (`lobbying_shocks`)
  - Material USAspending federal contracts (`material_federal_contracts`)
  - Subsidiary & OpenSanctions `sanction_tier` exposure (`entity_subsidiary_links`)

All scores are deterministic, bounded in [0, 100], and cite exact source counts.
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Sequence


def _safe_num(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def _clamp100(val: float) -> float:
    return round(max(0.0, min(100.0, _safe_num(val, 0.0))), 1)


def summarize_sanction_exposure(subsidiaries: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Separate legally sanctioned (direct / control_50pct) from reputational (linked) exposure."""
    counts = {"direct": 0, "control_50pct": 0, "linked": 0, "none": 0}
    flagged: List[Dict[str, Any]] = []
    for row in subsidiaries:
        tier = str(row.get("sanction_tier") or "none").strip().lower()
        if tier not in counts:
            tier = "none"
        counts[tier] += 1
        if tier != "none":
            flagged.append({
                "subsidiary_name": row.get("subsidiary_name"),
                "relationship": row.get("relationship") or "SUBSIDIARY_OF",
                "ownership_pct": row.get("ownership_pct"),
                "sanction_tier": tier,
                "legally_sanctioned": tier in ("direct", "control_50pct"),
            })
    highest_tier = (
        "direct" if counts["direct"] > 0 else
        "control_50pct" if counts["control_50pct"] > 0 else
        "linked" if counts["linked"] > 0 else
        "none"
    )
    return {
        "highest_tier": highest_tier,
        "legally_sanctioned": highest_tier in ("direct", "control_50pct"),
        "counts": counts,
        "flagged_entities": flagged[:25],
    }


def compute_corporate_pressure(
    ticker: str,
    *,
    dockets: Sequence[Mapping[str, Any]] = (),
    sec_enforcements: Sequence[Mapping[str, Any]] = (),
    federal_rules: Sequence[Mapping[str, Any]] = (),
    lobbying_shocks: Sequence[Mapping[str, Any]] = (),
    contracts: Sequence[Mapping[str, Any]] = (),
    subsidiaries: Sequence[Mapping[str, Any]] = (),
) -> Dict[str, Any]:
    """Compute a transparent multi-front corporate OSINT pressure profile for one ticker."""
    sym = str(ticker or "").strip().upper()

    # 1. Federal litigation & agency enforcement dockets
    enforcement_dockets = [d for d in dockets if d.get("is_enforcement")]
    max_docket_mat = max((float(d.get("materiality_score") or 0.0) for d in dockets), default=0.0)
    litigation_score = _clamp100(
        len(dockets) * 8.0 + len(enforcement_dockets) * 22.0 + max_docket_mat * 30.0
    )

    # 2. SEC enforcement actions
    enforcement_score = _clamp100(len(sec_enforcements) * 40.0 + len(enforcement_dockets) * 15.0)

    # 3. Federal Register pre-publication rules
    material_rules = [r for r in federal_rules if r.get("is_material")]
    max_rule_mat = max((float(r.get("materiality_score") or 0.0) for r in federal_rules), default=0.0)
    regulatory_score = _clamp100(
        len(federal_rules) * 10.0 + len(material_rules) * 20.0 + max_rule_mat * 25.0
    )

    # 4. Senate LDA lobbying spend spikes
    spikes = [l for l in lobbying_shocks if l.get("is_spend_spike")]
    max_spike_ratio = max((float(l.get("spike_ratio") or 0.0) for l in lobbying_shocks), default=0.0)
    lobbying_score = _clamp100(
        len(spikes) * 25.0 + max(0.0, max_spike_ratio - 1.0) * 25.0
    )

    # 5. Material federal contract windfalls (positive catalyst, tracked separately from adverse pressure)
    total_contract_usd = sum(float(c.get("award_usd") or 0.0) for c in contracts)
    max_rev_pct = max((float(c.get("revenue_pct") or 0.0) for c in contracts), default=0.0)
    contract_catalyst_score = _clamp100(len(contracts) * 15.0 + max_rev_pct * 12.0)

    # 6. Sanctions exposure (strictly separating legal 50%-rule control from linked adjacency)
    sanctions = summarize_sanction_exposure(subsidiaries)
    sanctions_score = (
        100.0 if sanctions["highest_tier"] == "direct" else
        85.0 if sanctions["highest_tier"] == "control_50pct" else
        35.0 if sanctions["highest_tier"] == "linked" else
        0.0
    )

    # Count distinct active adverse fronts (each >= 25.0)
    adverse_fronts = {
        "litigation": litigation_score,
        "enforcement": enforcement_score,
        "regulatory": regulatory_score,
        "lobbying_spike": lobbying_score,
        "sanctions": sanctions_score,
    }
    active_fronts = [k for k, v in adverse_fronts.items() if v >= 25.0]

    # Composite pressure score (weighted average + multi-front convergence bonus)
    base_pressure = (
        0.28 * litigation_score
        + 0.24 * enforcement_score
        + 0.20 * regulatory_score
        + 0.13 * lobbying_score
        + 0.15 * sanctions_score
    )
    convergence_bonus = max(0, len(active_fronts) - 1) * 7.5
    pressure_score = _clamp100(base_pressure + convergence_bonus)

    highlights: List[str] = []
    if sanctions["legally_sanctioned"]:
        highlights.append(
            f"Legal sanctions exposure ({sanctions['highest_tier']}): "
            f"{sanctions['counts']['direct']} direct, {sanctions['counts']['control_50pct']} >=50%-controlled"
        )
    elif sanctions["highest_tier"] == "linked":
        highlights.append(
            f"Reputational sanctions adjacency (linked only, not legally blocked): {sanctions['counts']['linked']} entity(s)"
        )
    if sec_enforcements:
        highlights.append(f"{len(sec_enforcements)} SEC enforcement release(s) credited")
    if enforcement_dockets:
        highlights.append(f"{len(enforcement_dockets)} federal agency enforcement docket(s) ({len(dockets)} total)")
    elif dockets:
        highlights.append(f"{len(dockets)} federal court docket(s) tracked")
    if material_rules:
        highlights.append(f"{len(material_rules)} material Federal Register pre-pub rule(s)")
    if spikes:
        highlights.append(f"{len(spikes)} Senate LDA lobbying spend spike(s) (peak {max_spike_ratio:.2f}x 4Q avg)")
    if contracts:
        highlights.append(f"{len(contracts)} material federal contract(s) totaling ${total_contract_usd:,.0f}")

    return {
        "ticker": sym,
        "pressure_score": pressure_score,
        "active_fronts": active_fronts,
        "converging_fronts_count": len(active_fronts),
        "scores": {
            "litigation": litigation_score,
            "enforcement": enforcement_score,
            "regulatory": regulatory_score,
            "lobbying_spike": lobbying_score,
            "sanctions": sanctions_score,
            "contract_catalyst": contract_catalyst_score,
        },
        "counts": {
            "dockets": len(dockets),
            "enforcement_dockets": len(enforcement_dockets),
            "sec_enforcements": len(sec_enforcements),
            "federal_rules": len(federal_rules),
            "material_rules": len(material_rules),
            "lobbying_spikes": len(spikes),
            "contracts": len(contracts),
            "subsidiaries": len(subsidiaries),
        },
        "total_contract_usd": round(total_contract_usd, 2),
        "sanctions": sanctions,
        "highlights": highlights,
    }


__all__ = [
    "compute_corporate_pressure",
    "summarize_sanction_exposure",
]
