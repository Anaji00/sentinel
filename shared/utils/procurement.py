"""
shared/utils/procurement.py

Material Federal Procurement (USASpending.gov + SAM.gov) with revenue-normalized
shock scoring. Resolves subsidiary/UEI/DUNS awardees to their parent public ticker
and ignores noise awards below 0.5% of trailing annual revenue.

Pure scoring, parsing, and Neo4j proposal helpers (zero I/O).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.entity_resolution import normalize_identifier

USASPENDING_AWARD_SEARCH_URL = "https://api.usaspending.gov/api/v2/search/spending_by_award/"
SAM_GOV_OPPORTUNITIES_URL = "https://api.sam.gov/opportunities/v2/search"

# Hard materiality floor: ignore awards smaller than 0.5% of trailing annual revenue.
MATERIAL_REVENUE_THRESHOLD = 0.005


@dataclass(frozen=True)
class ProcurementAward:
    award_id: str
    recipient_name: str
    award_usd: float
    awarding_agency: str
    sub_agency: Optional[str] = None
    start_date: Optional[date] = None
    description: Optional[str] = None
    recipient_uei: Optional[str] = None
    recipient_duns: Optional[str] = None
    naics_code: Optional[str] = None
    source: str = "usaspending"


@dataclass(frozen=True)
class ContractShock:
    award_id: str
    recipient_name: str
    parent_ticker: Optional[str]
    awarding_agency: str
    sub_agency: Optional[str]
    award_usd: float
    annual_revenue_usd: Optional[float]
    revenue_ratio: Optional[float]
    revenue_pct: Optional[float]
    tier: str
    shock_score: float
    is_material: bool
    start_date: Optional[date]
    description: Optional[str]
    source: str


def _parse_date(val: Any) -> Optional[date]:
    if not val:
        return None
    try:
        return datetime.fromisoformat(str(val)[:10]).date()
    except ValueError:
        return None


def _parse_float(val: Any) -> Optional[float]:
    if val in (None, ""):
        return None
    try:
        out = float(val)
        return out if out == out else None
    except (TypeError, ValueError):
        return None


def score_contract_materiality(
    award_usd: float,
    annual_revenue_usd: Optional[float],
    *,
    threshold_ratio: float = MATERIAL_REVENUE_THRESHOLD,
) -> Tuple[Optional[float], Optional[float], str, float, bool]:
    """Normalize contract award USD against trailing annual revenue.

    Awards below `threshold_ratio` (default 0.5% = 0.005) are classified as noise
    (`is_material=False`, `shock_score=0.0`).
    """
    if award_usd is None or award_usd <= 0 or annual_revenue_usd is None or annual_revenue_usd <= 0:
        return None, None, "unscored", 0.0, False
    ratio = float(award_usd) / float(annual_revenue_usd)
    pct = round(ratio * 100.0, 4)
    if ratio < threshold_ratio:
        return round(ratio, 6), pct, "noise", 0.0, False
    if ratio >= 0.05:
        tier = "transformative"
        score = min(1.0, 0.85 + min(0.15, (ratio - 0.05) * 1.5))
    elif ratio >= 0.02:
        tier = "high"
        score = 0.65 + ((ratio - 0.02) / 0.03) * 0.20
    else:
        tier = "moderate"
        score = 0.40 + ((ratio - threshold_ratio) / max(1e-6, 0.02 - threshold_ratio)) * 0.25
    return round(ratio, 6), pct, tier, round(min(1.0, score), 3), True


def parse_usaspending_corporate_awards(body: Mapping[str, Any]) -> List[ProcurementAward]:
    """Parse USASpending `/search/spending_by_award/` response rows into `ProcurementAward`."""
    out: List[ProcurementAward] = []
    for r in body.get("results") or []:
        if not isinstance(r, dict):
            continue
        aid = str(r.get("Award ID") or r.get("generated_internal_id") or "").strip()
        recip = str(r.get("Recipient Name") or "").strip()
        amt = _parse_float(r.get("Award Amount"))
        if not aid or not recip or amt is None or amt <= 0:
            continue
        out.append(ProcurementAward(
            award_id=aid,
            recipient_name=recip,
            award_usd=amt,
            awarding_agency=str(r.get("Awarding Agency") or "Federal Agency").strip(),
            sub_agency=str(r.get("Awarding Sub Agency") or "").strip() or None,
            start_date=_parse_date(r.get("Start Date")),
            description=str(r.get("Description") or "").strip()[:500] or None,
            recipient_uei=normalize_identifier("UEI", r.get("Recipient UEI") or r.get("recipient_uei")),
            recipient_duns=normalize_identifier("DUNS", r.get("Recipient DUNS") or r.get("recipient_duns")),
            naics_code=str(r.get("NAICS Code") or "").strip() or None,
            source="usaspending",
        ))
    return out


def parse_sam_awards(body: Mapping[str, Any]) -> List[ProcurementAward]:
    """Parse SAM.gov v2 award/opportunity response rows into `ProcurementAward`."""
    out: List[ProcurementAward] = []
    rows = body.get("opportunitiesData") or body.get("awardData") or body.get("results") or []
    for r in rows:
        if not isinstance(r, dict):
            continue
        award = r.get("award") if isinstance(r.get("award"), dict) else {}
        awardee = award.get("awardee") if isinstance(award.get("awardee"), dict) else {}
        aid = str(award.get("number") or r.get("noticeId") or r.get("solicitationNumber") or "").strip()
        recip = str(awardee.get("name") or r.get("recipientName") or "").strip()
        amt = _parse_float(award.get("amount") or r.get("awardAmount"))
        if not aid or not recip or amt is None or amt <= 0:
            continue
        agency = str(r.get("fullParentPathName") or r.get("department") or "Federal Agency").split(".")[0].strip()
        out.append(ProcurementAward(
            award_id=aid,
            recipient_name=recip,
            award_usd=amt,
            awarding_agency=agency,
            sub_agency=str(r.get("subTier") or "").strip() or None,
            start_date=_parse_date(award.get("date") or r.get("postedDate")),
            description=str(r.get("title") or "").strip()[:500] or None,
            recipient_uei=normalize_identifier("UEI", awardee.get("ueiSAM") or r.get("ueiSAM")),
            recipient_duns=normalize_identifier("DUNS", awardee.get("duns") or r.get("duns")),
            naics_code=str(r.get("naicsCode") or "").strip() or None,
            source="sam_gov",
        ))
    return out


def evaluate_procurement_awards(
    awards: Sequence[ProcurementAward],
    revenue_by_ticker: Mapping[str, float],
    *,
    resolver: Any = None,
    threshold_ratio: float = MATERIAL_REVENUE_THRESHOLD,
    keep_noise: bool = False,
) -> List[ContractShock]:
    """Resolve awardees (including subsidiaries/UEI/DUNS) to parent tickers and score vs revenue."""
    rev_map = {str(k).upper(): float(v) for k, v in (revenue_by_ticker or {}).items() if v and float(v) > 0}
    out: List[ContractShock] = []
    for a in awards:
        parent_ticker: Optional[str] = None
        if resolver is not None:
            ids: Dict[str, Any] = {}
            if a.recipient_uei:
                ids["UEI"] = a.recipient_uei
            if a.recipient_duns:
                ids["DUNS"] = a.recipient_duns
            hit = resolver.resolve_to_parent(a.recipient_name, identifiers=ids)
            if hit and hit.parent_ticker:
                parent_ticker = hit.parent_ticker
        annual_rev = rev_map.get(parent_ticker) if parent_ticker else None
        ratio, pct, tier, score, is_mat = score_contract_materiality(
            a.award_usd, annual_rev, threshold_ratio=threshold_ratio,
        )
        if not is_mat and not keep_noise:
            continue
        out.append(ContractShock(
            award_id=a.award_id,
            recipient_name=a.recipient_name,
            parent_ticker=parent_ticker,
            awarding_agency=a.awarding_agency,
            sub_agency=a.sub_agency,
            award_usd=round(a.award_usd, 2),
            annual_revenue_usd=round(annual_rev, 2) if annual_rev is not None else None,
            revenue_ratio=ratio,
            revenue_pct=pct,
            tier=tier,
            shock_score=score,
            is_material=is_mat,
            start_date=a.start_date,
            description=a.description,
            source=a.source,
        ))
    return out


def build_contract_graph_proposals(shocks: Sequence[ContractShock]) -> List[Dict[str, Any]]:
    """Build Neo4j Topics.ONTOLOGY_PROPOSALS for material federal contracts."""
    proposals: List[Dict[str, Any]] = []
    for c in shocks:
        if not c.is_material or not c.parent_ticker:
            continue
        contract_node = f"CONTRACT:{c.award_id}"
        props = {
            "source": c.source,
            "award_usd": c.award_usd,
            "revenue_pct": c.revenue_pct or 0.0,
            "tier": c.tier,
            "recipient": c.recipient_name[:120],
        }
        proposals.append({
            "entity_id": contract_node,
            "action": "LINK_ENTITY",
            "source": c.source,
            "data": {
                "source_label": "Contract",
                "target_id": c.parent_ticker,
                "target_label": "Company",
                "relation": "AWARDED_TO",
                "confidence": c.shock_score,
                "weight": c.shock_score,
                "properties": props,
            },
        })
        proposals.append({
            "entity_id": contract_node,
            "action": "LINK_ENTITY",
            "source": c.source,
            "data": {
                "source_label": "Contract",
                "target_id": c.awarding_agency,
                "target_label": "GovernmentAgency",
                "relation": "AWARDED_BY",
                "confidence": 0.98,
                "weight": 0.98,
                "properties": {"source": c.source, "sub_agency": c.sub_agency or ""},
            },
        })
        proposals.append({
            "entity_id": c.parent_ticker,
            "action": "LINK_ENTITY",
            "source": c.source,
            "data": {
                "source_label": "Company",
                "target_id": c.awarding_agency,
                "target_label": "GovernmentAgency",
                "relation": "CONTRACTED_BY",
                "confidence": c.shock_score,
                "weight": c.shock_score,
                "properties": props,
            },
        })
    return proposals


__all__ = [
    "ContractShock",
    "MATERIAL_REVENUE_THRESHOLD",
    "ProcurementAward",
    "SAM_GOV_OPPORTUNITIES_URL",
    "USASPENDING_AWARD_SEARCH_URL",
    "build_contract_graph_proposals",
    "evaluate_procurement_awards",
    "parse_sam_awards",
    "parse_usaspending_corporate_awards",
    "score_contract_materiality",
]
