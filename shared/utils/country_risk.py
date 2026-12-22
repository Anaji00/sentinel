"""
shared/utils/country_risk.py

Cross-Modal Tip-and-Cue Escalation & Rolling Country / Chokepoint Intelligence
Index (inspired by WorldMonitor's multi-category composite).

Rules:
  1. Tip-and-Cue Escalation (`evaluate_tip_and_cue`):
       - A GDELT media velocity spike alone ALWAYS caps at `WATCH` (ratio < 3)
         or `ALERT` (ratio >= 3) — it can NEVER promote an event to `ELEVATED`.
       - Promoting a geopolitical event to `ELEVATED` strictly requires
         independent corroboration from >= 1 physical or structured feed:
         `acled`, `ucdp`, `nasa_firms`, `usgs`, `portwatch`, `ais_rerouting`,
         `adsb_military_surge`, or `kalshi` / `prediction_market`.
  2. Multi-Modal Country & Chokepoint Intelligence Index
     (`compute_country_risk_index`, `COUNTRY_RISK_KEY`):
       Aggregates 6 pillars into a 0..100 composite score persisted to Redis
       for `GlobalMap.tsx`, `OsintThreatMatrix.tsx`, and `AnalystAgent`:
         - conflict_deadliness_diffusion (0.28)
         - maritime_disruption           (0.20)
         - aviation_disruption           (0.14)
         - infra_thermal_stress          (0.16)
         - sanctions_activity            (0.10)
         - prediction_market_pricing     (0.12)
"""
from __future__ import annotations

import json
import logging
import math
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.country_risk")

COUNTRY_RISK_KEY = "sentinel:country_risk:latest"
COUNTRY_RISK_TTL_SEC = 6 * 3600

# Independent physical / structured corroboration feeds eligible to unlock ELEVATED status
PHYSICAL_CORROBORATING_FEEDS = frozenset({
    "acled",
    "ucdp",
    "nasa_firms",
    "firms",
    "usgs",
    "portwatch",
    "ais_rerouting",
    "ais_spoof",
    "sar_ais_fused",
    "adsb_military_surge",
    "airspace_diversion",
    "kalshi",
    "prediction_market",
    "polymarket",
})

# Composite index pillar weights (sum = 1.00)
PILLAR_WEIGHTS: Dict[str, float] = {
    "conflict_deadliness_diffusion": 0.28,
    "maritime_disruption": 0.20,
    "aviation_disruption": 0.14,
    "infra_thermal_stress": 0.16,
    "sanctions_activity": 0.10,
    "prediction_market_pricing": 0.12,
}


@dataclass(frozen=True)
class TipAndCueDecision:
    entity_or_region: str
    status: str  # "NORMAL" | "WATCH" | "ALERT" | "ELEVATED"
    gdelt_velocity_ratio: float
    corroborating_feeds: Tuple[str, ...]
    corroborated: bool
    reason: str
    admiralty_ceiling: str

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def evaluate_tip_and_cue(
    *,
    entity_or_region: str,
    gdelt_velocity_ratio: float = 0.0,
    gdelt_distinct_domains: int = 0,
    corroborating_sources: Iterable[str] = (),
) -> TipAndCueDecision:
    """Enforce strict Cross-Modal Tip-and-Cue escalation.

    GDELT alone caps at WATCH / ALERT. Only independent physical or structured
    corroboration unlocks ELEVATED.
    """
    valid_corr = sorted({
        str(s).strip().lower()
        for s in (corroborating_sources or ())
        if str(s).strip().lower() in PHYSICAL_CORROBORATING_FEEDS
    })
    has_gdelt_spike = gdelt_velocity_ratio >= 2.0 and gdelt_distinct_domains >= 3

    if valid_corr and (has_gdelt_spike or len(valid_corr) >= 2):
        return TipAndCueDecision(
            entity_or_region=entity_or_region,
            status="ELEVATED",
            gdelt_velocity_ratio=round(float(gdelt_velocity_ratio), 2),
            corroborating_feeds=tuple(valid_corr),
            corroborated=True,
            reason=f"Corroborated by physical/structured feed(s): {', '.join(valid_corr)}",
            admiralty_ceiling="B2" if len(valid_corr) == 1 else "A2",
        )

    if valid_corr:
        # Single physical signal without GDELT spike -> ELEVATED (physical ground truth beats media silence)
        return TipAndCueDecision(
            entity_or_region=entity_or_region,
            status="ELEVATED",
            gdelt_velocity_ratio=round(float(gdelt_velocity_ratio), 2),
            corroborating_feeds=tuple(valid_corr),
            corroborated=True,
            reason=f"Physical/structured ground-truth confirmation via {valid_corr[0]}",
            admiralty_ceiling="B2",
        )

    if has_gdelt_spike:
        # GDELT alone NEVER exceeds ALERT!
        capped_status = "ALERT" if gdelt_velocity_ratio >= 3.0 else "WATCH"
        return TipAndCueDecision(
            entity_or_region=entity_or_region,
            status=capped_status,
            gdelt_velocity_ratio=round(float(gdelt_velocity_ratio), 2),
            corroborating_feeds=(),
            corroborated=False,
            reason=(
                f"GDELT narrative velocity ({gdelt_velocity_ratio:.1f}x across {gdelt_distinct_domains} domains) "
                f"uncorroborated by physical feeds; capped at {capped_status}."
            ),
            admiralty_ceiling="D4",
        )

    return TipAndCueDecision(
        entity_or_region=entity_or_region,
        status="NORMAL",
        gdelt_velocity_ratio=round(float(gdelt_velocity_ratio), 2),
        corroborating_feeds=(),
        corroborated=False,
        reason="No verified multi-domain velocity spike or physical trigger.",
        admiralty_ceiling="F6",
    )


def _clip01(x: float) -> float:
    return max(0.0, min(1.0, float(x)))


@dataclass(frozen=True)
class CountryRiskScore:
    key: str  # ISO3 country code or chokepoint_id
    name: str
    kind: str  # "country" | "chokepoint"
    composite_score: float  # 0.0 .. 100.0
    tier: str  # "NORMAL" | "WATCH" | "ALERT" | "ELEVATED" | "CRITICAL"
    pillars: Dict[str, float]
    active_corroborating_feeds: Tuple[str, ...]
    updated_at: str

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def compute_country_risk_index(
    *,
    key: str,
    name: str,
    kind: str = "country",
    conflict_fatalities_30d: int = 0,
    conflict_events_30d: int = 0,
    maritime_zscore: float = 0.0,
    aviation_surge_zscore: float = 0.0,
    airspace_drop_ratio: float = 0.0,
    infra_thermal_max_z: float = 0.0,
    usgs_max_magnitude: float = 0.0,
    sanctions_actions_30d: int = 0,
    prediction_market_prob_jump: float = 0.0,
    gdelt_velocity_ratio: float = 0.0,
    gdelt_distinct_domains: int = 0,
    as_of: Optional[str] = None,
) -> CountryRiskScore:
    """Compute a 0..100 WorldMonitor-style multi-modal Country / Chokepoint Intelligence Index."""
    feeds: List[str] = []

    # 1. Conflict deadliness & diffusion (ACLED/UCDP)
    p_conflict = _clip01((math.log1p(max(0, conflict_fatalities_30d)) / 6.0) * 0.65 + (math.log1p(max(0, conflict_events_30d)) / 5.0) * 0.35)
    if conflict_events_30d > 0 or conflict_fatalities_30d > 0:
        feeds.append("acled")

    # 2. Maritime disruption (PortWatch Z-score / AIS rerouting)
    p_maritime = _clip01(abs(float(maritime_zscore)) / 4.0)
    if abs(float(maritime_zscore)) >= 1.5:
        feeds.append("portwatch")

    # 3. Aviation disruption (military surge Z-score + commercial airspace drop)
    p_aviation = _clip01(max(max(0.0, float(aviation_surge_zscore)) / 4.0, _clip01(float(airspace_drop_ratio))))
    if aviation_surge_zscore >= 2.0:
        feeds.append("adsb_military_surge")
    if airspace_drop_ratio >= 0.50:
        feeds.append("airspace_diversion")

    # 4. Infrastructure thermal / seismic stress (NASA FIRMS non-flare + USGS M>=5)
    quake_component = _clip01((float(usgs_max_magnitude) - 4.5) / 3.5) if usgs_max_magnitude >= 5.0 else 0.0
    p_infra = _clip01(max(max(0.0, float(infra_thermal_max_z)) / 5.0, quake_component))
    if infra_thermal_max_z >= 2.5:
        feeds.append("nasa_firms")
    if usgs_max_magnitude >= 5.0:
        feeds.append("usgs")

    # 5. Sanctions & export control activity
    p_sanctions = _clip01(math.log1p(max(0, sanctions_actions_30d)) / 3.0)

    # 6. Prediction market probability jump (0..1 jump, e.g., +0.25 = 25pp)
    p_pred = _clip01(abs(float(prediction_market_prob_jump)) / 0.35)
    if abs(float(prediction_market_prob_jump)) >= 0.10:
        feeds.append("prediction_market")

    pillars = {
        "conflict_deadliness_diffusion": round(p_conflict * 100.0, 1),
        "maritime_disruption": round(p_maritime * 100.0, 1),
        "aviation_disruption": round(p_aviation * 100.0, 1),
        "infra_thermal_stress": round(p_infra * 100.0, 1),
        "sanctions_activity": round(p_sanctions * 100.0, 1),
        "prediction_market_pricing": round(p_pred * 100.0, 1),
    }

    composite = round(
        sum(PILLAR_WEIGHTS[k] * pillars[k] for k in PILLAR_WEIGHTS),
        1,
    )

    # Enforce Tip-and-Cue tier cap when there are NO physical/structured corroborating feeds
    decision = evaluate_tip_and_cue(
        entity_or_region=key,
        gdelt_velocity_ratio=gdelt_velocity_ratio,
        gdelt_distinct_domains=gdelt_distinct_domains,
        corroborating_sources=feeds,
    )
    if not decision.corroborated:
        tier = decision.status  # Strictly capped at NORMAL / WATCH / ALERT
    elif composite >= 70.0:
        tier = "CRITICAL"
    elif composite >= 40.0:
        tier = "ELEVATED"
    elif composite >= 20.0:
        tier = "ALERT"
    else:
        tier = "WATCH"

    return CountryRiskScore(
        key=str(key).upper(),
        name=str(name),
        kind=str(kind),
        composite_score=composite,
        tier=tier,
        pillars=pillars,
        active_corroborating_feeds=tuple(sorted(set(feeds))),
        updated_at=as_of or datetime.now(timezone.utc).isoformat(),
    )


async def persist_country_risk(redis_client: Any, scores: Sequence[CountryRiskScore]) -> None:
    """Persist Country & Chokepoint Intelligence Index snapshot to Redis for GlobalMap, OsintThreatMatrix, and AnalystAgent."""
    raw = getattr(redis_client, "raw", redis_client)
    merged: Dict[str, Dict[str, Any]] = {}
    now_dt = datetime.now(timezone.utc)
    try:
        existing_raw = await raw.get(COUNTRY_RISK_KEY)
        if existing_raw:
            existing_text = existing_raw.decode("utf-8") if isinstance(existing_raw, bytes) else str(existing_raw)
            existing = json.loads(existing_text)
            if isinstance(existing, dict):
                gen_at = existing.get("generated_at")
                fresh = True
                if isinstance(gen_at, str) and gen_at:
                    try:
                        age = (now_dt - datetime.fromisoformat(gen_at.replace("Z", "+00:00"))).total_seconds()
                        fresh = age <= COUNTRY_RISK_TTL_SEC
                    except ValueError:
                        fresh = False
                if fresh:
                    for item in existing.get("items") or ():
                        if isinstance(item, dict):
                            item_key = str(item.get("key") or item.get("country_code") or item.get("name") or "").upper()
                            if item_key:
                                merged[item_key] = item
    except Exception as exc:
        swallowed("utils.country_risk.merge_existing", exc, logger)

    for s in scores:
        merged[str(s.key).upper()] = s.as_dict()

    ordered = sorted(merged.values(), key=lambda d: float(d.get("composite_score") or 0.0), reverse=True)
    payload = {
        "generated_at": now_dt.isoformat(),
        "count": len(ordered),
        "elevated_count": sum(1 for d in ordered if d.get("tier") in ("ELEVATED", "CRITICAL")),
        "items": ordered,
    }
    await raw.set(COUNTRY_RISK_KEY, json.dumps(payload), ex=COUNTRY_RISK_TTL_SEC)


__all__ = [
    "COUNTRY_RISK_KEY",
    "COUNTRY_RISK_TTL_SEC",
    "CountryRiskScore",
    "PHYSICAL_CORROBORATING_FEEDS",
    "PILLAR_WEIGHTS",
    "TipAndCueDecision",
    "compute_country_risk_index",
    "evaluate_tip_and_cue",
    "persist_country_risk",
]
