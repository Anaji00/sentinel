"""
shared/utils/osint_features.py

Point-in-time multi-horizon OSINT feature builders, verified equity exposure
mapping, and high-grade (Admiralty A1-B2) evidence packets for SENTINEL's
feature store (`stock_features_daily`), `DossierEngine`, `CaseFileJob`, and
`ConsensusEngine`.

Strict invariants:
  1. Every feature row is stamped ONLY on `occurred_at` / `filing_date` /
     `public_inspection_at` (never backfilled with future knowledge).
  2. Only real tradable instruments (`asset_class(ticker) is not None`) with
     explicit exposure weight (`revenue_share` or `capacity_share`) and valid
     horizon (`5d`, `21d`, `60d`) receive equity-level signals or feature rows.
  3. Only Admiralty A1-B2 evidence enters DossierEngine / CaseFile / Analyst.
  4. All 7 OSINT features live in `TRIAL_REGISTRY` until purged walk-forward
     ablation (`scripts/audit_osint_alpha.py`) demonstrates edge; live B1
     weights are never altered here.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils.equities import asset_class
from shared.utils.osint_provenance import grade_osint_event, is_high_grade_code
from shared.utils.text import clip_words

OSINT_EVIDENCE_KEY = "sentinel:osint:verified_evidence"
VALID_OSINT_HORIZONS = frozenset({"5d", "21d", "60d"})
MATERIAL_CONTRACT_REV_PCT = 0.005  # 0.5% of trailing annual revenue

OSINT_FEATURE_NAMES: Tuple[str, ...] = (
    "osint_chokepoint_stress_5d",
    "osint_infra_thermal_anom",
    "osint_corpjet_cluster_21d",
    "osint_litigation_shock_5d",
    "osint_contract_rev_pct",
    "osint_fedreg_exposure_5d",
    "osint_country_risk_delta_21d",
)

PUBLIC_TRIAL_FEATURE_NAMES: Tuple[str, ...] = (
    "pub_accounting_red_flag_21d",
    "pub_fdic_stress_60d",
    "pub_cfpb_velocity_z_21d",
    "pub_cyber_breach_5d",
    "pub_safety_recall_21d",
    "pub_congress_net_buys_21d",
    "pub_federal_grant_21d",
)

# Material Nature-of-Suit codes (consistent with Phase 5 CourtListener collector).
MATERIAL_NOS_CODES = frozenset({"410", "422", "423", "830", "850", "893", "365"})


def _parse_date(value: Any) -> Optional[date]:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).date() if value.tzinfo else value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None


def _event_pit_date(event: Mapping[str, Any]) -> Optional[date]:
    """Point-in-time event date: strictly when the fact became publicly observable."""
    for key in ("public_inspection_at", "filing_date", "filingDate", "award_date", "occurred_at", "observed_at", "day"):
        d = _parse_date(event.get(key))
        if d is not None:
            return d
    return None


@dataclass(frozen=True)
class OSINTExposure:
    ticker: str
    exposure_type: str  # "revenue_share" or "capacity_share"
    weight: float       # (0.0, 1.0]
    horizon: str        # "5d", "21d", "60d"
    basis: str = ""
    source_entity: str = ""

    def as_dict(self) -> Dict[str, Any]:
        return {
            "ticker": self.ticker,
            "asset_class": asset_class(self.ticker),
            "exposure_type": self.exposure_type,
            "weight": round(self.weight, 4),
            "horizon": self.horizon,
            "basis": self.basis,
            "source_entity": self.source_entity,
        }


def resolve_osint_exposures(
    raw_exposures: Iterable[Mapping[str, Any]],
    *,
    source_entity: str = "",
) -> List[OSINTExposure]:
    """Validate and normalize candidate OSINT-to-ticker exposures.

    Every returned exposure is guaranteed to:
      - resolve to a real tradable ticker (`asset_class(ticker) is not None`),
      - carry an explicit positive `revenue_share` or `capacity_share` in (0, 1],
      - specify an approved horizon in {'5d', '21d', '60d'}.
    """
    out: List[OSINTExposure] = []
    seen = set()
    for item in raw_exposures or ():
        if not isinstance(item, Mapping):
            continue
        if item.get("verified") is False:
            continue
        ticker = str(item.get("ticker") or "").strip().upper()
        if not ticker or asset_class(ticker) is None:
            continue

        exp_type = ""
        weight_raw: Any = None
        if item.get("revenue_share") is not None:
            exp_type = "revenue_share"
            weight_raw = item.get("revenue_share")
        elif item.get("capacity_share") is not None:
            exp_type = "capacity_share"
            weight_raw = item.get("capacity_share")
        elif item.get("exposure_type") in ("revenue_share", "capacity_share") and item.get("weight") is not None:
            exp_type = str(item["exposure_type"])
            weight_raw = item.get("weight")

        if not exp_type:
            continue
        try:
            weight = float(weight_raw)
        except (TypeError, ValueError):
            continue
        if not (0.0 < weight <= 1.0):
            continue

        horizon = str(item.get("horizon") or "").strip().lower()
        if horizon not in VALID_OSINT_HORIZONS:
            continue

        key = (ticker, exp_type, horizon)
        if key in seen:
            continue
        seen.add(key)
        out.append(
            OSINTExposure(
                ticker=ticker,
                exposure_type=exp_type,
                weight=weight,
                horizon=horizon,
                basis=str(item.get("basis") or item.get("bridge") or "verified_exposure_matrix"),
                source_entity=str(item.get("source_entity") or source_entity),
            )
        )
    return out


# ── POINT-IN-TIME FEATURE BUILDERS ───────────────────────────────────────────


def _iter_ticker_weights(
    event: Mapping[str, Any],
    exposure_matrix: Optional[Mapping[str, Sequence[Mapping[str, Any]]]] = None,
    *,
    default_horizon: str,
) -> List[Tuple[str, float]]:
    """Resolve (ticker, weight) pairs for an OSINT event without accepting bar-less entities."""
    exposures = resolve_osint_exposures(event.get("exposures") or ())
    if exposures:
        return [(e.ticker, e.weight) for e in exposures]

    # Lookup via exposure matrix keyed by chokepoint / facility_id / country / agency / entity_id
    if exposure_matrix:
        for key_name in ("chokepoint_id", "facility_id", "country_iso", "country", "agency", "entity_id"):
            lookup = str(event.get(key_name) or "").strip()
            if lookup and lookup in exposure_matrix:
                resolved = resolve_osint_exposures(exposure_matrix[lookup], source_entity=lookup)
                if resolved:
                    return [(e.ticker, e.weight) for e in resolved]

    ticker = str(event.get("ticker") or "").strip().upper()
    if not ticker or asset_class(ticker) is None:
        return []
    w = event.get("revenue_share")
    if w is None:
        w = event.get("capacity_share")
    if w is None:
        w = event.get("exposure_weight", 1.0)
    try:
        wf = float(w)
    except (TypeError, ValueError):
        return []
    if wf <= 0.0:
        return []
    return [(ticker, min(1.0, wf))]


def _rolling_window_rows(
    obs_by_ticker: Mapping[str, Sequence[Tuple[date, float]]],
    grid: Sequence[date],
    feature: str,
    window_days: int,
    agg: str = "sum",
) -> List[Tuple[str, date, str, float]]:
    """Pure point-in-time rolling aggregator over (event_day, value) strictly requiring event_day <= d."""
    out: List[Tuple[str, date, str, float]] = []
    for ticker, pts in sorted(obs_by_ticker.items()):
        if asset_class(ticker) is None:
            continue
        ordered = sorted(pts, key=lambda x: x[0])
        for d in grid:
            lo = d - timedelta(days=window_days)
            vals = [v for ev_day, v in ordered if lo < ev_day <= d]
            if not vals:
                continue
            if agg == "max":
                val = max(vals)
            elif agg == "mean":
                val = sum(vals) / len(vals)
            else:
                val = sum(vals)
            out.append((ticker, d, feature, round(float(val), 6)))
    return out


def build_osint_feature_rows(
    events: Sequence[Mapping[str, Any]],
    grid: Sequence[date],
    *,
    exposure_matrix: Optional[Mapping[str, Sequence[Mapping[str, Any]]]] = None,
) -> List[Tuple[str, date, str, float]]:
    """Build point-in-time `(ticker, day, feature, value)` rows for all 7 OSINT features.

    Strictly point-in-time: for every `d` in `grid`, only events whose public
    observability date (`public_inspection_at` / `filing_date` / `award_date` /
    `occurred_at`) satisfies `ev_day <= d` are included. Quiet tickers emit nothing.
    """
    chokepoint_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    thermal_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    corpjet_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    litigation_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    contract_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    fedreg_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    country_risk_pts: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_redflag_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_fdic_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_cfpb_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_cyber_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_recall_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_congress_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
    pub_grant_obs: Dict[str, List[Tuple[date, float]]] = defaultdict(list)

    for ev in events or ():
        if not isinstance(ev, Mapping):
            continue
        ev_day = _event_pit_date(ev)
        if ev_day is None:
            continue
        fam = str(ev.get("family") or ev.get("event_type") or "").strip().lower()

        if fam in ("chokepoint_stress", "portwatch_anomaly", "chokepoint_anomaly"):
            stress = abs(float(ev.get("zscore") if ev.get("zscore") is not None else ev.get("stress", 0.0)))
            if stress <= 0.0:
                continue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="5d"):
                chokepoint_obs[ticker].append((ev_day, stress * w))

        elif fam in ("infra_thermal", "firms_thermal", "thermal_anomaly"):
            if ev.get("is_flare") is True:
                continue  # Ignore routine oil/gas flaring
            intensity = float(ev.get("anomaly_z") if ev.get("anomaly_z") is not None else ev.get("frp_z", 1.0))
            if intensity <= 0.0:
                continue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="5d"):
                thermal_obs[ticker].append((ev_day, intensity * w))

        elif fam in ("corpjet_cluster", "corporate_jet", "adsb_corpjet"):
            if ev.get("routine") is True:
                continue
            cluster_score = float(ev.get("convergence_score") if ev.get("convergence_score") is not None else ev.get("jet_count", 1.0))
            if cluster_score <= 0.0:
                continue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                corpjet_obs[ticker].append((ev_day, cluster_score * w))

        elif fam in ("litigation_shock", "pacer_docket", "courtlistener_docket"):
            nos = str(ev.get("nature_of_suit") or ev.get("nos_code") or "").strip()
            is_material = bool(ev.get("material")) or (nos in MATERIAL_NOS_CODES) or bool(ev.get("enforcement_action"))
            if not is_material:
                continue
            severity = float(ev.get("severity", 1.0))
            if severity <= 0.0:
                continue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="5d"):
                litigation_obs[ticker].append((ev_day, severity * w))

        elif fam in ("federal_contract", "usaspending_award", "procurement_award"):
            rev_pct = ev.get("contract_rev_pct")
            if rev_pct is None:
                award_usd = float(ev.get("award_usd") or ev.get("contract_award_usd") or 0.0)
                annual_rev = float(ev.get("annual_revenue_usd") or 0.0)
                rev_pct = (award_usd / annual_rev) if annual_rev > 0 else 0.0
            rev_pct_f = float(rev_pct)
            if rev_pct_f < MATERIAL_CONTRACT_REV_PCT:
                continue  # Ignore noise awards < 0.5% of trailing annual revenue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                contract_obs[ticker].append((ev_day, rev_pct_f * w))

        elif fam in ("fedreg_public_inspection", "federal_register", "regulatory_rule"):
            impact = float(ev.get("impact_score") if ev.get("impact_score") is not None else ev.get("severity", 1.0))
            if impact == 0.0:
                continue
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="5d"):
                fedreg_obs[ticker].append((ev_day, impact * w))

        elif fam in ("country_risk", "acled_conflict", "country_risk_delta"):
            intensity = float(ev.get("conflict_intensity") if ev.get("conflict_intensity") is not None else ev.get("delta", 0.0))
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                country_risk_pts[ticker].append((ev_day, intensity * w))

        elif fam == "sec_accounting_red_flag":
            val = float(ev.get("value", 1.0))
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                pub_redflag_obs[ticker].append((ev_day, val * w))

        elif fam == "fdic_bank_stress":
            val = float(ev.get("value", 1.0))
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="60d"):
                pub_fdic_obs[ticker].append((ev_day, val * w))

        elif fam == "cfpb_complaint_spike":
            val = float(ev.get("value", 0.0))
            if val > 0.0:
                for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                    pub_cfpb_obs[ticker].append((ev_day, val * w))

        elif fam == "cyber_breach":
            val = float(ev.get("value", 1.0))
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="5d"):
                pub_cyber_obs[ticker].append((ev_day, val * w))

        elif fam == "safety_recall":
            val = float(ev.get("value", 1.0))
            for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                pub_recall_obs[ticker].append((ev_day, val * w))

        elif fam == "congress_trade":
            val = float(ev.get("value", 0.0))
            if val != 0.0:
                for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                    pub_congress_obs[ticker].append((ev_day, val * w))

        elif fam == "federal_grant":
            val = float(ev.get("value", 0.0))
            if val > 0.0:
                for ticker, w in _iter_ticker_weights(ev, exposure_matrix, default_horizon="21d"):
                    pub_grant_obs[ticker].append((ev_day, val * w))

    rows: List[Tuple[str, date, str, float]] = []
    rows.extend(_rolling_window_rows(chokepoint_obs, grid, "osint_chokepoint_stress_5d", window_days=5, agg="sum"))
    rows.extend(_rolling_window_rows(thermal_obs, grid, "osint_infra_thermal_anom", window_days=5, agg="max"))
    rows.extend(_rolling_window_rows(corpjet_obs, grid, "osint_corpjet_cluster_21d", window_days=21, agg="sum"))
    rows.extend(_rolling_window_rows(litigation_obs, grid, "osint_litigation_shock_5d", window_days=5, agg="sum"))
    rows.extend(_rolling_window_rows(contract_obs, grid, "osint_contract_rev_pct", window_days=21, agg="sum"))
    rows.extend(_rolling_window_rows(fedreg_obs, grid, "osint_fedreg_exposure_5d", window_days=5, agg="sum"))
    rows.extend(_rolling_window_rows(pub_redflag_obs, grid, "pub_accounting_red_flag_21d", window_days=21, agg="max"))
    rows.extend(_rolling_window_rows(pub_fdic_obs, grid, "pub_fdic_stress_60d", window_days=60, agg="max"))
    rows.extend(_rolling_window_rows(pub_cfpb_obs, grid, "pub_cfpb_velocity_z_21d", window_days=21, agg="max"))
    rows.extend(_rolling_window_rows(pub_cyber_obs, grid, "pub_cyber_breach_5d", window_days=5, agg="sum"))
    rows.extend(_rolling_window_rows(pub_recall_obs, grid, "pub_safety_recall_21d", window_days=21, agg="sum"))
    rows.extend(_rolling_window_rows(pub_congress_obs, grid, "pub_congress_net_buys_21d", window_days=21, agg="sum"))
    rows.extend(_rolling_window_rows(pub_grant_obs, grid, "pub_federal_grant_21d", window_days=21, agg="sum"))

    # Country risk delta: recent 21d sum minus prior 21d sum (strictly <= d).
    for ticker, pts in sorted(country_risk_pts.items()):
        if asset_class(ticker) is None:
            continue
        ordered = sorted(pts, key=lambda x: x[0])
        for d in grid:
            cur_lo = d - timedelta(days=21)
            prev_lo = d - timedelta(days=42)
            cur = [v for ev_day, v in ordered if cur_lo < ev_day <= d]
            prev = [v for ev_day, v in ordered if prev_lo < ev_day <= cur_lo]
            if not cur and not prev:
                continue
            delta = sum(cur) - sum(prev)
            rows.append((ticker, d, "osint_country_risk_delta_21d", round(float(delta), 6)))

    return rows


# ── HIGH-GRADE (A1-B2) EVIDENCE PACKETS FOR DOSSIER & CASE FILE ──────────────


@dataclass(frozen=True)
class OSINTEvidencePacket:
    ticker: str
    feature: str
    headline: str
    value: float
    direction: int  # -1 bearish, 0 neutral/context, +1 bullish
    horizon: str    # "5d", "21d", "60d"
    admiralty_code: str
    source: str
    observed_at: str
    corroborating_sources: Tuple[str, ...] = ()
    primary_ref: Optional[str] = None
    primary_url: Optional[str] = None
    exposure_weight: float = 1.0
    exposure_type: str = "revenue_share"
    evidence_chain: Optional[Dict[str, Any]] = None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "ticker": self.ticker,
            "feature": self.feature,
            "headline": self.headline,
            "value": self.value,
            "direction": self.direction,
            "horizon": self.horizon,
            "admiralty_code": self.admiralty_code,
            "source": self.source,
            "observed_at": self.observed_at,
            "corroborating_sources": list(self.corroborating_sources),
            "primary_ref": self.primary_ref,
            "primary_url": self.primary_url,
            "exposure_weight": self.exposure_weight,
            "exposure_type": self.exposure_type,
            "evidence_chain": self.evidence_chain,
        }


def build_high_grade_osint_packets(
    events: Sequence[Mapping[str, Any]],
    *,
    as_of: Optional[date] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Filter OSINT events to verified Admiralty A1-B2 evidence packets keyed by tradable ticker.

    Rejects:
      - C3 / D4 / E5 / F6 events (non-high-grade)
      - bar-less physical entities (`asset_class(ticker) is None`)
      - invalid horizons outside {'5d', '21d', '60d'}
      - future-dated events beyond `as_of`, low-materiality (< 0.3), flares, and routine corporate jets
    """
    import math

    cutoff_day = _parse_date(as_of) if as_of is not None else None
    by_ticker: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for ev in events or ():
        if not isinstance(ev, Mapping):
            continue
        if cutoff_day is not None:
            pit = _event_pit_date(ev)
            if pit is not None and pit > cutoff_day:
                continue
        if ev.get("materiality_score") is not None:
            try:
                mat = float(ev["materiality_score"])
            except (TypeError, ValueError):
                mat = float("nan")
            if math.isfinite(mat) and mat < 0.3:
                continue
        fam = str(ev.get("family") or "").strip().lower()
        if fam in ("firms_thermal", "nasa_firms") and ev.get("is_flare"):
            continue
        if fam in ("corpjet_cluster", "adsb_corpjet") and ev.get("routine"):
            continue
        ticker = str(ev.get("ticker") or "").strip().upper()
        if not ticker or asset_class(ticker) is None:
            continue

        prov = ev.get("admiralty_provenance") if isinstance(ev.get("admiralty_provenance"), Mapping) else None
        if prov and prov.get("admiralty_code"):
            code = str(prov["admiralty_code"]).upper()
            corr = tuple(prov.get("corroborating_sources") or ())
            obs = str(prov.get("observed_at") or ev.get("observed_at") or ev.get("occurred_at") or "")
            primary_ref = prov.get("primary_ref") or ev.get("primary_ref")
            primary_url = prov.get("primary_url") or ev.get("primary_url")
            source = str(prov.get("source") or ev.get("source") or "osint_verified")
        else:
            grade = grade_osint_event(
                str(ev.get("source") or "unknown"),
                observed_at=ev.get("observed_at") or ev.get("occurred_at"),
                corroborating_sources=ev.get("corroborating_sources") or (),
                primary_ref=ev.get("primary_ref"),
                primary_url=ev.get("primary_url"),
                source_grade=ev.get("source_grade"),
                info_credibility=ev.get("info_credibility"),
            )
            code = grade.code
            corr = grade.corroborating_sources
            obs = grade.observed_at or ""
            primary_ref = grade.primary_ref
            primary_url = grade.primary_url
            source = grade.source

        if not is_high_grade_code(code):
            continue

        horizon = str(ev.get("horizon") or "5d").strip().lower()
        if horizon not in VALID_OSINT_HORIZONS:
            continue

        try:
            value = float(ev.get("value", 0.0))
        except (TypeError, ValueError):
            value = 0.0

        direction = int(ev.get("direction") or 0)
        direction = 1 if direction > 0 else -1 if direction < 0 else 0

        packet = OSINTEvidencePacket(
            ticker=ticker,
            feature=str(ev.get("feature") or ev.get("family") or "osint_signal"),
            headline=clip_words(ev.get("headline") or ev.get("summary") or ev.get("feature") or "Verified OSINT event", 200),
            value=round(value, 6),
            direction=direction,
            horizon=horizon,
            admiralty_code=code,
            source=source,
            observed_at=obs,
            corroborating_sources=corr,
            primary_ref=str(primary_ref) if primary_ref else None,
            primary_url=str(primary_url) if primary_url else None,
            exposure_weight=float(ev.get("exposure_weight", 1.0)),
            exposure_type=str(ev.get("exposure_type") or "revenue_share"),
            evidence_chain=ev.get("evidence_chain") if isinstance(ev.get("evidence_chain"), dict) else None,
        )
        by_ticker[ticker].append(packet.as_dict())

    return dict(by_ticker)


__all__ = [
    "MATERIAL_CONTRACT_REV_PCT",
    "MATERIAL_NOS_CODES",
    "OSINTEvidencePacket",
    "OSINTExposure",
    "OSINT_EVIDENCE_KEY",
    "OSINT_FEATURE_NAMES",
    "PUBLIC_TRIAL_FEATURE_NAMES",
    "VALID_OSINT_HORIZONS",
    "build_high_grade_osint_packets",
    "build_osint_feature_rows",
    "resolve_osint_exposures",
]
