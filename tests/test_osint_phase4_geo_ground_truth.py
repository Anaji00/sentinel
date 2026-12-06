"""
tests/test_osint_phase4_geo_ground_truth.py

Unit tests for Phase 4 of the SENTINEL OSINT overhaul:
  1. NASA FIRMS 90-day baseline flare-filtering (suppresses routine flaring,
     fires verified B2 alerts on true outages/strikes).
  2. Spatial industrial-infrastructure registry (`infra_assets.py`) matching
     to operator tickers, commodities, and verified OSINT exposures.
  3. Structured conflict & natural hazard normalization (`ACLED`, `UCDP`,
     `USGS` M >= 5.0 near fabs/ports/mines).
  4. GDELT outlet domain-diversity deduplication (>= 3 distinct domains,
     strictly D4 / non-ground-truth).
  5. Cross-modal Tip-and-Cue escalation (GDELT alone caps at WATCH/ALERT;
     physical corroboration promotes to ELEVATED) & Multi-Modal Country
     Intelligence Index scoring + Redis persistence + AnalystAgent context.
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.agents.analyst_agent import AnalystAgent
from shared.utils import gpr
from shared.utils.country_risk import (
    COUNTRY_RISK_KEY,
    compute_country_risk_index,
    evaluate_tip_and_cue,
    persist_country_risk,
)
from shared.utils.geo_ground_truth import (
    FirmsBaselineTracker,
    FirmsDetection,
    GdeltVelocityDetector,
    normalize_acled_event,
    normalize_ucdp_event,
    normalize_usgs_quake,
    parse_firms_csv,
)
from shared.utils.infra_assets import SpatialAssetIndex


# ── 1. NASA FIRMS BASELINE FLARE-FILTERING ───────────────────────────────────


def test_firms_baseline_filters_routine_flaring_and_flags_true_outage_strike():
    idx = SpatialAssetIndex()
    tracker = FirmsBaselineTracker(index=idx)

    # Seed 30-day routine refinery flaring at Abqaiq (~18 MW, 2 detections/day)
    tracker.seed_site_baseline(
        "refinery:abqaiq",
        daily_frps=[17.5, 18.2, 19.0, 16.8, 18.5, 17.9, 18.1, 19.2, 17.4, 18.0] * 3,
        daily_counts=[2, 2, 2, 1, 2, 2, 2, 3, 2, 2] * 3,
    )

    # Normal routine flare day (19.5 MW, 2 detections) -> MUST be suppressed
    normal_csv = (
        "latitude,longitude,frp,confidence,satellite,acq_date,acq_time\n"
        "25.9372,49.6808,10.0,nominal,N20,2026-12-01,0130\n"
        "25.9400,49.6820,9.5,nominal,N20,2026-12-01,0130\n"
    )
    normal_alerts = tracker.evaluate_detections(parse_firms_csv(normal_csv))
    assert normal_alerts == []

    # True refinery strike / major fire (210 MW across 6 detections) -> MUST alert!
    strike_dets = [
        FirmsDetection(lat=25.9372, lon=49.6808, frp=35.0, confidence="high", satellite="N20", acquired_at="2026-12-02T01:30:00+00:00")
        for _ in range(6)
    ]
    strike_alerts = tracker.evaluate_detections(strike_dets)
    assert len(strike_alerts) == 1
    ev = strike_alerts[0]
    assert ev.source == "nasa_firms"
    assert ev.reliability_grade == "B2"
    assert ev.is_ground_truth is True
    assert ev.iso3 == "SAU"
    assert "XOM" in ev.impacted_tickers
    assert "BZ=F" in ev.impacted_commodities
    assert ev.metadata["is_flare"] is False
    assert ev.metadata["frp_z"] >= 2.5


# ── 2. SPATIAL INFRASTRUCTURE-TO-TICKER MATCHING & USGS/ACLED/UCDP ───────────


def test_spatial_asset_index_and_usgs_acled_ucdp_normalization():
    idx = SpatialAssetIndex()
    assert len(idx.assets) >= 25

    # Earthquake M6.2 near TSMC Hsinchu Fab (24.77, 121.01) -> resolves to TSM/NVDA/AAPL
    quake = normalize_usgs_quake(
        {
            "id": "us7000abcd",
            "properties": {"mag": 6.2, "time": 1764600000000, "place": "Hsinchu, Taiwan", "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000abcd"},
            "geometry": {"coordinates": [121.05, 24.80, 12.0]},
        },
        index=idx,
    )
    assert quake is not None
    assert quake.source == "usgs"
    assert quake.reliability_grade == "B2"
    assert "TSM" in quake.impacted_tickers
    assert "NVDA" in quake.impacted_tickers
    assert "fab:tsmc_hsinchu" in quake.asset_ids

    # Small quake M4.1 -> ignored (< 5.0)
    small_quake = normalize_usgs_quake(
        {"properties": {"mag": 4.1, "time": 1764600000000}, "geometry": {"coordinates": [121.05, 24.80, 10.0]}},
        index=idx,
    )
    assert small_quake is None

    # Remote mid-Pacific M5.8 quake far from mapped infrastructure -> ignored when require_infra_proximity=True
    ocean_quake = normalize_usgs_quake(
        {"properties": {"mag": 5.8, "time": 1764600000000}, "geometry": {"coordinates": [-150.0, -35.0, 10.0]}},
        index=idx,
    )
    assert ocean_quake is None

    # ACLED strike near Strait of Hormuz & UCDP historical event
    acled = normalize_acled_event(
        {"event_id_cnty": "IRN101", "event_date": "2026-12-01", "latitude": 26.55, "longitude": 56.25, "iso3": "IRN", "fatalities": 5, "event_type": "Explosions/Remote violence"},
        index=idx,
    )
    assert acled.source == "acled" and acled.reliability_grade == "B2"
    assert "BZ=F" in acled.impacted_commodities

    ucdp = normalize_ucdp_event(
        {"id": "UCDP-1", "date_start": "2026-11-15", "latitude": 12.6, "longitude": 43.3, "iso3": "YEM", "best": 8},
        index=idx,
    )
    assert ucdp.source == "ucdp" and ucdp.reliability_grade == "A2"
    assert "chokepoint:bab_el_mandeb" in ucdp.asset_ids


# ── 3. GDELT DOMAIN-DIVERSITY DEDUPLICATION ──────────────────────────────────


def test_gdelt_velocity_requires_domain_diversity_and_is_never_ground_truth():
    det = GdeltVelocityDetector(min_domains=3, min_velocity_ratio=2.0)

    # 30 syndicated articles from only 2 domains -> MUST NOT fire
    syndicated = [{"url": f"https://mirror1.example.com/a{i}"} for i in range(20)] + [
        {"url": f"https://www.mirror2.example.com/b{i}"} for i in range(10)
    ]
    assert det.detect_spike(topic="hormuz_closure", iso3="IRN", articles=syndicated, baseline_daily_articles=5.0) is None

    # 20 articles across 4 distinct domains (>= 2x baseline of 5) -> fires D4 velocity spike
    diverse = [
        {"url": f"https://reuters.com/s{i}"} for i in range(5)
    ] + [
        {"url": f"https://bloomberg.com/s{i}"} for i in range(5)
    ] + [
        {"url": f"https://ft.com/s{i}"} for i in range(5)
    ] + [
        {"url": f"https://apnews.com/s{i}"} for i in range(5)
    ]
    spike = det.detect_spike(topic="hormuz_closure", iso3="IRN", articles=diverse, baseline_daily_articles=5.0)
    assert spike is not None
    assert spike.reliability_grade == "D4"
    assert spike.is_ground_truth is False
    assert len(spike.distinct_domains) == 4


# ── 4. CROSS-MODAL TIP-AND-CUE ESCALATION & COUNTRY RISK INDEX ───────────────


def test_tip_and_cue_caps_gdelt_alone_and_promotes_with_physical_corroboration():
    # Uncorroborated GDELT 2.4x -> WATCH; 5.0x -> ALERT; NEVER ELEVATED!
    watch = evaluate_tip_and_cue(entity_or_region="IRN", gdelt_velocity_ratio=2.4, gdelt_distinct_domains=5)
    assert watch.status == "WATCH" and not watch.corroborated

    alert = evaluate_tip_and_cue(entity_or_region="IRN", gdelt_velocity_ratio=5.0, gdelt_distinct_domains=8)
    assert alert.status == "ALERT" and not alert.corroborated

    # Corroborated by physical/structured feed (PortWatch + NASA FIRMS) -> ELEVATED!
    elev = evaluate_tip_and_cue(
        entity_or_region="IRN",
        gdelt_velocity_ratio=5.0,
        gdelt_distinct_domains=8,
        corroborating_sources=["portwatch", "nasa_firms"],
    )
    assert elev.status == "ELEVATED" and elev.corroborated is True
    assert set(elev.corroborating_feeds) == {"nasa_firms", "portwatch"}


def test_country_risk_index_scoring_redis_persistence_and_analyst_context():
    # Pure GDELT media storm with zero physical feeds -> capped at ALERT
    media_only = compute_country_risk_index(
        key="TWN",
        name="Taiwan",
        gdelt_velocity_ratio=4.5,
        gdelt_distinct_domains=7,
    )
    assert media_only.tier == "ALERT"
    assert media_only.active_corroborating_feeds == ()

    # Corroborated multi-modal crisis -> ELEVATED / CRITICAL
    crisis = compute_country_risk_index(
        key="IRN",
        name="Iran / Hormuz",
        kind="chokepoint",
        conflict_fatalities_30d=45,
        conflict_events_30d=25,
        maritime_zscore=-3.2,
        aviation_surge_zscore=3.1,
        infra_thermal_max_z=4.2,
        sanctions_actions_30d=6,
        prediction_market_prob_jump=0.22,
        gdelt_velocity_ratio=4.0,
        gdelt_distinct_domains=9,
    )
    assert crisis.tier in ("ELEVATED", "CRITICAL")
    assert crisis.composite_score >= 60.0
    assert {"acled", "portwatch", "adsb_military_surge", "nasa_firms", "prediction_market"} <= set(crisis.active_corroborating_feeds)

    # Persist to Redis and confirm GPR multimodal summary + AnalystAgent._context integration
    class _FakeRaw:
        def __init__(self) -> None:
            self.kv = {}

        async def set(self, k, v, ex=None):
            self.kv[k] = v

        async def get(self, k):
            return self.kv.get(k)

        async def hgetall(self, k):
            return {}

    raw = _FakeRaw()
    asyncio.run(persist_country_risk(raw, [media_only, crisis]))
    snap = json.loads(raw.kv[COUNTRY_RISK_KEY])
    assert snap["elevated_count"] == 1

    mm = gpr.multimodal_gpr_summary({"elevated": False}, snap["items"])
    assert mm["elevated"] is True
    assert mm["max_country_score"] == crisis.composite_score

    analyst = object.__new__(AnalystAgent)
    ctx_lines = asyncio.run(analyst._context(raw))
    assert any("Country Intelligence Index elevated" in line and "Iran / Hormuz" in line for line in ctx_lines)
