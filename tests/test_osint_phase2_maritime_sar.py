"""
tests/test_osint_phase2_maritime_sar.py

Phase 2 Maritime OSINT verification:
  1. Kinematic AIS spoofing (impossible speed, turn rate, overland, GNSS circle
     spoofing rings, identity cloning) + IMO-keyed VesselStateTracker.
  2. Ship-to-Ship (STS) transfer detection (<500 m, <3 kts, >=2 h outside anchorages)
     and AIS-off gap (>=6 h) + draft-change (>=0.5 m) detection.
  3. Verified SAR-to-AIS Hungarian matching with time interpolation & azimuth shift,
     repeat-pass fixed-structure suppression (100 m), AIS reception-coverage gate
     (>=3 vessels/7d & >=50% hourly traffic), and high/possible confidence tiers.
  4. Global Fishing Watch v3/v5 distance-from-port filter & infrastructure mask.
  5. IMF PortWatch 30-day rolling transit-volume Z-scores & queue-wait anomalies
     formatted for oil_flow.py and OilRoutes.tsx.
"""
from __future__ import annotations

import importlib.util
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

from shared.utils import chokepoints as cp
from shared.utils import maritime_osint as mo
from shared.utils import oil_flow as of
from shared.utils.altdata_portwatch import PortDay

_SAR_FUSION_PATH = Path(__file__).resolve().parents[1] / "services" / "collector-sar" / "sar_fusion.py"
_spec = importlib.util.spec_from_file_location("sar_fusion_phase2", _SAR_FUSION_PATH)
sf = importlib.util.module_from_spec(_spec)
sys.modules["sar_fusion_phase2"] = sf
_spec.loader.exec_module(sf)


# ── 1. Kinematic AIS Spoofing & IMO-Keyed State ──────────────────────────────

def test_imo_keying_survives_flag_hopping_and_name_changes() -> None:
    assert mo.vessel_state_key(imo="IMO 9074729", mmsi="311000123") == "IMO9074729"
    assert mo.vessel_state_key(imo=None, mmsi="311000123") == "MMSI:311000123"

    tracker = mo.VesselStateTracker()
    r1 = tracker.ingest_fix(mo.AisFix("tmp", "311000123", 25.0, 56.0, 1_700_000_000, sog_kts=12.0, imo="9074729", flag="PA", name="OCEAN STAR"))
    r2 = tracker.ingest_fix(mo.AisFix("tmp", "636000999", 25.02, 56.02, 1_700_000_600, sog_kts=12.0, imo="9074729", flag="GA", name="SHADOW ONE"))
    assert r1["vessel_key"] == "IMO9074729" and r2["vessel_key"] == "IMO9074729"
    assert r2["flag_hopped"] is True and r2["name_changed"] is True


def test_kinematic_spoof_speed_turn_overland_and_identity_cloning() -> None:
    t0 = 1_700_000_000.0
    # Impossible tanker speed: ~35 nm in 30 min -> 70 kts (> 1.5 * 20 kts = 30 kts)
    f1 = mo.AisFix("IMO9074729", "311000123", 26.0, 56.0, t0, sog_kts=12.0, cog_deg=90.0, vessel_class="tanker")
    f2 = mo.AisFix("IMO9074729", "311000123", 26.0, 56.65, t0 + 1800, sog_kts=12.0, cog_deg=90.0, vessel_class="tanker")
    alerts = mo.check_kinematic_spoof(f1, f2)
    assert any(a.kind == "impossible_speed" for a in alerts)

    # Impossible turn rate: 120 deg in 10 s (12 deg/s > 3 deg/s for tanker at 10 kts)
    f3 = mo.AisFix("IMO9074729", "311000123", 26.0, 56.0, t0, sog_kts=10.0, cog_deg=10.0, vessel_class="tanker")
    f4 = mo.AisFix("IMO9074729", "311000123", 26.0005, 56.0005, t0 + 10, sog_kts=10.0, cog_deg=130.0, vessel_class="tanker")
    assert any(a.kind == "impossible_turn" for a in mo.check_kinematic_spoof(f3, f4))

    # Overland coordinate (interior Iranian plateau)
    land_fix = mo.AisFix("IMO9074729", "311000123", 32.5, 54.0, t0, vessel_class="tanker")
    assert any(a.kind == "overland" for a in mo.check_kinematic_spoof(None, land_fix))

    # Identity cloning: same MMSI 80 km apart in 2 minutes
    c1 = mo.AisFix("MMSI:273000111", "273000111", 43.0, 35.0, t0, vessel_class="cargo")
    c2 = mo.AisFix("MMSI:273000111", "273000111", 43.75, 35.0, t0 + 120, vessel_class="cargo")
    assert any(a.kind == "identity_cloning" for a in mo.check_kinematic_spoof(c1, c2))


def test_gnss_circle_spoofing_ring_detection() -> None:
    # Synthesize 8 fixes on a 1,500 m radius ring in the Black Sea at constant angular speed
    lat0, lon0 = 44.20, 37.20
    cos_lat = math.cos(math.radians(lat0))
    radius_m = 1500.0
    ring = []
    for i in range(8):
        theta = i * (math.pi / 6.0)  # 30 deg steps -> 210 deg total sweep
        lat = lat0 + (radius_m * math.sin(theta)) / 110_540.0
        lon = lon0 + (radius_m * math.cos(theta)) / (111_320.0 * cos_lat)
        ring.append(mo.AisFix("IMO9321483", "273000222", lat, lon, 1_700_000_000.0 + i * 120.0, sog_kts=10.0))
    hit = mo.detect_circle_spoofing(ring)
    assert hit is not None and hit.kind == "circle_spoof"
    assert 1400.0 <= hit.evidence["radius_m"] <= 1600.0

    # Straight-line sailing must NOT trigger circle spoof
    straight = [
        mo.AisFix("IMO9321483", "273000222", 44.20 + i * 0.01, 37.20 + i * 0.01, 1_700_000_000.0 + i * 300.0, sog_kts=12.0)
        for i in range(8)
    ]
    assert mo.detect_circle_spoofing(straight) is None


# ── 2. STS Pairing & Dark-Gap Draft Change ───────────────────────────────────

def test_sts_transfer_outside_vs_inside_anchorage() -> None:
    t0 = 1_700_000_000.0
    # Open-sea Laconian Gulf (outside recognized anchorages): 2 tankers ~150 m apart at 0.5 kts for 2.5 hours
    track_a = [mo.AisFix("IMO9000001", "111111111", 36.5500, 22.8000, t0 + i * 1800, sog_kts=0.5, vessel_class="tanker") for i in range(6)]
    track_b = [mo.AisFix("IMO9000002", "222222222", 36.5512, 22.8000, t0 + i * 1800, sog_kts=0.4, vessel_class="tanker") for i in range(6)]
    events = mo.detect_sts_pairs({"IMO9000001": track_a, "IMO9000002": track_b})
    assert len(events) == 1
    assert events[0].duration_hours == 2.5 and events[0].min_separation_m < 200.0

    # Same geometry INSIDE Singapore Anchorages -> must be suppressed (zero false positives)
    sg_a = [mo.AisFix("IMO9000001", "111111111", 1.2400, 103.8500, t0 + i * 1800, sog_kts=0.2, vessel_class="tanker") for i in range(6)]
    sg_b = [mo.AisFix("IMO9000002", "222222222", 1.2410, 103.8500, t0 + i * 1800, sog_kts=0.2, vessel_class="tanker") for i in range(6)]
    assert mo.detect_sts_pairs({"IMO9000001": sg_a, "IMO9000002": sg_b}) == []


def test_ais_off_gap_with_draft_change() -> None:
    t0 = 1_700_000_000.0
    before = mo.AisFix("IMO9074729", "311000123", 36.55, 22.80, t0, draft_m=9.2, vessel_class="tanker")
    after = mo.AisFix("IMO9074729", "311000123", 36.60, 22.85, t0 + 8 * 3600, draft_m=14.6, vessel_class="tanker")
    ev = mo.detect_ais_gap_with_draft_change(before, after, ais_covered_waters=True)
    assert ev is not None and ev.gap_hours == 8.0 and ev.draft_delta_m == 5.4 and ev.likely_action == "loaded"
    # Outside AIS-covered waters -> suppressed
    assert mo.detect_ais_gap_with_draft_change(before, after, ais_covered_waters=False) is None


# ── 3. Verified SAR-to-AIS Dark-Vessel Fusion ────────────────────────────────

def test_sar_fusion_hungarian_fixed_structure_and_ais_coverage_gate() -> None:
    scene_ts = 1_700_001_000.0
    # Vessel 1 moving north: interpolates exactly to (55.000, 18.000) at scene_ts
    ais_tracks = {
        "IMO9111111": [
            sf.AisTrackPoint("IMO9111111", 54.990, 18.000, scene_ts - 300, sog_kts=12.0, cog_deg=0.0),
            sf.AisTrackPoint("IMO9111111", 55.010, 18.000, scene_ts + 300, sog_kts=12.0, cog_deg=0.0),
        ],
    }

    # Repeat-pass mask: offshore wind turbine at (55.100, 18.100) returned on 4 of 4 prior passes
    mask = sf.FixedStructureMask()
    for _ in range(4):
        mask.record_pass([(55.1000, 18.1000)])

    detections = [
        # 1. Legitimate AIS-matched vessel (120 m offset -> matched inside stretched gate)
        sf.SarDetection("det-matched", 55.0010, 18.0000, scene_ts, estimated_length_m=180.0, radar_score=0.85, cell_id="c1"),
        # 2. Fixed offshore wind turbine (35 m from repeat-pass return -> masked!)
        sf.SarDetection("det-turbine", 55.1002, 18.1002, scene_ts, estimated_length_m=95.0, radar_score=0.90, cell_id="c1"),
        # 3. Small fishing boat (< 50 m -> suppressed)
        sf.SarDetection("det-small", 55.2000, 18.2000, scene_ts, estimated_length_m=28.0, radar_score=0.80, cell_id="c1"),
        # 4. Unmatched large hull in AIS DEAD ZONE (only 1 vessel/7d, 20% ratio -> suppressed!)
        sf.SarDetection("det-deadzone", 55.3000, 18.3000, scene_ts, estimated_length_m=220.0, radar_score=0.88, cell_id="c_dead"),
        # 5. TRUE HIGH-TIER DARK TANKER (210 m, score 0.78, covered cell)
        sf.SarDetection("det-dark-high", 55.4000, 18.4000, scene_ts, estimated_length_m=210.0, radar_score=0.78, cell_id="c1"),
        # 6. POSSIBLE-TIER DARK VESSEL (85 m, score 0.52, covered cell)
        sf.SarDetection("det-dark-possible", 55.5000, 18.5000, scene_ts, estimated_length_m=85.0, radar_score=0.52, cell_id="c1"),
    ]
    coverage = {
        "c1": sf.CellCoverage(vessels_7d=12, current_hourly_vessels=8.0, normal_hourly_vessels=10.0),
        "c_dead": sf.CellCoverage(vessels_7d=1, current_hourly_vessels=1.0, normal_hourly_vessels=10.0),
    }

    result = sf.fuse_sar_detections(detections, ais_tracks, structure_mask=mask, coverage_by_cell=coverage)
    assert "det-matched" in result["matched"]
    assert result["suppressed"] == {
        "ais_matched": 1,
        "fixed_structure": 1,
        "too_small": 1,
        "low_ais_coverage": 1,
        "low_radar_score": 0,
    }
    assert [c.detection_id for c in result["high_tier"]] == ["det-dark-high"]
    assert [c.detection_id for c in result["possible_tier"]] == ["det-dark-possible"]
    hi = result["high_tier"][0]
    assert hi.cell_coverage_ratio == 0.8 and hi.nearest_ais_dist_m is not None and hi.repeat_pass_count == 0


# ── 4. GFW v5 Distance Filter & Infrastructure Mask ──────────────────────────

def test_gfw_distance_from_port_and_infrastructure_mask() -> None:
    assert mo.filter_gfw_event_distance({"distances": {"startDistanceFromPortKm": 3.5}}) is False
    assert mo.filter_gfw_event_distance({"distances": {"startDistanceFromPortKm": 24.0}}) is True
    pts = mo.parse_gfw_infrastructure_mask({
        "features": [{"geometry": {"coordinates": [2.5, 56.5]}, "properties": {"label": "oil_platform"}}]
    })
    assert pts == [(56.5, 2.5, "oil_platform")]


# ── 5. IMF PortWatch 30-Day Chokepoint Z-Scores & OilRoutes Rows ─────────────

def test_portwatch_chokepoint_30d_zscore_and_oil_routes_adapter() -> None:
    start = date(2026, 11, 1)
    days = []
    for i in range(30):
        d = start + timedelta(days=i)
        # Normal Hormuz traffic oscillating 95..105 ships/day
        vol = 100 + (i % 5 - 2) * 2
        days.append(PortDay(entity_id="chokepoint6", kind="chokepoint", name="Strait of Hormuz", obs_date=d, n_total=vol, n_tanker=50, capacity=vol * 50_000))
    # Day 31: sudden blockade drop to 35 ships/day -> deep negative Z-score
    days.append(PortDay(entity_id="chokepoint6", kind="chokepoint", name="Strait of Hormuz", obs_date=start + timedelta(days=30), n_total=35, n_tanker=15, capacity=35 * 90_000))

    anomalies = cp.assess_portwatch_chokepoints(days)
    assert len(anomalies) == 1
    a = anomalies[0]
    assert a.chokepoint == "strait_of_hormuz" and a.direction == "quieter_than_usual"
    assert a.transit_z_30d is not None and a.transit_z_30d < -10.0
    assert a.history_days == 30

    oil_rows = of.portwatch_oil_route_rows(anomalies)
    assert any(r["site"] == "strait_of_hormuz" and r["metric"] == "portwatch_transits_30d" and r["z"] < -10.0 for r in oil_rows)
