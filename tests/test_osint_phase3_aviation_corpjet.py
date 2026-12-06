"""
tests/test_osint_phase3_aviation_corpjet.py

Unit tests for Phase 3 of the SENTINEL OSINT overhaul:
  1. `plane-alert-db` CSV classification (mil/gov/civ/pia), cache persistence,
     and FAA `MASTER.txt` + bank-trust/LLC ticker resolution.
  2. Holding/orbit/aerial-refueling math (>= 540 deg, <= 25 km, >= 20 min).
  3. Regional military airlift & tanker surge Z-scores vs 30-day diurnal baseline.
  4. Commercial airspace diversion / corridor emptying & airline fuel impact.
  5. Corporate-jet M&A / activist / HQ convergence & multi-bidder clustering
     plus point-in-time `osint_corpjet_cluster_21d` feature generation.
"""
from __future__ import annotations

import math
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils.airlines import estimate_airspace_disruption_impact
from shared.utils.aviation_behavior import (
    AirspaceDiversionDetector,
    OrbitTracker,
    TheaterSurgeDetector,
)
from shared.utils.aviation_registry import (
    AviationRegistry,
    parse_faa_master_csv,
    parse_plane_alert_csv,
)
from shared.utils.corpjet_osint import (
    CorporateJetTracker,
    JetArrivalEvent,
    corpjet_feature_rows,
)


# ── 1. PLANE-ALERT-DB & FAA MASTER.TXT RESOLUTION ────────────────────────────


def test_plane_alert_csv_classification_and_cache_roundtrip(tmp_path):
    mil_csv = (
        "$ICAO,$Registration,$Operator,$Type,$ICAO Type,$CMPG,$Tag 1,$Tag 2,$Tag 3,$Category,$Link\n"
        "AE1122,59-1460,USAF,Boeing KC-135R,K35R,Mil,Tanker,USAF,,Military,\n"
        "AE2233,08-8190,USAF,Boeing C-17A Globemaster III,C17,Mil,Airlift,,,Military,\n"
    )
    pia_csv = (
        "$ICAO,$Registration,$Operator,$Type,$ICAO Type,$CMPG,$Tag 1,$Tag 2,$Tag 3,$Category,$Link\n"
        "A88111,PIA-99,FAA PIA,Gulfstream G650,G650,PIA,Privacy,,,PIA,\n"
    )
    mil_recs = parse_plane_alert_csv(mil_csv, "military")
    pia_recs = parse_plane_alert_csv(pia_csv, "pia_privacy")

    cache_file = tmp_path / "plane_alert_cache.json"
    reg = AviationRegistry(plane_alerts={**mil_recs, **pia_recs}, cache_path=cache_file)
    reg.save_cache()

    reg2 = AviationRegistry(cache_path=cache_file)
    assert reg2.load_cache() is True

    tanker = reg2.classify("ae1122")
    assert tanker.is_military is True
    assert tanker.is_tanker_or_isr is True
    assert tanker.role == "tanker"

    airlift = reg2.classify("ae2233")
    assert airlift.is_military is True
    assert airlift.is_airlift is True
    assert airlift.role == "airlift"

    pia = reg2.classify("a88111")
    assert pia.is_pia is True
    assert pia.category == "pia_privacy"


def test_faa_master_resolves_direct_and_trust_overrides_but_refuses_unknown_trustees():
    faa_csv = (
        "N-NUMBER,NAME,MODE S CODE HEX\n"
        "100XM,EXXON MOBIL CORP,A10001\n"
        "628TS,FALCON LANDING LLC,A835AF\n"
        "999UT,BANK OF UTAH TRUSTEE,A99999\n"
        "777NV,TVPX AIRCRAFT SOLUTIONS TRUSTEE FBO NVIDIA,A77777\n"
    )
    mapped = parse_faa_master_csv(faa_csv)
    assert mapped["a10001"].ticker == "XOM"
    assert mapped["a10001"].owner_confidence >= 0.90
    assert mapped["a835af"].ticker == "TSLA"
    assert mapped["a77777"].ticker == "NVDA"
    # Generic unmapped bank trustee MUST NOT guess a ticker
    assert "a99999" not in mapped


# ── 2. ORBIT / LOITERING MATH ────────────────────────────────────────────────


def test_orbit_tracker_detects_military_tanker_orbit_and_ignores_commercial_and_straight_flight():
    reg = AviationRegistry()
    tanker_cls = reg.classify("ae0101")  # USAF KC-135R from fallback
    commercial_cls = reg.classify("a11111", callsign="DAL1234")

    tracker = OrbitTracker()
    base_ts = 1_765_000_000.0
    center_lat, center_lon = 26.2, 56.5  # Middle East / Hormuz

    # Simulate 25-minute circular racetrack (~10 km radius, ~720 deg cumulative turn)
    orbit_hits = []
    for step in range(13):  # 13 steps x 120s = 24 minutes
        angle_rad = math.radians(step * 60.0)  # 12 * 60 = 720 deg cumulative turn
        lat = center_lat + (10.0 / 111.0) * math.cos(angle_rad)
        lon = center_lon + (10.0 / (111.0 * math.cos(math.radians(center_lat)))) * math.sin(angle_rad)
        heading = (step * 60.0 + 90.0) % 360.0
        hit = tracker.observe(
            icao24="ae0101",
            callsign="LAGR21",
            classification=tanker_cls,
            lat=lat,
            lon=lon,
            heading_deg=heading,
            ts=base_ts + step * 120.0,
        )
        if hit is not None:
            orbit_hits.append(hit)

        # Identical trajectory for a commercial airliner MUST NOT trigger ISR/tanker orbit
        comm_hit = tracker.observe(
            icao24="a11111",
            callsign="DAL1234",
            classification=commercial_cls,
            lat=lat,
            lon=lon,
            heading_deg=heading,
            ts=base_ts + step * 120.0,
        )
        assert comm_hit is None

    # Fires exactly once due to cooldown (state transition, no fix spam)
    assert len(orbit_hits) == 1
    assert orbit_hits[0].cumulative_turn_deg >= 540.0
    assert orbit_hits[0].bounding_radius_km <= 25.0
    assert orbit_hits[0].duration_sec >= 1200.0
    assert orbit_hits[0].theater == "Middle East"


# ── 3. THEATER MILITARY SURGE Z-SCORES ───────────────────────────────────────


def test_theater_surge_detector_computes_diurnal_zscore_and_emits_single_alert():
    reg = AviationRegistry()
    det = TheaterSurgeDetector(bucket_hours=4)
    ts = datetime(2026, 12, 1, 14, 0, tzinfo=timezone.utc).timestamp()
    bucket = det.bucket_for(ts)

    # Seed 14-day baseline for Middle East in this diurnal bucket: ~2 aircraft/day
    det.seed_baseline("Middle East", bucket, [2, 2, 3, 1, 2, 2, 3, 2, 1, 2, 2, 3, 2, 2])

    tanker_cls = reg.classify("ae0101")
    isr_cls = reg.classify("ae0412")
    airlift_cls = reg.classify("ae1234")

    # Surge of 7 military aircraft in Middle East -> Z >> 2.0 -> single structured alert
    sweep = [
        (26.0, 56.0, tanker_cls),
        (26.2, 56.1, tanker_cls),
        (26.5, 55.8, isr_cls),
        (27.0, 54.0, airlift_cls),
        (27.2, 53.5, airlift_cls),
        (27.5, 52.0, airlift_cls),
        (25.8, 56.4, tanker_cls),
    ]
    alerts = det.evaluate_sweep(sweep, ts=ts)
    assert len(alerts) == 1
    assert alerts[0].theater == "Middle East"
    assert alerts[0].observed_count == 7
    assert alerts[0].tanker_count == 3
    assert alerts[0].airlift_count == 3
    assert alerts[0].isr_count == 1
    assert alerts[0].z_score >= 2.0


# ── 4. AIRSPACE DIVERSION & AIRLINE FUEL IMPACT ──────────────────────────────


def test_airspace_diversion_and_airline_fuel_impact():
    poly = {
        "Strait of Hormuz": [[56.0, 24.0], [60.0, 24.0], [60.0, 27.0], [56.0, 27.0], [56.0, 24.0]]
    }
    det = AirspaceDiversionDetector(polygons=poly)
    det.seed_corridor_baseline("Strait of Hormuz", [20, 22, 19, 21, 20])

    ts = datetime(2026, 12, 1, 15, 0, tzinfo=timezone.utc).timestamp()
    # Sudden corridor emptying: only 2 commercial flights inside polygon (~90% drop)
    div = det.evaluate_corridor(
        "Strait of Hormuz",
        [
            {"latitude": 25.5, "longitude": 57.5, "callsign": "DAL101"},
            {"latitude": 25.6, "longitude": 57.6, "callsign": "FDX500"},
        ],
        ts=ts,
        estimated_detour_nm=320.0,
    )
    assert div is not None
    assert div.anomaly_kind == "corridor_emptying"
    assert div.drop_ratio >= 0.85
    tickers = {i["ticker"] for i in div.airline_impacts}
    assert {"DAL", "FDX"} <= tickers
    assert all(i["estimated_daily_cost_delta_usd"] > 0 for i in div.airline_impacts)

    direct = estimate_airspace_disruption_impact(corridor_name="Red Sea", detour_nm=250.0, affected_tickers=["UAL"])
    assert direct[0]["extra_fuel_gallons_per_flight"] > 1000.0


# ── 5. CORPORATE-JET M&A, ACTIVIST & HQ CONVERGENCE ──────────────────────────


def test_corpjet_filters_routine_destinations_and_flags_hq_and_multibidder_clusters():
    tracker = CorporateJetTracker()
    base = datetime(2026, 11, 20, 14, 0, tzinfo=timezone.utc)

    # Seed 3 prior visits by XOM to KHOU/KIND so KIND is routine for XOM (>= 3 visits in 180d)
    for k in range(3):
        tracker.record_historical_visit(
            JetArrivalEvent(
                icao24="a10001",
                tail="N100XM",
                owner_ticker="XOM",
                owner_confidence=0.95,
                airport_icao="KIND",
                arrived_at=base - timedelta(days=30 * (k + 1)),
                lat=39.7173,
                lon=-86.2944,
                altitude_ft=600.0,
                speed_kts=30.0,
            )
        )

    # Landing at routine KIND -> MUST be suppressed
    routine_hits = tracker.observe_fix(
        icao24="a10001",
        tail="N100XM",
        owner_ticker="XOM",
        owner_confidence=0.95,
        lat=39.7173,
        lon=-86.2944,
        altitude_m=200.0,
        velocity_ms=15.0,
        timestamp=base,
    )
    assert routine_hits == []

    # Airborne again, visits Omaha financial hub (KOMA), then makes 2 non-routine visits to KMAF (near FANG/PXD HQ)
    tracker.observe_fix(icao24="a10001", tail="N100XM", owner_ticker="XOM", owner_confidence=0.95, lat=40.0, lon=-95.0, altitude_m=11000.0, velocity_ms=230.0, timestamp=base + timedelta(hours=2))
    tracker.observe_fix(icao24="a10001", tail="N100XM", owner_ticker="XOM", owner_confidence=0.95, lat=41.3032, lon=-95.8941, altitude_m=150.0, velocity_ms=10.0, timestamp=base + timedelta(hours=4))

    # Visit 1 to KMAF (Midland small regional airport near FANG/PXD)
    tracker.observe_fix(icao24="a10001", tail="N100XM", owner_ticker="XOM", owner_confidence=0.95, lat=35.0, lon=-99.0, altitude_m=11000.0, velocity_ms=230.0, timestamp=base + timedelta(days=1))
    v1 = tracker.observe_fix(icao24="a10001", tail="N100XM", owner_ticker="XOM", owner_confidence=0.95, lat=31.9425, lon=-102.2019, altitude_m=180.0, velocity_ms=12.0, timestamp=base + timedelta(days=1, hours=2))
    assert any(a.anomaly_type == "hq_to_target_convergence" and a.target_ticker == "FANG" and a.financial_hub_correlated for a in v1)

    # Unrelated second acquirer (CVX) lands at small regional KMAF within 72h -> Multi-Bidder Airport Cluster!
    # It is seen airborne first: since 5 Dec 2026 a jet first seen already on the ground is not counted as arriving (after a restart every
    # parked jet read as a landing).
    parked = tracker.observe_fix(icao24="a30003", tail="N300CV", owner_ticker="CVX", owner_confidence=0.95, lat=31.9425, lon=-102.2019, altitude_m=120.0, velocity_ms=10.0, timestamp=base + timedelta(days=2))
    assert parked == []
    tracker.observe_fix(icao24="a20002", tail="N200CV", owner_ticker="CVX", owner_confidence=0.95, lat=35.0, lon=-99.0, altitude_m=11000.0, velocity_ms=230.0, timestamp=base + timedelta(days=2) - timedelta(hours=2))
    v2 = tracker.observe_fix(
        icao24="a20002",
        tail="N200CV",
        owner_ticker="CVX",
        owner_confidence=0.95,
        lat=31.9425,
        lon=-102.2019,
        altitude_m=120.0,
        velocity_ms=10.0,
        timestamp=base + timedelta(days=2),
    )
    clusters = [a for a in v2 if a.anomaly_type == "multi_bidder_cluster" and a.target_ticker == "FANG"]
    assert len(clusters) == 1
    assert set(clusters[0].owner_tickers) == {"CVX", "XOM"}
    assert clusters[0].evidence_chain["chain_verified"] is True

    # Point-in-time feature rows for stock_features_daily
    grid = [date(2026, 11, 20), date(2026, 11, 22), date(2026, 11, 25)]
    feat_rows = corpjet_feature_rows(v1 + v2, grid)
    assert any(r[0] == "FANG" and r[2] == "osint_corpjet_cluster_21d" and r[1] == date(2026, 11, 22) and r[3] > 0 for r in feat_rows)
    # Strictly point-in-time: Nov 20 (before Nov 21 arrival) has NO FANG row!
    assert not any(r[0] == "FANG" and r[1] == date(2026, 11, 20) for r in feat_rows)
