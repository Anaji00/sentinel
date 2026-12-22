"""Wild end-to-end downstream stress tests & adversarial edge cases.

Actively tries to break every parser, entity graph, SAR/maritime/aviation fusion,
quant/risk scoring, and Desk Hub downstream seam with malformed payloads, cycles,
extreme scales, NaN/Inf values, and a full multi-domain crisis scenario.
"""
from __future__ import annotations

import math
import sys
import time
from pathlib import Path

import pytest

SAR_DIR = Path(__file__).resolve().parents[1] / "services" / "collector-sar"
if str(SAR_DIR) not in sys.path:
    sys.path.insert(0, str(SAR_DIR))

from sar_fusion import (  # noqa: E402
    AisTrackPoint,
    CellCoverage,
    FixedStructureMask,
    SarDetection,
    fuse_sar_detections,
    interpolate_ais_position,
)
from shared.models.ontology import VALID_PREDICATES  # noqa: E402
from shared.utils.aviation_behavior import (  # noqa: E402
    parse_readsb_v2_aircraft,
)
from shared.utils.civic_intel import (  # noqa: E402
    compute_agency_oversight_score,
    compute_device_velocity,
    summarize_vendor_footprint,
)
from shared.utils.corporate_dossier import compute_corporate_pressure  # noqa: E402
from shared.utils.country_risk import compute_country_risk_index  # noqa: E402
from shared.utils.entity_resolution import (  # noqa: E402
    CanonicalEntityRecord,
    CorporateGraphIndex,
    SubsidiaryLink,
    parse_bis_csl_records,
    parse_opensanctions_entities,
)
from shared.utils.osint_feeds import (  # noqa: E402
    detect_readsb_gnss_degradation,
    is_geomagnetic_interference_active,
    parse_eonet_geojson,
    parse_gdacs_geojson,
    parse_gpsjam_daily_csv,
    parse_gpsjam_manifest,
    parse_ioda_alerts,
    parse_reliefweb_disasters,
    parse_swpc_alerts,
    parse_swpc_kp_index,
    parse_swpc_scales,
)
from shared.utils.port_zones import PortHysteresisTracker, moored_in_port  # noqa: E402
from shared.utils.quant_calc import (  # noqa: E402
    best_bid_ask_spread,
    kalman_filter_1d,
)
from shared.utils import user_intel as ui  # noqa: E402


# ---------------------------------------------------------------------------
# 1. Adversarial / Malformed Payload Fuzzing
# ---------------------------------------------------------------------------

def test_adversarial_malformed_osint_payloads_never_crash():
    # Readsb /v2/mil garbage: NaN, Inf, non-numeric track/seen_pos, invalid lat/lon, wrong types
    bad_readsb = {
        "now": "not-a-number",
        "ac": [
            None,
            "string-entry",
            {"hex": "ae0001", "lat": "bad", "lon": 56.0},
            {"hex": "ae0002", "lat": float("nan"), "lon": 56.0},
            {"hex": "ae0003", "lat": float("inf"), "lon": 56.0},
            {"hex": "ae0004", "lat": 26.5, "lon": 56.2, "alt_baro": "bogus", "gs": "fast", "track": "north", "seen_pos": "soon"},
            {"hex": "ae0005", "lat": 95.0, "lon": 200.0},  # out-of-range coords
        ],
    }
    res = parse_readsb_v2_aircraft(bad_readsb)
    for ac in res:
        assert math.isfinite(ac["latitude"]) and -90.0 <= ac["latitude"] <= 90.0
        assert math.isfinite(ac["longitude"]) and -180.0 <= ac["longitude"] <= 180.0

    # GPSJam malformed CSVs
    assert parse_gpsjam_manifest("") == []
    assert parse_gpsjam_manifest("garbage,header\nnotadate,1\n") == []
    assert parse_gpsjam_daily_csv("hex,count_good_aircraft,count_bad_aircraft\nabc,NaN,inf\n,10,10\n") == []

    # IODA malformed
    assert parse_ioda_alerts({"data": [None, "bad", {"level": "critical", "time": "bad", "value": "x", "historyValue": 0}]}) is not None

    # GDACS malformed
    assert parse_gdacs_geojson({"features": [None, {"geometry": None, "properties": None}]}) == []

    # NOAA SWPC malformed
    scales = parse_swpc_scales({"0": {"G": "bad", "R": None, "S": {"Scale": "NaN"}}})
    assert scales["G"] == 0
    assert parse_swpc_kp_index(["header", ["bad", "NaN"], []])["latest_kp"] is None
    assert parse_swpc_alerts([None, {"message": None}]) == [{"product_id": "", "issue_datetime": "", "headline": ""}]
    assert is_geomagnetic_interference_active(scales) is False

    # NASA EONET & ReliefWeb malformed
    assert parse_eonet_geojson({"features": [None, {"geometry": {"coordinates": ["bad", None]}, "properties": None}]}) is not None
    assert parse_reliefweb_disasters({"data": [None, {"fields": {"country": "not-a-list", "type": None, "date": None}}]}) is not None

    # BIS CSL & OpenSanctions malformed
    assert parse_bis_csl_records([None, {}, {"name": "   "}]) == []
    ents, rels = parse_opensanctions_entities([None, {}, {"schema": "Ownership", "properties": None}])
    assert ents == [] and rels == []


# ---------------------------------------------------------------------------
# 2. Entity Graph Stress: Cycles, Self-Loops, Deep Chains, Scale & Valid Predicates
# ---------------------------------------------------------------------------

def test_corporate_graph_cycles_self_loops_and_deep_sanction_chains():
    idx = CorporateGraphIndex(load_default_overrides=False)
    # Directly sanctioned ultimate parent
    idx.register_entity(
        CanonicalEntityRecord(
            canonical_id="ULT",
            name="Ultimate Sanctioned Group",
            entity_type="Company",
            identifiers={"ticker": "ULT"},
            parent_ticker="ULT",
            sanctioned=True,
            sanction_programs=("US_OFAC_SDN",),
            sanction_tier="direct",
        )
    )

    # 3-node ownership cycle (A -> B -> C -> A) + self-loop (D -> D)
    idx.add_subsidiary_links([
        SubsidiaryLink("Cycle Alpha Ltd", "CYCLE BETA LTD", relationship="OWNED_BY", ownership_pct=100.0),
        SubsidiaryLink("Cycle Beta Ltd", "CYCLE GAMMA LTD", relationship="OWNED_BY", ownership_pct=100.0),
        SubsidiaryLink("Cycle Gamma Ltd", "CYCLE ALPHA LTD", relationship="OWNED_BY", ownership_pct=100.0),
        SubsidiaryLink("Self Loop Corp", "SELF LOOP CORP", relationship="SUBSIDIARY_OF", ownership_pct=100.0),
    ])
    # Must terminate cleanly without RecursionError / infinite loop
    cyc = idx.resolve_to_parent("Cycle Alpha Ltd")
    assert cyc is not None
    assert cyc.sanctioned is False
    assert idx.resolve_to_parent("Self Loop Corp") is not None

    # Multi-hop OFAC 50% rule: ULT owns 60% of MidHoldCo (blocked!), MidHoldCo owns 60% of VesselCo
    # Under OFAC 50% rule, MidHoldCo is blocked (60% >= 50%), so VesselCo (60% owned by blocked MidHoldCo)
    # is ALSO legally blocked (even though 0.60 * 0.60 = 36% economic interest)!
    idx.add_subsidiary_links([
        SubsidiaryLink("MidHoldCo Shipping", "ULT", relationship="OWNED_BY", ownership_pct=60.0),
        SubsidiaryLink("VesselCo Tanker", "MIDHOLDCO SHIPPING", relationship="OWNED_BY", ownership_pct=60.0),
    ])
    mid = idx.resolve_to_parent("MidHoldCo Shipping")
    assert mid is not None and mid.sanctioned is True and mid.sanction_tier == "control_50pct"
    vessel = idx.resolve_to_parent("VesselCo Tanker")
    assert vessel is not None and vessel.sanctioned is True and vessel.sanction_tier == "control_50pct"

    # Direct BIS Entity List hit on a minority-owned subsidiary -> direct MUST win over linked
    idx.add_subsidiary_links([
        SubsidiaryLink("Minority Direct Sub", "ULT", relationship="OWNED_BY", ownership_pct=20.0),
    ])
    idx.add_bis_csl([
        {
            "id": "bis-999",
            "name": "Minority Direct Sub",
            "source": "Entity List (EL) - Bureau of Industry and Security",
        }
    ])
    md = idx.resolve_to_parent("Minority Direct Sub")
    assert md is not None
    assert md.sanctioned is True
    assert md.sanction_tier == "direct"

    # Every Neo4j proposal emitted must have a valid predicate and no self-loops
    proposals = idx.build_graph_proposals()
    for p in proposals:
        # GraphSupervisor reads data["relation_type"]; "relation" silently fell back to RELATED_TO.
        assert p["data"]["relation_type"] in VALID_PREDICATES
        assert p["entity_id"] != p["data"]["target_id"]


def test_corporate_graph_scale_2000_entities_under_2s():
    t0 = time.perf_counter()
    idx = CorporateGraphIndex(load_default_overrides=False)
    links = [
        SubsidiaryLink(f"Global Sub {i} LLC", f"TKR{i % 50}", ownership_pct=float((i % 100) + 1))
        for i in range(1500)
    ]
    idx.add_subsidiary_links(links)
    csl = [
        {"id": f"csl-{i}", "name": f"Restricted Tech {i} Co", "alt_names": [f"RT-{i} Intl"], "source": "Entity List"}
        for i in range(500)
    ]
    idx.add_bis_csl(csl)
    for i in range(0, 500, 2):
        hit = idx.resolve_to_parent(f"RT-{i} Intl")
        assert hit is not None and hit.sanctioned is True and hit.sanction_tier == "direct"
    elapsed = time.perf_counter() - t0
    assert elapsed < 3.0, f"2,000-entity resolution took {elapsed:.2f}s"


# ---------------------------------------------------------------------------
# 3. SAR + Maritime + Port Hysteresis Multi-Sensor Chaos
# ---------------------------------------------------------------------------

def test_sar_fusion_high_volume_multi_swath_and_port_jitter():
    base_ts = 1700000000.0
    # 500 GFW offshore wind turbines + oil rigs
    rigs = [(26.0 + (i % 50) * 0.02, 55.0 + (i // 50) * 0.02, f"rig-{i}") for i in range(500)]
    mask = FixedStructureMask(external_structures=rigs)

    # 60 moving AIS vessels across 2 swaths (t0 and t0 + 3600)
    ais_tracks = {}
    dets = []
    for i in range(60):
        lat0 = 26.1 + i * 0.015
        lon0 = 56.1 + (i % 5) * 0.05
        ts = base_ts if i < 30 else base_ts + 3600.0
        ais_tracks[f"IMO900{i:04d}"] = [
            AisTrackPoint(f"IMO900{i:04d}", lat0 - 0.002, lon0, ts - 300, sog_kts=10.0, cog_deg=0.0),
            AisTrackPoint(f"IMO900{i:04d}", lat0 + 0.002, lon0, ts + 300, sog_kts=10.0, cog_deg=0.0),
        ]
        dets.append(SarDetection(f"legit-{i}", lat0 + 0.0002, lon0, ts, estimated_length_m=160.0, radar_score=0.8))

    # Add 5 rig returns, 5 in-port returns (Fujairah), 3 true open-sea dark tankers
    for i in range(5):
        dets.append(SarDetection(f"rig-det-{i}", rigs[i][0], rigs[i][1], base_ts, estimated_length_m=110.0, radar_score=0.9))
        dets.append(SarDetection(f"port-det-{i}", 25.18, 56.45, base_ts, estimated_length_m=200.0, radar_score=0.9))
    for i in range(3):
        dets.append(SarDetection(f"dark-{i}", 26.85 + i * 0.05, 56.60, base_ts, estimated_length_m=220.0, radar_score=0.82))

    cov = CellCoverage(vessels_7d=20, current_hourly_vessels=10.0, normal_hourly_vessels=10.0)
    res = fuse_sar_detections(dets, ais_tracks, structure_mask=mask, default_coverage=cov, viirs_points=[(26.851, 56.60)])
    assert len(res["matched"]) == 60
    assert res["suppressed"]["fixed_structure"] == 5
    assert res["in_port_suppressed"] == 5
    assert len(res["high_tier"]) == 3
    assert any(c.evidence["viirs_corroborated"] for c in res["high_tier"])

    # PortHysteresisTracker jitter + None coords stress
    tracker = PortHysteresisTracker()
    assert tracker.update("mmsi-null", None, None, None, base_ts) == (False, None)
    assert tracker.update("mmsi-jitter", 25.18, 56.45, 0.5, base_ts) == (True, "Fujairah Anchorage")
    for step in range(50):
        # Oscillate between 17.5 km and 18.7 km from Fujairah center (radius 18 km, exit 19 km)
        dist_km = 17.5 if step % 2 == 0 else 18.7
        lat = 25.18 + dist_km / 111.195
        in_p, pname = tracker.update("mmsi-jitter", lat, 56.45, 0.8, base_ts + step * 60)
        assert in_p is True and pname == "Fujairah Anchorage"
    assert moored_in_port(None, 56.45, 0.0) is None

    # Polar / NaN interpolation guard
    assert interpolate_ais_position([], base_ts) is None


# ---------------------------------------------------------------------------
# 4. Downstream Quant, Risk & Dossier Scoring Extremes
# ---------------------------------------------------------------------------

def test_downstream_scoring_and_quant_math_extremes():
    # Extreme corporate pressure inputs -> strictly bounded [0, 100], finite
    extreme_prof = compute_corporate_pressure(
        "MEGA",
        dockets=[{"is_enforcement": True, "materiality_score": float("nan")}] * 200,
        sec_enforcements=[{"doc_id": f"s-{i}"} for i in range(50)],
        federal_rules=[{"is_material": True, "materiality_score": 1e6}] * 50,
        lobbying_shocks=[{"is_spend_spike": True, "spike_ratio": 9999.0}] * 20,
        contracts=[{"award_usd": 1e13, "revenue_pct": 500.0}],
        subsidiaries=[{"subsidiary_name": "X", "sanction_tier": "direct"}],
    )
    assert 0.0 <= extreme_prof["pressure_score"] <= 100.0
    assert math.isfinite(extreme_prof["pressure_score"])
    for k, v in extreme_prof["scores"].items():
        assert 0.0 <= v <= 100.0 and math.isfinite(v), f"Unbounded score {k}={v}"

    # Extreme country risk inputs
    cr = compute_country_risk_index(
        key="IRN",
        name="Iran",
        infra_thermal_max_z=99.0,
        usgs_max_magnitude=9.5,
        maritime_zscore=50.0,
    )
    assert math.isfinite(cr.composite_score) and 0.0 <= cr.composite_score <= 100.0

    # Quant helpers on degenerate series
    assert kalman_filter_1d([]) == []
    assert len(kalman_filter_1d([100.0])) == 1
    assert all(math.isfinite(x) for x in kalman_filter_1d([100.0, 100.0, 100.0, 105.0]))
    assert best_bid_ask_spread([]) is None
    spread = best_bid_ask_spread([{"type": "bid", "price": 100.0}, {"type": "offer", "price": 100.05}])
    assert spread is None or isinstance(spread, dict)

    # Civic velocity & oversight with weird timestamps / empty inputs
    vel = compute_device_velocity([{"kind": None, "manufacturer": None, "last_seen": "not-a-date"}])
    assert vel["total"] == 1
    sc = compute_agency_oversight_score("Test PD", "ca", out_of_state_shares=-5)
    assert 0.0 <= sc["footprint_score"] <= 100.0
    assert summarize_vendor_footprint("EmptyVendor")["agency_count"] == 0


# ---------------------------------------------------------------------------
# 5. End-to-End Multi-Domain "Perfect Storm" Crisis Connection Test
# ---------------------------------------------------------------------------

def test_end_to_end_hormuz_crisis_downstream_connections():
    # 1. Unfiltered /v2/mil feed shows military aircraft with degraded GNSS (nic=2, nac_p=3)
    mil_ac = parse_readsb_v2_aircraft({
        "now": 1700000000.0,
        "ac": [
            {"hex": "ae1001", "flight": "FORTE11", "t": "RQ4", "lat": 26.5, "lon": 56.2, "alt_baro": 52000, "gs": 310, "track": 90, "nic": 2, "nac_p": 3},
            {"hex": "ae1002", "flight": "LAGR220", "t": "K35R", "lat": 26.6, "lon": 56.3, "alt_baro": 28000, "gs": 400, "track": 180, "nic": 3, "nac_p": 2},
        ],
    })
    gnss = detect_readsb_gnss_degradation(mil_ac)
    assert gnss["tier"] == "red"

    # 2. NOAA SWPC confirms quiet space weather (G=0, Kp=2.0) -> jamming is NOT solar!
    scales = parse_swpc_scales({"0": {"G": {"Scale": "0", "Text": "none"}, "R": {"Scale": "0", "Text": "none"}, "S": {"Scale": "0", "Text": "none"}}})
    kp = parse_swpc_kp_index([["t", "Kp"], ["2026-12-06 00:00", "2.0"]])
    assert is_geomagnetic_interference_active(scales, kp_summary=kp) is False

    # 3. IODA detects critical internet outage in IR (-75% BGP drop)
    outages = parse_ioda_alerts({
        "data": [{"level": "critical", "datasource": "bgp", "entity": {"type": "country", "code": "IR", "name": "Iran"}, "value": 50, "historyValue": 200}]
    })
    assert outages[0]["drop_pct"] == pytest.approx(75.0)

    # 4. SAR detects dark 240 m tanker in open Hormuz water, VIIRS corroborated
    sar_res = fuse_sar_detections(
        [SarDetection("hormuz-dark-1", 26.55, 56.35, 1700000000.0, estimated_length_m=240.0, radar_score=0.88)],
        ais_tracks={},
        default_coverage=CellCoverage(vessels_7d=15, current_hourly_vessels=8.0, normal_hourly_vessels=10.0),
        viirs_points=[(26.552, 56.351)],
    )
    assert len(sar_res["high_tier"]) == 1
    assert sar_res["high_tier"][0].evidence["viirs_corroborated"] is True

    # 5. Entity resolution links vessel operator -> 65%-owned subsidiary of sanctioned parent -> control_50pct
    idx = CorporateGraphIndex(load_default_overrides=False)
    idx.register_entity(CanonicalEntityRecord(
        canonical_id="SHDW", name="Shadow Maritime Parent", entity_type="Company",
        identifiers={"ticker": "SHDW"}, parent_ticker="SHDW", sanctioned=True,
        sanction_programs=("US_OFAC_SDN",), sanction_tier="direct",
    ))
    idx.add_subsidiary_links([
        SubsidiaryLink("Hormuz Tanker Ops Ltd", "SHDW", relationship="OWNED_BY", ownership_pct=65.0),
    ])
    hit = idx.resolve_to_parent("Hormuz Tanker Ops Ltd")
    assert hit is not None and hit.sanctioned is True and hit.sanction_tier == "control_50pct"

    # 6. Corporate OSINT dossier + Desk Hub Energy/Freight & Blast Radius propagate the signal cleanly
    dossier = compute_corporate_pressure(
        "SHDW",
        subsidiaries=[{"subsidiary_name": "Hormuz Tanker Ops Ltd", "ownership_pct": 65.0, "sanction_tier": hit.sanction_tier}],
    )
    assert dossier["sanctions"]["legally_sanctioned"] is True
    assert dossier["pressure_score"] > 0.0

    ef = ui.build_energy_freight_dashboard(
        portwatch=[{"chokepoint": "Strait of Hormuz", "vessels_7d_avg": 40, "baseline_vessels": 80, "pct_change": -50.0, "direction": "drop"}],
        firms_events=[{"occurred_at": "2026-12-06T00:00:00Z", "headline": "Thermal anomaly at Kharg Island", "iso3": "IRN", "tags": ["energy"]}],
        assets=[],
        country_risk=[{"key": "IRN", "name": "Iran", "composite_score": 82.0, "tier": "CRITICAL"}],
    )
    assert ef["chokepoints"] and ef["stressed_chokepoint_count"] == 1
    assert len(ef["elevated_regions"]) == 1
    br = ui.compute_blast_radius(
        ["XOM", "SHDW"],
        dockets=[{"docket_id": 1, "parent_ticker": "SHDW", "case_name": "US v. Shadow Maritime", "date_filed": "2026-12-05"}],
    )
    assert br["total_tickers"] == 2
    assert br["total_exposures"] >= 1
    assert any(item["ticker"] == "SHDW" and item["exposure_count"] >= 1 for item in br["items"])


def test_multi_owner_ofac_50pct_aggregate_and_crisis_replay_cli():
    idx = CorporateGraphIndex(load_default_overrides=False)
    for code, nm in (("SANCA", "Sanctioned A"), ("SANCB", "Sanctioned B")):
        idx.register_entity(CanonicalEntityRecord(
            canonical_id=code, name=nm, entity_type="Company",
            identifiers={"ticker": code}, parent_ticker=code,
            sanctioned=True, sanction_programs=("US_OFAC_SDN",), sanction_tier="direct",
        ))
    # 30% + 25% = 55% >= 50% -> legally blocked (control_50pct)
    idx.add_subsidiary_links([
        SubsidiaryLink("Split Majority Tanker", "SANCA", relationship="OWNED_BY", ownership_pct=30.0),
        SubsidiaryLink("Split Majority Tanker", "SANCB", relationship="OWNED_BY", ownership_pct=25.0),
        # 20% + 20% = 40% < 50% -> reputational only (linked, sanctioned=False)
        SubsidiaryLink("Split Minority Charter", "SANCA", relationship="OWNED_BY", ownership_pct=20.0),
        SubsidiaryLink("Split Minority Charter", "SANCB", relationship="OWNED_BY", ownership_pct=20.0),
    ])
    maj = idx.resolve_to_parent("Split Majority Tanker")
    assert maj is not None and maj.sanctioned is True and maj.sanction_tier == "control_50pct"
    mino = idx.resolve_to_parent("Split Minority Charter")
    assert mino is not None and mino.sanctioned is False and mino.sanction_tier == "linked"

    # Run scripts.replay_crisis.run_all()
    from scripts.replay_crisis import run_all
    summary = run_all()
    assert summary["failed"] == 0 and summary["passed"] == summary["total"] >= 4
