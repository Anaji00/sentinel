"""Unit tests for hardened Sentinel-1 SAR fusion & collector-sar cross-check."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SAR_DIR = Path(__file__).resolve().parents[1] / "services" / "collector-sar"
if str(SAR_DIR) not in sys.path:
    sys.path.insert(0, str(SAR_DIR))

from sar_fusion import (  # noqa: E402
    AisTrackPoint,
    CellCoverage,
    FixedStructureMask,
    SarDetection,
    evaluate_area_ais_coverage,
    fuse_sar_detections,
    interpolate_ais_position,
    match_sar_to_ais,
)


def test_interpolate_ais_position_wraps_cog_and_antimeridian():
    t0, t1 = 1700000000.0, 1700000600.0
    track = [
        AisTrackPoint("mmsi-1", lat=10.0, lon=179.5, ts=t0, sog_kts=12.0, cog_deg=355.0),
        AisTrackPoint("mmsi-1", lat=10.2, lon=-179.5, ts=t1, sog_kts=14.0, cog_deg=5.0),
    ]
    mid = interpolate_ais_position(track, (t0 + t1) / 2.0)
    assert mid is not None
    assert mid.lat == pytest.approx(10.1)
    assert abs(mid.lon) == pytest.approx(180.0, abs=1e-4)
    assert mid.cog_deg == pytest.approx(0.0, abs=1e-4)
    assert mid.sog_kts == pytest.approx(13.0)


def test_match_sar_to_ais_buckets_multi_pass_timestamps():
    # Vessel moves steadily north over 1 hour (0.1 deg lat ~= 11.1 km)
    t_pass1 = 1700000000.0
    t_pass2 = t_pass1 + 3600.0
    tracks = {
        "IMO1234567": [
            AisTrackPoint("IMO1234567", lat=26.50, lon=56.20, ts=t_pass1, sog_kts=6.0, cog_deg=0.0),
            AisTrackPoint("IMO1234567", lat=26.60, lon=56.20, ts=t_pass2, sog_kts=6.0, cog_deg=0.0),
        ]
    }
    dets = [
        SarDetection("det-pass1", lat=26.5002, lon=56.20, scene_ts=t_pass1, estimated_length_m=180.0, radar_score=0.8),
        SarDetection("det-pass2", lat=26.6002, lon=56.20, scene_ts=t_pass2, estimated_length_m=180.0, radar_score=0.8),
    ]

    matched, _nearest = match_sar_to_ais(dets, tracks)
    # Both passes must match their respective interpolated positions
    assert "det-pass1" in matched
    assert "det-pass2" in matched
    assert matched["det-pass1"][0] == "IMO1234567"
    assert matched["det-pass2"][0] == "IMO1234567"


def test_fixed_structure_mask_dedup_spatial_box_and_serialization():
    mask = FixedStructureMask()
    added1 = mask.add_external_structures([
        (26.5000, 56.2000, "oil_platform_a"),
        (26.50001, 56.20001, "oil_platform_a_dup"),  # same ~1m point -> deduped
        (27.0000, 56.8000, "oil_platform_b"),
    ])
    assert added1 == 2
    assert mask.add_external_structures([(26.5000, 56.2000, "dup")]) == 0

    assert mask.is_fixed_structure(26.5002, 56.2000)[0] is True
    assert mask.has_structure_in_box(26.4, 56.1, 26.6, 56.3) is True
    assert mask.has_structure_in_box(24.0, 54.0, 24.5, 54.5) is False

    # Round-trip serialization
    mask.record_pass([(26.8, 56.4)])
    restored = FixedStructureMask.from_dict(mask.to_dict())
    assert restored.is_fixed_structure(26.5002, 56.2000)[0] is True
    assert restored.has_structure_in_box(26.4, 56.1, 26.6, 56.3) is True
    assert len(restored._passes) == 1


def test_fuse_sar_detections_suppresses_in_port_and_corroborates_viirs():
    t0 = 1700000000.0
    cov = CellCoverage(vessels_7d=12, current_hourly_vessels=5.0, normal_hourly_vessels=6.0)
    dets = [
        # Inside Fujairah Anchorage (25.18, 56.45, radius 18 km) -> suppressed as in_port
        SarDetection("in-port-hull", lat=25.18, lon=56.45, scene_ts=t0, estimated_length_m=220.0, radar_score=0.9),
        # Open-sea dark vessel with nearby VIIRS lit-vessel detection (~500 m away)
        SarDetection("open-sea-dark", lat=26.60, lon=56.30, scene_ts=t0, estimated_length_m=180.0, radar_score=0.75),
    ]
    res = fuse_sar_detections(
        dets,
        ais_tracks={},
        default_coverage=cov,
        viirs_points=[(26.604, 56.30)],
    )
    assert res["suppressed"]["in_port"] == 1
    assert len(res["candidates"]) == 1
    cand = res["candidates"][0]
    assert cand.detection_id == "open-sea-dark"
    assert cand.tier == "high"
    assert cand.evidence["viirs_corroborated"] is True
    assert cand.evidence["nearest_viirs_dist_m"] < 1500.0


def test_evaluate_area_ais_coverage_and_cross_check_ais():
    assert evaluate_area_ais_coverage([{"m1"}, set(), {"m2"}])["passes_reception_gate"] is False
    assert evaluate_area_ais_coverage([{"m1", "m2"}, {"m3"}])["passes_reception_gate"] is True

    # Load collector-sar/main.py cleanly (verifies Optional import & wiring)
    spec = importlib.util.spec_from_file_location("collector_sar_main_hardened", SAR_DIR / "main.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    class _FakeRawRedis:
        def __init__(self, vessel_map):
            self.store = {}
            self.vessel_map = vessel_map

        async def get(self, key):
            if "since" in key:
                return "1000000000"
            return self.store.get(key)

        async def set(self, key, val, ex=None):
            self.store[key] = val

        async def sunion(self, keys):
            out = set()
            for k in keys:
                out.update(self.vessel_map.get(k, ()))
            return out

    # Case 1: AIS receiver outage (0 vessels in entire area) -> insufficient_ais_coverage, 0 false dark flags
    bbox = {"west": 55.8, "south": 25.0, "east": 56.8, "north": 26.0}
    grid_outage = [{"latitude": 25.5, "longitude": 56.2, "target_pixels": 12, "water_pixels": 1000}]
    res_outage = asyncio.run(
        mod._cross_check_ais(
            SimpleNamespace(raw=_FakeRawRedis({})),
            "Test Area",
            bbox,
            grid_outage,
            "2026-12-06",
        )
    )
    assert res_outage["status"] == "insufficient_ais_coverage"
    assert res_outage["unidentified_contacts"] == 0
    assert "no_ais" not in grid_outage[0]

    # Case 2: Active AIS reception (>= 3 vessels in area) + GFW fixed structure + in-port + true dark cell
    mod.FIXED_STRUCTURE_MASK = FixedStructureMask(external_structures=[(25.5, 56.2, "gfw_rig")])
    # Populate 3 vessels in cell (25.8, 56.6)
    ais_map = {}
    from shared.utils.chokepoints import AIS_CELL_KEY, ais_cells_in_box
    window = mod.observation_window()
    start_day = window[0]
    for (ci, cj) in ais_cells_in_box(25.7, 56.5, 25.9, 56.7):
        ais_map[AIS_CELL_KEY.format(day=start_day, i=ci, j=cj)] = {"m1", "m2", "m3"}

    grid_active = [
        {"latitude": 25.8, "longitude": 56.6, "target_pixels": 10, "water_pixels": 1000},  # AIS present
        {"latitude": 25.5, "longitude": 56.2, "target_pixels": 8, "water_pixels": 1000},   # GFW fixed rig
        {"latitude": 25.18, "longitude": 56.45, "target_pixels": 15, "water_pixels": 1000}, # Fujairah port
        {"latitude": 25.9, "longitude": 56.0, "target_pixels": 9, "water_pixels": 1000},   # Open sea dark!
    ]
    res_active = asyncio.run(
        mod._cross_check_ais(
            SimpleNamespace(raw=_FakeRawRedis(ais_map)),
            "Test Area",
            bbox,
            grid_active,
            "2026-12-06",
        )
    )
    assert res_active["status"] == "checked"
    assert res_active["fixed_structures"] == 1
    assert res_active["in_port_suppressed"] == 1
    assert res_active["unidentified_contacts"] == 1
    assert grid_active[1].get("fixed_structure") is True
    assert grid_active[2].get("in_port") is True
    assert grid_active[3].get("no_ais") is True
