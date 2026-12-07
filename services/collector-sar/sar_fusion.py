"""
services/collector-sar/sar_fusion.py

Verified SAR-to-AIS Dark-Vessel Fusion implementing the 3-stage false-positive
suppression cascade proven in `baltic-dark-vessel-detection`:

  1. Time-Interpolated Hungarian Assignment:
     Interpolates/dead-reckons AIS positions to the exact SAR scene line
     acquisition timestamp and solves optimal 1-to-1 assignment within a 300 m
     gate stretched along-track by vessel speed and SAR azimuth Doppler shift.
  2. Repeat-Pass Fixed-Structure Mask:
     Tracks persistent radar returns within 100 m across multiple Sentinel-1
     passes (plus optional GFW Sentinel-1/2 offshore infrastructure points) to
     suppress offshore wind farms, oil platforms, and buoys.
  3. AIS Reception-Coverage Gate:
     Promotes an unmatched SAR detection (estimated_length_m >= 50 m) to
     `dark_vessel_candidate` ONLY when its spatial grid cell received >= 3 AIS
     vessels over the past 7 days AND >= 50% of normal hourly traffic.

Outputs structured evidence per candidate (`radar_score`, `nearest_ais_dist_m`,
`cell_coverage_ratio`, `repeat_pass_count`) split into tiers:
  - `high`:     radar_score >= 0.60
  - `possible`: 0.45 <= radar_score < 0.60
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.maritime_osint import KTS_TO_MPS, haversine_m
from shared.utils.port_zones import port_of

BASE_MATCH_GATE_M = 300.0
# Sentinel-1 IW mode slant-range / satellite-velocity ratio (R/V ≈ 110 s) for azimuth shift.
SAR_RV_RATIO_SEC = 110.0
FIXED_STRUCTURE_RADIUS_M = 100.0
FIXED_STRUCTURE_MIN_PASSES = 3
FIXED_STRUCTURE_PERSISTENCE = 0.75
MIN_DARK_VESSEL_LENGTH_M = 50.0
MIN_CELL_AIS_VESSELS_7D = 3
MIN_CELL_COVERAGE_RATIO = 0.50
HIGH_TIER_MIN_SCORE = 0.60
POSSIBLE_TIER_MIN_SCORE = 0.45
MAX_EXTRAPOLATION_SEC = 1800.0       # 30 minutes max dead-reckoning from nearest AIS fix
SCENE_BUCKET_SEC = 60.0              # group detections within 60 s as the same SAR swath
VIIRS_CORROBORATION_RADIUS_M = 1500.0  # NOAA VIIRS 750 m pixel footprint (~2 px match gate)


@dataclass(frozen=True)
class SarDetection:
    detection_id: str
    lat: float
    lon: float
    scene_ts: float                   # exact SAR scene line acquisition epoch seconds
    estimated_length_m: float
    radar_score: float                # normalized backscatter / CFAR confidence in [0, 1]
    look_heading_deg: float = 98.0    # Sentinel-1 right-looking descending/ascending look azimuth
    cell_id: Optional[str] = None


@dataclass(frozen=True)
class AisTrackPoint:
    vessel_key: str
    lat: float
    lon: float
    ts: float
    sog_kts: float = 0.0
    cog_deg: float = 0.0


@dataclass(frozen=True)
class CellCoverage:
    vessels_7d: int
    current_hourly_vessels: float
    normal_hourly_vessels: float

    @property
    def coverage_ratio(self) -> float:
        if self.normal_hourly_vessels <= 0:
            return 0.0
        return round(min(2.0, self.current_hourly_vessels / self.normal_hourly_vessels), 4)

    @property
    def passes_gate(self) -> bool:
        return self.vessels_7d >= MIN_CELL_AIS_VESSELS_7D and self.coverage_ratio >= MIN_CELL_COVERAGE_RATIO


@dataclass(frozen=True)
class DarkVesselCandidate:
    detection_id: str
    lat: float
    lon: float
    scene_ts: float
    estimated_length_m: float
    radar_score: float
    nearest_ais_dist_m: Optional[float]
    cell_coverage_ratio: float
    repeat_pass_count: int
    tier: str                         # "high" | "possible"
    evidence: Dict[str, Any] = field(default_factory=dict)


def interpolate_ais_position(
    track: Sequence[AisTrackPoint],
    scene_ts: float,
    *,
    max_extrapolation_sec: float = MAX_EXTRAPOLATION_SEC,
) -> Optional[AisTrackPoint]:
    """Interpolate or dead-reckon an AIS track to the exact SAR scene timestamp."""
    if not track:
        return None
    pts = sorted(track, key=lambda p: p.ts)
    if len(pts) == 1 or scene_ts <= pts[0].ts or scene_ts >= pts[-1].ts:
        anchor = pts[0] if scene_ts <= pts[0].ts else pts[-1]
        dt = scene_ts - anchor.ts
        if abs(dt) > max_extrapolation_sec:
            return None
        speed_mps = max(0.0, anchor.sog_kts) * KTS_TO_MPS
        rad = math.radians(anchor.cog_deg)
        d_north = speed_mps * dt * math.cos(rad)
        d_east = speed_mps * dt * math.sin(rad)
        lat = anchor.lat + d_north / 110_540.0
        lon = anchor.lon + d_east / (111_320.0 * max(0.1, math.cos(math.radians(anchor.lat))))
        return AisTrackPoint(anchor.vessel_key, lat, lon, scene_ts, anchor.sog_kts, anchor.cog_deg)

    # Bracketing linear interpolation (shortest-arc COG & antimeridian-safe longitude)
    for p0, p1 in zip(pts, pts[1:]):
        if p0.ts <= scene_ts <= p1.ts:
            span = p1.ts - p0.ts
            if span <= 0:
                return p0
            if span > 4 * 3600.0:
                return None
            w = (scene_ts - p0.ts) / span
            dlon = ((p1.lon - p0.lon + 180.0) % 360.0) - 180.0
            lon = ((p0.lon + w * dlon + 180.0) % 360.0) - 180.0
            dcog = ((p1.cog_deg - p0.cog_deg + 180.0) % 360.0) - 180.0
            cog = (p0.cog_deg + w * dcog) % 360.0
            return AisTrackPoint(
                vessel_key=p0.vessel_key,
                lat=p0.lat + w * (p1.lat - p0.lat),
                lon=lon,
                ts=scene_ts,
                sog_kts=p0.sog_kts + w * (p1.sog_kts - p0.sog_kts),
                cog_deg=cog,
            )
    return None


def stretched_match_gate_m(
    sog_kts: float,
    cog_deg: float,
    look_heading_deg: float = 98.0,
    *,
    base_gate_m: float = BASE_MATCH_GATE_M,
    rv_ratio_sec: float = SAR_RV_RATIO_SEC,
) -> float:
    """300 m base gate stretched along-track by vessel speed and SAR Doppler azimuth shift."""
    v_mps = max(0.0, float(sog_kts)) * KTS_TO_MPS
    # Radial velocity component along radar look vector produces azimuth shift = (R/V) * v_r
    v_radial = abs(v_mps * math.cos(math.radians(cog_deg - look_heading_deg)))
    azimuth_shift_m = rv_ratio_sec * v_radial
    # Additional timing jitter tolerance proportional to speed (up to ~30 s)
    speed_stretch_m = 30.0 * v_mps
    return round(base_gate_m + azimuth_shift_m + speed_stretch_m, 1)


def _solve_hungarian(cost_matrix: List[List[float]]) -> List[Tuple[int, int]]:
    """Optimal 1-to-1 assignment using scipy linear_sum_assignment with greedy fallback."""
    if not cost_matrix or not cost_matrix[0]:
        return []
    try:
        from scipy.optimize import linear_sum_assignment
        row_ind, col_ind = linear_sum_assignment(cost_matrix)
        return list(zip(row_ind.tolist(), col_ind.tolist()))
    except Exception:
        used_c = set()
        pairs: List[Tuple[int, int]] = []
        triples = sorted(
            (cost_matrix[r][c], r, c)
            for r in range(len(cost_matrix))
            for c in range(len(cost_matrix[0]))
        )
        used_r = set()
        for _cost, r, c in triples:
            if r not in used_r and c not in used_c:
                used_r.add(r)
                used_c.add(c)
                pairs.append((r, c))
        return pairs


def match_sar_to_ais(
    detections: Sequence[SarDetection],
    ais_tracks: Mapping[str, Sequence[AisTrackPoint]],
    *,
    base_gate_m: float = BASE_MATCH_GATE_M,
    scene_bucket_sec: float = SCENE_BUCKET_SEC,
) -> Tuple[Dict[str, Tuple[str, float]], Dict[str, Optional[float]]]:
    """Time-interpolated Hungarian matching of SAR detections to AIS vessels.

    Groups detections by SAR acquisition swath timestamp (`scene_bucket_sec`) so
    multi-pass batches interpolate each swath to its own acquisition time rather
    than reusing `detections[0].scene_ts`.

    Returns:
      - `matched`: `{detection_id: (vessel_key, distance_m)}`
      - `nearest_dist`: `{detection_id: nearest_ais_distance_m_or_None}`
    """
    if not detections:
        return {}, {}

    # Bucket detections by swath acquisition time (default 60 s buckets).
    buckets: Dict[int, List[SarDetection]] = {}
    step = max(1.0, float(scene_bucket_sec))
    for det in detections:
        bkey = int(round(det.scene_ts / step))
        buckets.setdefault(bkey, []).append(det)

    matched: Dict[str, Tuple[str, float]] = {}
    nearest: Dict[str, Optional[float]] = {}
    INF = 1e9

    for _bkey, group in buckets.items():
        # Median/mean swath timestamp for this acquisition group.
        swath_ts = sum(d.scene_ts for d in group) / len(group)
        interp: List[AisTrackPoint] = []
        for _vk, trk in ais_tracks.items():
            pt = interpolate_ais_position(trk, swath_ts)
            if pt is not None:
                interp.append(pt)

        if not interp:
            for d in group:
                nearest[d.detection_id] = None
            continue

        cost: List[List[float]] = []
        raw_dists: List[List[float]] = []
        gates: List[List[float]] = []

        for det in group:
            row_c: List[float] = []
            row_d: List[float] = []
            row_g: List[float] = []
            for pt in interp:
                dist = haversine_m(det.lat, det.lon, pt.lat, pt.lon)
                gate = stretched_match_gate_m(pt.sog_kts, pt.cog_deg, det.look_heading_deg, base_gate_m=base_gate_m)
                row_d.append(dist)
                row_g.append(gate)
                row_c.append(dist if dist <= gate else INF)
            cost.append(row_c)
            raw_dists.append(row_d)
            gates.append(row_g)

        for r, c in _solve_hungarian(cost):
            if raw_dists[r][c] <= gates[r][c]:
                matched[group[r].detection_id] = (interp[c].vessel_key, round(raw_dists[r][c], 1))

        for r in range(len(group)):
            nearest[group[r].detection_id] = round(min(raw_dists[r]), 1)

    return matched, nearest


class FixedStructureMask:
    """Repeat-pass radar fixed-structure suppressor (100 m clustering radius) with spatial indexing."""

    _GRID_DEG = 0.01  # ~1.1 km spatial hash bucket for O(1) lookups against large GFW masks

    def __init__(
        self,
        *,
        radius_m: float = FIXED_STRUCTURE_RADIUS_M,
        min_passes: int = FIXED_STRUCTURE_MIN_PASSES,
        persistence: float = FIXED_STRUCTURE_PERSISTENCE,
        external_structures: Sequence[Tuple[float, float, str]] = (),
    ) -> None:
        self.radius_m = radius_m
        self.min_passes = min_passes
        self.persistence = persistence
        self._passes: List[List[Tuple[float, float]]] = []
        self._external: List[Tuple[float, float, str]] = []
        self._ext_grid: Dict[Tuple[int, int], List[Tuple[float, float, str]]] = {}
        self._ext_keys: set[Tuple[int, int]] = set()
        if external_structures:
            self.add_external_structures(external_structures)

    def _bucket(self, lat: float, lon: float) -> Tuple[int, int]:
        return (int(math.floor(lat / self._GRID_DEG)), int(math.floor(lon / self._GRID_DEG)))

    def _nearby_external(self, lat: float, lon: float) -> List[Tuple[float, float, str]]:
        bi, bj = self._bucket(lat, lon)
        out: List[Tuple[float, float, str]] = []
        for di in (-1, 0, 1):
            for dj in (-1, 0, 1):
                pts = self._ext_grid.get((bi + di, bj + dj))
                if pts:
                    out.extend(pts)
        return out

    def add_external_structures(self, points: Sequence[Tuple[float, float, str]]) -> int:
        """Add deduplicated external offshore infrastructure points; returns count of newly added points."""
        added = 0
        for item in points:
            if len(item) < 2:
                continue
            lat, lon = float(item[0]), float(item[1])
            label = str(item[2]) if len(item) > 2 else "offshore_structure"
            # Deduplicate to ~11 m precision (4 decimal places) to keep repeated GFW seeds idempotent.
            dedup_key = (int(round(lat * 10_000)), int(round(lon * 10_000)))
            if dedup_key in self._ext_keys:
                continue
            self._ext_keys.add(dedup_key)
            rec = (lat, lon, label)
            self._external.append(rec)
            self._ext_grid.setdefault(self._bucket(lat, lon), []).append(rec)
            added += 1
        return added

    def record_pass(self, points: Sequence[Tuple[float, float]]) -> None:
        self._passes.append([(float(la), float(lo)) for la, lo in points])
        if len(self._passes) > 12:
            self._passes = self._passes[-12:]

    def repeat_count(self, lat: float, lon: float) -> int:
        count = 0
        for p_pts in self._passes:
            if any(haversine_m(lat, lon, pla, plo) <= self.radius_m for pla, plo in p_pts):
                count += 1
        return count

    def is_fixed_structure(self, lat: float, lon: float) -> Tuple[bool, int]:
        """Returns `(is_masked, repeat_pass_count)`."""
        for ela, elo, _lbl in self._nearby_external(lat, lon):
            if haversine_m(lat, lon, ela, elo) <= self.radius_m:
                return True, max(len(self._passes), self.min_passes)
        hits = self.repeat_count(lat, lon)
        n = len(self._passes)
        if n >= self.min_passes and (hits / n) >= self.persistence:
            return True, hits
        return False, hits

    def has_structure_in_box(self, south: float, west: float, north: float, east: float) -> bool:
        """True if any known external offshore structure lies within the given bounding box."""
        if not self._external:
            return False
        bi0, bj0 = self._bucket(south, west)
        bi1, bj1 = self._bucket(north, east)
        for bi in range(bi0, bi1 + 1):
            for bj in range(bj0, bj1 + 1):
                for ela, elo, _lbl in self._ext_grid.get((bi, bj), ()):
                    if south <= ela <= north and west <= elo <= east:
                        return True
        return False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "radius_m": self.radius_m,
            "min_passes": self.min_passes,
            "persistence": self.persistence,
            "passes": self._passes,
            "external": self._external,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "FixedStructureMask":
        mask = cls(
            radius_m=float(data.get("radius_m", FIXED_STRUCTURE_RADIUS_M)),
            min_passes=int(data.get("min_passes", FIXED_STRUCTURE_MIN_PASSES)),
            persistence=float(data.get("persistence", FIXED_STRUCTURE_PERSISTENCE)),
            external_structures=data.get("external") or (),
        )
        for p in (data.get("passes") or [])[-12:]:
            mask.record_pass(p)
        return mask


def evaluate_area_ais_coverage(
    cell_vessel_sets: Sequence[set],
    *,
    min_area_vessels: int = MIN_CELL_AIS_VESSELS_7D,
) -> Dict[str, Any]:
    """Assess whether an area has enough active terrestrial AIS reception to trust zero-AIS cells."""
    all_vessels: set = set()
    cells_with_ais = 0
    for s in cell_vessel_sets:
        if s:
            cells_with_ais += 1
            all_vessels.update(s)
    total_distinct = len(all_vessels)
    return {
        "distinct_ais_vessels": total_distinct,
        "cells_with_ais": cells_with_ais,
        "passes_reception_gate": total_distinct >= min_area_vessels,
    }


def fuse_sar_detections(
    detections: Sequence[SarDetection],
    ais_tracks: Mapping[str, Sequence[AisTrackPoint]],
    *,
    structure_mask: Optional[FixedStructureMask] = None,
    coverage_by_cell: Optional[Mapping[str, CellCoverage]] = None,
    default_coverage: Optional[CellCoverage] = None,
    suppress_in_port: bool = True,
    viirs_points: Sequence[Tuple[float, float]] = (),
) -> Dict[str, Any]:
    """Run the full false-positive suppression cascade and emit tiered dark candidates.

    Stages:
      1. Time-interpolated Hungarian SAR-to-AIS assignment (per swath timestamp)
      2. Fixed-structure suppression (repeat-pass + GFW offshore infrastructure)
      3. Port/anchorage suppression (GFW/World Port Index circles)
      4. Minimum vessel length gate (>= 50 m)
      5. AIS reception-coverage gate (>= 3 vessels/7d & >= 50% normal traffic)
      6. Radar score tiering (`high` >= 0.60, `possible` >= 0.45) + optional VIIRS corroboration
    """
    matched, nearest_dist = match_sar_to_ais(detections, ais_tracks)
    coverage_by_cell = coverage_by_cell or {}

    candidates: List[DarkVesselCandidate] = []
    in_port_count = 0
    suppressed = {
        "ais_matched": 0,
        "fixed_structure": 0,
        "too_small": 0,
        "low_ais_coverage": 0,
        "low_radar_score": 0,
    }

    for det in detections:
        if det.detection_id in matched:
            suppressed["ais_matched"] += 1
            continue

        is_fixed, repeat_cnt = (
            structure_mask.is_fixed_structure(det.lat, det.lon)
            if structure_mask is not None
            else (False, 0)
        )
        if is_fixed:
            suppressed["fixed_structure"] += 1
            continue

        if suppress_in_port and port_of(det.lat, det.lon) is not None:
            in_port_count += 1
            continue

        if det.estimated_length_m < MIN_DARK_VESSEL_LENGTH_M:
            suppressed["too_small"] += 1
            continue

        cov = coverage_by_cell.get(det.cell_id or "", default_coverage)
        if cov is None or not cov.passes_gate:
            suppressed["low_ais_coverage"] += 1
            continue

        if det.radar_score >= HIGH_TIER_MIN_SCORE:
            tier = "high"
        elif det.radar_score >= POSSIBLE_TIER_MIN_SCORE:
            tier = "possible"
        else:
            suppressed["low_radar_score"] += 1
            continue

        nd = nearest_dist.get(det.detection_id)
        nearest_viirs_m: Optional[float] = None
        if viirs_points:
            nearest_viirs_m = round(
                min(haversine_m(det.lat, det.lon, float(vla), float(vlo)) for vla, vlo in viirs_points),
                1,
            )
        viirs_corroborated = nearest_viirs_m is not None and nearest_viirs_m <= VIIRS_CORROBORATION_RADIUS_M

        evidence: Dict[str, Any] = {
            "radar_score": round(det.radar_score, 4),
            "nearest_ais_dist_m": nd,
            "cell_coverage_ratio": cov.coverage_ratio,
            "cell_vessels_7d": cov.vessels_7d,
            "repeat_pass_count": repeat_cnt,
            "estimated_length_m": round(det.estimated_length_m, 1),
            "viirs_corroborated": viirs_corroborated,
        }
        if nearest_viirs_m is not None:
            evidence["nearest_viirs_dist_m"] = nearest_viirs_m

        candidates.append(DarkVesselCandidate(
            detection_id=det.detection_id,
            lat=det.lat,
            lon=det.lon,
            scene_ts=det.scene_ts,
            estimated_length_m=round(det.estimated_length_m, 1),
            radar_score=round(det.radar_score, 4),
            nearest_ais_dist_m=nd,
            cell_coverage_ratio=cov.coverage_ratio,
            repeat_pass_count=repeat_cnt,
            tier=tier,
            evidence=evidence,
        ))

    if in_port_count > 0:
        suppressed["in_port"] = in_port_count

    return {
        "matched": matched,
        "candidates": candidates,
        "high_tier": [c for c in candidates if c.tier == "high"],
        "possible_tier": [c for c in candidates if c.tier == "possible"],
        "suppressed": suppressed,
        "in_port_suppressed": in_port_count,
    }


__all__ = [
    "AisTrackPoint",
    "BASE_MATCH_GATE_M",
    "CellCoverage",
    "DarkVesselCandidate",
    "FIXED_STRUCTURE_MIN_PASSES",
    "FIXED_STRUCTURE_RADIUS_M",
    "FixedStructureMask",
    "HIGH_TIER_MIN_SCORE",
    "MIN_CELL_AIS_VESSELS_7D",
    "MIN_CELL_COVERAGE_RATIO",
    "MIN_DARK_VESSEL_LENGTH_M",
    "POSSIBLE_TIER_MIN_SCORE",
    "SCENE_BUCKET_SEC",
    "SarDetection",
    "VIIRS_CORROBORATION_RADIUS_M",
    "evaluate_area_ais_coverage",
    "fuse_sar_detections",
    "interpolate_ais_position",
    "match_sar_to_ais",
    "stretched_match_gate_m",
]
