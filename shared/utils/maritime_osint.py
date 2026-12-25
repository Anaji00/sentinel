"""
shared/utils/maritime_osint.py

Phase 2 Maritime OSINT pure physics & behavioral detection engine:
  - Immutable vessel keying on IMO number (fallback to MMSI only when IMO absent)
  - Kinematic AIS spoofing checks (`ais-spoof-check` inspired):
      * Impossible implied speed (>1.5x vessel class max or >40 kts for tankers/bulk)
      * Impossible turn rates (deg/sec exceeding class limits at speed)
      * Overland coordinates (inland polygon point-in-land check)
      * GNSS circle-spoofing rings (constant radius + angular velocity)
      * Identity cloning (same MMSI >50 km apart within 5 minutes)
  - Ship-to-Ship (STS) transfer & loitering (<500 m, <3 kts, >=2 hours outside anchorages)
  - AIS-off gap events (>=6 hours silent in AIS-covered waters + draft change >=0.5 m)
  - Global Fishing Watch v3/v5 event & offshore infrastructure mask parsing

Pure Python, zero I/O — reusable across collector-ais, collector-sar, and enrichment.
"""
from __future__ import annotations

import math
from collections import OrderedDict
from dataclasses import dataclass, replace
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.entity_resolution import normalize_identifier

EARTH_RADIUS_M = 6_371_000.0
NM_TO_M = 1852.0
KTS_TO_MPS = 0.514444

# Vessel-class realistic top speeds (knots); >1.5x triggers impossible-speed spoof flag.
VESSEL_CLASS_MAX_SPEED_KTS: Dict[str, float] = {
    "tanker": 20.0,
    "oil_tanker": 20.0,
    "chemical_tanker": 20.0,
    "lng_carrier": 22.0,
    "bulk_carrier": 18.0,
    "cargo": 24.0,
    "container": 26.0,
    "fishing": 15.0,
    "tug": 16.0,
    "passenger": 32.0,
    "hsc": 45.0,
    "default": 28.0,
}

VESSEL_CLASS_MAX_TURN_DPS: Dict[str, float] = {
    "tanker": 3.0,
    "oil_tanker": 3.0,
    "bulk_carrier": 3.0,
    "lng_carrier": 3.0,
    "cargo": 4.0,
    "container": 3.5,
    "default": 6.0,
}

TANKER_OR_BULK_CLASSES = frozenset({"tanker", "oil_tanker", "chemical_tanker", "lng_carrier", "bulk_carrier"})
STS_ELIGIBLE_CLASSES = frozenset({"tanker", "oil_tanker", "chemical_tanker", "lng_carrier", "bulk_carrier", "cargo"})

# Thresholds from Phase 2 spec
TANKER_HARD_SPEED_CAP_KTS = 40.0
SPEED_MULTIPLIER_LIMIT = 1.5
CLONE_MAX_WINDOW_SEC = 300.0          # 5 minutes
CLONE_MIN_DISTANCE_M = 50_000.0       # 50 km
STS_MAX_SEPARATION_M = 500.0
STS_MAX_SPEED_KTS = 3.0
STS_MIN_DURATION_SEC = 2 * 3600.0     # 2 hours
DARK_GAP_MIN_HOURS = 6.0
DRAFT_CHANGE_MIN_M = 0.5

# Recognized major anchorages & ports (lat, lon, radius_m) excluded from open-sea STS alerts.
RECOGNIZED_ANCHORAGES: Tuple[Tuple[str, float, float, float], ...] = (
    ("Singapore Anchorages", 1.24, 103.85, 22_000.0),
    ("Rotterdam Europort", 51.96, 4.05, 18_000.0),
    ("Houston Ship Channel", 29.35, -94.75, 18_000.0),
    ("Fujairah Anchorage", 25.18, 56.45, 18_000.0),
    ("Ras Tanura", 26.67, 50.17, 15_000.0),
    ("Gibraltar Bay", 36.13, -5.38, 12_000.0),
    ("Shanghai Yangshan", 30.63, 122.07, 20_000.0),
    ("Port Said", 31.26, 32.32, 12_000.0),
    ("Jebel Ali", 25.01, 55.02, 12_000.0),
    ("Novorossiysk Port", 44.71, 37.80, 10_000.0),
)

# Conservative interior landmass bounding boxes (well inset from coastlines/straits so
# coastal ports & rivers never false-positive; catches inland GNSS spoofing jumps).
_INLAND_BOXES: Tuple[Tuple[str, float, float, float, float], ...] = (
    ("Interior Sahara", 18.0, 29.0, -5.0, 28.0),
    ("Interior Arabian Desert", 19.0, 27.5, 42.0, 48.0),
    ("Interior Iranian Plateau", 30.0, 35.5, 51.5, 59.5),
    ("Interior Central Asia", 39.0, 52.0, 58.0, 82.0),
    ("Interior Siberia / Russia", 55.0, 66.0, 42.0, 125.0),
    ("Interior Central Europe", 46.5, 51.0, 8.0, 22.0),
    ("Interior Continental US", 33.5, 46.5, -114.0, -92.0),
    ("Interior Australia", -30.0, -19.0, 121.0, 144.0),
    ("Interior Amazon / Brazil", -14.0, -2.0, -68.0, -51.0),
)


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in meters."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return EARTH_RADIUS_M * 2.0 * math.asin(math.sqrt(min(1.0, max(0.0, a))))


def vessel_state_key(imo: Any = None, mmsi: Any = None) -> Optional[str]:
    """Immutable vessel identity key: IMO number first, MMSI fallback only when IMO absent."""
    norm_imo = normalize_identifier("IMO", imo)
    if norm_imo:
        return norm_imo
    if mmsi is not None:
        digits = "".join(ch for ch in str(mmsi) if ch.isdigit())
        if len(digits) >= 7:
            return f"MMSI:{digits}"
    return None


def _norm_vessel_class(vclass: Optional[str]) -> str:
    low = str(vclass or "").strip().lower().replace(" ", "_").replace("-", "_")
    if "tanker" in low:
        return "tanker"
    if "bulk" in low:
        return "bulk_carrier"
    if "lng" in low or "lpg" in low:
        return "lng_carrier"
    if "container" in low:
        return "container"
    if "cargo" in low:
        return "cargo"
    if "fish" in low:
        return "fishing"
    if "passenger" in low or "cruise" in low:
        return "passenger"
    return low if low in VESSEL_CLASS_MAX_SPEED_KTS else "default"


def is_overland(lat: float, lon: float) -> Optional[str]:
    """Returns inland landmass name if coordinate sits clearly on land, else None."""
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return "invalid_coordinates"
    for name, s, n, w, e in _INLAND_BOXES:
        if s <= lat <= n and w <= lon <= e:
            return name
    return None


def in_recognized_anchorage(lat: float, lon: float) -> Optional[str]:
    """Returns anchorage/port name if position is inside a recognized anchorage, else None."""
    for name, alat, alon, rad_m in RECOGNIZED_ANCHORAGES:
        if haversine_m(lat, lon, alat, alon) <= rad_m:
            return name
    return None


@dataclass(frozen=True)
class AisFix:
    vessel_key: str
    mmsi: str
    lat: float
    lon: float
    ts: float                         # epoch seconds UTC
    sog_kts: Optional[float] = None
    cog_deg: Optional[float] = None
    heading_deg: Optional[float] = None
    draft_m: Optional[float] = None
    vessel_class: str = "default"
    imo: Optional[str] = None
    flag: Optional[str] = None
    name: Optional[str] = None


@dataclass(frozen=True)
class SpoofAlert:
    vessel_key: str
    mmsi: str
    kind: str                         # impossible_speed | impossible_turn | overland | circle_spoof | identity_cloning
    severity: float
    evidence: Dict[str, Any]


def ais_warning_tags(found: object) -> List[str]:
    """Event tags for the warnings the ship collector attached to a message; none when there are none."""
    if not isinstance(found, dict):
        return []
    tags = [f"ais_warning:{a['kind']}" for a in found.get("spoof_alerts") or () if isinstance(a, dict) and a.get("kind")]
    gap = found.get("dark_gap_draft")
    if isinstance(gap, dict):
        tags.append(f"ais_warning:silent_then_{gap.get('likely_action') or 'draft_change'}")
    tags += [f"ais_warning:{name}" for name in ("flag_hopped", "name_changed") if found.get(name)]
    # Single-source ship telemetry: a lead to check, not a confirmed fact.
    return sorted(set(tags)) + ["admiralty:C3"] if tags else []


def _angle_diff_deg(a: float, b: float) -> float:
    return abs(((b - a + 180.0) % 360.0) - 180.0)


def check_kinematic_spoof(prev: Optional[AisFix], curr: AisFix) -> List[SpoofAlert]:
    """Run kinematic AIS spoofing checks inspired by `ais-spoof-check` on a new fix."""
    alerts: List[SpoofAlert] = []
    vcls = _norm_vessel_class(curr.vessel_class)

    # 1. Overland coordinates
    land = is_overland(curr.lat, curr.lon)
    if land:
        alerts.append(SpoofAlert(
            vessel_key=curr.vessel_key,
            mmsi=curr.mmsi,
            kind="overland",
            severity=0.95,
            evidence={"region": land, "lat": curr.lat, "lon": curr.lon},
        ))

    if prev is None:
        return alerts

    dt = curr.ts - prev.ts
    if dt <= 0:
        return alerts

    dist_m = haversine_m(prev.lat, prev.lon, curr.lat, curr.lon)

    # 2. Identity cloning: same MMSI reporting >50 km apart within <=5 minutes
    if prev.mmsi == curr.mmsi and dt <= CLONE_MAX_WINDOW_SEC and dist_m > CLONE_MIN_DISTANCE_M:
        alerts.append(SpoofAlert(
            vessel_key=curr.vessel_key,
            mmsi=curr.mmsi,
            kind="identity_cloning",
            severity=0.98,
            evidence={
                "distance_km": round(dist_m / 1000.0, 2),
                "elapsed_sec": round(dt, 1),
                "from": (prev.lat, prev.lon),
                "to": (curr.lat, curr.lon),
            },
        ))

    # 3. Impossible implied speed (>1.5x class max OR >40 kts for tankers/bulk carriers)
    if 15.0 <= dt <= 6 * 3600.0:
        implied_kts = (dist_m / NM_TO_M) / (dt / 3600.0)
        class_max = VESSEL_CLASS_MAX_SPEED_KTS.get(vcls, VESSEL_CLASS_MAX_SPEED_KTS["default"])
        limit_kts = SPEED_MULTIPLIER_LIMIT * class_max
        if vcls in TANKER_OR_BULK_CLASSES:
            limit_kts = min(limit_kts, TANKER_HARD_SPEED_CAP_KTS)
        if implied_kts > limit_kts:
            alerts.append(SpoofAlert(
                vessel_key=curr.vessel_key,
                mmsi=curr.mmsi,
                kind="impossible_speed",
                severity=min(1.0, 0.70 + 0.01 * min(30.0, implied_kts - limit_kts)),
                evidence={
                    "implied_kts": round(implied_kts, 2),
                    "limit_kts": round(limit_kts, 2),
                    "vessel_class": vcls,
                    "distance_nm": round(dist_m / NM_TO_M, 2),
                    "elapsed_sec": round(dt, 1),
                },
            ))

    # 4. Impossible turn rate (only when moving >=5 kts over 5s..120s step)
    if 5.0 <= dt <= 120.0 and (curr.sog_kts or 0.0) >= 5.0:
        a0 = prev.cog_deg if prev.cog_deg is not None else prev.heading_deg
        a1 = curr.cog_deg if curr.cog_deg is not None else curr.heading_deg
        if a0 is not None and a1 is not None:
            turn_dps = _angle_diff_deg(a0, a1) / dt
            max_dps = VESSEL_CLASS_MAX_TURN_DPS.get(vcls, VESSEL_CLASS_MAX_TURN_DPS["default"])
            if turn_dps > max_dps:
                alerts.append(SpoofAlert(
                    vessel_key=curr.vessel_key,
                    mmsi=curr.mmsi,
                    kind="impossible_turn",
                    severity=0.80,
                    evidence={
                        "turn_rate_dps": round(turn_dps, 2),
                        "limit_dps": max_dps,
                        "sog_kts": curr.sog_kts,
                        "elapsed_sec": round(dt, 1),
                    },
                ))

    return alerts


def detect_circle_spoofing(track: Sequence[AisFix], *, min_points: int = 6) -> Optional[SpoofAlert]:
    """Detect GNSS circle-spoofing rings (constant radius + constant angular velocity).

    Projects lat/lon to local tangent meters and solves Kåsa algebraic circle fit.
    """
    if len(track) < min_points:
        return None
    ordered = sorted(track, key=lambda p: p.ts)
    lat0 = sum(p.lat for p in ordered) / len(ordered)
    lon0 = sum(p.lon for p in ordered) / len(ordered)
    cos_lat = max(0.1, math.cos(math.radians(lat0)))
    xs = [(p.lon - lon0) * 111_320.0 * cos_lat for p in ordered]
    ys = [(p.lat - lat0) * 110_540.0 for p in ordered]

    # Solve 3x3 normal equations for x^2 + y^2 = a*x + b*y + c via Cramer's rule
    n = float(len(xs))
    sx, sy = sum(xs), sum(ys)
    sxx = sum(x * x for x in xs)
    syy = sum(y * y for y in ys)
    sxy = sum(x * y for x, y in zip(xs, ys))
    rhs = [x * x + y * y for x, y in zip(xs, ys)]
    sxr = sum(x * r for x, r in zip(xs, rhs))
    syr = sum(y * r for y, r in zip(ys, rhs))
    sr = sum(rhs)

    def _det3(m: List[List[float]]) -> float:
        return (
            m[0][0] * (m[1][1] * m[2][2] - m[1][2] * m[2][1])
            - m[0][1] * (m[1][0] * m[2][2] - m[1][2] * m[2][0])
            + m[0][2] * (m[1][0] * m[2][1] - m[1][1] * m[2][0])
        )

    A = [[sxx, sxy, sx], [sxy, syy, sy], [sx, sy, n]]
    det = _det3(A)
    if abs(det) < 1e-6:
        return None
    a = _det3([[sxr, sxy, sx], [syr, syy, sy], [sr, sy, n]]) / det
    b = _det3([[sxx, sxr, sx], [sxy, syr, sy], [sx, sr, n]]) / det
    c = _det3([[sxx, sxy, sxr], [sxy, syy, syr], [sx, sy, sr]]) / det
    cx, cy = a / 2.0, b / 2.0
    r2 = c + cx * cx + cy * cy
    if r2 <= 0:
        return None
    mean_r = math.sqrt(r2)
    if not (100.0 <= mean_r <= 50_000.0):
        return None

    radii = [math.hypot(x - cx, y - cy) for x, y in zip(xs, ys)]
    r_avg = sum(radii) / len(radii)
    r_sd = math.sqrt(sum((r - r_avg) ** 2 for r in radii) / len(radii))
    cv_r = r_sd / r_avg if r_avg > 0 else 1.0
    if cv_r > 0.12:
        return None

    # Check consistent angular velocity and >= 90 deg total sweep
    angles = [math.atan2(y - cy, x - cx) for x, y in zip(xs, ys)]
    omegas: List[float] = []
    total_sweep = 0.0
    for i in range(1, len(ordered)):
        dt = ordered[i].ts - ordered[i - 1].ts
        if dt <= 0:
            continue
        da = ((angles[i] - angles[i - 1] + math.pi) % (2.0 * math.pi)) - math.pi
        total_sweep += da
        omegas.append(da / dt)
    if len(omegas) < min_points - 1 or abs(math.degrees(total_sweep)) < 90.0:
        return None
    mean_w = sum(omegas) / len(omegas)
    if abs(mean_w) < 1e-6:
        return None
    sd_w = math.sqrt(sum((w - mean_w) ** 2 for w in omegas) / len(omegas))
    cv_w = sd_w / abs(mean_w)
    if cv_w > 0.25:
        return None

    last = ordered[-1]
    return SpoofAlert(
        vessel_key=last.vessel_key,
        mmsi=last.mmsi,
        kind="circle_spoof",
        severity=0.95,
        evidence={
            "radius_m": round(r_avg, 1),
            "radius_cv": round(cv_r, 4),
            "omega_cv": round(cv_w, 4),
            "sweep_deg": round(abs(math.degrees(total_sweep)), 1),
            "points": len(ordered),
            "center_lat": round(lat0 + cy / 110_540.0, 5),
            "center_lon": round(lon0 + cx / (111_320.0 * cos_lat), 5),
        },
    )


@dataclass(frozen=True)
class StsEvent:
    vessel_a: str
    vessel_b: str
    start_ts: float
    end_ts: float
    duration_hours: float
    min_separation_m: float
    lat: float
    lon: float


def detect_sts_pairs(
    tracks_by_vessel: Mapping[str, Sequence[AisFix]],
    *,
    max_separation_m: float = STS_MAX_SEPARATION_M,
    max_speed_kts: float = STS_MAX_SPEED_KTS,
    min_duration_sec: float = STS_MIN_DURATION_SEC,
    time_tolerance_sec: float = 900.0,
) -> List[StsEvent]:
    """Detect tanker/cargo pairs holding <500 m at <3 kts for >=2 h outside anchorages."""
    keys = sorted(tracks_by_vessel.keys())
    out: List[StsEvent] = []
    for i, ka in enumerate(keys):
        ta = sorted(tracks_by_vessel[ka], key=lambda f: f.ts)
        if not ta or _norm_vessel_class(ta[-1].vessel_class) not in STS_ELIGIBLE_CLASSES:
            continue
        for kb in keys[i + 1:]:
            tb = sorted(tracks_by_vessel[kb], key=lambda f: f.ts)
            if not tb or _norm_vessel_class(tb[-1].vessel_class) not in STS_ELIGIBLE_CLASSES:
                continue
            matched: List[Tuple[float, float, float, float]] = []  # (ts, dist_m, mid_lat, mid_lon)
            for fa in ta:
                if (fa.sog_kts or 0.0) >= max_speed_kts:
                    continue
                if in_recognized_anchorage(fa.lat, fa.lon):
                    continue
                # Nearest-in-time fix of vessel B within tolerance
                best_b = min(tb, key=lambda fb: abs(fb.ts - fa.ts))
                if abs(best_b.ts - fa.ts) > time_tolerance_sec:
                    continue
                if (best_b.sog_kts or 0.0) >= max_speed_kts:
                    continue
                dist = haversine_m(fa.lat, fa.lon, best_b.lat, best_b.lon)
                if dist < max_separation_m:
                    mlat = (fa.lat + best_b.lat) / 2.0
                    mlon = (fa.lon + best_b.lon) / 2.0
                    if not in_recognized_anchorage(mlat, mlon):
                        matched.append((fa.ts, dist, mlat, mlon))
            if len(matched) < 2:
                continue
            dur = matched[-1][0] - matched[0][0]
            if dur >= min_duration_sec:
                out.append(StsEvent(
                    vessel_a=ka,
                    vessel_b=kb,
                    start_ts=matched[0][0],
                    end_ts=matched[-1][0],
                    duration_hours=round(dur / 3600.0, 2),
                    min_separation_m=round(min(m[1] for m in matched), 1),
                    lat=round(matched[-1][2], 5),
                    lon=round(matched[-1][3], 5),
                ))
    return out


@dataclass(frozen=True)
class DarkGapDraftEvent:
    vessel_key: str
    mmsi: str
    gap_hours: float
    draft_before_m: float
    draft_after_m: float
    draft_delta_m: float
    lat: float
    lon: float
    likely_action: str                # "loaded" | "discharged"


def detect_ais_gap_with_draft_change(
    prev: AisFix,
    curr: AisFix,
    *,
    ais_covered_waters: bool = True,
    min_gap_hours: float = DARK_GAP_MIN_HOURS,
    min_draft_delta_m: float = DRAFT_CHANGE_MIN_M,
) -> Optional[DarkGapDraftEvent]:
    """Flag >=6 h AIS silence in covered waters followed by >=0.5 m draught change."""
    if not ais_covered_waters:
        return None
    gap_h = (curr.ts - prev.ts) / 3600.0
    if gap_h < min_gap_hours:
        return None
    if prev.draft_m is None or curr.draft_m is None:
        return None
    delta = curr.draft_m - prev.draft_m
    if abs(delta) < min_draft_delta_m:
        return None
    return DarkGapDraftEvent(
        vessel_key=curr.vessel_key,
        mmsi=curr.mmsi,
        gap_hours=round(gap_h, 2),
        draft_before_m=prev.draft_m,
        draft_after_m=curr.draft_m,
        draft_delta_m=round(delta, 2),
        lat=curr.lat,
        lon=curr.lon,
        likely_action="loaded" if delta > 0 else "discharged",
    )


class VesselStateTracker:
    """In-memory IMO-keyed vessel state tracker for collector-ais / enrichment."""

    def __init__(
        self,
        *,
        max_track_points: int = 24,
        max_vessels: int = 20_000,
        ttl_sec: float = 7 * 86400.0,
    ) -> None:
        self.max_track_points = max_track_points
        self.max_vessels = max(1, int(max_vessels))
        self.ttl_sec = float(ttl_sec)
        self._mmsi_to_imo: Dict[str, str] = {}
        self._last_fix: Dict[str, AisFix] = {}
        self._tracks: Dict[str, List[AisFix]] = {}
        self._identity_history: Dict[str, Dict[str, List[str]]] = {}
        self._last_known_draft: Dict[str, float] = {}
        self._last_seen: "OrderedDict[str, float]" = OrderedDict()

    def _evict_vessel(self, vkey: str) -> None:
        self._last_seen.pop(vkey, None)
        self._last_fix.pop(vkey, None)
        self._tracks.pop(vkey, None)
        hist = self._identity_history.pop(vkey, None)
        self._last_known_draft.pop(vkey, None)
        if hist:
            for mmsi_val in hist.get("mmsis", ()):
                mapped_imo = self._mmsi_to_imo.get(mmsi_val)
                if mapped_imo and vessel_state_key(mapped_imo, mmsi_val) == vkey:
                    self._mmsi_to_imo.pop(mmsi_val, None)
        if vkey.isdigit():
            self._mmsi_to_imo.pop(vkey, None)

    def _touch_and_evict(self, vkey: str, now_ts: float) -> None:
        self._last_seen[vkey] = now_ts
        self._last_seen.move_to_end(vkey)
        while self._last_seen:
            oldest_key, oldest_ts = next(iter(self._last_seen.items()))
            if len(self._last_seen) > self.max_vessels or (self.ttl_sec > 0 and (now_ts - oldest_ts) > self.ttl_sec):
                self._evict_vessel(oldest_key)
            else:
                break

    def register_static(
        self,
        *,
        imo: Any = None,
        mmsi: Any = None,
        flag: Optional[str] = None,
        name: Optional[str] = None,
        draft_m: Optional[float] = None,
    ) -> Optional[str]:
        norm_imo = normalize_identifier("IMO", imo)
        mmsi_s = "".join(ch for ch in str(mmsi or "") if ch.isdigit())
        if norm_imo and mmsi_s:
            self._mmsi_to_imo[mmsi_s] = norm_imo
        vkey = vessel_state_key(norm_imo or self._mmsi_to_imo.get(mmsi_s), mmsi_s)
        if not vkey:
            return None
        hist = self._identity_history.setdefault(vkey, {"mmsis": [], "flags": [], "names": []})
        if mmsi_s and mmsi_s not in hist["mmsis"]:
            hist["mmsis"].append(mmsi_s)
        if flag and flag not in hist["flags"]:
            hist["flags"].append(flag)
        if name and name not in hist["names"]:
            hist["names"].append(name)
        if draft_m is not None:
            self._last_known_draft[vkey] = float(draft_m)
        return vkey

    def ingest_fix(
        self, fix: AisFix, *, ais_covered_waters: bool = True, delivering_since: Optional[float] = None,
    ) -> Dict[str, Any]:
        """`delivering_since`: when the feed last came back. A silence that began before it is the feed's, not the ship's."""
        mmsi_s = "".join(ch for ch in str(fix.mmsi or "") if ch.isdigit()) or fix.mmsi
        norm_imo = normalize_identifier("IMO", fix.imo) or self._mmsi_to_imo.get(mmsi_s)
        if norm_imo and mmsi_s:
            self._mmsi_to_imo[mmsi_s] = norm_imo
        vkey = vessel_state_key(norm_imo, mmsi_s) or fix.vessel_key
        canonical_fix = AisFix(
            vessel_key=vkey, mmsi=mmsi_s, lat=fix.lat, lon=fix.lon, ts=fix.ts,
            sog_kts=fix.sog_kts, cog_deg=fix.cog_deg, heading_deg=fix.heading_deg,
            draft_m=fix.draft_m, vessel_class=fix.vessel_class, imo=norm_imo,
            flag=fix.flag, name=fix.name,
        )
        self.register_static(imo=norm_imo, mmsi=mmsi_s, flag=fix.flag, name=fix.name)

        prev = self._last_fix.get(vkey)
        spoof_alerts = check_kinematic_spoof(prev, canonical_fix)
        prev_for_draft = prev
        if prev_for_draft is not None and prev_for_draft.draft_m is None and vkey in self._last_known_draft:
            prev_for_draft = replace(prev_for_draft, draft_m=self._last_known_draft[vkey])
        if prev is not None and delivering_since is not None and prev.ts < delivering_since:
            ais_covered_waters = False
        dark_draft = (
            detect_ais_gap_with_draft_change(prev_for_draft, canonical_fix, ais_covered_waters=ais_covered_waters)
            if prev_for_draft
            else None
        )

        buf = self._tracks.setdefault(vkey, [])
        buf.append(canonical_fix)
        if len(buf) > self.max_track_points:
            del buf[:-self.max_track_points]
        circle = detect_circle_spoofing(buf)
        if circle:
            spoof_alerts.append(circle)
        if canonical_fix.draft_m is not None:
            self._last_known_draft[vkey] = canonical_fix.draft_m
        self._last_fix[vkey] = canonical_fix
        self._touch_and_evict(vkey, float(canonical_fix.ts))

        hist = self._identity_history.get(vkey, {})
        return {
            "vessel_key": vkey,
            "spoof_alerts": spoof_alerts,
            "dark_gap_draft": dark_draft,
            "flag_hopped": len(hist.get("flags", ())) > 1,
            "name_changed": len(hist.get("names", ())) > 1,
        }


# ── Global Fishing Watch v3/v5 Offshore Infrastructure & Distance Filter ─────

GFW_INFRA_DATASET = "public-global-sar-fixed-infrastructure:latest"
MIN_DISTANCE_FROM_PORT_KM = 10.0


def filter_gfw_event_distance(entry: Mapping[str, Any], *, min_port_km: float = MIN_DISTANCE_FROM_PORT_KM) -> bool:
    """Keep GFW v3/v5 events strictly outside port noise (`distance_from_port_km >= min_port_km`)."""
    dist = entry.get("distances") if isinstance(entry.get("distances"), dict) else {}
    km = dist.get("startDistanceFromPortKm")
    if km is None:
        km = entry.get("distance_from_port_km")
    if km is None:
        return True
    try:
        return float(km) >= min_port_km
    except (TypeError, ValueError):
        return True


def parse_gfw_infrastructure_mask(payload: Mapping[str, Any]) -> List[Tuple[float, float, str]]:
    """Parse GFW Sentinel-1/2 offshore fixed-infrastructure rows -> (lat, lon, label)."""
    rows = payload.get("entries") or payload.get("features") or payload.get("data") or []
    out: List[Tuple[float, float, str]] = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        geom = r.get("geometry") if isinstance(r.get("geometry"), dict) else {}
        coords = geom.get("coordinates") if isinstance(geom.get("coordinates"), (list, tuple)) else None
        if coords and len(coords) >= 2:
            lon, lat = float(coords[0]), float(coords[1])
            label = str((r.get("properties") or {}).get("label") or "gfw_infra")
            out.append((lat, lon, label))
        elif r.get("lat") is not None and r.get("lon") is not None:
            out.append((float(r["lat"]), float(r["lon"]), str(r.get("label") or "gfw_infra")))
    return out


__all__ = [
    "AisFix",
    "CLONE_MAX_WINDOW_SEC",
    "CLONE_MIN_DISTANCE_M",
    "DARK_GAP_MIN_HOURS",
    "DRAFT_CHANGE_MIN_M",
    "DarkGapDraftEvent",
    "GFW_INFRA_DATASET",
    "MIN_DISTANCE_FROM_PORT_KM",
    "RECOGNIZED_ANCHORAGES",
    "STS_MAX_SEPARATION_M",
    "STS_MAX_SPEED_KTS",
    "STS_MIN_DURATION_SEC",
    "SpoofAlert",
    "StsEvent",
    "VESSEL_CLASS_MAX_SPEED_KTS",
    "VesselStateTracker",
    "check_kinematic_spoof",
    "detect_ais_gap_with_draft_change",
    "detect_circle_spoofing",
    "detect_sts_pairs",
    "filter_gfw_event_distance",
    "haversine_m",
    "in_recognized_anchorage",
    "is_overland",
    "parse_gfw_infrastructure_mask",
    "vessel_state_key",
]
