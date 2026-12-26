"""
shared/utils/aviation_behavior.py

Behavioral Trajectory & Airspace Analytics (inspired by `traffic` patterns):
  1. Orbit / Holding / ISR / Aerial-Refueling Loitering Detector (`OrbitTracker`):
     Detects military/tanker/recon aircraft executing cumulative heading turn
     >= 540 deg inside a <= 25 km bounding radius over >= 20 minutes, firing once
     per state transition (never spamming fixes).
  2. Regional Military Airlift & Tanker Surge Z-Scores (`TheaterSurgeDetector`):
     Tracks 5 strategic theaters (Middle East, Eastern Europe, Taiwan Strait,
     South China Sea, Red Sea) against a 30-day diurnal baseline, emitting a
     single structured theater-surge alert when Z >= 2.0 instead of per-aircraft
     chatter.
  3. Commercial Airspace Diversion / Corridor Closure Detector
     (`AirspaceDiversionDetector`): Detects sudden corridor emptying or route
     detours around conflict polygons (`regions.geojson`) and quantifies airline
     fuel-burn & disruption impact via `shared/utils/airlines.py`.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict, deque
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Collection, Deque, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.airlines import estimate_airspace_disruption_impact, operator_ticker
from shared.utils.aviation_registry import AircraftClassification
from shared.utils.corpjet_osint import haversine_km

ORBIT_MIN_CUM_TURN_DEG = 540.0
ORBIT_MAX_RADIUS_KM = 25.0
ORBIT_MIN_DURATION_SEC = 20 * 60  # 20 minutes
ORBIT_WINDOW_SEC = 90 * 60        # 90 minute rolling track buffer
ORBIT_COOLDOWN_SEC = 60 * 60      # Don't re-emit same orbit for 1 hour

THEATER_SURGE_Z_THRESHOLD = 2.0
THEATER_MIN_AIRCRAFT = 3

# 5 strategic military theaters: name -> (lamin, lamax, lomin, lomax)
MILITARY_THEATERS: Dict[str, Tuple[float, float, float, float]] = {
    "Middle East": (22.0, 38.0, 34.0, 62.0),
    "Eastern Europe": (42.0, 56.0, 19.0, 42.0),
    "Taiwan Strait": (21.0, 27.0, 117.5, 123.5),
    "South China Sea": (4.0, 22.0, 106.0, 121.0),
    "Red Sea": (11.0, 30.0, 32.0, 46.0),
}

# Free unfiltered community readsb/tar1090 v2 military endpoints (zero OpenSky credit burn)
MIL_FEED_URLS: Tuple[str, ...] = (
    "https://api.adsb.lol/v2/mil",
    "https://api.airplanes.live/v2/mil",
    "https://opendata.adsb.fi/api/v2/mil",
)
_FT_TO_M = 0.3048
_KTS_TO_MS = 0.514444


def _finite_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def parse_readsb_v2_aircraft(payload: Mapping[str, Any], *, server_time: Optional[float] = None) -> List[Dict[str, Any]]:
    """Normalize a readsb/tar1090 `/v2/mil` JSON payload (`ac` array) into OpenSky-compatible dicts."""
    if not isinstance(payload, Mapping):
        return []
    now_ts = _finite_float(server_time)
    if now_ts is None:
        now_ts = _finite_float(payload.get("now")) or 0.0
    if now_ts > 1e11:
        now_ts = now_ts / 1000.0
    ac_list = payload.get("ac")
    if not isinstance(ac_list, (list, tuple)):
        return []
    out: List[Dict[str, Any]] = []
    for ac in ac_list:
        if not isinstance(ac, Mapping):
            continue
        icao24 = str(ac.get("hex") or "").strip().lstrip("~").lower()
        lat = _finite_float(ac.get("lat"))
        lon = _finite_float(ac.get("lon"))
        if not icao24 or lat is None or lon is None:
            continue
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            continue
        alt_raw = ac.get("alt_baro")
        on_ground = str(alt_raw).strip().lower() == "ground"
        alt_ft = _finite_float(alt_raw)
        alt_m = 0.0 if on_ground else (alt_ft * _FT_TO_M if alt_ft is not None else None)
        gs_kts = _finite_float(ac.get("gs"))
        vel_ms = gs_kts * _KTS_TO_MS if gs_kts is not None else None
        seen_pos = _finite_float(ac.get("seen_pos"))
        if seen_pos is None:
            seen_pos = _finite_float(ac.get("seen")) or 0.0
        obs_ts = (now_ts - seen_pos) if now_ts > 0 else None
        track_deg = _finite_float(ac.get("track"))
        out.append({
            "icao24": icao24,
            "callsign": str(ac.get("flight") or "").strip() or None,
            "origin_country": str(ac.get("r") or "").strip() or None,
            "registration": str(ac.get("r") or "").strip() or None,
            "icao_type": str(ac.get("t") or "").strip().upper() or None,
            "time_position": obs_ts,
            "last_contact": obs_ts,
            "longitude": lon,
            "latitude": lat,
            "baro_altitude": alt_m,
            "on_ground": on_ground,
            "velocity": vel_ms,
            "true_track": track_deg,
            "vertical_rate": None,
            "geo_altitude": None,
            "squawk": str(ac.get("squawk") or "").strip() or None,
            "nic": ac.get("nic"),
            "nac_p": ac.get("nac_p"),
            "position_source": 0,
            "is_mil_feed": True,
        })
    return out


def theater_for(lat: float, lon: float) -> Optional[str]:
    for name, (lamin, lamax, lomin, lomax) in MILITARY_THEATERS.items():
        if lamin <= lat <= lamax and lomin <= lon <= lomax:
            return name
    return None


def _angular_diff_deg(a: float, b: float) -> float:
    """Shortest signed angular step from heading `a` to `b` in [-180, 180]."""
    d = (b - a + 180.0) % 360.0 - 180.0
    return d


@dataclass(frozen=True)
class TrackPoint:
    ts: float
    lat: float
    lon: float
    heading_deg: float
    altitude_m: Optional[float] = None


@dataclass(frozen=True)
class OrbitAnomaly:
    icao24: str
    callsign: Optional[str]
    category: str
    role: str
    theater: Optional[str]
    center_lat: float
    center_lon: float
    bounding_radius_km: float
    cumulative_turn_deg: float
    duration_sec: float
    detected_at: str

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


class OrbitTracker:
    """Detects ISR / aerial-refueling / holding orbits strictly for military/tanker/recon aircraft."""

    def __init__(self) -> None:
        self._tracks: Dict[str, Deque[TrackPoint]] = defaultdict(deque)
        self._last_alert_ts: Dict[str, float] = {}
        self._swept_at = 0.0

    def _forget_stale(self, ts: float) -> None:
        """Drops aircraft with no fix inside the window and finished cooldowns, so a long-running collector doesn't keep every airframe."""
        if ts - self._swept_at < ORBIT_COOLDOWN_SEC / 6:
            return
        self._swept_at = ts
        for key in [k for k, b in self._tracks.items() if not b or b[-1].ts < ts - ORBIT_WINDOW_SEC]:
            del self._tracks[key]
        for key in [k for k, at in self._last_alert_ts.items() if at <= ts - ORBIT_COOLDOWN_SEC]:
            del self._last_alert_ts[key]

    def _circle(self, key: str) -> Optional[Tuple[float, float, float, float, float]]:
        """(centre lat, centre lon, radius km, degrees turned, seconds) while the track held is a circle, else None."""
        buf = self._tracks.get(key)
        if not buf or len(buf) < 4:
            return None

        duration = buf[-1].ts - buf[0].ts
        if duration < ORBIT_MIN_DURATION_SEC:
            return None

        # Compute centroid & max bounding radius
        c_lat = sum(p.lat for p in buf) / len(buf)
        c_lon = sum(p.lon for p in buf) / len(buf)
        max_radius = max(haversine_km(c_lat, c_lon, p.lat, p.lon) for p in buf)
        if max_radius > ORBIT_MAX_RADIUS_KM:
            return None

        # Cumulative heading turn (absolute turn accumulated across segments)
        cum_turn = 0.0
        for i in range(1, len(buf)):
            cum_turn += abs(_angular_diff_deg(buf[i - 1].heading_deg, buf[i].heading_deg))

        if cum_turn < ORBIT_MIN_CUM_TURN_DEG:
            return None
        return c_lat, c_lon, max_radius, cum_turn, duration

    def is_circling(self, icao24: str) -> bool:
        """Whether an aircraft is in a circle now, for the maps. observe() reports one only once an hour."""
        return self._circle(str(icao24 or "").strip().lower()) is not None

    def observe(
        self,
        *,
        icao24: str,
        callsign: Optional[str],
        classification: AircraftClassification,
        lat: float,
        lon: float,
        heading_deg: Optional[float],
        ts: float,
        altitude_m: Optional[float] = None,
    ) -> Optional[OrbitAnomaly]:
        """Add one fix; return OrbitAnomaly only on a verified state transition."""
        if not (classification.is_military or classification.is_tanker_or_isr):
            return None
        if heading_deg is None:
            return None

        key = str(icao24 or "").strip().lower()
        self._forget_stale(float(ts))
        buf = self._tracks[key]
        buf.append(TrackPoint(ts=float(ts), lat=float(lat), lon=float(lon), heading_deg=float(heading_deg) % 360.0, altitude_m=altitude_m))

        cutoff = float(ts) - ORBIT_WINDOW_SEC
        while buf and buf[0].ts < cutoff:
            buf.popleft()

        circle = self._circle(key)
        if circle is None:
            return None
        c_lat, c_lon, max_radius, cum_turn, duration = circle

        last_emitted = self._last_alert_ts.get(key, 0.0)
        if float(ts) - last_emitted < ORBIT_COOLDOWN_SEC:
            return None

        self._last_alert_ts[key] = float(ts)
        return OrbitAnomaly(
            icao24=key,
            callsign=callsign,
            category=classification.category,
            role=classification.role or "military",
            theater=theater_for(c_lat, c_lon),
            center_lat=round(c_lat, 4),
            center_lon=round(c_lon, 4),
            bounding_radius_km=round(max_radius, 2),
            cumulative_turn_deg=round(cum_turn, 1),
            duration_sec=round(duration, 1),
            detected_at=datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat(),
        )


@dataclass(frozen=True)
class TheaterSurgeAlert:
    theater: str
    observed_count: int
    tanker_count: int
    airlift_count: int
    isr_count: int
    diurnal_bucket: int
    baseline_mean: float
    baseline_std: float
    z_score: float
    detected_at: str

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


class TheaterSurgeDetector:
    """Computes Regional Military Airlift & Tanker Surge Z-scores vs a 30-day diurnal baseline."""

    def __init__(self, *, bucket_hours: int = 4, max_history_days: int = 30) -> None:
        self.bucket_hours = max(1, int(bucket_hours))
        self.max_samples = max(7, int(max_history_days))
        # (theater, diurnal_bucket) -> deque of prior daily counts
        self._baseline: Dict[Tuple[str, int], Deque[float]] = defaultdict(lambda: deque(maxlen=self.max_samples))

    def bucket_for(self, ts: float) -> int:
        dt = datetime.fromtimestamp(float(ts), tz=timezone.utc)
        return dt.hour // self.bucket_hours

    def seed_baseline(self, theater: str, diurnal_bucket: int, historical_counts: Sequence[float]) -> None:
        buf = self._baseline[(theater, int(diurnal_bucket))]
        for c in historical_counts:
            buf.append(float(c))

    def evaluate_sweep(
        self,
        aircraft: Sequence[Tuple[float, float, AircraftClassification]],
        *,
        ts: float,
        update_baseline: bool = True,
        not_heard: Collection[str] = (),
    ) -> List[TheaterSurgeAlert]:
        """Aggregate military/tanker/airlift/ISR counts by theater and emit structured surge alerts only. Theaters in `not_heard` are neither
        judged nor learned from: a count taken while reception was down lowers the baseline, and its return then reads as a surge."""
        bucket = self.bucket_for(ts)
        counts: Dict[str, Dict[str, int]] = {
            th: {"total": 0, "tanker": 0, "airlift": 0, "isr": 0}
            for th in MILITARY_THEATERS
        }
        for lat, lon, cls in aircraft:
            if not (cls.is_military or cls.is_tanker_or_isr or cls.is_airlift):
                continue
            th = theater_for(lat, lon)
            if not th:
                continue
            counts[th]["total"] += 1
            if cls.role == "tanker":
                counts[th]["tanker"] += 1
            elif cls.role == "airlift":
                counts[th]["airlift"] += 1
            elif cls.role == "isr":
                counts[th]["isr"] += 1

        alerts: List[TheaterSurgeAlert] = []
        iso_now = datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat()
        for th, c in counts.items():
            if th in not_heard:
                continue
            obs = float(c["total"])
            buf = self._baseline[(th, bucket)]
            if len(buf) >= 5 and obs >= THEATER_MIN_AIRCRAFT:
                mean = sum(buf) / len(buf)
                var = sum((x - mean) ** 2 for x in buf) / max(1, len(buf) - 1)
                std = math.sqrt(var) if var > 0 else 1.0
                z = (obs - mean) / max(std, 0.5)
                if z >= THEATER_SURGE_Z_THRESHOLD:
                    alerts.append(
                        TheaterSurgeAlert(
                            theater=th,
                            observed_count=int(obs),
                            tanker_count=c["tanker"],
                            airlift_count=c["airlift"],
                            isr_count=c["isr"],
                            diurnal_bucket=bucket,
                            baseline_mean=round(mean, 2),
                            baseline_std=round(std, 2),
                            z_score=round(z, 2),
                            detected_at=iso_now,
                        )
                    )
            if update_baseline:
                buf.append(obs)
        return alerts


def point_in_ring(lat: float, lon: float, ring: Sequence[Sequence[float]]) -> bool:
    """Ray-casting point-in-polygon check for GeoJSON `[lon, lat]` rings."""
    inside = False
    n = len(ring)
    if n < 3:
        return False
    j = n - 1
    for i in range(n):
        xi, yi = float(ring[i][0]), float(ring[i][1])
        xj, yj = float(ring[j][0]), float(ring[j][1])
        if ((yi > lat) != (yj > lat)) and (lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi):
            inside = not inside
        j = i
    return inside


def load_conflict_polygons(geojson_path: Optional[Path] = None) -> Dict[str, List[List[float]]]:
    """Load outer polygon rings from `regions.geojson`."""
    path = geojson_path or (Path(__file__).resolve().parents[2] / "regions.geojson")
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    out: Dict[str, List[List[float]]] = {}
    for feat in data.get("features") or []:
        props = feat.get("properties") or {}
        name = str(props.get("name") or props.get("region") or "").strip()
        geom = feat.get("geometry") or {}
        gtype = geom.get("type")
        coords = geom.get("coordinates") or []
        if not name or not coords:
            continue
        if gtype == "Polygon" and coords:
            out[name] = coords[0]
        elif gtype == "MultiPolygon" and coords and coords[0]:
            out[name] = coords[0][0]
    return out


@dataclass(frozen=True)
class AirspaceDiversionAlert:
    corridor_name: str
    anomaly_kind: str  # "corridor_emptying" | "route_detour"
    baseline_commercial_count: float
    observed_commercial_count: int
    drop_ratio: float
    estimated_detour_nm: float
    airline_impacts: List[Dict[str, Any]]
    detected_at: str

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


class AirspaceDiversionDetector:
    """Detects commercial airspace closures / corridor emptying & quantifies airline fuel impact."""

    def __init__(self, polygons: Optional[Mapping[str, Sequence[Sequence[float]]]] = None) -> None:
        self.polygons: Dict[str, Sequence[Sequence[float]]] = dict(polygons) if polygons is not None else load_conflict_polygons()
        self._baseline: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=30))

    def seed_corridor_baseline(self, corridor_name: str, counts: Sequence[float]) -> None:
        buf = self._baseline[corridor_name]
        for c in counts:
            buf.append(float(c))

    def forget(self, corridor_name: str) -> None:
        """Starts the corridor's baseline again."""
        self._baseline.pop(corridor_name, None)

    def evaluate_corridor(
        self,
        corridor_name: str,
        commercial_flights: Sequence[Mapping[str, Any]],
        *,
        ts: float,
        estimated_detour_nm: float = 280.0,
        affected_callsigns: Optional[Sequence[str]] = None,
        update_baseline: bool = True,
    ) -> Optional[AirspaceDiversionAlert]:
        """Detect corridor emptying (>= 60% drop below baseline) or heavy detour around a conflict polygon."""
        ring = self.polygons.get(corridor_name)
        inside_count = 0
        observed_tickers: List[str] = []
        for f in commercial_flights:
            lat, lon = f.get("latitude"), f.get("longitude")
            cs = f.get("callsign")
            tkr = operator_ticker(cs)
            if tkr:
                observed_tickers.append(tkr)
            if ring and lat is not None and lon is not None and point_in_ring(float(lat), float(lon), ring):
                inside_count += 1
            elif ring is None:
                inside_count += 1

        if affected_callsigns:
            for cs in affected_callsigns:
                tkr = operator_ticker(cs)
                if tkr:
                    observed_tickers.append(tkr)

        buf = self._baseline[corridor_name]
        alert: Optional[AirspaceDiversionAlert] = None
        if len(buf) >= 3:
            mean = sum(buf) / len(buf)
            if mean >= 5.0:
                drop_ratio = max(0.0, (mean - inside_count) / mean)
                if drop_ratio >= 0.60:
                    impacts = estimate_airspace_disruption_impact(
                        corridor_name=corridor_name,
                        detour_nm=estimated_detour_nm,
                        affected_tickers=sorted(set(observed_tickers)) or ["DAL", "UAL", "AAL", "FDX", "UPS"],
                        disruption_ratio=drop_ratio,
                    )
                    alert = AirspaceDiversionAlert(
                        corridor_name=corridor_name,
                        anomaly_kind="corridor_emptying",
                        baseline_commercial_count=round(mean, 2),
                        observed_commercial_count=inside_count,
                        drop_ratio=round(drop_ratio, 3),
                        estimated_detour_nm=round(estimated_detour_nm, 1),
                        airline_impacts=impacts,
                        detected_at=datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat(),
                    )
        if update_baseline:
            buf.append(float(inside_count))
        return alert


__all__ = [
    "AirspaceDiversionAlert",
    "AirspaceDiversionDetector",
    "MILITARY_THEATERS",
    "MIL_FEED_URLS",
    "ORBIT_MAX_RADIUS_KM",
    "ORBIT_MIN_CUM_TURN_DEG",
    "ORBIT_MIN_DURATION_SEC",
    "OrbitAnomaly",
    "OrbitTracker",
    "THEATER_SURGE_Z_THRESHOLD",
    "TheaterSurgeAlert",
    "TheaterSurgeDetector",
    "load_conflict_polygons",
    "parse_readsb_v2_aircraft",
    "point_in_ring",
    "theater_for",
]
