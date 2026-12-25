"""
shared/utils/aviation_findings.py

Turns the aircraft collector's aggregate findings (a theatre's military build-up, a corridor
emptying, a company jet's arrival pattern) into one common shape the enricher can store.

They carry no single airborne fix, so the per-aircraft path dropped every one of them. Pure: no I/O.
"""
from __future__ import annotations

import os
from typing import Any, List, Mapping, Optional

from pydantic import BaseModel, Field, ValidationError

from shared.utils.regions import classify_region

FINDING_KINDS = frozenset({"theater_military_surge", "airspace_diversion",
                           "hq_to_target_convergence", "multi_bidder_cluster",
                           "orbit_loitering"})

# Held under the 0.60 an aircraft needs to count toward the "Airspace Disruption" rule, which was calibrated on
# individual aircraft in trouble. These detectors are ungraded, so they are stored and shown but raise no alert.
FINDING_SCORE = 0.55

# The collector's word for "outside every zone I watch". 35 of 42 orbits in a week were stored as a place of that name.
NO_ZONE = "Global"
# 1 stores an orbit's own region, or none, in place of "Global". Correlation counts events by region, so this can change which alerts fire.
ORBIT_REGION_FROM_POSITION = os.getenv("ORBIT_REGION_FROM_POSITION", "0") == "1"

SURGE_REPEAT_SEC = 6 * 3600
JET_REPEAT_SEC = 24 * 3600


def position_text(lat: float, lon: float) -> str:
    return f"{abs(lat):.1f}{'S' if lat < 0 else 'N'} {abs(lon):.1f}{'W' if lon < 0 else 'E'}"


class _Surge(BaseModel):
    theater: str = Field(min_length=1)
    observed_count: int
    baseline_mean: float
    z_score: float


class _Diversion(BaseModel):
    corridor_name: str = Field(min_length=1)
    baseline_commercial_count: float
    observed_commercial_count: int
    drop_ratio: float
    airline_impacts: List[Mapping[str, Any]] = Field(default_factory=list)


class _Jet(BaseModel):
    target_ticker: str = Field(min_length=1)
    airport_icao: str = Field(min_length=1)
    summary: str = Field(min_length=1)
    owner_tickers: List[str] = Field(default_factory=list)
    icao24s: List[str] = Field(default_factory=list)


class _Orbit(BaseModel):
    icao24: str = Field(min_length=1)
    callsign: Optional[str] = None
    category: str = "military"
    role: str = "isr"
    theater: Optional[str] = None
    center_lat: float
    center_lon: float
    bounding_radius_km: float = 0.0
    cumulative_turn_deg: float = 0.0
    duration_sec: float = 0.0


class AviationFinding(BaseModel):
    kind: str
    entity_id: str
    entity_name: str
    is_aircraft: bool
    headline: str
    tags: List[str]
    related_tickers: List[str] = Field(default_factory=list)
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    region: Optional[str] = None
    dedupe_key: str
    repeat_sec: int


def is_finding(payload: Mapping[str, Any]) -> bool:
    return str(payload.get("anomaly_kind") or "") in FINDING_KINDS


def _position(payload: Mapping[str, Any]) -> tuple[Optional[float], Optional[float]]:
    try:
        return float(payload["latitude"]), float(payload["longitude"])
    except (KeyError, TypeError, ValueError):
        return None, None


def parse_finding(payload: Mapping[str, Any]) -> Optional[AviationFinding]:
    """The finding in a raw aircraft payload, or None when it is malformed."""
    kind = str(payload.get("anomaly_kind") or "")
    try:
        if kind == "theater_military_surge":
            s = _Surge.model_validate(payload.get("theater_surge") or {})
            return AviationFinding(
                kind=kind, entity_id=f"airspace:{s.theater}", entity_name=s.theater, is_aircraft=False,
                headline=f"Military aircraft build-up over {s.theater}: {s.observed_count} seen against a usual "
                         f"{s.baseline_mean:.0f} for this time of day",
                tags=["aviation", "military_surge"], region=s.theater,
                dedupe_key=f"surge:{s.theater}", repeat_sec=SURGE_REPEAT_SEC)
        if kind == "airspace_diversion":
            d = _Diversion.model_validate(payload.get("airspace_diversion") or {})
            tickers = sorted({str(i.get("ticker") or "").upper() for i in d.airline_impacts} - {""})
            return AviationFinding(
                kind=kind, entity_id=f"airspace:{d.corridor_name}", entity_name=d.corridor_name, is_aircraft=False,
                headline=f"Fewer airliners over {d.corridor_name}: {d.observed_commercial_count} seen against a usual "
                         f"{d.baseline_commercial_count:.0f}",
                # The airlines listed are an estimate of who would be affected, not aircraft seen to divert, so they are
                # named as related and given no `exposes:` tag.
                tags=["aviation", "airspace_diversion"], related_tickers=tickers[:10], region=d.corridor_name,
                dedupe_key=f"diversion:{d.corridor_name}", repeat_sec=SURGE_REPEAT_SEC)
        if kind in ("hq_to_target_convergence", "multi_bidder_cluster"):
            j = _Jet.model_validate(payload.get("corpjet_anomaly") or {})
            lat, lon = _position(payload)
            target = j.target_ticker.upper()
            icao = (j.icao24s[0] if j.icao24s else str(payload.get("icao24") or "")).strip().lower()
            return AviationFinding(
                kind=kind, entity_id=icao or f"airport:{j.airport_icao}", entity_name=f"Company jet at {j.airport_icao}",
                is_aircraft=bool(icao), headline=f"Company jet pattern (an inference): {j.summary}"[:300],
                tags=["aviation", "corporate_jet", kind, f"exposes:{target}"],
                related_tickers=sorted({target, *(t.upper() for t in j.owner_tickers)}),
                latitude=lat, longitude=lon,
                dedupe_key=f"jet:{kind}:{target}:{j.airport_icao}", repeat_sec=JET_REPEAT_SEC)
        if kind == "orbit_loitering":
            o = _Orbit.model_validate(payload.get("orbit") or {})
            icao = o.icao24.strip().lower()
            callsign = (o.callsign or payload.get("callsign") or "").strip() or None
            zone = str(payload.get("zone_name") or "").strip()
            place = o.theater or (zone if zone != NO_ZONE else "") or classify_region(o.center_lat, o.center_lon)
            region = place if ORBIT_REGION_FROM_POSITION else (o.theater or zone or None)
            role = (o.role or str(payload.get("aircraft_role") or "isr")).strip()
            category = (o.category or str(payload.get("aircraft_category") or "military")).strip()
            mins = max(0, int(round(o.duration_sec / 60.0)))
            tags = list(dict.fromkeys([t for t in ("aviation", "orbit_loitering", category, role) if t]))
            return AviationFinding(
                kind=kind,
                entity_id=icao,
                entity_name=callsign or icao,
                is_aircraft=True,
                headline=(
                    f"Loitering orbit ({role}) by {callsign or icao}"
                    f"{f' over {place}' if place else f' near {position_text(o.center_lat, o.center_lon)}'}: "
                    f"{o.cumulative_turn_deg:.0f} deg turn over {mins}m"
                )[:300],
                tags=tags,
                region=region,
                latitude=o.center_lat,
                longitude=o.center_lon,
                dedupe_key=f"orbit:{icao}:{region or 'unknown'}",
                repeat_sec=SURGE_REPEAT_SEC,
            )
    except ValidationError:
        return None
    return None
