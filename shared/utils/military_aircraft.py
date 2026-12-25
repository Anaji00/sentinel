"""
shared/utils/military_aircraft.py

The military aircraft now in the air, as one snapshot for the maps. collector-adsb writes it after each poll of the open `/v2/mil` feed and the
gateway reads it. Pure. Aircraft that switch their transponder off are not in the feed, so an empty sky here is not proof of an empty sky.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, List, Mapping, Optional

from pydantic import BaseModel

SNAPSHOT_KEY = "sentinel:aviation:military:latest"
SNAPSHOT_TTL_SEC = 24 * 3600                             # kept long so a page can say when it was last read
MAX_AGE_SEC = 45 * 60                                    # older than this the positions say nothing about now
CREDIT = "adsb.lol (ODbL)"

_ROLE_WORDS = {"tanker": "Refuelling tanker", "isr": "Surveillance", "airlift": "Transport", "fighter": "Fighter", "bomber": "Bomber",
               "helicopter": "Helicopter", "uav": "Drone", "drone": "Drone", "trainer": "Trainer", "head_of_state": "Government"}


class MilitaryAircraft(BaseModel):
    icao24: str
    callsign: Optional[str] = None
    type_code: Optional[str] = None
    type_name: Optional[str] = None
    role: str
    operator: Optional[str] = None
    lat: float
    lon: float
    altitude_ft: Optional[int] = None
    speed_kn: Optional[int] = None
    track_deg: Optional[int] = None
    circling: bool = False
    seen_at: datetime


class MilitarySnapshot(BaseModel):
    read_at: datetime
    aircraft: List[MilitaryAircraft]


def role_words(role: str) -> str:
    return _ROLE_WORDS.get(role, "Military")


def _rounded(value: Any, factor: float) -> Optional[int]:
    return None if value is None else round(float(value) * factor)


def from_parsed(parsed: Mapping[str, Any], *, role: str, operator: str, type_name: str, circling: bool, read_at: datetime) -> Optional[MilitaryAircraft]:
    """One aircraft from shared/utils/aviation_behavior.py's parsed fix (metres, metres a second), or None while it is on the ground."""
    if parsed.get("on_ground"):
        return None
    at = parsed.get("time_position")
    return MilitaryAircraft(
        icao24=parsed["icao24"], callsign=parsed.get("callsign"), type_code=parsed.get("icao_type"), type_name=type_name or None,
        role=role_words(role), operator=operator or None, lat=parsed["latitude"], lon=parsed["longitude"],
        altitude_ft=_rounded(parsed.get("baro_altitude"), 3.28084), speed_kn=_rounded(parsed.get("velocity"), 1.94384),
        track_deg=_rounded(parsed.get("true_track"), 1.0), circling=circling,
        seen_at=datetime.fromtimestamp(float(at), tz=timezone.utc) if at else read_at)


__all__ = ["CREDIT", "MAX_AGE_SEC", "MilitaryAircraft", "MilitarySnapshot", "SNAPSHOT_KEY", "SNAPSHOT_TTL_SEC", "from_parsed", "role_words"]
