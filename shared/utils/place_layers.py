"""
shared/utils/place_layers.py

What the maps and the place pages draw from the stored snapshots: GPS jamming, internet blackouts and military aircraft. Pure.

Each reading says whether its source was read. A failed or old source is "not read", never an empty map (25 Dec 2026: three feeds that were
failing looked the same as three quiet ones).
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Collection, Dict, Generic, List, Mapping, Optional, TypeVar

from pydantic import BaseModel, ValidationError

from shared.utils.military_aircraft import CREDIT as AIRCRAFT_CREDIT
from shared.utils.military_aircraft import MAX_AGE_SEC, MilitaryAircraft, MilitarySnapshot
from shared.utils.sensitive_places import Box, inside

T = TypeVar("T")

# A warning about danger, as against one about a broken light, a cable or a survey.
DANGER = re.compile(r"\b(ATTACK|SECURITY|SUSPICIOUS|HOSTILE|MISSILES?|MINES?|MINED|HIJACK|PIRACY|ARMED|GNSS|GPS|JAMMING|INTERFERENCE|DRONES?|UNMANNED|WAR)\b", re.I)

JAMMING_CREDIT = "GPSJam (gpsjam.org), from ADS-B Exchange data"
WARNING_CREDIT = "US National Geospatial-Intelligence Agency broadcast warnings"
BLACKOUT_CREDIT = "IODA, Georgia Tech"
JAMMING_MAX_AGE_DAYS = 3                                 # the map for a day appears the day after
FEEDS_MAX_AGE = timedelta(hours=3)                       # collector-geo rewrites its snapshot every hour


class Reading(BaseModel, Generic[T]):
    """One source's items. `read` False means nothing is known, whatever `items` holds."""
    read: bool
    as_of: Optional[datetime] = None
    credit: str
    note: str = ""
    items: List[T] = []


class JammedCell(BaseModel):
    h3_index: str
    lat: float
    lon: float
    tier: str
    good_aircraft: int
    bad_aircraft: int
    bad_pct: float


class SeaWarning(BaseModel):
    warning_id: str
    lat: float
    lon: float
    text: str
    issued: Optional[str] = None


class Blackout(BaseModel):
    country_code: str
    country: str
    level: str
    drop_pct: Optional[float] = None
    since: datetime


def _time(value: Any) -> Optional[datetime]:
    try:
        at = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def feed_read_at(feeds: Optional[Mapping[str, Any]], name: str, now: datetime) -> Optional[datetime]:
    """When the hourly snapshot last read this feed, or None when it is failing, not set up, old, or missing (shared/utils/feed_status.py)."""
    states = (feeds or {}).get("feeds")
    entry = states.get(name) if isinstance(states, Mapping) else None
    if not isinstance(entry, Mapping) or entry.get("state") != "ok":
        return None
    at = _time(entry.get("last_ok_at"))
    return at if at and now - at <= FEEDS_MAX_AGE else None


def jamming(feeds: Optional[Mapping[str, Any]], now: datetime, box: Optional[Box] = None) -> Reading[JammedCell]:
    """Red and yellow cells. The day comes with the cells, so an old map is not shown as today's."""
    block = (feeds or {}).get("gpsjam")
    day = _time(block.get("date")) if isinstance(block, Mapping) and block.get("date") else None
    if not isinstance(block, Mapping) or day is None or feed_read_at(feeds, "gpsjam", now) is None or (now - day).days > JAMMING_MAX_AGE_DAYS:
        return Reading[JammedCell](read=False, credit=JAMMING_CREDIT, as_of=day)
    cells: List[JammedCell] = []
    placed = unplaced = 0
    for raw in block.get("elevated_hexes") or ():
        try:
            cell = JammedCell.model_validate(raw)
        except ValidationError:
            unplaced += 1
            continue
        placed += 1
        if box is None or inside(box, cell.lat, cell.lon):
            cells.append(cell)
    if unplaced and not placed:
        return Reading[JammedCell](read=False, credit=JAMMING_CREDIT, as_of=day, note="The cells carry no position.")
    return Reading[JammedCell](read=True, credit=JAMMING_CREDIT, as_of=day, items=cells,
                   note="Share of aircraft that lost GPS accuracy in each cell over the day. Some cells rest on five to eight aircraft.")


def blackouts(feeds: Optional[Mapping[str, Any]], now: datetime, countries: Optional[Mapping[str, str]] = None) -> Reading[Blackout]:
    """Countries whose internet traffic fell, the worst reading of each. With `countries`, only those."""
    at = feed_read_at(feeds, "ioda", now)
    if at is None:
        return Reading[Blackout](read=False, credit=BLACKOUT_CREDIT)
    worst: Dict[str, Blackout] = {}
    for raw in (feeds or {}).get("ioda_outages") or ():
        if not isinstance(raw, Mapping) or raw.get("entity_type", "country") != "country":
            continue
        code = str(raw.get("entity_code") or "").upper()
        since = _time(raw.get("started_at") or raw.get("occurred_at"))
        if not code or since is None or (countries is not None and code not in countries):
            continue
        hit = Blackout(country_code=code, country=str(raw.get("entity_name") or (countries or {}).get(code) or code), level=str(raw.get("level")),
                       drop_pct=raw.get("drop_pct"), since=since)
        held = worst.get(code)
        if held is None or (hit.level == "critical", hit.drop_pct or 0.0) > (held.level == "critical", held.drop_pct or 0.0):
            worst[code] = hit
    items = sorted(worst.values(), key=lambda b: (b.level != "critical", -(b.drop_pct or 0.0)))
    return Reading[Blackout](read=True, credit=BLACKOUT_CREDIT, as_of=at, items=items,
                   note="Outages of the last 24 hours. An older one can show a later start, or be missing.")


def sea_warnings(snapshot: Optional[Mapping[str, Any]], now: datetime, box: Box, zones: Collection[str]) -> Reading[SeaWarning]:
    """Official warnings to ships about danger here. The rest are counted in the note, so a short list is not read as the whole."""
    at = _time((snapshot or {}).get("updated_at")) if snapshot else None
    if snapshot is None or at is None or now - at > FEEDS_MAX_AGE:
        return Reading[SeaWarning](read=False, credit=WARNING_CREDIT, as_of=at)
    items: List[SeaWarning] = []
    other = 0
    for raw in snapshot.get("warnings") or ():
        centroid = raw.get("centroid") if isinstance(raw, Mapping) else None
        if not isinstance(centroid, (list, tuple)) or len(centroid) != 2:
            continue
        lat, lon = float(centroid[0]), float(centroid[1])
        if raw.get("zone_id") not in zones and not inside(box, lat, lon):
            continue
        text = str(raw.get("text") or "")
        if not DANGER.search(text):
            other += 1
            continue
        items.append(SeaWarning(warning_id=str(raw.get("id")), lat=lat, lon=lon, text=text, issued=raw.get("issued")))
    note = f"{other} more warnings here are about exercises, lights, cables or surveys." if other else ""
    return Reading[SeaWarning](read=True, credit=WARNING_CREDIT, as_of=at, items=items, note=note)


def military(snapshot: Optional[MilitarySnapshot], now: datetime, box: Optional[Box] = None) -> Reading[MilitaryAircraft]:
    note = "Only aircraft with their transponder on. Combat aircraft usually fly with it off."
    if snapshot is None or (now - snapshot.read_at).total_seconds() > MAX_AGE_SEC:
        return Reading[MilitaryAircraft](read=False, credit=AIRCRAFT_CREDIT, as_of=snapshot.read_at if snapshot else None, note=note)
    items = [a for a in snapshot.aircraft if box is None or inside(box, a.lat, a.lon)]
    return Reading[MilitaryAircraft](read=True, credit=AIRCRAFT_CREDIT, as_of=snapshot.read_at, note=note, items=items)


def weekly(daily: Mapping[date, float]) -> List[Dict[str, Any]]:
    """Mean a day for each week that ends on the newest day's weekday, oldest first; weeks with under five days are left out."""
    if not daily:
        return []
    newest = max(daily)
    weeks: Dict[int, List[float]] = {}
    for day, value in daily.items():
        weeks.setdefault((newest - day).days // 7, []).append(value)
    return [{"week_ending": (newest - timedelta(days=7 * n)).isoformat(), "per_day": round(sum(v) / len(v), 1)}
            for n, v in sorted(weeks.items(), reverse=True) if len(v) >= 5]


__all__ = ["Blackout", "JammedCell", "Reading", "SeaWarning", "blackouts", "feed_read_at", "jamming", "military", "sea_warnings", "weekly"]
