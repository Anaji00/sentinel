"""Which ship is it? Keys, labels, marks and matching for the ship register. Pure; no I/O.

A photo shows a hull and no name. A position report has a name and is minutes old. This module joins the two by elimination and says
how sure it is:

  one         one reporting ship could be this hull, and this hull is that ship's best fit
  shortlist   several could
  unknown     none of the ships we can hear could be it. That is not proof it is silent: our sources do not hear everything.

Marks are facts with a source, not scores. A name alone never makes a ship "sanctioned": names are reused, hull numbers are not.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.entity_resolution import normalize_identifier
from shared.utils.maritime_osint import haversine_m

SANCTIONED = "sanctioned"
LISTED_ELSEWHERE = "listed_elsewhere"
ATTACKED = "attacked"
GULF_REGULAR = "gulf_regular"
IDENTITY_CONFLICT = "identity_conflict"
WENT_QUIET = "went_quiet"
MARKS = (SANCTIONED, LISTED_ELSEWHERE, ATTACKED, IDENTITY_CONFLICT, WENT_QUIET, GULF_REGULAR)

# An IMO number sent by more radio numbers than this is a factory default, not a hull.
MAX_MMSI_PER_IMO = 3
REGULAR_DAYS = 3

SAME_PLACE_M = 400.0
SAME_LENGTH_M = 45.0
LABEL_MEMORY = timedelta(days=12)
# A jetty is in the same spot, the same length and the same way round on every pass. A moored ship swings on its anchor.
FIXED_RADIUS_M = 60.0
FIXED_LENGTH_M = 40.0
FIXED_AXIS_DEG = 12.0
FIXED_DAYS = 4
FIXED_SPAN = timedelta(days=10)

MOVING_KN = 0.7
# On 25 December 2026 the public tracker's positions for two ships in the strait ran about 15 minutes behind the photo.
REPORT_LAG_H = 0.25
MAX_AGE_MOVING = timedelta(minutes=100)
MAX_AGE_STILL = timedelta(hours=8)
M_PER_NM = 1852.0

REPEAT_KN = 5.0
QUIET_AFTER = timedelta(hours=6)
QUIET_UNTIL = timedelta(days=5)
QUIET_NEIGHBOUR_M = 40_000.0
QUIET_NEIGHBOURS = 5


@dataclass(frozen=True)
class Report:
    """A ship that told someone where it was."""
    ship_key: str
    at: datetime
    lat: float
    lon: float
    speed_kn: float = 0.0
    course_deg: Optional[float] = None
    length_m: Optional[float] = None


@dataclass(frozen=True)
class Seen:
    """A hull in a satellite picture."""
    lat: float
    lon: float
    length_m: float
    width_m: float
    axis_deg: float
    heading_deg: Optional[float] = None


@dataclass(frozen=True)
class Candidate:
    ship_key: str
    score: float
    distance_m: float


@dataclass(frozen=True)
class Known:
    """A contact already labelled."""
    label: str
    seen_at: datetime
    lat: float
    lon: float
    length_m: float
    fixed: bool = False


def clean_mmsi(value: Any) -> Optional[str]:
    """A ship station's nine digits. Coast stations, buoys and aircraft start with other digits."""
    digits = str(value or "").strip()
    return digits if re.fullmatch(r"[2-7]\d{8}", digits) else None


def clean_imo(value: Any) -> Optional[str]:
    """Seven digits that pass the number's own check digit."""
    norm = normalize_identifier("IMO", value, strict=True)
    return norm[3:] if norm else None


def ship_key(imo: Optional[str], mmsi: Optional[str], tracker_id: Optional[str] = None) -> Optional[str]:
    if imo:
        return f"IMO:{imo}"
    if mmsi:
        return f"MMSI:{mmsi}"
    return f"TRK:{tracker_id}" if tracker_id else None


def shared_imos(pairs: Iterable[Tuple[Optional[str], Optional[str]]]) -> Dict[str, Set[str]]:
    """Hull numbers sent by more than one radio number: {imo: radio numbers}."""
    seen: Dict[str, Set[str]] = {}
    for imo, mmsi in pairs:
        if imo and mmsi:
            seen.setdefault(imo, set()).add(mmsi)
    return {imo: numbers for imo, numbers in seen.items() if len(numbers) > 1}


def turn(a: float, b: float, full: float = 360.0) -> float:
    """The smaller angle between two directions."""
    d = abs(a - b) % full
    return min(d, full - d)


def _fit(hull: Seen, ship: Report, seen_at: datetime, instrument: str) -> Optional[Candidate]:
    moving = ship.speed_kn >= MOVING_KN
    age = seen_at - ship.at
    if abs(age) > (MAX_AGE_MOVING if moving else MAX_AGE_STILL):
        return None
    if ship.length_m:
        over = hull.length_m - ship.length_m
        if not (-35 <= over <= 70 if instrument == "photo" else -70 <= over <= 90):
            return None
    else:
        over = 30.0
    hours = age.total_seconds() / 3600
    pace = ship.speed_kn * M_PER_NM
    north = (hull.lat - ship.lat) * 111_195.0
    east = (hull.lon - ship.lon) * 111_195.0 * math.cos(math.radians(ship.lat))
    if not moving:
        reach, off = 900.0 + 100.0 * abs(hours), math.hypot(north, east)
    elif ship.course_deg is None:
        reach, off = 800.0 + pace * (abs(hours) + REPORT_LAG_H + 0.1), math.hypot(north, east)
    else:
        if turn(hull.axis_deg, ship.course_deg, 180.0) > 40 and ship.speed_kn > 3:
            return None
        if hull.heading_deg is not None and turn(hull.heading_deg, ship.course_deg) > 60:
            return None
        c = math.radians(ship.course_deg)
        # From where it said it was, carried forward to the photo; the report itself may be up to REPORT_LAG_H older than it says.
        along = north * math.cos(c) + east * math.sin(c) - pace * hours
        across = abs(-north * math.sin(c) + east * math.cos(c))
        reach = 1000.0 + pace * (1.6 * REPORT_LAG_H + 0.2 * abs(hours))
        if across > 1200.0 + 0.3 * reach or along < -0.5 * reach:
            return None
        off = math.hypot(along, across)
    if off > reach:
        return None
    return Candidate(ship.ship_key, round(off / reach + abs(over - 15) / 80, 3), round(math.hypot(north, east)))


def name_hulls(hulls: Sequence[Seen], ships: Sequence[Report], seen_at: datetime, instrument: str = "photo"
               ) -> List[Tuple[str, List[Candidate]]]:
    """(verdict, best candidates first) for each hull."""
    fits: List[List[Candidate]] = []
    best: Dict[str, List[Tuple[float, int]]] = {}
    for i, hull in enumerate(hulls):
        row = sorted((c for c in (_fit(hull, s, seen_at, instrument) for s in ships) if c), key=lambda c: c.score)
        fits.append(row)
        for c in row:
            best.setdefault(c.ship_key, []).append((c.score, i))
    for scores in best.values():
        scores.sort()
    out: List[Tuple[str, List[Candidate]]] = []
    for i, row in enumerate(fits):
        if not row:
            out.append(("unknown", []))
            continue
        clear_for_hull = len(row) == 1 or row[1].score - row[0].score >= 0.6
        rivals = best[row[0].ship_key]
        clear_for_ship = rivals[0][1] == i and (len(rivals) == 1 or rivals[1][0] - rivals[0][0] >= 0.6)
        out.append(("one" if clear_for_hull and clear_for_ship else "shortlist", row[:5]))
    return out


def give_labels(hulls: Sequence[Seen], known: Sequence[Known], seen_at: datetime) -> List[Optional[str]]:
    """The label each hull already had, when a contact of about its size lay in about its place. None for a new one.
    A structure does not move: a ship anchored 300 m from one must not take its label, or it would leave the counts with it."""
    pairs = []
    for i, h in enumerate(hulls):
        for k in known:
            if abs(seen_at - k.seen_at) > LABEL_MEMORY or abs(h.length_m - k.length_m) > SAME_LENGTH_M:
                continue
            if abs(h.lat - k.lat) > 0.01:
                continue
            gap = haversine_m(h.lat, h.lon, k.lat, k.lon)
            if gap <= (FIXED_RADIUS_M if k.fixed else SAME_PLACE_M):
                pairs.append((gap + 4 * abs(h.length_m - k.length_m), i, k.label))
    labels: List[Optional[str]] = [None] * len(hulls)
    used: Set[str] = set()
    for _cost, i, label in sorted(pairs):
        if labels[i] is None and label not in used:
            labels[i] = label
            used.add(label)
    return labels


def looks_fixed(history: Sequence[Tuple[datetime, float, float, float, float]]) -> bool:
    """Whether a contact's sightings (time, latitude, longitude, length, axis) are a jetty or platform rather than a ship."""
    days = {t.date() for t, *_ in history}
    if len(days) < FIXED_DAYS or max(h[0] for h in history) - min(h[0] for h in history) < FIXED_SPAN:
        return False
    middle = sorted(history, key=lambda h: h[1])[len(history) // 2]
    lengths = [h[3] for h in history]
    return (all(haversine_m(h[1], h[2], middle[1], middle[2]) <= FIXED_RADIUS_M for h in history)
            and max(lengths) - min(lengths) <= FIXED_LENGTH_M
            and all(turn(h[4], middle[4], 180.0) <= FIXED_AXIS_DEG for h in history))


def at_time(ship: Report, when: datetime) -> Tuple[float, float]:
    """Where a report puts the ship at another moment, if it held its course."""
    if ship.speed_kn < MOVING_KN or ship.course_deg is None:
        return ship.lat, ship.lon
    run = ship.speed_kn * M_PER_NM * (when - ship.at).total_seconds() / 3600
    c = math.radians(ship.course_deg)
    return ship.lat + run * math.cos(c) / 111_195.0, ship.lon + run * math.sin(c) / (111_195.0 * math.cos(math.radians(ship.lat)))


def repeats(new: Report, last: Report) -> bool:
    """The tracker gives its own time to whatever report it holds, so an old one comes back every half hour as new. A ship under way never sends the
    same position, speed and course twice, so such a repeat says nothing about now. In the two weeks to 2 January 2027, 310 of the 329
    times that a ship stood still at 5 knots or more, its sightings were the same to the last digit. Ships at rest are left alone: they can repeat themselves."""
    return (new.speed_kn >= REPEAT_KN and abs(new.speed_kn - last.speed_kn) < 1e-3 and abs(new.lat - last.lat) < 1e-7 and abs(new.lon - last.lon) < 1e-7
            and new.course_deg is not None and last.course_deg is not None and abs(new.course_deg - last.course_deg) < 1e-3)


def usable(ship: Report, when: datetime) -> bool:
    return abs(when - ship.at) <= (MAX_AGE_MOVING if ship.speed_kn >= MOVING_KN else MAX_AGE_STILL)


def went_quiet(ships: Sequence[Report], now: datetime) -> Dict[str, int]:
    """Ships under way that stopped reporting while ships around their last position kept on: {ship: how many kept on}."""
    fresh = [s for s in ships if now - s.at <= timedelta(hours=2)]
    out: Dict[str, int] = {}
    for s in ships:
        if s.speed_kn < 3 or not QUIET_AFTER <= now - s.at <= QUIET_UNTIL:
            continue
        around = sum(1 for f in fresh if abs(f.lat - s.lat) < 0.4 and haversine_m(s.lat, s.lon, f.lat, f.lon) <= QUIET_NEIGHBOUR_M)
        if around >= QUIET_NEIGHBOURS:
            out[s.ship_key] = around
    return out


def sanction_reason(imo: Optional[str], mmsi: Optional[str], index: Mapping[str, Any]) -> Optional[str]:
    """Why a ship is on the US list, or None. The hull number decides; a radio number counts only for a ship whose hull number is unknown."""
    if imo:
        name = (index.get("imo") or {}).get(imo)
        return f"On the US sanctions list as {str(name).upper()} (hull number IMO {imo})." if name else None
    name = (index.get("mmsi") or {}).get(mmsi or "")
    return f"Its radio number {mmsi} is on the US sanctions list, for {str(name).upper()}. Its hull number is not known." if name else None


def listing(row: Mapping[str, str]) -> Optional[Tuple[Optional[str], List[str], str, str]]:
    """(imo, radio numbers, why, link) from one line of OpenSanctions' maritime file, or None when nothing identifies the hull."""
    if (row.get("type") or "").strip().upper() not in ("VESSEL", ""):
        return None
    imo = clean_imo(row.get("imo"))
    numbers = [m for m in (clean_mmsi(x) for x in re.split(r"[;,]", row.get("mmsi") or "")) if m]
    risk = (row.get("risk") or "").strip()
    if not risk or not (imo or numbers):
        return None
    lists = ", ".join(x for x in re.split(r"[;,]", row.get("datasets") or "") if x)[:200]
    return imo, numbers, f"{row.get('caption') or 'Ship'}: {risk.replace(';', ', ')}. Lists: {lists}.", row.get("url") or ""


__all__ = [
    "ATTACKED", "Candidate", "GULF_REGULAR", "IDENTITY_CONFLICT", "Known", "LISTED_ELSEWHERE", "MARKS", "MAX_MMSI_PER_IMO",
    "REGULAR_DAYS", "Report", "SANCTIONED", "Seen", "WENT_QUIET", "at_time", "clean_imo", "clean_mmsi", "give_labels", "listing",
    "looks_fixed", "name_hulls", "sanction_reason", "shared_imos", "ship_key", "turn", "usable", "went_quiet",
]
