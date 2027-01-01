"""Which of the ship detectors' findings say nothing about the ship. Pure; no I/O.

Built 25 December 2026. In 91 days the two detectors wrote 41,441 "went dark" and 51,618 ship-to-ship events, about 1,000 a day. The causes,
with their size in the 14 days before the ship feed stopped on 23 December (scripts/ship_detector_queries.sql, run 26 December):

  ship to ship    17,848 events. About 98% lay in harbours the platform already knew (Singapore, Izmit, Varna), which this check never asked.
                  39% repeated a pair, reported again every six hours for as long as it lay together; 43% were under two hours alongside. The
                  jump at the end of November is a repair: from 1 December a ship at exactly 0.0 knots counts as stopped.
  went dark       1,501 events, down from about 3,000 a week since known harbours were left out on 5 December. At least 39% lay stopped in
                  harbours not on that list; up to 34% repeated a ship, forgotten as reported the moment it was heard once; and limits of 1 to 6
                  hours are ordinary silence: 34 ships in the Gulf fell silent for over an hour 147 times in two days, for over 12 hours 8 times.

Each finding of today's rules gets a reason here, or None when it stands. The reasons are always counted, and leave findings out only with
SHIP_DETECTOR_FIXES=1, because these events feed alerts.
"""
from __future__ import annotations

import math
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils import switches
from shared.utils.maritime_behaviour import haversine_nm
from shared.utils.port_zones import PORT_MAX_KNOTS, port_of

SWITCH = "SHIP_DETECTOR_FIXES"
# {reason: findings} per detector and day, with the switch on or off. A finding that stands is counted as "kept".
COUNTS_KEY = "sentinel:ships:detector_counts:{detector}:{day}"
COUNTS_TTL_SEC = 45 * 86400

REPORTED_KEY = "sentinel:maritime:dark_reported:{mmsi}"
REPORTED_TTL_SEC = 7 * 86400
STAY_KEY = "sentinel:vessels:sts_stay:{pair}"
# Today's rule looks at a pair every six hours. A pair not seen together for a day has parted.
STAY_TTL_SEC = 24 * 3600

# Global Fishing Watch also calls a shorter gap unreliable. By then a ship under way has often had time to leave the area we hear, and is
# left out for that reason (could_have_left_coverage).
DARK_MIN_HOURS = 12.0
# Ships around a silent one that must still be heard, how near, and how lately. Three, because the whole Gulf had 34 ships in two days.
NEIGHBOURS = 3
NEIGHBOUR_NM = 20.0
NEIGHBOUR_FRESH_SEC = 3600.0
# At anchor a large ship reports every three minutes, but reception comes and goes.
ALONGSIDE_FRESH_SEC = 3 * 3600.0
# Moving a cargo takes most of a day. A shorter contact is looked at again when the pair's six hours are over.
ALONGSIDE_MIN_HOURS = 3.0
CROWD_NM = 1.0
CROWD = 6
MOORED = 5

# Where stopped ships fell silent most in those 14 days, outside port_zones.py; centres are good to about 5 km and the names are read off the
# map. Kept apart from that list because the radar's scored counts use it. (name, latitude, longitude, radius km)
MORE_HARBOURS: Tuple[Tuple[str, float, float, float], ...] = (
    ("Istanbul", 41.00, 29.00, 8.0), ("Istanbul west anchorages", 40.98, 28.80, 12.0), ("Tuzla and Pendik", 40.86, 29.28, 10.0),
    ("Izmit Bay entrance", 40.72, 29.50, 8.0), ("Abu Dhabi", 24.45, 54.45, 14.0), ("Hong Kong south anchorages", 21.98, 114.02, 14.0),
    ("Balchik and Kavarna", 43.40, 28.18, 9.0), ("Burgas inner bay", 42.48, 27.55, 8.0), ("Johor Strait east", 1.43, 103.92, 8.0),
    ("Johor Strait west", 1.46, 103.78, 7.0), ("Batam north", 1.13, 103.93, 9.0), ("Batam south", 1.02, 103.93, 8.0),
    ("Batam east", 1.09, 104.15, 10.0), ("Taoyuan", 25.08, 121.04, 9.0), ("Taipei river", 25.03, 121.42, 7.0),
)

SHORT_SILENCE = "silent for less than 12 hours"
SHORT_CONTACT = "alongside for less than 3 hours"
HEARD_NOWHERE = "ships around it were not heard either"
REPORTED_LATELY = "reported in the last seven days"
IN_HARBOUR = "in a harbour"
AT_BERTH = "both report being moored"
NOT_HEARD = "a hull not heard for hours"
SAME_STAY = "same pair, same stay"
ANCHORAGE = "in a crowded anchorage"
# Counted always, obeyed with SHIP_SIGNAL_FIXES=1 (shared/utils/not_a_ship.py), not with the switch above.
NOT_A_SHIP = "a fishing-net marker, a buoy or a beacon"
# Counted always, obeyed with DARK_NEEDS_RECEIVER=1.
RECEIVER_LOST = "the receiver that last heard it went quiet too"
KEPT = "kept"


class Heard:
    """Where ships are being heard now, for counting them around a point."""

    def __init__(self, places: Iterable[Tuple[float, float]]) -> None:
        self._cells: Dict[Tuple[int, int], List[Tuple[float, float]]] = defaultdict(list)
        for lat, lon in places:
            self._cells[(math.floor(lat), math.floor(lon))].append((lat, lon))

    def around(self, lat: float, lon: float, enough: int = NEIGHBOURS) -> int:
        """Ships heard within NEIGHBOUR_NM, counted up to `enough`."""
        n = 0
        # A cell is 60 nm high, and wider than the radius up to 70 degrees north.
        for i in range(math.floor(lat) - 1, math.floor(lat) + 2):
            for j in range(math.floor(lon) - 1, math.floor(lon) + 2):
                for at in self._cells.get((i, j), ()):
                    n += haversine_nm(lat, lon, *at) <= NEIGHBOUR_NM
                    if n >= enough:
                        return n
        return n


def harbour_of(lat: float, lon: float) -> Optional[str]:
    """The harbour a place lies in, here or in port_zones.py."""
    return port_of(lat, lon) or next((name for name, hlat, hlon, km in MORE_HARBOURS if haversine_nm(lat, lon, hlat, hlon) * 1.852 <= km), None)


def _slow(speed_knots: Optional[float]) -> bool:
    """At harbour speed. An unknown speed counts as slow unless DARK_SHIP_FIXES is on."""
    if speed_knots is None and switches.set_on(switches.DARK_SHIP_FIXES):
        return False
    return float(speed_knots or 0.0) <= PORT_MAX_KNOTS


def dark_reason(lat: Optional[float], lon: Optional[float], speed_knots: Optional[float], gap_hours: float, heard: Optional[Heard], reported: bool) -> Optional[str]:
    """Why a silent ship says nothing, or None. Silence means something only where others are still heard; `heard` is None when that is not known."""
    if reported:
        return REPORTED_LATELY
    if lat is not None and lon is not None and _slow(speed_knots) and harbour_of(float(lat), float(lon)):
        return IN_HARBOUR
    if gap_hours < DARK_MIN_HOURS:
        return SHORT_SILENCE
    if heard is None:
        return None
    if lat is None or lon is None or heard.around(float(lat), float(lon)) < NEIGHBOURS:
        return HEARD_NOWHERE
    return None


def receiver_lost(heard_by: Optional[str], last_seen: float, hours: float, receivers: Mapping[str, float]) -> bool:
    """Whether the receiver that last heard the ship delivered no ship at all `hours` later. Others nearby may still be heard through another
    receiver, so they do not vouch for this one: on 1 January 2027 a whole supplier left the feed and the Gulf stayed busy through the rest.
    A ship whose receiver is not on record cannot be judged."""
    return heard_by is None or receivers.get(heard_by, 0.0) < last_seen + hours * 3600


def sts_reason(pair: Mapping[str, Any], *, now: float, crowd: int, same_stay: bool, listed: bool) -> Optional[str]:
    """Why two hulls lying together are no transfer, or None. `pair` is what `_stopped_neighbour` returns. A sanctioned hull is reported from
    an anchorage as well: anchorages are where such ships trade."""
    if any(t is None or now - float(t) > ALONGSIDE_FRESH_SEC for t in pair["heard_at"]):
        return NOT_HEARD
    if harbour_of(pair["midpoint"]["lat"], pair["midpoint"]["lon"]):
        return IN_HARBOUR
    if all(code == MOORED for code in pair["nav_codes"]):
        return AT_BERTH
    if float(pair["dwell_hours"]) < ALONGSIDE_MIN_HOURS:
        return SHORT_CONTACT
    if same_stay:
        return SAME_STAY
    if crowd >= CROWD and not listed:
        return ANCHORAGE
    return None


__all__ = [
    "ALONGSIDE_FRESH_SEC", "ALONGSIDE_MIN_HOURS", "ANCHORAGE", "AT_BERTH", "COUNTS_KEY", "COUNTS_TTL_SEC", "CROWD", "CROWD_NM", "DARK_MIN_HOURS",
    "HEARD_NOWHERE", "Heard", "IN_HARBOUR", "KEPT", "NEIGHBOUR_FRESH_SEC", "NEIGHBOURS", "NOT_A_SHIP", "NOT_HEARD", "RECEIVER_LOST", "REPORTED_KEY", "REPORTED_LATELY",
    "REPORTED_TTL_SEC", "SAME_STAY", "SHORT_CONTACT", "SHORT_SILENCE", "STAY_KEY", "STAY_TTL_SEC", "SWITCH", "dark_reason", "harbour_of", "receiver_lost", "sts_reason",
]
