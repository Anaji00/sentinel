"""Which of the ship detectors' findings say nothing about the ship. Pure; no I/O.

Built 25 December 2026. In 91 days the two detectors wrote 41,441 "went dark" and 51,618 ship-to-ship events, about 1,000 a day. In the code:

  went dark       a ship was forgotten as reported the moment it was heard once, so one at the edge of reception went dark again every few
                  hours; and nothing asked whether the ships around it were still being heard
  ship to ship    a pair was reported again every six hours for as long as it lay together; nothing asked whether it lay in a harbour or in
                  a crowded anchorage; and a hull last heard two days ago still counted as lying there

Each finding of today's rules gets a reason here, or None when it stands. The reasons are always counted, and leave findings out only with
SHIP_DETECTOR_FIXES=1, because these events feed alerts.
"""
from __future__ import annotations

import math
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils.maritime_behaviour import haversine_nm
from shared.utils.port_zones import port_of

SWITCH = "SHIP_DETECTOR_FIXES"
# {reason: findings} per detector and day, with the switch on or off. A finding that stands is counted as "kept".
COUNTS_KEY = "sentinel:ships:detector_counts:{detector}:{day}"
COUNTS_TTL_SEC = 45 * 86400

REPORTED_KEY = "sentinel:maritime:dark_reported:{mmsi}"
REPORTED_TTL_SEC = 7 * 86400
STAY_KEY = "sentinel:vessels:sts_stay:{pair}"
# Today's rule looks at a pair every six hours. A pair not seen together for a day has parted.
STAY_TTL_SEC = 24 * 3600

# Ships around a silent one that must still be heard, how near, and how lately.
NEIGHBOURS = 5
NEIGHBOUR_NM = 20.0
NEIGHBOUR_FRESH_SEC = 3600.0
# At anchor a large ship reports every three minutes, but reception comes and goes.
ALONGSIDE_FRESH_SEC = 3 * 3600.0
CROWD_NM = 1.0
CROWD = 6
MOORED = 5

HEARD_NOWHERE = "ships around it were not heard either"
REPORTED_LATELY = "reported in the last seven days"
IN_HARBOUR = "in a harbour"
AT_BERTH = "both report being moored"
NOT_HEARD = "a hull not heard for hours"
SAME_STAY = "same pair, same stay"
ANCHORAGE = "in a crowded anchorage"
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


def dark_reason(lat: Optional[float], lon: Optional[float], heard: Optional[Heard], reported: bool) -> Optional[str]:
    """Why a silent ship says nothing, or None. Silence means something only where others are still heard; `heard` is None when that is not known."""
    if reported:
        return REPORTED_LATELY
    if heard is None:
        return None
    if lat is None or lon is None or heard.around(float(lat), float(lon)) < NEIGHBOURS:
        return HEARD_NOWHERE
    return None


def sts_reason(pair: Mapping[str, Any], *, now: float, crowd: int, same_stay: bool, listed: bool) -> Optional[str]:
    """Why two hulls lying together are no transfer, or None. `pair` is what `_stopped_neighbour` returns. A sanctioned hull is reported from
    an anchorage as well: anchorages are where such ships trade."""
    if any(t is None or now - float(t) > ALONGSIDE_FRESH_SEC for t in pair["heard_at"]):
        return NOT_HEARD
    if port_of(pair["midpoint"]["lat"], pair["midpoint"]["lon"]):
        return IN_HARBOUR
    if all(code == MOORED for code in pair["nav_codes"]):
        return AT_BERTH
    if same_stay:
        return SAME_STAY
    if crowd >= CROWD and not listed:
        return ANCHORAGE
    return None


__all__ = [
    "ALONGSIDE_FRESH_SEC", "ANCHORAGE", "AT_BERTH", "COUNTS_KEY", "COUNTS_TTL_SEC", "CROWD", "CROWD_NM", "HEARD_NOWHERE", "Heard", "IN_HARBOUR", "KEPT",
    "NEIGHBOUR_FRESH_SEC", "NEIGHBOURS", "NOT_HEARD", "REPORTED_KEY", "REPORTED_LATELY", "REPORTED_TTL_SEC", "SAME_STAY", "STAY_KEY", "STAY_TTL_SEC",
    "SWITCH", "dark_reason", "sts_reason",
]
