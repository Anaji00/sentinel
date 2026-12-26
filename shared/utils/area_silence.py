"""
shared/utils/area_silence.py

Whether an aircraft feed is still being heard in an area, judged against the area's own recent count.

OpenSky is volunteer receivers too. When those of one area drop out, the answer still holds aircraft from everywhere else, and the corridor there
looks as if airlines had fled it. A real closure moves traffic aside, so the airspace around the corridor stays busy; lost reception takes both. Pure.
"""
from __future__ import annotations

from collections import defaultdict, deque
from typing import Deque, Dict, Iterable, Literal, Sequence, Tuple

SWEEPS_KEPT = 30                 # like the corridor's own baseline
MIN_SWEEPS = 3
MIN_USUAL = 5.0                  # fewer aircraft than this cannot show that an area is still heard
SILENT_BELOW = 0.5               # share of the usual count
RELEARN_AFTER = 30               # sweeps in a row; a level held this long is the new usual one
SURROUNDINGS_DEG = 4.0

# heard: the count is normal. quiet: it fell too far to trust. unknown: too few aircraft or sweeps to say. relearn: it stayed low for RELEARN_AFTER
# sweeps, so everything learned about the area before that is out of date.
Hearing = Literal["heard", "quiet", "unknown", "relearn"]


class AreaListener:
    def __init__(self) -> None:
        self._usual: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=SWEEPS_KEPT))
        self._low_for: Dict[str, int] = defaultdict(int)

    def listen(self, area: str, count: int) -> Hearing:
        """Called once a sweep for each area. A low count is kept out of the usual level, so an outage does not teach that silence is normal."""
        usual = self._usual[area]
        mean = sum(usual) / len(usual) if usual else 0.0
        if len(usual) >= MIN_SWEEPS and mean >= MIN_USUAL and count < SILENT_BELOW * mean:
            self._low_for[area] += 1
            if self._low_for[area] >= RELEARN_AFTER:
                usual.clear()
                self._low_for[area] = 0
                return "relearn"
            return "quiet"
        self._low_for[area] = 0
        usual.append(float(count))
        return "heard" if len(usual) > MIN_SWEEPS and mean >= MIN_USUAL else "unknown"


def around(ring: Sequence[Sequence[float]]) -> Tuple[float, float, float, float]:
    """South, west, north, east of the box reaching SURROUNDINGS_DEG beyond a `[lon, lat]` ring."""
    lons, lats = [float(p[0]) for p in ring], [float(p[1]) for p in ring]
    return min(lats) - SURROUNDINGS_DEG, min(lons) - SURROUNDINGS_DEG, max(lats) + SURROUNDINGS_DEG, max(lons) + SURROUNDINGS_DEG


def count_in(box: Tuple[float, float, float, float], positions: Iterable[Tuple[float, float]]) -> int:
    south, west, north, east = box
    return sum(1 for lat, lon in positions if south <= lat <= north and west <= lon <= east)


__all__ = ["AreaListener", "Hearing", "MIN_USUAL", "RELEARN_AFTER", "SILENT_BELOW", "around", "count_in"]
