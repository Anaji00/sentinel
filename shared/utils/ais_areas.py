"""
shared/utils/ais_areas.py

Which areas a live ship feed covers, and when each of them last delivered.

A feed is many shore receivers. One can go quiet while the rest report, and the feed as a whole then looks healthy while every ship near that
receiver looks as if it switched its transponder off. Silence can only be judged against the area it happened in. Pure; the Redis side is in
shared/utils/ais_area_store.py.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Dict, List, Mapping, Optional, Set, Tuple

from pydantic import BaseModel, model_validator

from shared.utils.feed_clock import SAVE_EVERY_SEC, FeedClock, FeedWindow
from shared.utils.maritime_behaviour import AIS_COVERAGE_BOXES, AIS_COVERAGE_NAMES

Box = Tuple[float, float, float, float]                    # south, west, north, east


@dataclass(frozen=True)
class ShipFeed:
    key: str                                               # the `source` on every event it delivers
    label: str
    areas: Mapping[str, Box]                               # the first area that holds a position owns it, so a small box comes before the one around it
    needs_area_check: bool = False                         # true: its silence is judged by area whatever the switch says
    credit: Optional[str] = None

    def area_of(self, lat: float, lon: float) -> Optional[str]:
        return area_of(self.areas, lat, lon)


def area_of(areas: Mapping[str, Box], lat: float, lon: float) -> Optional[str]:
    return next((n for n, (south, west, north, east) in areas.items() if south <= lat <= north and west <= lon <= east), None)


AISSTREAM = ShipFeed("aisstream", "AISStream", {n: (a[0], a[1], b[0], b[1]) for n, (a, b) in zip(AIS_COVERAGE_NAMES, AIS_COVERAGE_BOXES)})

# Six boxes, about 46 square degrees, because a request over 100 is refused without an account. Much of its reach was AISHub's, whose data it may not
# pass on from 1 January 2027: the Taiwan Strait went from 4,000 to 7,500 messages an hour to none at that midnight.
OPEN_WATERS = ShipFeed(
    "openwaters", "Open Waters AIS",
    {
        "Strait of Hormuz": (24.0, 54.0, 27.5, 58.0),
        "Strait of Malacca": (1.0, 103.0, 6.0, 105.0),
        "Bab-el-Mandeb": (11.5, 43.0, 13.5, 45.5),
        "Suez Canal": (29.8, 32.2, 31.5, 32.8),
        "Bosporus": (40.5, 28.0, 41.5, 29.5),
        "Taiwan Strait": (22.0, 119.0, 26.0, 122.5),
    },
    needs_area_check=True,
    credit="Contains information from the Open Waters AIS volunteer database, available under the Open Database License (ODbL) 1.0.",
)


class AreaState(BaseModel):
    box: Box
    delivering_since: Optional[float] = None               # both None: nothing has ever arrived from this area
    last_message_at: Optional[float] = None

    @model_validator(mode="after")
    def _whole(self) -> "AreaState":
        since, last = self.delivering_since, self.last_message_at
        if (since is None) != (last is None) or (since is not None and last is not None and not 0.0 < since <= last < float("inf")):
            raise ValueError(f"not a window: {since} to {last}")
        return self

    @property
    def window(self) -> Optional[FeedWindow]:
        if self.delivering_since is None or self.last_message_at is None:
            return None
        return FeedWindow(self.delivering_since, self.last_message_at)


class AreaRecord(BaseModel):
    """What the collector stores and the gap detector reads."""
    source: str
    needs_area_check: bool
    areas: Dict[str, AreaState]

    def area_of(self, lat: float, lon: float) -> Optional[str]:
        return area_of({n: a.box for n, a in self.areas.items()}, lat, lon)

    @property
    def boxes(self) -> List[List[List[float]]]:
        """In the shape of AIS_COVERAGE_BOXES."""
        return [[[s, w], [n, e]] for s, w, n, e in (a.box for a in self.areas.values())]


@dataclass
class AreaCount:
    messages: int = 0
    ships: Set[str] = field(default_factory=set)


class AreaClocks:
    """The collector's side: one clock and one count for each area."""

    def __init__(self, feed: ShipFeed, started_at: float, stored: Optional[AreaRecord] = None) -> None:
        self.feed = feed
        old = stored.areas if stored is not None and stored.source == feed.key else {}
        self._clocks = {n: FeedClock(started_at, old[n].window if n in old else None) for n in feed.areas}
        self.unsaved: Dict[str, AreaCount] = {}
        self._saved_at: Optional[float] = None
        self._unheard: List[str] = []
        self.unsaved_receivers: Dict[str, float] = {}      # when each receiver last delivered a ship

    def since(self, lat: float, lon: float, now: float) -> float:
        """Since when this position's area has delivered without a break; now, when the area is silent or the position is in none."""
        area = self.feed.area_of(lat, lon)
        return now if area is None else self._clocks[area].since(now)

    def message(self, lat: float, lon: float, ship: str, now: float, receiver: Optional[str] = None) -> bool:
        """Records a message, and who heard it. True when the areas should be stored now: at once when one comes back, otherwise every SAVE_EVERY_SEC."""
        area = self.feed.area_of(lat, lon)
        if area is None:
            return False
        clock = self._clocks[area]
        before = clock.window.delivering_since if clock.window else None
        clock.message(now)
        count = self.unsaved.setdefault(area, AreaCount())
        count.messages += 1
        count.ships.add(ship)
        if receiver:
            self.unsaved_receivers[receiver] = now
        came_back = clock.window is not None and clock.window.delivering_since != before
        return came_back or self._saved_at is None or now - self._saved_at >= SAVE_EVERY_SEC

    def changes(self, now: float) -> Tuple[List[str], List[str]]:
        """The areas that stopped being heard since the last call, and those heard again. The first call names every area that is not heard."""
        unheard = [a.name for a in not_heard(self.record(), now)]
        before, self._unheard = self._unheard, unheard
        return [n for n in unheard if n not in before], [n for n in before if n not in unheard]

    def saved(self, now: float) -> None:
        self.unsaved, self.unsaved_receivers = {}, {}
        self._saved_at = now

    def record(self) -> AreaRecord:
        states = {}
        for name, box in self.feed.areas.items():
            window = self._clocks[name].window
            states[name] = AreaState(box=box, delivering_since=window.delivering_since if window else None,
                                     last_message_at=window.last_message_at if window else None)
        return AreaRecord(source=self.feed.key, needs_area_check=self.feed.needs_area_check, areas=states)


# A day with less than this share of the busiest day's positions is a trickle, not a working feed.
BUSY_DAY_SHARE = 0.05


def last_busy_day(counts: Mapping[date, int]) -> Optional[date]:
    """The last day the feed really worked. A few stray messages after an outage began do not move it."""
    floor = max(counts.values(), default=0) * BUSY_DAY_SHARE
    return max((day for day, n in counts.items() if n > 0 and n >= floor), default=None)


def state_of(area: AreaState, now: float) -> str:
    """How an area reads on a page: a dead one must not look like a quiet sea."""
    if area.window is None:
        return "nothing ever received"
    return "silent" if area.window.is_silent(now) else "delivering"


@dataclass(frozen=True)
class NotHeard:
    name: str
    last_message_at: Optional[float]                       # None: nothing has ever arrived from this area

    def as_dict(self) -> Dict[str, Optional[str]]:
        last = self.last_message_at
        return {"area": self.name, "last_heard_at": datetime.fromtimestamp(last, tz=timezone.utc).isoformat() if last else None}


def not_heard(record: AreaRecord, now: float) -> List[NotHeard]:
    """The areas no ship is heard from now. No dark ship can be told there, so a count of dark ships has to name them."""
    return [NotHeard(name, area.last_message_at) for name, area in record.areas.items() if state_of(area, now) != "delivering"]


__all__ = ["AISSTREAM", "OPEN_WATERS", "AreaClocks", "AreaCount", "AreaRecord", "AreaState", "Box", "NotHeard", "ShipFeed", "area_of",
           "last_busy_day", "not_heard", "state_of"]
