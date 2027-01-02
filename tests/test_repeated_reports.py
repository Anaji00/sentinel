"""The public tracker gives old reports a new time. A repeat is not a new position, and no ship that really is there is lost with it."""
import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "collector-ships"))

import ship_sources  # noqa: E402
from ship_store import Ship  # noqa: E402

from shared.utils import ship_identity as si  # noqa: E402

T = datetime(2027, 1, 2, 9, 1, tzinfo=timezone.utc)
LAST = si.Report("K", T - timedelta(minutes=30), 26.501234, 56.301234, 11.3, 74.0)


def _new(**changes: Any) -> si.Report:
    return si.Report(**{**LAST.__dict__, "at": T, **changes})


def test_only_a_report_that_is_the_same_to_the_last_digit_is_a_repeat() -> None:
    assert si.repeats(_new(), LAST)
    assert si.repeats(_new(speed_kn=11.300000190734863), LAST)               # what a REAL column gives back


@pytest.mark.parametrize("new", [
    _new(lat=26.501244),                                                     # a jammed ship, or one against a strong current: a metre is enough
    _new(course_deg=75.0), _new(speed_kn=11.2),                              # turning or slowing on the spot
    _new(course_deg=None),                                                   # no course: not enough to tell
])
def test_a_ship_that_really_reported_is_never_a_repeat(new: si.Report) -> None:
    assert not si.repeats(new, LAST)


def test_ships_at_rest_or_slow_are_left_alone() -> None:
    for speed in (0.0, 0.4, 4.9):
        still = _new(speed_kn=speed)
        assert not si.repeats(still, still)


def test_a_repeat_keeps_the_ship_and_what_is_known_of_it_but_not_the_new_time() -> None:
    class _Db:
        async def query(self, *_: Any) -> List[Any]:
            return [{"ship_key": "K", "last_seen": LAST.at.isoformat(), "last_lat": LAST.lat, "last_lon": LAST.lon, "last_speed": LAST.speed_kn,
                     "last_course": LAST.course_deg}]

    def ship(key: str) -> Ship:
        return Ship(key, name="A", destination="FUJAIRAH", at=T, lat=LAST.lat, lon=LAST.lon, speed_kn=LAST.speed_kn, course_deg=LAST.course_deg, source="tracker")

    out, repeated = asyncio.run(ship_sources.ShipSources(_Db(), None, None)._without_repeats([ship("K"), ship("NEW")]))
    assert repeated == {"K": T}
    assert (out[0].at, out[0].lat, out[0].speed_kn, out[0].name, out[0].destination) == (None, None, None, "A", "FUJAIRAH")
    assert out[1] == ship("NEW")


@pytest.mark.parametrize("listed_hours_ago, marked", [
    (9.0, True),                                                             # listed with the time it really last reported
    (7.0, True),                                                             # the repeats themselves stopped hours ago
    (1 / 6, False),                                                          # still repeated as new: unmarked, as before repeats were ignored
])
def test_a_ship_listed_with_an_old_time_is_still_marked_as_gone_quiet(monkeypatch: pytest.MonkeyPatch, listed_hours_ago: float, marked: bool) -> None:
    now = datetime.now(timezone.utc)
    marks: Dict[str, Dict[str, Any]] = {}

    def listed(number: int, lat: float, speed: float, hours_ago: float) -> Dict[str, Any]:
        return {"mmsi": str(number), "ais_mmsi": str(373000000 + number), "latitude": lat, "longitude": 56.3, "speed": speed, "course": 74.0,
                "timestamp": (now - timedelta(hours=hours_ago)).isoformat()}

    def stored(number: int, lat: float, speed: float, hours_ago: float) -> Dict[str, Any]:
        return {"ship_key": f"MMSI:{373000000 + number}", "name": None, "last_seen": now - timedelta(hours=hours_ago), "last_lat": lat, "last_lon": 56.3,
                "last_speed": speed, "last_course": 74.0}

    around = range(1, 25)

    class _Db:
        async def query(self, sql: str, *_: Any) -> List[Any]:
            if "last_source = 'tracker'" not in sql:
                return []
            return [stored(0, 26.5, 12.0, 9.0), *(stored(i, 26.5 + i / 1000, 0.1, 0.1) for i in around)]

    class _Store:
        async def rename(self, _moves: Any) -> None: ...

        async def save_ships(self, ships: List[Ship]) -> int:
            return len(ships)

        async def set_marks(self, mark: str, _source: str, reasons: Dict[str, Any]) -> None:
            marks[mark] = reasons

    async def get(url: str, **_: Any) -> List[Dict[str, Any]]:
        return [] if "/bab/" in url else [listed(0, 26.5, 12.0, listed_hours_ago), *(listed(i, 26.5 + i / 1000, 0.1, 0.1) for i in around)]

    async def watch(*_: Any) -> None: ...

    monkeypatch.setattr(ship_sources, "guarded_get", get)
    monkeypatch.setattr(ship_sources.tracker_watch, "watch", watch)
    result = asyncio.run(ship_sources.ShipSources(_Db(), None, _Store()).read_tracker())
    assert result["repeated"] == 1
    assert set(marks[si.WENT_QUIET]) == ({"MMSI:373000000"} if marked else set())
