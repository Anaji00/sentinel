"""The theater and corridor checks see every region at once, and not at all when one is missing (fault found 5 December 2026)."""
import asyncio

from tests.test_domain_retirement import _Auth, _Producer, _Session, _adsb, _state


class _Seen:
    polygons = {"Strait of Hormuz": []}

    def __init__(self):
        self.calls = []

    def evaluate_sweep(self, aircraft, ts):
        self.calls.append(len(aircraft))
        return []

    def evaluate_corridor(self, corridor, flights, ts):
        self.calls.append(len(flights))
        return None


def _swept(adsb, icao24, lat, lon):
    return asyncio.run(adsb.poll_zone(_Session({"states": [_state(icao24, lat, lon)], "time": 10}), _Auth(), _Producer(),
                                      "Middle East & Red Sea", 11.5, 47.0, 32.0, 63.0))


def test_the_checks_run_once_over_all_regions_and_count_an_aircraft_once():
    adsb = _adsb()
    seen = _Seen()
    adsb.THEATER_SURGE_DETECTOR = adsb.AIRSPACE_DIVERSION_DETECTOR = seen
    regions = [_swept(adsb, "aaa111", 25.5, 58.0), _swept(adsb, "bbb222", 45.0, 30.0), _swept(adsb, "aaa111", 25.5, 58.0)]
    assert seen.calls == [], "reading a region judges nothing"
    asyncio.run(adsb.check_full_sweep(_Producer(), regions))
    assert seen.calls[0] == 2 and len(seen.calls) == 2


def test_a_sweep_with_a_region_missing_is_not_judged():
    adsb = _adsb()
    seen = _Seen()
    adsb.THEATER_SURGE_DETECTOR = adsb.AIRSPACE_DIVERSION_DETECTOR = seen
    empty = asyncio.run(adsb.poll_zone(_Session({"states": [], "time": 10}), _Auth(), _Producer(), "Asia Pacific", 1.0, 26.0, 103.0, 123.0))
    assert empty is None
    assert asyncio.run(adsb.check_full_sweep(_Producer(), [_swept(adsb, "aaa111", 25.5, 58.0), empty])) == 0
    assert seen.calls == []
