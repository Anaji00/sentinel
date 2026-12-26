"""The theater and corridor checks see every region at once, and not at all when one is missing (fault found 5 December 2026)."""
import asyncio

from tests.test_domain_retirement import _Auth, _Producer, _Session, _adsb, _state


class _Seen:
    polygons = {"Strait of Hormuz": []}

    def __init__(self):
        self.calls = []

    def evaluate_sweep(self, aircraft, ts, not_heard=()):
        self.calls.append(len(aircraft))
        return []

    def evaluate_corridor(self, corridor, flights, ts, update_baseline=True):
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


# --- One area OpenSky stops hearing -------------------------------------------------------------------------------------------------------------------

CORRIDOR = [[48.0, 30.0], [52.0, 30.0], [52.0, 34.0], [48.0, 34.0]]          # lon, lat


def _fly(monkeypatch, sweeps, switch):
    """Runs sweeps of (airliners in the corridor, aircraft around it) through the real checks; returns the kinds of event published."""
    from shared.utils.aviation_behavior import AirspaceDiversionDetector
    monkeypatch.setenv("AREA_SILENCE_CHECK", switch)
    adsb = _adsb()
    adsb.AIRSPACE_DIVERSION_DETECTOR = AirspaceDiversionDetector({"Corridor": CORRIDOR})
    producer = _Producer()
    plane = adsb.AVIATION_REGISTRY.classify("aaa111", callsign="UAE1")
    kinds = []
    for n, (inside, outside) in enumerate(sweeps):
        spots = [("in", i, 32.0, 50.0) for i in range(inside)] + [("out", i, 32.0, 54.0) for i in range(outside)]
        seen = {f"{where}{i}": (lat, lon, plane) for where, i, lat, lon in spots}
        flights = {k: {"latitude": lat, "longitude": lon, "callsign": "UAE1"} for k, (lat, lon, _) in seen.items()}
        before = len(producer.sent)
        asyncio.run(adsb.check_full_sweep(producer, [adsb.RegionSweep(seen, flights, 1_766_000_000.0 + 300 * n)], mil_read=False))
        kinds.append(len(producer.sent) - before)
    return kinds


def test_a_corridor_its_traffic_left_is_reported(monkeypatch):
    for switch in ("0", "1"):
        assert _fly(monkeypatch, [(20, 40)] * 6 + [(0, 60)], switch) == [0] * 6 + [1]


def test_a_corridor_nobody_hears_is_not_reported(monkeypatch):
    lost = [(20, 40)] * 6 + [(0, 0)] * 3 + [(20, 40)]
    assert _fly(monkeypatch, lost, "0")[6] == 1, "switched off, sent as before"
    assert _fly(monkeypatch, lost, "1") == [0] * 10


def test_a_corridor_with_nothing_around_it_cannot_be_judged(monkeypatch):
    assert _fly(monkeypatch, [(20, 1)] * 6 + [(0, 1)], "1") == [0] * 7


def test_a_level_that_stays_low_is_learned_again_and_not_reported_late(monkeypatch):
    assert sum(_fly(monkeypatch, [(20, 40)] * 6 + [(4, 10)] * 45, "1")) == 0


def test_a_theater_coming_back_is_not_a_surge():
    from shared.utils.aviation_behavior import TheaterSurgeDetector
    from shared.utils.aviation_registry import AircraftClassification
    military = AircraftClassification(icao24="ae0001", category="military", role="tanker", operator="USAF", registration="", aircraft_type="",
                                      icao_type="", is_military=True, is_tanker_or_isr=True, is_airlift=False)
    full, outage = [(32.0, 50.0, military)] * 12, [(32.0, 50.0, military)] * 2

    def run(not_heard):
        detector = TheaterSurgeDetector()
        for _ in range(6):
            detector.evaluate_sweep(outage, ts=0.0, not_heard=not_heard)
        return [a.theater for a in detector.evaluate_sweep(full, ts=0.0)]

    assert run(()) == ["Middle East"] and run({"Middle East"}) == []
