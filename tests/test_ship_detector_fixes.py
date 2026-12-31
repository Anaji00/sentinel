"""What the ship detectors find that says nothing about the ship: counted always, left out only with SHIP_DETECTOR_FIXES=1.

In 91 days to 25 December 2026 they wrote 41,441 "went dark" and 51,618 ship-to-ship events, and these feed alerts.
"""
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.enrichment.enrichers import maritime                       # noqa: E402
from services.enrichment.gap_detector import VesselGapDetector           # noqa: E402
from shared.utils import ship_detectors as sd                            # noqa: E402
from shared.utils.feed_clock import FeedWindow                           # noqa: E402
from shared.utils.heartbeat import FEED_WINDOW_KEY, touch_heartbeat      # noqa: E402
from shared.utils.maritime_behaviour import haversine_nm                 # noqa: E402
from shared.utils.switches import SHIP_SIGNAL_FIXES                  # noqa: E402

SHIP = "412000001"
TAIWAN = (24.0, 120.7)                 # mid-box, no harbour, limit 4 h today, 12 h with the fix


class _Raw:
    def __init__(self):
        self.kv, self.hashes = {}, {}

    async def get(self, key):
        return self.kv.get(key)

    async def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def delete(self, *keys):
        for k in keys:
            self.kv.pop(k, None)

    async def exists(self, key):
        return int(key in self.kv)

    async def scan_iter(self, match=None, count=None):
        for key in [k for k in self.kv if k.startswith(match.rstrip("*"))]:
            yield key

    async def hexists(self, key, field):
        return field in self.hashes.get(key, {})

    async def hset(self, key, field, value):
        new = field not in self.hashes.setdefault(key, {})
        self.hashes[key][field] = value
        return int(new)

    async def hdel(self, key, *fields):
        for f in fields:
            self.hashes.get(key, {}).pop(f, None)

    async def hincrby(self, key, field, n):
        row = self.hashes.setdefault(key, {})
        row[field] = row.get(field, 0) + n

    async def expire(self, key, ttl):
        return True

    async def geosearch(self, key, longitude, latitude, radius, unit, count, sort):
        ships = [(k.rsplit(":", 1)[1], json.loads(v)) for k, v in self.kv.items() if k.startswith("vessel:last_seen:")]
        near = sorted((haversine_nm(latitude, longitude, s["lat"], s["lon"]) * 1852, m) for m, s in ships if s["speed"] <= 0.8)
        return [m for d, m in near if d <= radius][:count]

    def pipeline(self):
        raw = self

        class Pipe:
            def __init__(self):
                self.keys = []

            def get(self, key):
                self.keys.append(key)

            async def execute(self):
                return [raw.kv.get(k) for k in self.keys]
        return Pipe()


class _Redis:
    def __init__(self):
        self.raw = _Raw()

    def ship(self, mmsi, lat, lon, hours_ago=0.0, speed=0.0, stopped_h=10.0, nav_code=1):
        t = datetime.now(timezone.utc).timestamp() - hours_ago * 3600
        self.raw.kv[f"vessel:last_seen:{mmsi}"] = json.dumps({
            "lat": lat, "lon": lon, "speed": speed, "region": "Taiwan Strait", "epoch": t, "nav_code": nav_code,
            "stationary_since": t - stopped_h * 3600, "ts": datetime.fromtimestamp(t, timezone.utc).isoformat()})

    def counts(self, detector):
        return next((v for k, v in self.raw.hashes.items() if k.startswith(f"sentinel:ships:detector_counts:{detector}:")), {})


class _Sink:
    def __init__(self):
        self.stored = []

    async def write_events_batch(self, events):
        self.stored += events

    async def send(self, *a, **k):
        return None

    async def score_vessel_dark(self, *a):
        return 0.5


@pytest.fixture
def switch(monkeypatch):
    monkeypatch.delenv(sd.SWITCH, raising=False)
    return lambda: monkeypatch.setenv(sd.SWITCH, "1")


def _dark(neighbours):
    redis, sink = _Redis(), _Sink()
    now = datetime.now(timezone.utc).timestamp()
    redis.raw.kv[FEED_WINDOW_KEY.format(component="collector-ais")] = json.dumps(FeedWindow(now - 90 * 3600, now).as_dict())
    asyncio.run(touch_heartbeat(redis, "collector-ais"))
    redis.ship(SHIP, *TAIWAN, hours_ago=13)
    for i in range(neighbours):
        redis.ship(f"41200010{i}", TAIWAN[0] + 0.1, TAIWAN[1] + 0.01 * i)
    return VesselGapDetector(sink, sink, sink, redis), redis, sink


def _flicker(detector, redis):
    """Heard once, then silent for thirteen hours again."""
    redis.ship(SHIP, *TAIWAN)
    asyncio.run(detector._check())
    redis.ship(SHIP, *TAIWAN, hours_ago=13)
    asyncio.run(detector._check())


def test_a_flickering_ship_is_dark_again_each_time_today_and_once_a_week_with_the_fix(switch):
    detector, redis, sink = _dark(5)
    asyncio.run(detector._check())
    _flicker(detector, redis)
    assert len(sink.stored) == 2 and redis.counts("dark") == {sd.KEPT: 1, sd.REPORTED_LATELY: 1}, "off: counted, not left out"
    switch()
    _flicker(detector, redis)
    assert len(sink.stored) == 2 and redis.counts("dark") == {sd.KEPT: 1, sd.REPORTED_LATELY: 2}


def test_silence_where_nobody_is_heard_waits_for_reception_to_return(switch):
    switch()
    detector, redis, sink = _dark(sd.NEIGHBOURS - 1)
    for _ in range(3):
        asyncio.run(detector._check())
    assert sink.stored == [] and redis.counts("dark") == {sd.HEARD_NOWHERE: 1}, "judged on every scan, counted once"
    redis.ship("412000999", *TAIWAN)
    asyncio.run(detector._check())
    assert len(sink.stored) == 1


def test_a_short_silence_is_counted_today_and_waited_out_with_the_fix(switch):
    detector, redis, sink = _dark(5)
    redis.ship(SHIP, *TAIWAN, hours_ago=6)
    asyncio.run(detector._check())
    assert len(sink.stored) == 1 and redis.counts("dark") == {sd.SHORT_SILENCE: 1}
    switch()
    detector, redis, sink = _dark(5)
    redis.ship(SHIP, *TAIWAN, hours_ago=6)
    asyncio.run(detector._check())
    assert sink.stored == [] and redis.counts("dark") == {}
    redis.ship(SHIP, *TAIWAN, hours_ago=13)
    asyncio.run(detector._check())
    assert len(sink.stored) == 1, "still silent at 13 hours: raised"


def test_a_ship_stopped_in_a_harbour_is_not_dark_and_one_passing_is_judged_as_before():
    heard = sd.Heard([(24.4, 54.5)] * 5)
    assert sd.dark_reason(24.4, 54.5, 0.1, 13, heard, False) == sd.IN_HARBOUR
    assert sd.dark_reason(24.4, 54.5, 9.0, 13, heard, False) is None
    for lat, lon in ((26.45, 56.5), (25.35, 56.9), (36.5, 22.8), (29.2, 50.3)):
        assert sd.harbour_of(lat, lon) is None, "Hormuz, off Fujairah, the Laconian Gulf and Kharg stay watched"


def test_a_judgement_that_fails_leaves_todays_rule_in_force(switch):
    switch()
    detector, redis, sink = _dark(0)

    async def down(*a, **k):
        raise ConnectionError("redis down")

    redis.raw.exists = down
    asyncio.run(detector._check())
    assert len(sink.stored) == 1


def test_an_event_that_could_not_be_stored_is_not_remembered():
    detector, redis, sink = _dark(5)

    async def down(events):
        raise ConnectionError("database down")

    detector.db_writer = type("Db", (), {"write_events_batch": staticmethod(down)})()
    with pytest.raises(ConnectionError):
        asyncio.run(detector._check())
    assert not [k for k in redis.raw.kv if "dark_reported" in k]


def _pair(redis, listed=False):
    """What today's rule finds for the first hull, and whether it is raised. None when today's rule finds nothing."""
    async def go():
        row = json.loads(redis.raw.kv[f"vessel:last_seen:{SHIP}"])
        partner = await maritime._stopped_neighbour(redis, SHIP, row["lat"], row["lon"])
        return None if partner is None else await maritime._is_transfer(redis, SHIP, partner, listed)
    return asyncio.run(go())


def _two(lat=TAIWAN[0], lon=TAIWAN[1], **other):
    redis = _Redis()
    redis.ship(SHIP, lat, lon)
    redis.ship("412000002", lat + 0.001, lon, **other)
    return redis


def _six_hours_later(redis):
    """The pair's claim runs out, as it does every six hours."""
    for k in [k for k in redis.raw.kv if "sts_seen" in k]:
        del redis.raw.kv[k]


def test_one_stay_is_one_transfer(switch):
    redis = _two()
    assert _pair(redis) is True and _pair(redis) is None
    _six_hours_later(redis)
    assert _pair(redis) is True, "off: raised again every six hours, as today"
    switch()
    _six_hours_later(redis)
    assert _pair(redis) is False and redis.counts("sts") == {sd.KEPT: 1, sd.SAME_STAY: 2}


@pytest.mark.parametrize("redis, reason", [
    (_two(1.24, 103.85), sd.IN_HARBOUR),
    (_two(hours_ago=20), sd.NOT_HEARD),
    (_two(stopped_h=2), sd.SHORT_CONTACT),
])
def test_a_harbour_a_hull_gone_silent_or_a_short_contact_is_no_transfer(switch, redis, reason):
    switch()
    assert _pair(redis) is False and redis.counts("sts") == {reason: 1}
    assert not [k for k in redis.raw.kv if "sts_stay" in k], "a finding that is left out does not hide a later one"


def test_two_hulls_moored_at_a_quay_are_no_transfer_and_one_moored_to_an_anchored_ship_is(switch):
    switch()
    berth = _two(nav_code=5)
    berth.ship(SHIP, *TAIWAN, nav_code=5)
    assert _pair(berth) is False and berth.counts("sts") == {sd.AT_BERTH: 1}
    assert _pair(_two(nav_code=5)) is True


def test_a_crowded_anchorage_counts_only_hulls_still_heard_and_never_hides_a_listed_ship(switch):
    switch()

    def anchorage(hours_ago):
        redis = _two()
        for i in range(sd.CROWD):
            redis.ship(f"41200020{i}", TAIWAN[0] + 0.008, TAIWAN[1] + 0.001 * i, hours_ago=hours_ago)
        return redis

    assert _pair(anchorage(0)) is False
    assert _pair(anchorage(0), listed=True) is True
    assert _pair(anchorage(20)) is True


def test_neighbours_are_counted_across_cell_edges():
    heard = sd.Heard([(24.01, 121.01)] * 3 + [(23.99, 120.99)] * 2 + [(24.9, 121.0)] * 9)
    assert heard.around(23.999, 120.999, enough=9) == 5 and heard.around(22.0, 119.0) == 0


def test_the_enricher_asks_before_it_raises_and_the_switch_is_documented():
    src = (ROOT / "services/enrichment/enrichers/maritime.py").read_text(encoding="utf-8")
    assert src.index("if not await _is_transfer(") < src.index("sts_events.append(_sts_event(")
    assert "\nSHIP_DETECTOR_FIXES=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")


@pytest.mark.parametrize("area_heard, raised", [
    ((90, 0), True),              # its area reported throughout
    ((90, 12.5), False),          # the area stopped half an hour after the ship
    ((90, 5), False),             # eight hours of listening: enough for the 4 h limit, not for the fix's 12 h
    ((2, 0), False),              # the area came back two hours ago
])
@pytest.mark.parametrize("fix", [False, True])
def test_the_check_by_area_works_with_the_fix_on_and_off(switch, monkeypatch, area_heard, raised, fix):
    from shared.utils import collection_switches
    from shared.utils.ais_areas import AISSTREAM, AreaClocks
    from shared.utils.ais_area_store import RECORD_KEY

    monkeypatch.setenv(collection_switches.AREA_SILENCE, "1")
    if fix:
        switch()
    detector, redis, sink = _dark(5)
    now = datetime.now(timezone.utc).timestamp()
    record = AreaClocks(AISSTREAM, 0.0).record()
    area = record.areas["Taiwan Strait"]
    area.delivering_since, area.last_message_at = now - area_heard[0] * 3600, now - area_heard[1] * 3600
    redis.raw.kv[RECORD_KEY] = record.model_dump_json()
    asyncio.run(detector._check())
    assert bool(sink.stored) is (raised or (area_heard == (90, 5) and not fix))
    assert bool(redis.counts("dark")) is bool(sink.stored), "a ship whose area was quiet is not judged at all"


# -- Not a ship at all: SHIP_SIGNAL_FIXES (31 Dec 2026) --------------------------

def _named(redis, mmsi, name):
    redis.raw.kv[f"vessel:info:{mmsi}"] = json.dumps({"name": name, "vessel_type": "Unknown", "flags": []})


@pytest.mark.parametrize("detector_fixes", [False, True])
def test_a_net_marker_gone_silent_is_counted_today_and_left_out_with_its_own_switch(monkeypatch, switch, detector_fixes):
    monkeypatch.delenv(SHIP_SIGNAL_FIXES, raising=False)
    if detector_fixes:
        switch()
    detector, redis, sink = _dark(3)
    _named(redis, SHIP, "AIS NET MARK_92%")
    asyncio.run(detector._check())
    assert len(sink.stored) == 1 and redis.counts("dark") == {sd.NOT_A_SHIP: 1}, "off: raised as before, and counted"

    monkeypatch.setenv(SHIP_SIGNAL_FIXES, "1")
    detector, redis, sink = _dark(3)
    _named(redis, SHIP, "AIS NET MARK_92%")
    asyncio.run(detector._check())
    asyncio.run(detector._check())
    assert sink.stored == [] and redis.counts("dark") == {sd.NOT_A_SHIP: 1}, "judged once, not on every scan"


@pytest.mark.parametrize("info", [None, "[]", "not json", json.dumps({"name": "EVER GIVEN"})])
def test_a_ship_with_a_name_no_name_or_an_unreadable_one_is_still_reported(monkeypatch, switch, info):
    switch()
    monkeypatch.setenv(SHIP_SIGNAL_FIXES, "1")
    detector, redis, _ = _dark(3)
    if info:
        redis.raw.kv[f"vessel:info:{SHIP}"] = info

    async def judged():
        return await detector._judge(SHIP, f"{SHIP}:x", {"lat": TAIWAN[0], "lon": TAIWAN[1], "speed": 0.0}, 13.0, sd.Heard([TAIWAN] * 3))

    assert asyncio.run(judged()) is True


def test_a_tanker_beside_a_net_marker_is_no_transfer(monkeypatch, switch):
    async def raised(redis):
        partner = await maritime._stopped_neighbour(redis, SHIP, *TAIWAN)
        return await maritime._is_transfer(redis, SHIP, partner, False, True)

    monkeypatch.delenv(SHIP_SIGNAL_FIXES, raising=False)
    redis = _two()
    assert asyncio.run(raised(redis)) is True and redis.counts("sts") == {sd.NOT_A_SHIP: 1}
    assert [k for k in redis.raw.kv if "sts_stay" in k], "off: the stay is remembered as before"
    monkeypatch.setenv(SHIP_SIGNAL_FIXES, "1")
    assert asyncio.run(raised(_two())) is False


def test_the_switch_for_markers_is_documented():
    assert "\nSHIP_SIGNAL_FIXES=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")
