"""
One quiet area of a ship feed is not ships going dark.

A feed is many shore receivers. When those of one area stop, the feed as a whole still delivers, so the whole-feed check of
tests/test_dead_feed_is_not_dark_ships.py passes and every ship there passes its limit at once.
"""
import asyncio
import importlib.util
import json
from datetime import date, datetime, timezone

import pytest

from services.api_gateway.routes import radar
from shared.utils import collection_switches as cs, open_waters
from shared.utils.ais_area_store import RECEIVERS_KEY, RECORD_KEY, read_areas, read_counts, read_not_heard, read_receivers, save_areas
from shared.utils.ais_areas import AISSTREAM, OPEN_WATERS, AreaClocks, AreaRecord, state_of
from shared.utils.feed_clock import FeedClock
from shared.utils.switches import DARK_NEEDS_RECEIVER
from tests.test_dead_feed_is_not_dark_ships import HOUR, ROOT, _Raw, _Redis, _setup, _Sink


class _Pipe:
    """Queues every command and applies them together, as MULTI does."""

    def __init__(self, raw):
        self.raw, self.todo = raw, []

    def __getattr__(self, name):
        def queue(*args, **kwargs):
            self.todo.append((name, args))
        return queue

    async def execute(self):
        if RECORD_KEY in self.raw.broken:
            raise ConnectionError("redis down")
        return [getattr(self, f"_{name}")(*args) for name, args in self.todo]

    def _get(self, key):
        return self.raw.kv.get(key)

    def _set(self, key, value):
        self.raw.kv[key] = value

    def _expire(self, key, ttl):
        return True

    def _zadd(self, key, scores):
        self.raw.sorted.setdefault(key, {}).update(scores)

    def _zremrangebyscore(self, key, low, high):
        self.raw.sorted[key] = {m: at for m, at in self.raw.sorted.get(key, {}).items() if at > high}

    def _hincrby(self, key, name, by):
        row = self.raw.hashes.setdefault(key, {})
        row[name] = int(row.get(name, 0)) + by

    def _hgetall(self, key):
        return {k: str(v) for k, v in self.raw.hashes.get(key, {}).items()}

    def _pfadd(self, key, *ships):
        self.raw.kv.setdefault(key, set()).update(ships)

    def _pfcount(self, key):
        return len(self.raw.kv.get(key, ()))


async def _zrange(raw, key, start, stop, withscores=False):
    return sorted(raw.sorted.get(key, {}).items(), key=lambda row: row[1])


async def _exists(raw, key):
    return int(key in raw.kv)


@pytest.fixture(autouse=True)
def _store(monkeypatch):
    monkeypatch.setattr(_Raw, "exists", _exists, raising=False)
    monkeypatch.setattr(_Raw, "sorted", {}, raising=False)
    monkeypatch.setattr(_Raw, "zrange", _zrange, raising=False)
    monkeypatch.setattr(_Raw, "pipeline", lambda self, transaction=True: _Pipe(self))
    for name in (cs.AREA_SILENCE, cs.OPEN_WATERS_AIS, DARK_NEEDS_RECEIVER):
        monkeypatch.delenv(name, raising=False)


def _areas(redis, taiwan, feed=AISSTREAM):
    """Stores the areas; `taiwan` is (since, last message) in hours ago, or None for an area that never delivered."""
    record = AreaClocks(feed, 0.0).record()
    if taiwan:
        now = datetime.now(timezone.utc).timestamp()
        state = record.areas["Taiwan Strait"]
        state.delivering_since, state.last_message_at = now - taiwan[0] * HOUR, now - taiwan[1] * HOUR
    redis.raw.kv[RECORD_KEY] = record.model_dump_json()


def _scan(taiwan, feed=AISSTREAM, store=True):
    """One hull last heard 6 h ago off Taiwan, limit 4 h, on a feed that has delivered without a break for two days."""
    detector, redis, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=0)
    if store:
        _areas(redis, taiwan, feed)
    asyncio.run(detector._check())
    return sink.types(), detector


@pytest.mark.parametrize("taiwan", [
    None,            # nothing ever heard from the area
    (48, 5.9),       # the whole area stopped with the ship
    (48, 2.5),       # the ship had been silent for 3.5 h of listening when the area stopped, under the 4 h limit
    (1, 0),          # the area came back an hour ago; the ship was last heard before the break
])
def test_a_quiet_area_is_not_a_dark_ship(taiwan, monkeypatch):
    assert _scan(taiwan)[0] == ["vessel_dark"], "switched off, only counted"
    assert _scan(taiwan)[1]._across_area_outage == 1
    monkeypatch.setenv(cs.AREA_SILENCE, "1")
    assert _scan(taiwan)[0] == []


@pytest.mark.parametrize("taiwan", [(48, 0), (48, 1.5)])
def test_a_ship_silent_while_its_neighbours_report_is_still_dark(taiwan, monkeypatch):
    monkeypatch.setenv(cs.AREA_SILENCE, "1")
    types, detector = _scan(taiwan)
    assert types == ["vessel_dark"] and detector._across_area_outage == 0


@pytest.mark.parametrize("heard_by, last_delivered, dark", [
    ("udp:a", 0.1, True),          # its receiver still hears others: the ship stopped, not the receiver
    ("udp:a", 5.9, False),         # a supplier left the feed just after hearing it, and the area stays busy through other receivers
    ("udp:a", 2.5, False),         # the receiver went quiet before the ship's 4 h limit
    ("udp:gone", None, False),     # a receiver nobody has heard from for a week
    (None, 0.1, False),            # not recorded: cannot be judged
])
def test_other_receivers_do_not_vouch_for_the_one_that_was_lost(monkeypatch, heard_by, last_delivered, dark):
    def scan(feed):
        detector, redis, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=0)
        key, now = "vessel:last_seen:412000001", datetime.now(timezone.utc).timestamp()
        redis.raw.kv[key] = json.dumps({**json.loads(redis.raw.kv[key]), "heard_by": heard_by})
        _areas(redis, (48, 0), feed)
        redis.raw.sorted[RECEIVERS_KEY.format(source=feed.key)] = {"udp:b": now, **({"udp:a": now - last_delivered * HOUR} if last_delivered is not None else {})}
        asyncio.run(detector._check())
        asyncio.run(detector._check())
        return sink.types()
    assert scan(OPEN_WATERS) == ["vessel_dark"], "off: raised as before"
    monkeypatch.setenv(DARK_NEEDS_RECEIVER, "1")
    assert scan(OPEN_WATERS) == (["vessel_dark"] if dark else [])
    assert scan(AISSTREAM) == ["vessel_dark"], "AISStream names no receivers"


def test_open_waters_is_judged_by_area_whatever_the_switch_says():
    assert _scan((48, 5.9), feed=OPEN_WATERS)[0] == []
    assert _scan((48, 0), feed=OPEN_WATERS)[0] == ["vessel_dark"]


def test_without_a_record_of_the_areas_the_old_check_runs_and_the_new_one_does_not_guess(monkeypatch):
    assert _scan(None, store=False)[0] == ["vessel_dark"]
    monkeypatch.setenv(cs.AREA_SILENCE, "1")
    assert _scan(None, store=False)[0] == ["infrastructure_degraded"]


def test_an_unreadable_record_does_not_scan():
    detector, redis, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=0)
    redis.raw.kv[RECORD_KEY] = '{"source": "openwaters"}'
    asyncio.run(detector._check())
    assert "vessel_dark" not in sink.types()


def test_a_ship_outside_the_feeds_own_boxes_has_left_coverage():
    """A hull left over from AISStream in the South China Sea, which Open Waters is not asked about."""
    detector, redis, sink = _setup(last_seen_hours=30, since_hours=48, last_message_hours=0)
    hull = json.loads(redis.raw.kv["vessel:last_seen:412000001"])
    redis.raw.kv["vessel:last_seen:412000001"] = json.dumps({**hull, "lat": 12.0, "lon": 115.0, "region": "South China Sea"})
    _areas(redis, (48, 0), OPEN_WATERS)
    asyncio.run(detector._check())
    assert sink.types() == []


def test_the_boxes_fit_the_limit_without_an_account():
    assert sum((n - s) * (e - w) for s, w, n, e in OPEN_WATERS.areas.values()) < 50
    asked = json.loads(open_waters.subscription())
    assert asked["type"] == "subscribe" and len(asked["bbox"]) == 6
    assert "github.com" in open_waters.USER_AGENT and open_waters.USER_AGENT.count("@") == 0


def test_a_small_area_owns_its_ships_before_the_one_around_it():
    assert AISSTREAM.area_of(12.5, 43.3) == "Bab-el-Mandeb"
    assert AISSTREAM.area_of(20.0, 38.0) == "Red Sea"
    assert AISSTREAM.area_of(0.0, -30.0) is None


def test_the_clocks_keep_areas_apart_across_a_restart():
    clocks = AreaClocks(AISSTREAM, 1000.0)
    assert clocks.message(24.0, 120.7, "1", 2000.0)
    clocks.saved(2000.0)
    assert not clocks.message(24.0, 120.7, "2", 2005.0)
    assert clocks.message(1.3, 103.8, "3", 2006.0), "an area's first message is stored at once"
    assert clocks.since(24.0, 120.7, 2010.0) == 2000.0 and clocks.since(26.6, 56.5, 2010.0) == 2010.0
    record = AreaRecord.model_validate_json(clocks.record().model_dump_json())
    assert AreaClocks(AISSTREAM, 9000.0, record).record() == record
    assert AreaClocks(OPEN_WATERS, 9000.0, record).record().areas["Taiwan Strait"].window is None, "another feed's receivers are not these"
    states = {n: state_of(a, 2010.0 + HOUR) for n, a in record.areas.items()}
    assert states["Taiwan Strait"] == "silent" and states["Strait of Hormuz"] == "nothing ever received"


def test_a_failed_save_loses_no_count_and_doubles_none():
    redis, clocks = _Redis(), AreaClocks(AISSTREAM, 0.0)
    now = datetime(2026, 12, 25, 12, tzinfo=timezone.utc).timestamp()
    for ship in ("1", "2", "1"):
        clocks.message(24.0, 120.7, ship, now)
    redis.raw.broken.add(RECORD_KEY)
    assert asyncio.run(save_areas(redis, clocks, now)) is False
    redis.raw.broken.clear()
    assert asyncio.run(save_areas(redis, clocks, now)) and clocks.unsaved == {}
    record = asyncio.run(read_areas(redis))
    counts = asyncio.run(read_counts(redis, record, [date(2026, 12, 25), date(2026, 12, 24)]))
    assert counts["Taiwan Strait"] == [{"day": "2026-12-25", "messages": 3, "ships": 2}, {"day": "2026-12-24", "messages": 0, "ships": 0}]
    assert counts["Strait of Hormuz"][0]["ships"] == 0


def test_the_page_names_a_dead_area():
    redis, clocks = _Redis(), AreaClocks(OPEN_WATERS, 0.0)
    now = datetime.now(timezone.utc).timestamp()
    clocks.message(1.3, 103.8, "1", now)
    asyncio.run(save_areas(redis, clocks, now))
    out = asyncio.run(radar.get_ship_areas(redis_client=redis))
    by = {a["area"]: a for a in out["areas"]}
    assert out["read"] and out["source"] == "Open Waters AIS" and "ODbL" in out["credit"]
    assert by["Strait of Malacca"]["state"] == "delivering" and by["Strait of Malacca"]["days"][0]["ships"] == 1
    assert by["Strait of Hormuz"]["state"] == "nothing ever received" and by["Strait of Hormuz"]["last_heard_at"] is None
    assert asyncio.run(radar.get_ship_areas(redis_client=_Redis()))["read"] is False


def test_an_area_that_fell_from_thousands_to_none_is_warned_of_once(monkeypatch):
    ais, clocks, now, said = _ais(), AreaClocks(OPEN_WATERS, 0.0), 1_800_000_000.0, []
    monkeypatch.setattr(ais.logger, "warning", lambda text, *args: said.append(text % args))
    for lat, lon in ((24.0, 120.7), (1.3, 103.8)):
        clocks.message(lat, lon, "1", now)
    ais.warn_of_areas(clocks, now)
    assert len(said) == 1 and "Strait of Hormuz" in said[0] and "Taiwan" not in said[0]
    clocks.message(1.3, 103.8, "1", now + 1700)
    for minutes in (20, 31, 32):
        ais.warn_of_areas(clocks, now + minutes * 60)
    assert len(said) == 2 and said[1].startswith("No ship is heard in: Taiwan Strait.")
    clocks.message(24.0, 120.7, "2", now + 1950)
    ais.warn_of_areas(clocks, now + 1951)
    assert said[2:] == ["Ships are heard again in: Taiwan Strait."]


def test_pages_that_count_ships_are_told_where_none_is_heard():
    from services.api_gateway.routes import conflict_zones
    redis, clocks = _Redis(), AreaClocks(OPEN_WATERS, 0.0)
    now = datetime.now(timezone.utc).timestamp()
    clocks.message(24.0, 120.7, "1", now - HOUR)
    for _, (south, west, north, east) in list(OPEN_WATERS.areas.items())[:1]:
        clocks.message((south + north) / 2, (west + east) / 2, "2", now)
    asyncio.run(save_areas(redis, clocks, now))
    got = {a["area"]: a["last_heard_at"] for a in asyncio.run(read_not_heard(redis))}
    assert "Strait of Hormuz" not in got and got["Suez Canal"] is None and got["Taiwan Strait"].startswith("20")
    assert len(asyncio.run(conflict_zones._build_vessels(None, redis))["not_heard"]) == 5
    assert asyncio.run(read_not_heard(_Redis())) is None, "no record is not \"all are heard\""
    redis.raw.kv[RECORD_KEY] = "{"
    assert asyncio.run(read_not_heard(redis)) is None


# The shape of the example in https://openwaters.io/api/ais/, moved to Singapore.
EVENT = {
    "type": "event", "id": "15f3d2", "time": "2026-12-25T15:25:54.342871123Z", "source": "udp:ab12", "station": "udp:ab12", "channel": "A", "nmea": ["x"],
    "mmsi": 563000001, "msg_type": "PositionReport", "lat": 1.25, "lon": 103.8,
    "message": {"MessageID": 1, "UserID": 563000001, "Sog": 4.2, "Cog": 90.0, "TrueHeading": 91}, "synthesized": False,
}


def _ais():
    spec = importlib.util.spec_from_file_location("ais_main_by_area", ROOT / "services/collector-ais/main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_an_open_waters_report_reads_like_an_aisstream_one():
    ais = _ais()
    got = open_waters.as_aisstream(EVENT, ais.MESSAGE_TYPES)
    assert got["Message"]["PositionReport"]["Sog"] == 4.2 and got["MetaData"]["MMSI"] == 563000001
    assert ais._parse_aisstream_time(got["MetaData"]["time_utc"]) == datetime(2026, 12, 25, 15, 25, 54, 342871, tzinfo=timezone.utc)
    assert got["HeardBy"] == {"source": "udp:ab12", "station": "udp:ab12", "synthesized": False}
    static = {**EVENT, "msg_type": "StaticDataReport", "message": {"ReportA": {"Name": "SEA STAR "}}}
    assert open_waters.as_aisstream(static, ais.MESSAGE_TYPES)["MetaData"]["ShipName"] == "SEA STAR"


def test_who_heard_a_report_is_its_station_or_else_its_source():
    assert open_waters.heard_by({"HeardBy": {"source": "station:a", "station": "station:a/roof"}}) == "station:a/roof"
    assert open_waters.heard_by({"HeardBy": {"source": "aishub", "station": ""}}) == "aishub"
    assert open_waters.heard_by({"HeardBy": {}}) is None and open_waters.heard_by({}) is None


def test_frames_that_are_not_ships():
    assert open_waters.as_aisstream({"type": "welcome", "limits": {}}, ["PositionReport"]) is None
    assert open_waters.as_aisstream({**EVENT, "msg_type": "BaseStationReport"}, ["PositionReport"]) is None
    with pytest.raises(open_waters.Refused, match="area"):
        open_waters.as_aisstream({"type": "error", "error": "area too large"}, ["PositionReport"])
    with pytest.raises(ValueError):
        open_waters.as_aisstream({**EVENT, "mmsi": None}, ["PositionReport"])


def _run_collector(ais, monkeypatch, frames, feed):
    """The real loop over one connection's frames; the first retry ends it. Returns (redis, sink, how it connected, what it sent, waits)."""
    connected, asked, waits = [], [], []

    class _Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def send(self, text):
            asked.append(json.loads(text))

        async def __aiter__(self):
            for frame in frames:
                yield json.dumps(frame)

    async def _stop(seconds):
        waits.append(seconds)
        raise asyncio.CancelledError

    monkeypatch.setattr(ais.websockets, "connect", lambda url, **kwargs: connected.append((url, kwargs)) or _Socket())
    monkeypatch.setattr(ais.asyncio, "sleep", _stop)
    redis, sink = _Redis(), _Sink()
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(ais.collect(sink, ais.MessageCounter(feed), FeedClock(0.0), redis, AreaClocks(feed, 0.0)))
    return redis, sink, connected, asked, waits


def test_the_collector_reads_open_waters_without_a_key(monkeypatch):
    ais = _ais()
    monkeypatch.setattr(ais, "AISSTREAM_API_KEY", None)
    with pytest.raises(SystemExit):
        ais.require_api_key()
    monkeypatch.setenv(cs.OPEN_WATERS_AIS, "1")
    ais.require_api_key()
    assert ais.ship_feed() is OPEN_WATERS
    redis, sink, connected, asked, _ = _run_collector(ais, monkeypatch, [{"type": "welcome"}, EVENT, {**EVENT, "mmsi": "x"}], OPEN_WATERS)
    assert connected[0][0] == open_waters.URL and connected[0][1]["user_agent_header"] == open_waters.USER_AGENT
    assert asked == [json.loads(open_waters.subscription())]
    assert [e["source"] for e in sink.sent] == ["openwaters"], "one ship published; the broken report is not"
    record = asyncio.run(read_areas(redis))
    assert record.needs_area_check and record.areas["Strait of Malacca"].window is not None
    assert list(asyncio.run(read_receivers(redis, "openwaters"))) == ["udp:ab12"]


def test_a_refusal_backs_off_instead_of_listening_to_nothing(monkeypatch):
    _, sink, _, _, waits = _run_collector(_ais(), monkeypatch, [{"type": "welcome"}, {"type": "error", "error": "no"}, EVENT], OPEN_WATERS)
    assert sink.sent == [] and waits == [open_waters.FIRST_RETRY_SEC]


def test_aisstream_is_still_the_default(monkeypatch):
    ais = _ais()
    assert ais.ship_feed() is AISSTREAM
    _, _, connected, asked, waits = _run_collector(ais, monkeypatch, [], AISSTREAM)
    assert connected[0][0] == ais.AISSTREAM_URL and len(asked[0]["BoundingBoxes"]) == 9 and waits == [1]


@pytest.mark.parametrize("passed_on, unheard", [("2026-12-24", []), ("2026-12-25", ["2026-12-25"]), (None, ["2026-12-25"])])
def test_radar_does_not_call_ships_silent_on_a_day_nothing_was_heard(passed_on, unheard):
    from tests.test_radar_without_ais import _sar
    from shared.utils.chokepoints import AIS_CELL_KEY, SAR_AIS_CHECK_AREAS, ais_cell

    box = SAR_AIS_CHECK_AREAS["Singapore Strait"]
    i, j = ais_cell(1.25, 103.8)
    held = {AIS_CELL_KEY.format(day="2026-12-24", i=i, j=j): {"563000001"}}

    class _Sets:
        async def sunion(self, keys):
            return set().union(*(held.get(k, set()) for k in keys))

    days = [passed_on] if passed_on else ["2026-12-24", "2026-12-25"]
    assert asyncio.run(_sar()._days_without_ais(_Sets(), box, days)) == unheard
