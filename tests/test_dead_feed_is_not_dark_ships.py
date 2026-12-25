"""
A dead ship feed is not ships going dark.

AISStream stopped delivering on 23 December 2026. collector-ais stayed connected with a fresh heartbeat, so the gap detector
kept scanning and raised 152 VESSEL_DARK events, 61 of which triggered alerts.
"""
import asyncio
import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.enrichment.gap_detector import OUTAGE_REPORTED_KEY, SCAN_WAITS_SEC, VesselGapDetector  # noqa: E402
from shared.utils.feed_clock import FEED_SILENT_AFTER_SEC, SAVE_EVERY_SEC, FeedClock, FeedWindow, parse_window  # noqa: E402
from shared.utils.heartbeat import (  # noqa: E402
    FEED_WINDOW_KEY, SCAN_SUPPRESSION_TTL_SEC, get_all_heartbeats_status, read_feed_window, save_feed_window, suppressed_scans, touch_heartbeat,
)
from shared.utils.maritime_osint import AisFix, VesselStateTracker  # noqa: E402

HOUR = 3600.0
WINDOW_KEY = FEED_WINDOW_KEY.format(component="collector-ais")
# Mid-box in the Taiwan Strait: threshold 4 h, no harbour, and stopped, so neither existing filter applies.
TAIWAN = {"lat": 24.0, "lon": 120.7, "speed": 0.0, "region": "Taiwan Strait"}


class _Pipe:
    def __init__(self, raw):
        self.raw, self.keys = raw, []

    def get(self, key):
        self.keys.append(key)

    async def execute(self):
        return [self.raw.kv.get(k) for k in self.keys]


class _Raw:
    def __init__(self):
        self.kv, self.hashes, self.broken = {}, {}, set()

    async def get(self, key):
        if key in self.broken:
            raise ConnectionError("redis down")
        return self.kv.get(key)

    async def set(self, key, value, ex=None):
        if key in self.broken:
            raise ConnectionError("redis down")
        self.kv[key] = value

    async def delete(self, key):
        self.kv.pop(key, None)

    async def scan_iter(self, match=None, count=None):
        for key in [k for k in self.kv if k.startswith(match.rstrip("*"))]:
            yield key

    async def hexists(self, key, field):
        return field in self.hashes.get(key, {})

    async def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value

    async def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)

    async def expire(self, key, ttl):
        return True

    def pipeline(self):
        return _Pipe(self)


class _Redis:
    def __init__(self):
        self.raw = _Raw()


class _Sink:
    def __init__(self):
        self.stored, self.sent = [], []

    async def write_events_batch(self, events):
        self.stored += events

    async def send(self, topic, payload, key=None):
        self.sent.append(payload)

    async def score_vessel_dark(self, *args):
        return 0.5

    def types(self):
        return [e.type.value for e in self.stored]


def _setup(last_seen_hours, since_hours=None, last_message_hours=None):
    """A detector over one hull, with the feed's window given in hours ago."""
    now = datetime.now(timezone.utc)
    redis, sink = _Redis(), _Sink()
    redis.raw.kv["vessel:last_seen:412000001"] = json.dumps({**TAIWAN, "ts": (now - timedelta(hours=last_seen_hours)).isoformat()})
    if since_hours is not None:
        window = FeedWindow(now.timestamp() - since_hours * HOUR, now.timestamp() - last_message_hours * HOUR)
        redis.raw.kv[WINDOW_KEY] = json.dumps(window.as_dict())
    asyncio.run(touch_heartbeat(redis, "collector-ais"))
    return VesselGapDetector(sink, sink, sink, redis), redis, sink


def test_a_hull_silent_while_the_feed_delivers_is_still_dark():
    detector, _, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=0)
    asyncio.run(detector._check())
    assert sink.types() == ["vessel_dark"]
    assert sink.stored[0].vessel_data.gap_hours == pytest.approx(6.0, abs=0.1)


def test_a_dead_feed_behind_a_fresh_heartbeat_raises_no_dark_ships():
    detector, redis, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=5.9)
    asyncio.run(detector._check())
    assert sink.types() == ["infrastructure_degraded"]
    assert "no ship message for 5.9h" in asyncio.run(suppressed_scans(redis))[0]["reason"]


def test_a_skipped_scan_stays_on_record_until_a_scan_runs():
    assert SCAN_SUPPRESSION_TTL_SEC > 2 * sum(SCAN_WAITS_SEC)
    detector, redis, _ = _setup(last_seen_hours=1, since_hours=48, last_message_hours=1)
    asyncio.run(detector._check())
    assert len(asyncio.run(suppressed_scans(redis))) == 1
    now = datetime.now(timezone.utc).timestamp()
    redis.raw.kv[WINDOW_KEY] = json.dumps(FeedWindow(now - 60, now).as_dict())
    asyncio.run(detector._check())
    assert asyncio.run(suppressed_scans(redis)) == []


def test_an_outage_is_reported_once_until_the_feed_returns():
    detector, redis, sink = _setup(last_seen_hours=1, since_hours=48, last_message_hours=1)
    asyncio.run(detector._check())
    asyncio.run(detector._check())
    assert sink.types() == ["infrastructure_degraded"]
    dead = redis.raw.kv[WINDOW_KEY]
    now = datetime.now(timezone.utc).timestamp()
    redis.raw.kv[WINDOW_KEY] = json.dumps(FeedWindow(now - 60, now).as_dict())
    asyncio.run(detector._check())
    assert OUTAGE_REPORTED_KEY not in redis.raw.kv
    redis.raw.kv[WINDOW_KEY] = dead
    asyncio.run(detector._check())
    assert sink.types() == ["infrastructure_degraded"] * 2


@pytest.mark.parametrize("stored", [None, "{}", "not json", '{"delivering_since": 5, "last_message_at": 1}'])
def test_no_readable_record_of_the_feed_is_not_a_live_feed(stored):
    detector, redis, sink = _setup(last_seen_hours=6)
    if stored:
        redis.raw.kv[WINDOW_KEY] = stored
    asyncio.run(detector._check())
    assert sink.types() == ["infrastructure_degraded"]


def test_a_failed_read_of_the_window_does_not_scan():
    detector, redis, sink = _setup(last_seen_hours=6, since_hours=48, last_message_hours=0)
    redis.raw.broken.add(WINDOW_KEY)
    asyncio.run(detector._check())
    assert "vessel_dark" not in sink.types()


@pytest.mark.parametrize("back_for_hours", [0.1, 10])
def test_silence_that_overlaps_an_outage_is_not_judged(back_for_hours):
    """Last heard 20 h ago, before the break; the feed has been back for less, then for longer, than the 4 h threshold."""
    detector, _, sink = _setup(last_seen_hours=20, since_hours=back_for_hours, last_message_hours=0)
    asyncio.run(detector._check())
    assert sink.types() == []


def test_a_hull_heard_after_the_outage_can_go_dark_again():
    detector, _, sink = _setup(last_seen_hours=6, since_hours=10, last_message_hours=0)
    asyncio.run(detector._check())
    assert sink.types() == ["vessel_dark"]


def test_the_first_half_hour_of_an_outage_does_not_count_as_silence():
    """Heard 3.8 h before the feed stopped 0.4 h ago: 4.2 h by the clock, 3.8 h of listening, under the 4 h threshold."""
    detector, _, sink = _setup(last_seen_hours=4.2, since_hours=48, last_message_hours=0.4)
    asyncio.run(detector._check())
    assert sink.types() == []


def test_the_clock_starts_a_new_window_only_after_a_real_silence():
    clock = FeedClock(1000.0)
    assert clock.silent_for(1500.0) == 500.0, "nothing on record: silent since the start"
    assert clock.message(2000.0)
    clock.saved(2000.0)
    assert not clock.message(2000.0 + SAVE_EVERY_SEC - 1)
    assert clock.message(2000.0 + SAVE_EVERY_SEC)
    assert clock.window == FeedWindow(2000.0, 2000.0 + SAVE_EVERY_SEC)
    clock.saved(2000.0 + SAVE_EVERY_SEC)
    back = 2000.0 + SAVE_EVERY_SEC + FEED_SILENT_AFTER_SEC
    assert clock.since(back) == back
    assert clock.message(back), "the end of a silence is stored at once"
    assert clock.window == FeedWindow(back, back)


def test_a_restart_during_an_outage_keeps_the_outage():
    before = FeedWindow(1000.0, 5000.0)
    clock = FeedClock(20_000.0, parse_window(before.as_dict()))
    assert clock.silent_for(20_010.0) == 15_010.0
    quick = FeedClock(5100.0, before)
    quick.message(5110.0)
    assert quick.window == FeedWindow(1000.0, 5110.0), "a short restart is not an outage"


def test_the_window_survives_redis_and_a_failed_save_is_reported():
    redis, window = _Redis(), FeedWindow(1000.0, 5000.0)
    assert asyncio.run(save_feed_window(redis, "collector-ais", window))
    assert asyncio.run(read_feed_window(redis, "collector-ais")) == window
    redis.raw.broken.add(WINDOW_KEY)
    assert asyncio.run(save_feed_window(redis, "collector-ais", window)) is False


@pytest.mark.parametrize("silent, status", [(60, "HEALTHY"), (FEED_SILENT_AFTER_SEC, "DEGRADED")])
def test_a_collector_receiving_nothing_is_not_healthy(silent, status):
    redis = _Redis()
    asyncio.run(touch_heartbeat(redis, "collector-ais", metadata={"feed_silent_seconds": silent}))
    got = asyncio.run(get_all_heartbeats_status(redis, ["collector-ais"]))["components"]["collector-ais"]
    assert got["status"] == status
    assert (got["impediment"] is None) == (status == "HEALTHY")


@pytest.mark.parametrize("since, flagged", [(None, True), (0.0, True), (5 * HOUR, False)])
def test_a_draught_change_across_an_outage_is_not_a_silent_loading(since, flagged):
    tracker = VesselStateTracker()

    def fix(ts, draft):
        return AisFix(vessel_key="412000001", mmsi="412000001", lat=24.0, lon=120.7, ts=ts, draft_m=draft)

    tracker.ingest_fix(fix(1.0, 8.0))
    assert bool(tracker.ingest_fix(fix(10 * HOUR, 12.0), delivering_since=since)["dark_gap_draft"]) is flagged


def test_the_collector_stores_its_clock_from_real_messages(monkeypatch):
    """Runs the real loop on one confirmation and one ship: only the ship moves the clock."""
    spec = importlib.util.spec_from_file_location("ais_main_dead_feed", ROOT / "services/collector-ais/main.py")
    ais = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ais)
    ship = {"MessageType": "PositionReport", "Message": {"PositionReport": {"Sog": 1.0}},
            "MetaData": {"MMSI": 412000001, "latitude": 24.0, "longitude": 120.7, "time_utc": "2026-12-25 12:00:00.0 +0000 UTC"}}
    messages = [{"MessageType": "SubscriptionConfirmation", "Message": {}}]

    class _Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def send(self, text):
            return None

        async def __aiter__(self):
            for m in messages:
                yield json.dumps(m)
            raise asyncio.CancelledError

    monkeypatch.setattr(ais.websockets, "connect", lambda *a, **k: _Socket())
    redis, sink, clock = _Redis(), _Sink(), FeedClock(0.0)

    def run():
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(ais.collect(sink, ais.MessageCounter(), clock, redis))

    run()
    assert clock.window is None and WINDOW_KEY not in redis.raw.kv
    messages.append(ship)
    run()
    assert len(sink.sent) == 1
    assert asyncio.run(read_feed_window(redis, "collector-ais")) == clock.window
