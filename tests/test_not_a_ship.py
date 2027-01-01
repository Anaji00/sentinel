"""Fishing-net markers, buoys and beacons are not ships, and "position not available" is not a place (log check, 31 Dec 2026)."""
import asyncio
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.enrichment.enrichers import maritime                       # noqa: E402
from shared.models import EventType, RawEvent                            # noqa: E402
from shared.utils.maritime_behaviour import is_position                  # noqa: E402
from shared.utils.not_a_ship import impossible_number, is_not_a_ship      # noqa: E402
from shared.utils.switches import SHIP_NUMBERS_CHECKED, SHIP_SIGNAL_FIXES  # noqa: E402

SHIP = "412000001"


@pytest.mark.parametrize("mmsi, name", [
    (SHIP, "AIS NET MARK_92%"), (SHIP, "CT2-4324-07-88%"), (SHIP, "fishing net 3 100 %"), (SHIP, "NET MARKER 12"), (SHIP, "NET-BUOY 7"),
    (SHIP, "NETMARK"), (SHIP, "BUOY1-12.4V"), (SHIP, "BUOY35634-08    12V7"), (SHIP, "588409            4V"), (SHIP, "9V"),
    (SHIP, "BOUY42104-04"), (SHIP, "03              -99%"), ("992471234", "PORT ENTRANCE"), ("970123456", ""), ("974123456", None), (972123456, None),
])
def test_markers_buoys_and_beacons_are_told_from_their_name_or_number(mmsi, name):
    assert is_not_a_ship(mmsi, name)


@pytest.mark.parametrize("name", [
    None, "", "EVER GIVEN", "NETTUNO", "PLANET MARKER", "INTERNET BUOYANT", "MAGNET MARK II", "CABINET", "HAI FENG 88", "V 12", "SAGA 12.5",
    "SUPERNET", "NETHERLANDS", "12V34", "NET SPIRIT", "CTS-009269", "CT2 7034", "CTR CI1022", "MARYA           0000", "TAI 00777", "ZHEN BEI N0.66", "BUOYANT", "SEA 9V",
])
def test_an_ordinary_name_is_a_ship(name):
    assert not is_not_a_ship(SHIP, name)


def test_a_number_no_ship_can_have_and_no_name_is_a_marker_with_the_switch(monkeypatch):
    seen = [("801942611", "MMSI:801942611"), ("37370400", None), ("200058447", ""), ("7004752", "251100945"), ("2004752", "5"), ("886241011", None)]
    monkeypatch.delenv(SHIP_NUMBERS_CHECKED, raising=False)
    assert not any(is_not_a_ship(m, n) for m, n in seen), "the 20 that were left"
    monkeypatch.setenv(SHIP_NUMBERS_CHECKED, "1")
    assert all(is_not_a_ship(m, n) for m, n in seen)
    assert not is_not_a_ship("801942611", "OCEAN STAR"), "a ship under a false number may be hiding"
    assert not is_not_a_ship("801942611", "海星"), "a name in any letters"
    for real in (SHIP, "201000001", "775999999", "984121234"):
        assert not is_not_a_ship(real, None), real
    assert [impossible_number(n) for n in ("200999999", "776000000", "98412123", "x12345678", None, 412000001)] == [True, True, True, True, True, False]


def test_the_code_for_no_position_is_no_place():
    assert is_position(24.0, 120.7) and is_position("-90", 180)
    assert not any(is_position(*p) for p in ((91, 181), (91.0, 120.0), (24.0, 181.0), (None, 120.0), ("x", 1), (float("nan"), 1.0)))


class _Raw:
    def __init__(self, kv):
        self.kv, self.searched = kv, []

    async def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    async def get(self, key):
        return self.kv.get(key)

    async def geosearch(self, *_a, longitude, latitude, **_k):
        self.searched.append((longitude, latitude))
        return []

    def pipeline(self, **_k):
        pipe = MagicMock()
        pipe.execute = AsyncMock(return_value=[])
        return pipe


def _run(name, before, now, speed=0.1):
    """The false-identity events and the ship-to-ship lookups one report causes."""
    then = time.time() - 600
    raw = _Raw({f"vessel:last_seen:{SHIP}": json.dumps({"lat": before[0], "lon": before[1], "speed": 0.1, "epoch": then,
                                                       "ts": datetime.fromtimestamp(then, timezone.utc).isoformat()})})
    scorer = MagicMock()
    scorer.score_kinematic_event_batch = AsyncMock(return_value=[{"score": 0.1}])
    scorer.check_watchlist = AsyncMock(return_value=(False, None))
    scorer.track_frequency = AsyncMock(return_value=0)
    resolver = MagicMock()
    resolver.resolve_vessel_batch = AsyncMock(return_value=[{"name": name, "vessel_type": "Cargo", "flags": []}])
    enricher = maritime.MaritimeEnricher(scorer, MagicMock(raw=raw), AsyncMock(), resolver)
    report = RawEvent(source="openwaters", occurred_at=datetime.now(timezone.utc) - timedelta(seconds=1), raw_payload={
        "MessageType": "PositionReport", "MetaData": {"MMSI": SHIP, "ShipName": name},
        "Message": {"PositionReport": {"Latitude": now[0], "Longitude": now[1], "Sog": speed, "TrueHeading": 10, "NavigationalStatus": 1}}})
    events = asyncio.run(enricher.enrich_batch([report]))
    assert [e.type for e in events if not isinstance(e, Exception)][:1] == [EventType.VESSEL_POSITION], events
    return [e for e in events if e.type == EventType.VESSEL_SPOOF], raw.searched


HERE, NOWHERE, FAR = (24.0, 119.7), (91.0, 181.0), (1.2, 103.8)


@pytest.mark.parametrize("name, before, now, today, fixed", [
    ("EVER GIVEN", HERE, FAR, 1, 1),                     # a real jump stays a finding
    ("EVER GIVEN", HERE, NOWHERE, 1, 0),
    ("EVER GIVEN", NOWHERE, HERE, 1, 0),
    ("AIS NET MARK_92%", HERE, FAR, 1, 0),
])
def test_only_a_ship_going_from_one_place_to_another_has_a_false_identity(monkeypatch, name, before, now, today, fixed):
    monkeypatch.delenv(SHIP_SIGNAL_FIXES, raising=False)
    assert len(_run(name, before, now)[0]) == today
    monkeypatch.setenv(SHIP_SIGNAL_FIXES, "1")
    assert len(_run(name, before, now)[0]) == fixed


def test_a_ship_without_a_position_uses_up_no_ship_to_ship_check(monkeypatch):
    monkeypatch.delenv(SHIP_SIGNAL_FIXES, raising=False)
    assert _run("EVER GIVEN", HERE, NOWHERE)[1] == [], "no lookup at 181, 91, switch or not"
    assert _run("EVER GIVEN", HERE, HERE)[1] == [(HERE[1], HERE[0])]


def test_a_ships_last_position_says_who_heard_it():
    kept = {}
    raw = _Raw({})
    pipe = MagicMock()
    pipe.set = lambda key, value, **_k: kept.update({key: value})
    pipe.execute = AsyncMock(return_value=[])
    raw.pipeline = lambda **_k: pipe
    scorer = MagicMock()
    scorer.score_kinematic_event_batch = AsyncMock(return_value=[{"score": 0.1}])
    scorer.check_watchlist = AsyncMock(return_value=(False, None))
    scorer.track_frequency = AsyncMock(return_value=0)
    resolver = MagicMock()
    resolver.resolve_vessel_batch = AsyncMock(return_value=[{"name": "EVER GIVEN", "vessel_type": "Cargo", "flags": []}])
    enricher = maritime.MaritimeEnricher(scorer, MagicMock(raw=raw), AsyncMock(), resolver)
    asyncio.run(enricher.enrich_batch([RawEvent(source="openwaters", occurred_at=datetime.now(timezone.utc), raw_payload={
        "MessageType": "PositionReport", "MetaData": {"MMSI": SHIP, "ShipName": "EVER GIVEN"}, "HeardBy": {"source": "udp:a", "station": "udp:a"},
        "Message": {"PositionReport": {"Latitude": HERE[0], "Longitude": HERE[1], "Sog": 0.1, "TrueHeading": 10, "NavigationalStatus": 1}}})]))
    assert json.loads(kept[f"vessel:last_seen:{SHIP}"])["heard_by"] == "udp:a"
