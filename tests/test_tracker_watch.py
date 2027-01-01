"""The public ship tracker stops or shrinks: said once in the log and named on the pages, never read as an emptier sea."""
import asyncio
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "collector-ships"))

import ship_sources  # noqa: E402

from services.api_gateway.routes import ships as route  # noqa: E402
from shared.utils import tracker_watch as tw  # noqa: E402
from shared.utils.ship_areas import BY_KEY  # noqa: E402

HALF_HOUR = 1800.0
NOW = 1_800_000_000.0


class _Redis:
    def __init__(self, blob: Optional[str] = None) -> None:
        self.kv: Dict[str, str] = {tw.RECORD_KEY: blob} if blob else {}

    async def get(self, key: str) -> Optional[str]:
        return self.kv.get(key)

    async def set(self, key: str, value: str) -> None:
        self.kv[key] = value

    async def delete(self, key: str) -> None:
        self.kv.pop(key, None)


def _run(counts: List[int], record: Optional[tw.TrackerRecord] = None, start: float = NOW) -> tw.TrackerRecord:
    for i, n in enumerate(counts):
        record = tw.look(record, {tw.GULF: n}, start + i * HALF_HOUR)
    assert record is not None
    return record


def _low(record: tw.TrackerRecord) -> List[tw.LowList]:
    return tw.low_lists(record, record.looked_at)


def test_the_usual_swing_is_no_warning_and_a_collapse_is() -> None:
    usual = _run([1980] * 96)
    after = usual.looked_at + HALF_HOUR
    assert _low(_run([1000] * 20, usual, after)) == []                       # half: December had days like that
    assert _low(_run([310] * 4, usual, after)) == []                         # an hour and a half is not long enough
    assert [(x.ships, x.usual) for x in _low(_run([310] * 5, usual, after))] == [(310, 1980)]


def test_a_list_that_stays_small_never_becomes_the_usual_one() -> None:
    record = _run([310] * 48 * 20, _run([1980] * 96), NOW + 96 * HALF_HOUR)
    assert _low(record)[0].usual == 1980
    later = record.looked_at + HALF_HOUR
    assert _low(_run([850], record, later))                                  # 43% of usual: still warned of
    assert _low(_run([1000], record, later)) == []


def test_before_a_day_of_counts_only_an_empty_list_is_low() -> None:
    assert _low(_run([1980] * 10 + [300] * 10)) == []
    assert _low(_run([0] * 5))[0].usual is None


def test_one_warning_when_it_starts_and_one_when_it_is_back(caplog: pytest.LogCaptureFixture) -> None:
    redis = _Redis()
    with caplog.at_level(logging.WARNING, logger="sentinel.tracker_watch"):
        for i, n in enumerate([1980] * 60 + [0] * 12 + [1900] * 3):
            asyncio.run(tw.watch(redis, {tw.GULF: n, tw.RED_SEA: 480}, NOW + i * HALF_HOUR))
    said = [r.getMessage() for r in caplog.records]
    assert len(said) == 2 and "the Gulf: no ships, usually about 1,980" in said[0] and "back to its usual" in said[1]


def test_a_record_nobody_has_renewed_says_so_and_a_tracker_that_is_off_says_nothing() -> None:
    record = _run([1980] * 60, start=time.time() - 64 * HALF_HOUR - 4 * 3600)
    redis = _Redis(record.model_dump_json())
    low = asyncio.run(tw.read_low(redis))
    assert low and not low[0].looked and "not read since" in tw.words(low[0])
    asyncio.run(tw.switched_off(redis))
    assert asyncio.run(tw.read_low(redis)) is None and asyncio.run(tw.read_low(None)) is None
    assert asyncio.run(tw.read_low(_Redis("not json"))) is None


def test_the_reader_counts_ships_placed_lately_and_an_unanswered_list_as_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime.now(timezone.utc)

    async def get(url: str, **_: Any) -> Optional[List[Dict[str, Any]]]:
        if "/bab/" in url:
            return None
        return [{"mmsi": str(i), "latitude": 26.0, "longitude": 54.0, "timestamp": (now - timedelta(hours=h)).isoformat()} for i, h in enumerate((0, 1, 9))]

    seen: Dict[str, int] = {}

    async def watch(_redis: Any, ships: Dict[str, int], _now: float) -> None:
        seen.update(ships)
        raise RuntimeError("far enough")

    monkeypatch.setattr(ship_sources, "guarded_get", get)
    monkeypatch.setattr(ship_sources.tracker_watch, "watch", watch)
    with pytest.raises(RuntimeError):
        asyncio.run(ship_sources.ShipSources(None, _Redis(), None).read_tracker())
    assert seen == {tw.GULF: 2, tw.RED_SEA: 0}


def test_the_page_of_an_area_names_its_own_list_only() -> None:
    class _Db:
        async def query(self, *_: Any) -> List[Any]:
            return []

    gone = tw.ListState(now=0, low_since=time.time() - 3 * 3600, usual=1980)
    redis = _Redis(json.dumps({"looked_at": time.time(), "lists": {tw.GULF: gone.model_dump(), tw.RED_SEA: {"now": 480}}}))

    def low(area: str) -> Optional[tw.LowList]:
        return asyncio.run(route.ship_area(area, _Db(), redis, {})).tracker_low

    assert set(tw.LIST_OF_AREA) <= set(BY_KEY)
    hormuz = low("hormuz")
    assert hormuz is not None and hormuz.usual == 1980
    assert low("suez") is None and low("taiwan_kinmen") is None
