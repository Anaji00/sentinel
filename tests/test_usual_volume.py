"""A stock's usual minute volume for each half hour of the session, recorded beside the radar's own measure. Offline."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from shared.utils import usual_volume as uv
from tests.collection_fakes import Redis, load

store = load("services/collector-radar/usual_volume_store.py", "usual_volume_store_test")
OPEN = datetime(2026, 12, 21, 14, 31, tzinfo=timezone.utc)      # Monday, 09:31 in New York


def test_half_hours_follow_the_new_york_session() -> None:
    assert uv.slot_of(OPEN) == ("2026-12-21", 0) and uv.slot_of(OPEN + timedelta(minutes=30)) == ("2026-12-21", 1)
    assert uv.slot_of(datetime(2026, 7, 6, 13, 31, tzinfo=timezone.utc)) == ("2026-07-06", 0)     # summer time
    for closed in (OPEN - timedelta(minutes=5), datetime(2026, 12, 21, 21, tzinfo=timezone.utc), OPEN - timedelta(days=1)):
        assert uv.slot_of(closed) is None


def test_the_average_is_plain_at_first_and_then_fades() -> None:
    u = None
    for v in (100.0, 200.0, 300.0):
        u = uv.fold(u, v)
    assert u == uv.Usual(200.0, 3)
    assert uv.fold(uv.Usual(100.0, 50), 200.0).mean == pytest.approx(105.0)


def test_too_few_sessions_give_no_multiple() -> None:
    assert uv.times_usual(500.0, uv.Usual(100.0, uv.MIN_DAYS - 1)) is None and uv.times_usual(500.0, None) is None
    assert uv.times_usual(500.0, uv.Usual(100.0, uv.MIN_DAYS)) == 5.0


def test_a_half_hour_is_stored_when_it_is_over_and_compared_with_earlier_days_only() -> None:
    redis = Redis()
    key = store.KEY.format(slot=0)
    redis.kv[key] = {b"AAA": b"100|5", "BAD": "x"}
    keep = store.UsualVolume(redis)

    async def go() -> None:
        await keep.begin_sweep(OPEN)
        assert keep.note("AAA", 700.0, OPEN) == keep.note("AAA", 100.0, OPEN + timedelta(minutes=1)) == uv.Usual(100.0, 5)
        assert keep.note("NEW", 50.0, OPEN) is None
        assert keep.note("AAA", 9.0, OPEN - timedelta(days=3)) is None      # a bar left from Friday
        await keep.begin_sweep(OPEN + timedelta(minutes=35))
        assert redis.kv[key][b"AAA"] == b"100|5"                            # still open to late bars
        await keep.begin_sweep(OPEN + timedelta(minutes=65))
    asyncio.run(go())
    assert redis.kv[key]["AAA"] == "150|6" and redis.kv[key]["NEW"] == "50|1"


def test_a_half_hour_whose_history_cannot_be_read_is_not_counted() -> None:
    redis = Redis()
    redis.down = True
    keep = store.UsualVolume(redis)
    asyncio.run(keep.begin_sweep(OPEN))
    assert keep.note("AAA", 700.0, OPEN) is None and keep._sums == {}
