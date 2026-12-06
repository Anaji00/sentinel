"""A pattern that fails is tried again on the next passes a bounded number of times; rows that cannot be read spend no try; kinds are passed through."""
import asyncio
import json
from datetime import datetime, timedelta, timezone

from shared.patterns.base import Pattern, Verdict
from shared.utils.asset_universe import ASSET_META_KEY
from tests.test_pattern_runner import _closes, _Db, _Producer, _Redis, _runner, _Store

NOW = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)


def _pattern(detect, **kw):
    return Pattern(id="probe", version=1, title="Probe", claim="context", daily_cap=5, detect=detect, **kw)


def test_a_failed_run_is_tried_on_the_next_passes_three_times_then_rests_its_interval():
    m, calls = _runner(), []

    def detect(inputs):
        calls.append(inputs.now)
        raise TimeoutError

    r = m.Runner(_Db(), _Redis(), _Store(), _Producer())
    r.patterns = [_pattern(detect)]
    for i in range(6):
        asyncio.run(r.run_patterns(NOW + timedelta(minutes=15 * i), {}))
    assert len(calls) == 3
    asyncio.run(r.run_patterns(NOW + timedelta(minutes=30 + 360), {}))
    assert len(calls) == 4


def test_a_run_that_works_waits_its_interval():
    m, calls = _runner(), []
    r = m.Runner(_Db(), _Redis(), _Store(), _Producer())
    r.patterns = [_pattern(lambda i: calls.append(1) or [])]
    for i in range(3):
        asyncio.run(r.run_patterns(NOW + timedelta(minutes=15 * i), {}))
    assert len(calls) == 1


def test_rows_that_cannot_be_read_are_read_once_a_pass_and_spend_no_try():
    m = _runner()
    closes, days = _closes()
    row = {"id": "x", "check_no": 0, "pattern_id": "probe", "subject": "AAA", "from_day": days[10].isoformat(), "sessions": 1,
           "spec": "{}", "family": "F", "attempts": 0}
    r = m.Runner(_Db([row, dict(row, id="y")]), _Redis(), _Store(), _Producer())
    r.patterns = [_pattern(lambda i: [], judge=lambda *a: Verdict(True, ""))]
    reads = []

    async def broken(*_a):
        reads.append(1)
        raise TimeoutError

    r._inputs = broken
    out = asyncio.run(r.judge(NOW, closes))
    assert out == {"judged": 0, "waiting": 2} and len(reads) == 1 and r.db.executed == []


def test_a_pattern_that_asks_is_told_each_stocks_kind_and_others_are_not():
    m, redis = _runner(), _Redis()
    redis.data[ASSET_META_KEY] = json.dumps({"CII": ["fund", True, True, "n", "NYSE"], "STRC": ["other"]})
    r = m.Runner(_Db(), redis, _Store(), _Producer())
    asked = asyncio.run(r._inputs(_pattern(lambda i: [], needs_kinds=True), NOW, {}))
    assert asked.kinds == {"CII": "fund", "STRC": "other"}
    assert asyncio.run(r._inputs(_pattern(lambda i: []), NOW, {})).kinds == {}
