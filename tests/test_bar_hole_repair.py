"""K1 (27 Nov 2026): after the host slept through 24-25 Nov, 424 of about 1,900 names had minute bars and a manual run was needed. The collector
now finds a holed session itself and repairs it through backfill_bars, with a stated bound on what it asks of the database."""
import asyncio
import importlib.util
import pathlib
import sys
from datetime import date, datetime, timezone

from shared.utils import bar_holes as bh

ROOT = pathlib.Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 27, 6, 0, tzinfo=timezone.utc)


def test_recent_sessions_skip_weekends_holidays_and_today():
    assert bh.recent_sessions(NOW, 5) == [date(2026, 11, 19), date(2026, 11, 20), date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25)]


def test_a_session_far_below_the_best_one_is_a_hole():
    cover = {date(2026, 11, 20): 1995, date(2026, 11, 23): 1928, date(2026, 11, 24): 424, date(2026, 11, 25): 430}
    assert bh.find_holes(cover) == [date(2026, 11, 24), date(2026, 11, 25)]
    assert bh.find_holes({d: 1900 for d in cover}) == []


def test_no_hole_is_invented_without_a_trustworthy_reference():
    assert bh.find_holes({date(2026, 11, 24): 40, date(2026, 11, 25): 3}) == [], "a cold database is not a hole"
    assert bh.find_holes({}) == []


def test_the_reference_is_the_best_day_and_a_half_day_is_not_it():
    assert bh.reference_day({date(2026, 11, 23): 1928, date(2026, 11, 24): 424}) == date(2026, 11, 23)


def test_the_window_is_the_extended_session_in_utc():
    start, end = bh.session_window(date(2026, 11, 24))
    assert (start.hour, end.day, end.hour) == (9, 25, 1)          # 04:00 to 20:00 ET in November


def _job():
    sys.path.insert(0, str(ROOT / "services" / "collector-tradfi"))
    spec = importlib.util.spec_from_file_location("bar_hole_repair_under_test", ROOT / "services" / "collector-tradfi" / "bar_hole_repair.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Raw:
    def __init__(self):
        self.kv = {}

    async def get(self, k):
        return self.kv.get(k)

    async def incr(self, k):
        self.kv[k] = int(self.kv.get(k, 0)) + 1
        return self.kv[k]

    async def expire(self, k, s):
        return True


class _Db:
    def __init__(self, counts, missing):
        self.counts, self.missing = counts, missing

    async def query_one(self, sql, start, end):
        return {"n": self.counts[start.date()]}

    async def query(self, sql, *a):
        return [{"ticker": t} for t in self.missing]


COUNTS = {date(2026, 11, 19): 1800, date(2026, 11, 20): 1995, date(2026, 11, 23): 1928, date(2026, 11, 24): 424, date(2026, 11, 25): 430}


def _run(job, db, raw, backfill, **kw):
    async def nap(sec):
        _run.naps.append(sec)

    _run.naps = []
    return asyncio.run(job.repair_once(db, raw, backfill, now=NOW, sleep=nap, **kw))


def test_one_holed_day_a_pass_in_bounded_batches_with_pauses():
    job = _job()
    calls = []

    async def backfill(db, names, **kw):
        calls.append((len(names), kw["start"], kw["end"], kw["timeframe"]))
        return {"bars_written": 10, "errors": []}

    out = _run(job, _Db(COUNTS, [f"T{i}" for i in range(4000)]), _Raw(), backfill)
    assert out["day"] == date(2026, 11, 24), "oldest holed day first, one a pass"
    assert sum(c[0] for c in calls) == job.MAX_NAMES_PER_PASS and max(c[0] for c in calls) <= job.BATCH
    assert all(c[1].date() == date(2026, 11, 24) and c[3] == "1Min" for c in calls)
    assert len(_run.naps) == len(calls) and min(_run.naps) >= job.PAUSE_SEC


def test_a_batch_with_errors_stops_the_pass_without_a_retry():
    job = _job()
    calls = []

    async def backfill(db, names, **kw):
        calls.append(1)
        return {"bars_written": 0, "errors": ["Alpaca rate limited the backfill (429)"]}

    out = _run(job, _Db(COUNTS, [f"T{i}" for i in range(900)]), _Raw(), backfill)
    assert len(calls) == 1 and out["stopped"] == "errors"


def test_a_day_that_stays_holed_is_parked_after_the_attempt_cap_and_the_next_one_gets_its_turn():
    job = _job()
    days = []

    async def backfill(db, names, **kw):
        days.append(kw["start"].date())
        return {"bars_written": 0, "errors": []}

    raw = _Raw()
    for _ in range(8):
        _run(job, _Db(COUNTS, ["AAA"]), raw, backfill)
    assert days == [date(2026, 11, 24)] * job.MAX_ATTEMPTS + [date(2026, 11, 25)] * job.MAX_ATTEMPTS


def test_nothing_runs_during_the_regular_session():
    job = _job()

    async def backfill(db, names, **kw):
        raise AssertionError("must not run")

    out = asyncio.run(job.repair_once(None, _Raw(), backfill, now=datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)))
    assert out["skipped"] == "regular_session"


def test_the_collector_starts_it():
    src = (ROOT / "services" / "collector-tradfi" / "main.py").read_text(encoding="utf-8")
    assert "bar_hole_repair_loop(get_timescale" in src
