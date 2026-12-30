"""The follow-up arithmetic and the runner: what is stored, what is counted, what is parked, and nothing sent below an alert."""
import asyncio
import importlib.util
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from shared.patterns.base import Check, Finding, Pattern
from shared.utils import pattern_followup as pf

ROOT = Path(__file__).resolve().parents[1]


def _runner():
    spec = importlib.util.spec_from_file_location("pattern_runner_main", ROOT / "services/pattern-runner/main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _closes(last_jump=0.0, sessions=80):
    days = [date(2026, 8, 1) + timedelta(days=i) for i in range(sessions)]
    stock, price = {}, 100.0
    for i, d in enumerate(days):
        price *= 1 + (0.01 if i % 2 else -0.01) + (last_jump if i == sessions - 1 else 0.0)
        stock[d] = price
    return {"SPY": {d: 500.0 for d in days}, "AAA": stock}, days


def test_a_move_beyond_the_stocks_own_usual_is_larger_and_an_unfinished_window_is_not_judged():
    closes, days = _closes(last_jump=0.08)
    got = pf.size_after("AAA", days[-2], 1, closes)
    assert got["larger"] and got["ratio"] > 3 and got["to"] == days[-1].isoformat()
    assert pf.size_after("AAA", days[-1], 1, closes) is None
    assert pf.size_after("ZZZ", days[-2], 1, closes) is None
    assert pf.size_after("AAA", days[10], 1, closes) is None, "too little history behind it to know the usual"


def test_repeat_alerts_on_a_stock_and_day_count_once_and_a_thin_record_says_nothing():
    row = {"family": "F", "sessions": 1, "subject": "AAA", "from_day": "2026-10-01", "held": True}
    assert pf.counted([row, dict(row)])[("F", 1)] == (1, 1, 1)
    assert pf.usual_lines({("F", 1): (29, 20, 20)}) == {}
    assert pf.usual_lines({("F", 1): (40, 30, 3)}) == {}, "forty cases on three dates are three days"
    line = pf.usual_lines({("F", 1): (40, 30, 12)})["F"]
    assert "30 of 40" in line and "not direction" in line


class _Db:
    def __init__(self, due=()):
        self.due, self.executed = list(due), []

    async def query(self, sql, *args):
        return self.due if "FROM pattern_followups\n    WHERE checked_at IS NULL" in sql else []

    async def execute(self, sql, *args):
        self.executed.append((sql, args))


class _Redis:
    def __init__(self):
        self.data = {}

    async def get(self, k):
        return self.data.get(k)

    async def set(self, k, v, **_kw):
        self.data[k] = v

    async def incr(self, k):
        self.data[k] = int(self.data.get(k, 0)) + 1
        return self.data[k]

    async def expire(self, *_a):
        pass


class _Store:
    def __init__(self, ok=True):
        self.ok, self.saved = ok, []

    async def save_correlation(self, c):
        self.saved.append(c)
        return self.ok


class _Producer:
    def __init__(self):
        self.sent = []

    async def send(self, *a, **kw):
        self.sent.append(a)


def _pattern(cap=1):
    return Pattern(id="t", version=1, title="T", claim="context", daily_cap=cap, detect=lambda i: [])


def _finding(subject="AAA"):
    return Finding(subject=subject, session=date(2026, 10, 1), headline=f"{subject} did a thing", stocks=[subject], checks=[Check(1, "whether it moved")])


def test_a_finding_is_stored_once_at_watch_with_its_checks_and_never_sent():
    m, db, store, producer = _runner(), _Db(), _Store(), _Producer()
    r = m.Runner(db, _Redis(), store, producer)
    now = datetime(2026, 10, 2, tzinfo=timezone.utc)

    async def go():
        return [await r.record(_pattern(), _finding(), now), await r.record(_pattern(), _finding(), now),
                await r.record(_pattern(), _finding("BBB"), now)]

    assert asyncio.run(go()) == [True, False, False]                 # repeat refused, then the cap of one
    assert store.saved[0].alert_tier.value == "WATCH" and "No cause found" in store.saved[0].description
    assert len(db.executed) == 1 and not producer.sent


def test_a_finding_that_was_not_stored_is_not_marked_seen_or_followed():
    m, db = _runner(), _Db()
    redis = _Redis()
    r = m.Runner(db, redis, _Store(ok=False), _Producer())
    assert asyncio.run(r.record(_pattern(), _finding(), datetime(2026, 10, 2, tzinfo=timezone.utc))) is False
    assert not redis.data and not db.executed


def test_a_check_is_judged_when_due_and_a_missing_price_is_tried_then_parked():
    closes, days = _closes(last_jump=0.08)
    base = {"check_no": 0, "pattern_id": "held", "family": "F", "sessions": 1, "spec": "{}", "attempts": 0}
    due = [{**base, "id": "a", "subject": "AAA", "from_day": days[-2]}, {**base, "id": "b", "subject": "GONE", "from_day": days[-10]},
           {**base, "id": "c", "subject": "AAA", "from_day": days[-1]}]
    m, db = _runner(), _Db(due)
    out = asyncio.run(m.Runner(db, _Redis(), _Store(), _Producer()).judge(datetime(2026, 11, 1, tzinfo=timezone.utc), closes))
    assert out == {"judged": 1, "waiting": 1}
    assert [("SET checked_at" in sql, args[0]) for sql, args in db.executed] == [(True, "a"), (False, "b")]


def test_a_pattern_says_one_filing_once_however_long_its_window_shows_it(monkeypatch):
    """26 Dec 2026: these findings were dated by the day they were looked for, so one filing was stored again each day for two weeks."""
    from shared.patterns import pub_accounting_distress as p
    from shared.patterns.base import Inputs

    row = {"accession": "0001-26-1", "ticker": "AAA", "form": "8-K", "flag_type": "non_reliance", "severity": "high", "filed_date": "2026-12-01", "summary": "s"}

    def stored(rows_by_day):
        m, store = _runner(), _Store()
        r = m.Runner(_Db(), _Redis(), store, _Producer())
        for day, rows in rows_by_day:
            now = datetime(2026, 12, day, tzinfo=timezone.utc)
            for f in p.PATTERN.detect(Inputs(now=now, closes={}, rows={"red_flags": rows})):
                asyncio.run(r.record(p.PATTERN, f, now))
        return len(store.saved)

    newer = {**row, "accession": "0001-26-2"}
    days = [(2, [row]), (3, [row]), (4, [newer, row]), (5, [newer, row])]
    monkeypatch.setenv("MARKET_WATCH_FIXES", "")
    assert stored(days) == 4
    monkeypatch.setenv("MARKET_WATCH_FIXES", "1")
    assert stored(days) == 2
