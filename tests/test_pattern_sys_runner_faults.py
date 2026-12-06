"""Faults found reviewing the pattern runner (5 Dec 2026): reloads, weekend tries, rows past the cap when checks fail, a lost digest."""
import asyncio
import importlib.util
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from shared.patterns.base import Check, Finding, Pattern

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("pattern_runner_faults", ROOT / "services/pattern-runner/main.py")
m = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m)

SESSIONS = [date(2026, 12, 1) + timedelta(days=i) for i in range(4)]          # Tuesday to Friday
CLOSES = {"SPY": {d: 1.0 for d in SESSIONS}}
NOW = datetime(2026, 12, 5, 15, tzinfo=timezone.utc)


class _Redis:
    def __init__(self):
        self.data = {}

    async def get(self, k):
        return self.data.get(k)

    async def set(self, k, v, **_kw):
        self.data[k] = v

    async def incr(self, k):
        self.data[k] = int(self.data.get(k, 0)) + 1

    async def expire(self, *_a):
        pass


class _Db:
    """One check waiting on a stock with no bars; remembers the day each try was filed under, as the table would."""

    def __init__(self, fail_inserts=0):
        self.tries, self.inserted, self.fail_inserts, self.attempted_on = [], [], fail_inserts, None

    async def query(self, sql, *args):
        if "DISTINCT subject" in sql:
            return [{"subject": "GONE"}]
        if "attempted_on IS NULL" in sql:
            row = {"id": "a", "check_no": 0, "pattern_id": "held", "family": "F", "subject": "GONE", "from_day": SESSIONS[0],
                   "sessions": 1, "spec": "{}", "attempts": 0}
            return [row] if self.attempted_on is None or self.attempted_on < args[1] else []
        if "rule_id <> 'PATTERN_DIGEST'" in sql:
            return [{"summary_headline": "h"}]
        return []

    async def execute(self, sql, *args):
        if "SET attempts" in sql:
            self.attempted_on = args[2]
            self.tries.append(args[2])
            return
        if self.fail_inserts:
            self.fail_inserts -= 1
            raise OSError("database away")
        self.inserted.append(args)


class _Store:
    def __init__(self):
        self.saved = []

    async def save_correlation(self, c):
        self.saved.append(c)
        return True


class _Producer:
    def __init__(self, fail=0):
        self.fail, self.sent = fail, []

    async def send(self, topic, data, key=None):
        if self.fail:
            self.fail -= 1
            raise OSError("broker away")
        self.sent.append(data)


def _runner(db=None, producer=None):
    return m.Runner(db or _Db(), _Redis(), _Store(), producer or _Producer())


def test_a_waiting_name_without_bars_is_read_once_a_day(monkeypatch):
    loads = []

    async def history(db, names):
        loads.append(names)
        return CLOSES

    monkeypatch.setattr(m, "load_history", history)
    r = _runner()

    async def go():
        for i in range(3):
            await r.closes(NOW + timedelta(minutes=15 * i))
        await r.closes(NOW + timedelta(days=1))

    asyncio.run(go())
    assert len(loads) == 2


def test_a_weekend_spends_one_try_not_three():
    db = _Db()
    r = _runner(db)

    async def go():
        for d in (5, 6, 7):
            await r.judge(datetime(2026, 12, d, 18, tzinfo=timezone.utc), CLOSES)

    asyncio.run(go())
    assert db.tries == [SESSIONS[-1]]


def test_failing_check_writes_neither_repeat_the_finding_nor_pass_the_cap():
    db = _Db(fail_inserts=2)
    r = _runner(db)
    p = Pattern(id="t", version=1, title="T", claim="context", daily_cap=2, detect=lambda i: [])
    found = [Finding(subject=f"S{n}", session=SESSIONS[0], headline="h", checks=[Check(1, "w")]) for n in range(5)]

    async def go():
        for _pass in range(2):
            for f in found:
                await r.record(p, f, NOW)
        await r.retry()

    asyncio.run(go())
    assert len(r.store.saved) == 2 and len(db.inserted) == 2          # two rows (the cap), and both got their checks in the end


def test_a_digest_that_could_not_be_sent_is_sent_later_and_stored_once():
    r = _runner(producer=_Producer(fail=1))

    async def go():
        assert await r.digest(NOW, CLOSES) is False
        assert await r.digest(NOW, CLOSES) is False
        await r.retry()

    asyncio.run(go())
    assert len(r.store.saved) == 1 and len(r.producer.sent) == 1
