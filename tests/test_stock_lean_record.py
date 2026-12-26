"""The stock page's lean is stored, graded from the first close after it, and read once (24 Dec 2026)."""
import hashlib
import inspect
from datetime import date, datetime, timedelta, timezone

import pytest

from services.api_gateway import lean_log
from shared.utils import lean_record as lr
from shared.utils import stock_signals

UTC = timezone.utc
MON = date(2026, 11, 2)


def _sessions(n, start=MON):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def test_the_votes_are_version_1():
    """Changed votes under the old version would mix two leans in one record. If this fails because the votes were changed on purpose, raise
    LEAN_VERSION (the 60 days start again) and put the new fingerprint here."""
    source = inspect.getsource(stock_signals.synthesize_stock_conviction)
    assert (lr.LEAN_VERSION, hashlib.sha256(source.encode()).hexdigest()[:16]) == (5, "f2e12dd443e672a1")       # 2 to 5: the votes are the same, their inputs changed
    # 26 Dec 2026: the function gained the switched-off second set of votes, a version of its own (LEAN_MEASURED_VOTES); the votes of version 4 did not change.
    # The same day: only the name and comment of the score between 0.05 and 0.95 changed; no vote, weight or threshold did.
    measured = inspect.getsource(stock_signals.votes_as_measured)
    assert (lr.SWITCH_VERSIONS["LEAN_MEASURED_VOTES"], stock_signals.OVEREXTENDED_VOTE, hashlib.sha256(measured.encode()).hexdigest()[:16]) == (400, -16.0, "6ebb05662792caca")


def test_the_grade_starts_at_the_first_close_after_the_lean_was_stored():
    days = _sessions(8)
    closes = {d: 100.0 + i for i, d in enumerate(days)}
    spy = {d: 200.0 for d in days}
    # Stored on Tuesday evening New York time, after Tuesday's close: Wednesday is the entry.
    at = datetime(2026, 11, 4, 1, 0, tzinfo=UTC)
    entry, excess, held = lr.grade_row(at, 0, days, closes, spy)
    assert entry == days[2] and held == 5
    assert excess == {1: pytest.approx(103 / 102 - 1), 5: pytest.approx(107 / 102 - 1)}
    assert lr.grade_row(at, 5, days, closes, spy) is None             # nothing new to settle
    assert lr.grade_row(datetime(2026, 11, 11, 23, 0, tzinfo=UTC), 0, days, closes, spy) is None


def test_a_missing_close_waits_and_then_settles_as_unknown():
    days = _sessions(12)
    spy = {d: 200.0 for d in days}
    closes = {d: 100.0 for d in days[:3]}                             # delisted on the fourth session
    at = datetime(2026, 11, 3, 1, 0, tzinfo=UTC)
    entry, excess, held = lr.grade_row(at, 0, days[:7], closes, spy)
    assert (entry, excess, held) == (days[1], {1: 0.0}, 1)
    assert lr.grade_row(at, 1, days[:8], closes, spy) is None
    assert lr.grade_row(at, 1, days, closes, spy)[1:] == ({5: None}, 5)


def _rows(n_days, bull, others, wobble=0.002):
    for i, d in enumerate(_sessions(n_days)):
        shift = wobble * (1 if i % 2 else -1)
        for k in range(60):
            leaning = k < 10
            yield {"entry_day": d, "direction": "bullish" if leaning else "neutral", "excess": (bull + shift) if leaning else others}


def test_no_result_is_given_before_the_60_days_are_in():
    out = lr.reading(_rows(59, 0.05, 0.0))
    assert out == {"status": "collecting", "days": 59, "days_needed": 60, "sessions_held": 5}


def test_a_lean_is_judged_against_the_other_stocks_of_its_day():
    assert lr.reading(_rows(60, 0.02, 0.0))["status"] == "right"
    assert lr.reading(_rows(60, -0.02, 0.0))["status"] == "wrong"
    same = lr.reading(_rows(60, 0.02, 0.02, wobble=0.01))             # the whole list beat SPY: no skill
    assert same["status"] == "no_edge" and same["leans"] == 600


def test_days_after_the_60th_never_change_the_answer():
    first = list(_rows(60, 0.02, 0.0))
    later = [{**r, "excess": -0.5 if r["direction"] == "bullish" else 0.0} for r in _rows(90, 0, 0) if r["entry_day"] > first[-1]["entry_day"]]
    assert lr.reading(first + later) == lr.reading(first)


def test_a_day_with_few_graded_stocks_is_not_counted():
    thin = [r for r in _rows(60, 0.02, 0.0) if r["direction"] == "bullish"]
    assert lr.reading(thin)["days"] == 0


class _Db:
    def __init__(self, names):
        self.names, self.rows = names, {}

    async def query(self, sql, *args):
        if sql == lean_log._BASE_SQL:
            return [{"day": datetime.now(UTC).date().isoformat()}]
        if sql == lean_log._HAVE_SQL:
            return [{"ticker": t} for t in self.rows]
        if sql == lean_log._NAMES_SQL:
            return [{"ticker": t} for t in self.names]
        return []

    async def execute(self, sql, *args):
        self.rows[args[1]] = args


@pytest.mark.anyio
async def test_a_failed_read_is_not_stored_as_neutral_and_the_passes_are_bounded(monkeypatch):
    asked = []

    async def page(ticker, db, redis, _user):
        asked.append(ticker)
        regime = "insufficient_history" if ticker == "MSFT" else "uptrend_steady"
        return {"trend_regime": {"regime": regime}, "conviction": {"conviction_score": 20.0, "direction": "bullish", "drivers": ["x"]}}
    monkeypatch.setattr(lean_log, "get_stock_signals", page)
    monkeypatch.setattr(lean_log, "PAUSE_SEC", 0)
    db = _Db(["NVDA", "MSFT", "SPY"])
    log = lean_log.LeanLog(db, None)
    await log.check()
    assert not asked                       # the first sight of a session only notes it: the page's stored copy may predate it
    for _ in range(6):
        await log.check()
    assert set(db.rows) == {"NVDA"}        # SPY is a fund and never asked for
    assert asked == ["NVDA", "MSFT", "MSFT", "MSFT"]


def test_the_gateway_starts_and_stops_the_log():
    from pathlib import Path
    main = (Path(lean_log.__file__).parent / "routes" / "main.py").read_text(encoding="utf-8")
    assert "create_task(lean_loop(" in main and "lean_task.cancel()" in main
