"""The list of names with the most price bars is counted every six hours, not on every pass (31 Dec 2026)."""
import asyncio

import pytest

from services.correlation import statistical_discovery as sd


class _Db:
    def __init__(self):
        self.answer, self.asked = ["XOM", "SPY"], 0

    async def query(self, sql, *args):
        self.asked += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        return [{"ticker": t, "n": 500} for t in self.answer]


@pytest.fixture
def engine(monkeypatch):
    clock = [50.0]      # a host that has just started: monotonic time can be small
    monkeypatch.setattr(sd.time, "monotonic", lambda: clock[0])
    e = sd.StatisticalDiscoveryEngine(db_client=_Db())
    e.after = lambda hours: clock.__setitem__(0, 50.0 + hours * 3600)
    e.names = lambda: asyncio.run(e._tickers_with_history())
    return e


def test_the_count_is_asked_once_in_six_hours(engine):
    assert engine.names() == ["XOM", "SPY"]
    engine.db.answer = ["XOM", "CVX"]
    engine.after(5.9)
    assert engine.names() == ["XOM", "SPY"] and engine.db.asked == 1
    engine.after(6)
    assert engine.names() == ["XOM", "CVX"] and engine.db.asked == 2


@pytest.mark.parametrize("answer", [RuntimeError("timeout"), []])
def test_a_failed_or_empty_count_is_never_kept(engine, answer):
    engine.db.answer = answer
    assert engine.names() == [] and engine.names() == [] and engine.db.asked == 2, "asked again on the next pass"
    engine.db.answer = ["XOM"]
    assert engine.names() == ["XOM"]


@pytest.mark.parametrize("answer", [RuntimeError("timeout"), []])
def test_the_last_good_list_stands_in_for_a_day(engine, answer):
    engine.names()
    engine.db.answer = answer
    engine.after(7)
    assert engine.names() == ["XOM", "SPY"] and engine.names() == ["XOM", "SPY"] and engine.db.asked == 3
    engine.after(24)
    assert engine.names() == []


def test_a_caller_cannot_change_the_kept_list_and_a_new_engine_starts_without_one(engine):
    engine.names().append("OTHER")
    assert engine.names() == ["XOM", "SPY"]
    assert sd.StatisticalDiscoveryEngine._universe == []
