"""The live verdict that matches the daily-price grade, judged once (audit R2, R3; owner, 27 Nov 2026), off unless AGENT_GRADE_RULE=daily_bar; and unnamed
rows out of the combined view's base rate (R6)."""
import asyncio
import inspect
import logging
from datetime import datetime, timedelta, timezone

import pytest

from services.agents import consensus_engine, prediction_scoring as ps
from services.agents.base import SentinelAgent
from shared.utils import grade_rule as gr

BAND = 0.002


# Since 24 Dec 2026 the rule reads the grade that enters at the first close after the call; its windows are never of no length, so that verdict is gone,
# and a call whose closes were never found has one of its own instead of waiting until it expires.
def _row(excess, graded="2026-11-30T00:00:00+00:00", attempts=0):
    return {"after_call_spy": excess, "after_call_graded_at": graded, "after_call_attempts": attempts}


def test_the_verdict_is_the_sign_of_the_stored_daily_excess():
    assert gr.bar_verdict("up", _row(0.02), BAND) == gr.RIGHT and gr.bar_verdict("down", _row(0.02), BAND) == gr.WRONG
    assert gr.bar_verdict("down", _row(-0.02), BAND) == gr.RIGHT
    assert gr.bar_verdict("up", _row(0.002), BAND) == gr.FLAT and gr.bar_verdict("down", _row(-0.001), BAND) == gr.FLAT


def test_it_waits_for_the_grade_and_gives_up_after_the_last_attempt():
    assert gr.bar_verdict("up", None, BAND) == gr.WAIT
    assert gr.bar_verdict("up", _row(None), BAND) == gr.WAIT
    assert gr.bar_verdict("up", _row(0.01, graded=None), BAND) == gr.WAIT
    assert gr.bar_verdict("up", _row(None, graded=None, attempts=gr.MAX_ATTEMPTS - 1), BAND) == gr.WAIT
    assert gr.bar_verdict("up", _row(None, graded=None, attempts=gr.MAX_ATTEMPTS), BAND) == gr.UNPRICED
    assert gr.bar_verdict("up", _row(0.0), BAND) == gr.FLAT


class _Raw:
    def __init__(self, store):
        self.store = store

    async def scan_iter(self, match=None, count=None):
        for k in list(self.store):
            if k.startswith(match.rstrip("*")):
                yield k

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, **kw):
        self.store[key] = value
        return True


class _Redis:
    def __init__(self, store):
        self.raw = _Raw(store)


class _Db:
    def __init__(self, row):
        self.row, self.executed, self.queries = row, [], []

    async def query_one(self, sql, *args):
        self.queries.append((sql, args))
        if sql == ps._BAR_ROW_SQL:
            return self.row
        if sql.startswith("UPDATE agent_predictions SET resolved_at"):
            return {"id": 1}
        return None

    async def execute(self, sql, *args):
        self.executed.append((sql, args))


class _Agent(SentinelAgent):
    cards = None

    async def handle(self, *a, **k):
        return None

    @property
    def output_topic(self):
        return None

    async def update_scorecard(self, prediction_correct, conviction, strategy=None, **kw):
        self.cards.append(prediction_correct)

    async def _score_directional(self, pred):
        raise AssertionError("a stock call is not priced live under the daily-bar rule")


def _setup(row, direction="up", ticker="AAPL"):
    made = (datetime.now(timezone.utc) - timedelta(hours=30)).isoformat()
    pred = ps.AgentPrediction(agent_name="a", ticker=ticker, direction=direction, conviction=0.6, entry_price=100.0, created_at=made,
                              time_horizon_hours=24)
    store = {f"sentinel:predictions:a:{pred.prediction_id}": pred.model_dump_json()}
    agent = _Agent.__new__(_Agent)
    agent.name, agent.db, agent.logger, agent.redis, agent.cards = "a", _Db(row), logging.getLogger("t"), _Redis(store), []
    return agent, pred, store


def test_a_stock_call_waits_then_takes_the_bar_verdict_and_says_which_rule(monkeypatch):
    monkeypatch.setenv(gr.SWITCH_ENV, gr.SWITCH_ON)
    agent, pred, store = _setup(_row(None))
    assert asyncio.run(agent.resolve_due_predictions()) == 0 and agent.cards == [] and agent.db.executed == []
    agent.db.row = _row(-0.04)
    assert asyncio.run(agent.resolve_due_predictions()) == 1
    assert agent.cards == [False]
    sql, args = [q for q in agent.db.queries if q[0] == ps._COMPLETE_RULE_SQL][0]
    assert args[2] is False and args[4] == gr.BAR and "grade_rule = $5" in sql


@pytest.mark.parametrize("row, rule", [(_row(0.001), gr.FLAT), (_row(None, graded=None, attempts=gr.MAX_ATTEMPTS), gr.UNPRICED)])
def test_flat_and_unpriced_are_recorded_once_move_no_scorecard_and_stay_unresolved(monkeypatch, row, rule):
    monkeypatch.setenv(gr.SWITCH_ENV, gr.SWITCH_ON)
    counted = []

    async def unresolvable(self, pred):
        counted.append(pred.ticker)

    monkeypatch.setattr(_Agent, "_record_unresolvable", unresolvable)
    agent, pred, store = _setup(row)
    for _ in range(3):
        assert asyncio.run(agent.resolve_due_predictions()) == 0
    marks = [e for e in agent.db.executed if e[0] == ps._MARK_SQL]
    assert agent.cards == [] and len(marks) == 1 and marks[0][1] == (pred.prediction_id, "a", rule)
    assert counted == (["AAPL"] if rule == gr.UNPRICED else [])
    assert "resolved_at =" not in ps._MARK_SQL.split("WHERE")[0]
    assert '"verified":true' in next(iter(store.values()))


def test_a_live_graded_call_inside_the_band_is_judged_once(monkeypatch):
    monkeypatch.setenv(gr.SWITCH_ENV, gr.SWITCH_ON)

    async def flat(self, pred):
        pred.resolved_outcome = "flat"
        return None

    monkeypatch.setattr(_Agent, "_score_directional", flat)
    agent, pred, store = _setup(None, ticker="BTC-USD")
    asyncio.run(agent.resolve_due_predictions())
    asyncio.run(agent.resolve_due_predictions())
    assert [e[1][2] for e in agent.db.executed if e[0] == ps._MARK_SQL] == [gr.FLAT] and agent.cards == []


def test_switched_off_nothing_changes_and_no_new_column_is_touched(monkeypatch):
    monkeypatch.delenv(gr.SWITCH_ENV, raising=False)

    async def right(self, pred):
        return True

    monkeypatch.setattr(_Agent, "_score_directional", right)
    agent, pred, _ = _setup(_row(-0.04))
    assert asyncio.run(agent.resolve_due_predictions()) == 1 and agent.cards == [True]
    assert not any("grade_rule" in q[0] for q in agent.db.queries) and not any("grade_rule" in e[0] for e in agent.db.executed)


def test_unnamed_rows_do_not_count_toward_the_base_rate():
    src = inspect.getsource(consensus_engine.measured_base_rate)
    assert src.count("coalesce(agent_name, '') <> ''") == 2
