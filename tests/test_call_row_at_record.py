"""A call's durable row is stored when the call is made (27 Nov 2026). It used to be written only at resolution, so a call whose Redis copy expired while
nothing could score it left no trace and could never be graded."""
import asyncio
import inspect
import logging
from datetime import datetime

from services.agents import excess_grading as eg
from services.agents.base import SentinelAgent
from services.agents.prediction_scoring import AgentPrediction


class _Db:
    def __init__(self, completed=None, boom=False):
        self.completed, self.boom, self.executed, self.queried = completed, boom, [], []

    async def execute(self, sql, *a):
        if self.boom:
            raise RuntimeError("db down")
        self.executed.append((sql, a))

    async def query_one(self, sql, *a):
        self.queried.append((sql, a))
        return self.completed


class _Concrete(SentinelAgent):
    async def handle(self, *a, **k):
        return None

    @property
    def output_topic(self):
        return None


def _agent(db):
    a = _Concrete.__new__(_Concrete)
    a.name, a.db, a.logger = "stock_correlation_agent", db, logging.getLogger("t")
    return a


def _pred(**kw):
    base = dict(agent_name="stock_correlation_agent", ticker="NVDA", direction="up", conviction=0.6, entry_price=100.0, time_horizon_hours=24)
    return AgentPrediction(**{**base, **kw})


def test_a_new_call_is_stored_unresolved_under_the_name_it_will_resolve_under():
    db, pred = _Db(), _pred(strategy="baseline:NVDA", features={"source_event_id": "e1", "source_type": "t", "source_score": 0.7})
    asyncio.run(_agent(db)._persist_pending_prediction(pred))
    (sql, args), = db.executed
    assert "resolved_at" not in sql and "outcome_correct" not in sql and "ON CONFLICT DO NOTHING" in sql
    # 15 since 13 Dec 2026: a related alert on the stock and the confidence stated before the cap follow the source fields.
    # 16 since 24 Dec 2026: the model that answered.
    assert len(args) == 16 and args[0] == pred.prediction_id and args[4] == "stock_correlation_agent.baseline"
    assert isinstance(args[3], datetime) and args[6] == "up" and args[8] == 24 and args[10:13] == ("e1", "t", 0.7)


def test_only_stock_direction_calls_get_a_pending_row():
    db = _Db()
    for pred in (_pred(prediction_kind="entity_appearance"), _pred(direction="flat"), _pred(outcome_space=["a", "b"], predicted_outcome="a")):
        asyncio.run(_agent(db)._persist_pending_prediction(pred))
    assert db.executed == []


def test_a_failed_first_write_does_not_lose_the_call_and_no_database_is_tolerated():
    asyncio.run(_agent(_Db(boom=True))._persist_pending_prediction(_pred()))
    asyncio.run(_agent(None)._persist_pending_prediction(_pred()))


def test_resolution_completes_the_stored_row_without_inserting_a_second():
    db = _Db(completed={"id": 1})
    asyncio.run(_agent(db)._persist_resolved_prediction(_pred(), True))
    (sql, args), = db.queried
    assert sql.startswith("UPDATE agent_predictions SET resolved_at") and "resolved_at IS NULL" in sql
    assert args[1] == "stock_correlation_agent" and args[2] is True and args[3] == 0.16
    assert db.executed == []


def test_a_call_with_no_stored_row_is_inserted_whole_at_resolution():
    db = _Db(completed=None)
    asyncio.run(_agent(db)._persist_resolved_prediction(_pred(), False))
    (sql, args), = db.executed
    assert "resolved_at" in sql and len(args) == 18 and args[16] is False and args[17] == 0.36


def test_the_row_is_written_when_the_call_is_recorded():
    src = inspect.getsource(SentinelAgent.record_prediction)
    assert src.index("await self.redis.raw.set(key, pred.model_dump_json()") < src.index("await self._persist_pending_prediction(pred)")


def test_the_daily_bar_grader_does_not_wait_for_the_live_resolver():
    where = eg._PENDING_SQL.split("WHERE", 1)[1]
    assert "resolved_at" not in where and "p.excess_graded_at IS NULL" in where and "make_interval(hours => p.horizon_hours)" in where
