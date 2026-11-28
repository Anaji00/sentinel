"""G8: the market price a call is netted against must be a bar from that moment, on the exchange calendar; G6: an unjudged call is reported once."""
import asyncio
import logging
from datetime import datetime, timezone

from services.agents import prediction_scoring as ps
from services.agents.base import SentinelAgent
from shared.utils.deadline_price import MAX_BAR_AGE, oldest_benchmark_bar


def _utc(*a):
    return datetime(*a, tzinfo=timezone.utc)


def test_the_oldest_bar_that_can_stand_for_a_moment_follows_the_exchange_calendar():
    in_session = _utc(2026, 11, 24, 17, 0)
    assert oldest_benchmark_bar(in_session) == in_session - MAX_BAR_AGE
    wednesday_close = _utc(2026, 11, 25, 21, 0) - MAX_BAR_AGE
    assert oldest_benchmark_bar(_utc(2026, 11, 26, 17, 0)) == wednesday_close        # Thanksgiving
    assert oldest_benchmark_bar(_utc(2026, 11, 27, 12, 0)) == wednesday_close        # before Friday's open
    half_day_close = _utc(2026, 11, 27, 18, 0) - MAX_BAR_AGE
    assert oldest_benchmark_bar(_utc(2026, 11, 27, 19, 0)) == half_day_close         # after the 13:00 close
    assert oldest_benchmark_bar(_utc(2026, 11, 29, 15, 0)) == half_day_close         # Sunday


class _Db:
    def __init__(self):
        self.asked = []

    async def query_one(self, sql, *args):
        self.asked.append(args)
        return None


class _Raw:
    raw = None


class _Agent(SentinelAgent):
    async def handle(self, *a, **k):
        return None

    @property
    def output_topic(self):
        return None

    async def _latest_price(self, ticker):
        return 103.0


def _agent(db):
    a = _Agent.__new__(_Agent)
    a.name, a.db, a.logger, a.redis = "stock_correlation_agent", db, logging.getLogger("t"), _Raw()
    return a


def test_a_call_with_no_market_bar_for_its_moment_is_left_unjudged_and_reported_once(monkeypatch):
    reports = []
    monkeypatch.setattr(ps, "dropped", lambda site, *a, **k: reports.append(site))
    db = _Db()
    agent = _agent(db)
    made = datetime.now(timezone.utc).isoformat()
    pred = ps.AgentPrediction(agent_name=agent.name, ticker="AAPL", direction="up", conviction=0.6, entry_price=100.0, created_at=made,
                              time_horizon_hours=0)
    for _ in range(3):
        assert asyncio.run(agent._score_directional(pred)) is None
    assert reports == ["agents.stock_correlation_agent.no_benchmark"]
    created, oldest = db.asked[0]
    assert oldest < created and "time >= $2" in ps._SPY_AT_SQL


class _BrokenSpy(_Db):
    async def query_one(self, sql, *args):
        raise RuntimeError("db down")


class _PricedThen(_Db):
    async def query_one(self, sql, *args):
        return {"close": 400.0}


def test_an_on_time_stock_call_is_not_graded_raw_when_either_market_price_is_missing(monkeypatch):
    monkeypatch.setattr(ps, "dropped", lambda *a, **k: None)

    async def only_the_stock(self, ticker):
        return None if ticker == "SPY" else 103.0

    monkeypatch.setattr(_Agent, "_latest_price", only_the_stock)
    for db in (_BrokenSpy(), _PricedThen(), None):
        pred = ps.AgentPrediction(agent_name="a", ticker="AAPL", direction="up", conviction=0.6, entry_price=100.0, time_horizon_hours=0)
        assert asyncio.run(_agent(db)._score_directional(pred)) is None, db


def test_a_call_that_is_not_netted_needs_no_market_price(monkeypatch):
    pred = ps.AgentPrediction(agent_name="a", ticker="SPY", direction="up", conviction=0.6, entry_price=100.0, time_horizon_hours=0)
    assert asyncio.run(_agent(None)._score_directional(pred)) is True


def test_a_second_call_is_reported_on_its_own():
    agent = _agent(None)
    a = ps.AgentPrediction(agent_name=agent.name, ticker="AAPL", direction="up", conviction=0.6, entry_price=100.0)
    b = ps.AgentPrediction(agent_name=agent.name, ticker="AAPL", direction="up", conviction=0.6, entry_price=100.0)
    assert agent._first_report("no_deadline_price", a) and not agent._first_report("no_deadline_price", a)
    assert agent._first_report("no_deadline_price", b) and agent._first_report("no_benchmark_bar", a)
