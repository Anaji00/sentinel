"""A late call is priced at its own deadline or left unresolved; a side claim never blocks the agent's own call (26 Nov 2026)."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

from services.agents.prediction_scoring import AgentPrediction, PredictionScoringMixin
from shared.utils.deadline_price import deadline_of, is_late, oldest_acceptable_bar


def _utc(*a) -> datetime:
    return datetime(*a, tzinfo=timezone.utc)


def test_late_starts_after_the_grace():
    d = _utc(2026, 11, 20, 15, 0)
    assert not is_late(d, d + timedelta(minutes=30))
    assert is_late(d, d + timedelta(minutes=31))
    assert deadline_of(datetime(2026, 11, 19, 15, 0), 24) == d


def test_inside_a_session_the_bar_must_be_recent():
    d = _utc(2026, 11, 20, 15, 0)                       # Friday 10:00 New York
    assert oldest_acceptable_bar(d, continuous=False) == d - timedelta(minutes=30)
    assert oldest_acceptable_bar(d, continuous=True) == d - timedelta(minutes=30)


def test_outside_a_session_the_last_close_stands():
    friday_close = _utc(2026, 11, 20, 20, 30)           # 15:30 New York, half an hour before the close
    assert oldest_acceptable_bar(_utc(2026, 11, 20, 23, 0), False) == friday_close      # Friday evening
    assert oldest_acceptable_bar(_utc(2026, 11, 21, 15, 0), False) == friday_close      # Saturday
    assert oldest_acceptable_bar(_utc(2026, 11, 23, 12, 0), False) == friday_close      # Monday before the open


class _Redis:
    def __init__(self, store=None, candles=None):
        self.store, self.candles, self.sets = dict(store or {}), candles or [], []
        self.raw = self

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.store:
            return None
        self.store[key] = value
        self.sets.append(key)
        return True

    async def lrange(self, key, start, end):
        return self.candles

    async def lindex(self, key, i):
        return None


class _Db:
    """Minute bars as {ticker: [(time, close)]}; answers the two queries the scorer makes."""

    def __init__(self, bars):
        self.bars = bars

    async def query_one(self, sql, *args):
        if "ticker = $1" in sql:
            ticker, when, oldest = args
        else:
            ticker, when, oldest = "SPY", args[0], None
        hits = [(t, c) for t, c in self.bars.get(ticker, []) if t <= when and (oldest is None or t >= oldest)]
        return {"close": max(hits)[1]} if hits else None


class _Agent(PredictionScoringMixin):
    FLAT_BAND = 0.002

    def __init__(self, redis, db=None):
        import logging
        self.redis, self.db, self.name, self.logger = redis, db, "t", logging.getLogger("t")

    async def _durable_price(self, ticker):
        return None


def _late_call(direction="up", ticker="AAPL"):
    return AgentPrediction(agent_name="t", ticker=ticker, direction=direction, conviction=0.6, entry_price=100.0,
                           created_at=_utc(2026, 11, 17, 15, 0).isoformat(), time_horizon_hours=24)


def test_a_late_call_uses_the_deadline_price_not_todays():
    made, deadline = _utc(2026, 11, 17, 15, 0), _utc(2026, 11, 18, 15, 0)
    db = _Db({"AAPL": [(made, 100.0), (deadline - timedelta(minutes=1), 103.0)], "SPY": [(made, 400.0), (deadline - timedelta(minutes=1), 404.0)]})
    agent = _Agent(_Redis({"sentinel:quotes:latest:AAPL": "50", "sentinel:quotes:latest:SPY": "400"}), db)
    assert asyncio.run(agent._score_directional(_late_call("up"))) is True          # +3% against SPY +1%; today's 50 is ignored
    assert asyncio.run(agent._score_directional(_late_call("down"))) is False


def test_a_late_call_with_no_deadline_price_is_left_unresolved():
    made, deadline = _utc(2026, 11, 17, 15, 0), _utc(2026, 11, 18, 15, 0)
    stale = _Db({"AAPL": [(deadline - timedelta(hours=3), 103.0)], "SPY": [(made, 400.0), (deadline, 404.0)]})
    no_spy = _Db({"AAPL": [(deadline, 103.0)], "SPY": [(made, 400.0)]})
    redis = _Redis({"sentinel:quotes:latest:AAPL": "120", "sentinel:quotes:latest:SPY": "400"})
    assert asyncio.run(_Agent(redis, stale)._score_directional(_late_call())) is None
    assert asyncio.run(_Agent(redis, no_spy)._score_directional(_late_call())) is None
    assert asyncio.run(_Agent(redis, None)._score_directional(_late_call())) is None


def test_a_late_call_is_left_unresolved_when_stored_bars_no_longer_match_its_entry():
    made, deadline = _utc(2026, 11, 17, 15, 0), _utc(2026, 11, 18, 15, 0)
    spy = [(made, 400.0), (deadline, 404.0)]
    split = _Db({"AAPL": [(made, 33.4), (deadline, 34.0)], "SPY": spy})          # history rewritten after a 3:1 split
    unconfirmed = _Db({"AAPL": [(deadline, 103.0)], "SPY": spy})
    for db in (split, unconfirmed):
        assert asyncio.run(_Agent(_Redis(), db)._score_directional(_late_call("down"))) is None


def test_the_open_calls_route_survives_a_stray_value_and_hides_calls_past_their_horizon():
    from services.api_gateway.routes.predictions import stock_predictions

    now = datetime.now(timezone.utc)
    blobs = {
        "sentinel:predictions:t:open": _late_call().model_copy(update={"prediction_id": "open", "created_at": now.isoformat()}).model_dump_json(),
        "sentinel:predictions:t:due": _late_call().model_copy(update={"prediction_id": "due"}).model_dump_json(),
        "sentinel:predictions:stray:value": "1",
    }

    class _Raw:
        async def scan(self, cursor=0, match=None, count=None):
            return 0, list(blobs)

        async def mget(self, keys):
            return [blobs.get(k) for k in keys]

    out = asyncio.run(stock_predictions(days=30, redis_client=_Raw(), db=None, user={}))
    assert [c["prediction_id"] for c in out["open"]] == ["open"]


def test_late_crypto_reads_the_candle_that_covers_the_deadline():
    deadline = _utc(2026, 11, 18, 15, 0)
    candles = [json.dumps({"start_ts": (deadline + timedelta(minutes=m)).isoformat(), "close": c}) for m, c in ((60, 50.0), (-1, 110.0))]
    pred = _late_call("up", "BTCUSDT")
    assert asyncio.run(_Agent(_Redis(candles=candles))._score_directional(pred)) is True
    assert asyncio.run(_Agent(_Redis(candles=candles[:1]))._score_directional(pred)) is None


def test_calls_over_different_horizons_are_separate_claims_and_repeats_are_counted(monkeypatch):
    import services.agents.prediction_scoring as ps

    async def _large(*a, **k):
        return True

    seen = []
    monkeypatch.setattr(ps, "is_large_cap", _large)
    monkeypatch.setattr(ps, "dropped", lambda name, *a, **k: seen.append(name))
    redis = _Redis()
    agent = _Agent(redis)

    async def _run():
        for hours in (24, 168, 168):
            await agent.record_prediction(ticker="AAPL", direction="up", conviction=0.5, entry_price=100.0, time_horizon_hours=hours)

    asyncio.run(_run())
    assert sorted(k for k in redis.sets if ":claim:" in k) == ["sentinel:predictions:claim:t:AAPL:up", "sentinel:predictions:claim:t:AAPL:up:168h"]
    assert seen == ["agents.t.duplicate_claim"]


def test_a_side_claim_does_not_block_the_agents_own_call(monkeypatch):
    import services.agents.prediction_scoring as ps

    async def _large(*a, **k):
        return True

    monkeypatch.setattr(ps, "is_large_cap", _large)
    redis = _Redis()
    agent = _Agent(redis)

    async def _record(strategy):
        await agent.record_prediction(ticker="AAPL", direction="up", conviction=0.5, entry_price=100.0, strategy=strategy)

    async def _run():
        for strategy in ("baseline:CL", "evidence:AAPL", "sympathy:MSFT", None, "baseline:CL"):
            await _record(strategy)

    asyncio.run(_run())
    claims = sorted(k for k in redis.sets if ":claim:" in k)
    assert claims == ["sentinel:predictions:claim:t.baseline:AAPL:up", "sentinel:predictions:claim:t.evidence:AAPL:up",
                      "sentinel:predictions:claim:t.sympathy:AAPL:up", "sentinel:predictions:claim:t:AAPL:up"]
