"""A stock's day move reaches the rules (stress test and pre-registration of 16 Dec 2026).

Before: the radar sent each spike's day move and the enricher dropped it (0 of 5,381 events carried one), its score measured
volume only, and half of the big single-stock moves of the month before left no record at all.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.models import RawEvent
from shared.utils import day_moves as dm
from shared.utils import named_subjects as ns
from shared.utils.crypto_topics import topic_tags

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_a_move_under_the_bar_keeps_its_volume_score() -> None:
    assert dm.move_score(None) is None and dm.move_score(7.9) is None and dm.move_score(float("nan")) is None
    assert dm.lifted(0.31, 5.0) == 0.31 and dm.lifted(0.31, None) == 0.31


def test_a_big_move_scores_at_least_the_rules_bar_and_never_lowers_a_score() -> None:
    assert dm.move_score(8.0) == 0.6 and dm.move_score(-30.0) == 0.9 and dm.move_score(55.0) == 0.9
    assert 0.6 < dm.move_score(-19.0) < 0.9
    assert dm.lifted(0.39, -18.0) == dm.move_score(18.0) and dm.lifted(0.95, 9.0) == 0.95


def test_big_movers_are_judged_against_spy_and_need_size_cap_and_trading() -> None:
    moves = {"AAA": {"day_pct": -20.0}, "BBB": {"day_pct": -9.0}, "CCC": {"day_pct": 25.0}, "DDD": {"day_pct": 12.0},
             "EEE": {"day_pct": 15.0}}
    caps = {"AAA": 5e9, "BBB": 5e9, "CCC": 5e8, "DDD": 2e9, "EEE": 3e9}
    volume = {"AAA": 1e6, "BBB": 1e6, "CCC": 1e6, "DDD": 1e6, "EEE": 1e4}
    found = dm.big_movers(moves, caps, volume, spy_pct=-2.0, min_cap=1e9)
    # BBB is a market day (7 points beyond SPY), CCC is under $1B, EEE barely traded.
    assert [t for t, _, _ in found] == ["AAA", "DDD"]
    assert found[0] == ("AAA", -20.0, -18.0)
    assert dm.big_movers(moves, caps, volume, spy_pct=None, min_cap=1e9) == []


def test_the_payload_gives_the_radar_agent_nothing_to_spend_a_model_call_on() -> None:
    p = dm.payload("AAA", {"day_pct": -20.0, "gap_pct": -15.0, "last_price": 8.0}, -2.0, 5e9, 1e6)
    assert not {"notional_usd", "notional", "premium_usd", "value_usd", "z_score"} & set(p)
    headline, tags = dm.describe("AAA", -20.0, -2.0)
    assert headline == "AAA down 20.0% on the day, 18.0 points more than SPY" and dm.TAG in tags and "aaa" in tags


def _enricher():
    from services.enrichment.enrichers.tradfi import TradFiEnricher

    redis = MagicMock()
    redis.raw = MagicMock()
    for name in ("smembers", "get", "hget", "hgetall", "exists", "zscore", "mget", "hmget", "zadd", "zremrangebyrank"):
        setattr(redis.raw, name, AsyncMock(return_value=None))
    scorer = MagicMock()
    scorer.check_watchlist = AsyncMock(return_value=False)
    scorer.track_frequency = AsyncMock(return_value=0.0)
    return TradFiEnricher(scorer=scorer, redis_client=redis, graph_writer=None)


def test_a_day_move_becomes_a_market_anomaly_carrying_its_move() -> None:
    raw = RawEvent(source=dm.SOURCE, type=dm.RAW_TYPE,
                   raw_payload=dm.payload("AAA", {"day_pct": -20.0, "gap_pct": -15.0, "last_price": 8.0}, -2.0, 5e9, 1e6))
    e = asyncio.run(_enricher().enrich(raw))
    assert e.type.value == "market_anomaly" and e.primary_entity.id == "AAA"
    assert e.financial_data.change_pct_day == -20.0 and e.financial_data.gap_pct == -15.0
    assert e.anomaly_score == dm.move_score(20.0) and dm.TAG in e.tags


def test_an_incomplete_day_move_is_counted_and_dropped() -> None:
    raw = RawEvent(source=dm.SOURCE, type=dm.RAW_TYPE, raw_payload={"ticker": "AAA", "day_pct": -20.0})
    assert asyncio.run(_enricher().enrich(raw)) is None


@pytest.mark.parametrize("flag, lifted", [("1", True), ("0", False)])
def test_the_radar_event_carries_the_move_and_a_big_move_lifts_its_score(monkeypatch, flag, lifted) -> None:
    monkeypatch.setenv("RADAR_MOVE_SCORE", flag)
    # The radar names the session its move belongs to (18 Dec 2026 fact-check): only a move from the spike's own New York
    # day is carried. This payload had no session_day before, which now reads as "not measured".
    raw = RawEvent(source="alpaca_quant_radar", type="volume_anomaly", occurred_at=datetime(2026, 12, 17, 15, 0, tzinfo=timezone.utc),
                   raw_payload={"ticker": "PLAB", "volume": 2000, "close_price": 20.0, "z_score": 3.2, "notional_usd": 40000.0,
                                "day_pct": -23.0, "gap_pct": -19.0, "prev_close": 26.0, "last_price": 20.0,
                                "session_day": "2026-12-17"})
    e = asyncio.run(_enricher().enrich(raw))
    assert e.financial_data.change_pct_day == -23.0 and e.financial_data.gap_pct == -19.0
    assert (e.anomaly_score >= dm.move_score(23.0)) is lifted


def test_a_pre_market_spike_does_not_carry_or_score_the_last_session_s_move(monkeypatch) -> None:
    monkeypatch.setenv("RADAR_MOVE_SCORE", "1")
    # 08:00 New York on the 18th; the snapshot's daily bar is still the 17th's.
    raw = RawEvent(source="alpaca_quant_radar", type="volume_anomaly", occurred_at=datetime(2026, 12, 18, 13, 0, tzinfo=timezone.utc),
                   raw_payload={"ticker": "PLAB", "volume": 2000, "close_price": 20.0, "z_score": 3.2, "notional_usd": 40000.0,
                                "day_pct": -23.0, "gap_pct": -19.0, "prev_close": 26.0, "last_price": 20.0,
                                "session_day": "2026-12-17"})
    e = asyncio.run(_enricher().enrich(raw))
    assert e.financial_data.change_pct_day is None and e.financial_data.gap_pct is None
    assert e.anomaly_score < dm.move_score(23.0)


def _watch():
    path = ROOT / "services" / "collector-radar" / "day_move_watch.py"
    spec = importlib.util.spec_from_file_location("day_move_watch_under_test", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class _Redis:
    def __init__(self) -> None:
        self.keys: dict = {}
        self.raw = self

    async def hmget(self, key, fields):
        return [{"AAA": "5000000000", "BBB": "4000000000"}.get(f) for f in fields]

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.keys:
            return None
        self.keys[key] = value
        return True

    async def delete(self, key):
        self.keys.pop(key, None)


def test_the_watch_raises_each_big_move_once_a_day_and_nothing_without_spy(monkeypatch) -> None:
    monkeypatch.setenv("DAY_MOVE_EVENTS", "1")
    w, redis, producer = _watch(), _Redis(), MagicMock()
    producer.send = AsyncMock()
    moves = {"AAA": {"day_pct": -20.0}, "BBB": {"day_pct": 3.0}, "ZZZ": {"day_pct": 40.0}}
    volume = {"AAA": 1e6, "BBB": 1e6, "ZZZ": 1e6}
    at = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
    assert asyncio.run(w.check(producer, redis, moves, volume, "2026-12-16", at, -1.0)) == 1    # ZZZ has no cap on record
    assert asyncio.run(w.check(producer, redis, moves, volume, "2026-12-16", at, -1.0)) == 0
    assert asyncio.run(w.check(producer, redis, moves, volume, "2026-12-16", at, None)) == 0
    sent = producer.send.call_args.args[1]
    assert sent["source"] == dm.SOURCE and sent["raw_payload"]["ticker"] == "AAA"


def test_a_sweep_with_no_stock_past_the_bar_stores_a_zero_count(monkeypatch) -> None:
    # Code review, 17 Dec 2026: an earlier sweep's count stayed in place and the market-day headline quoted it hours later.
    monkeypatch.setenv("DAY_MOVE_EVENTS", "1")
    w, redis, producer = _watch(), _Redis(), MagicMock()
    producer.send = AsyncMock()
    at = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
    key = dm.BREADTH_KEY.format(day="2026-12-16")
    asyncio.run(w.check(producer, redis, {"AAA": {"day_pct": -20.0}}, {"AAA": 1e6}, "2026-12-16", at, -1.0))
    assert json.loads(redis.keys[key]) == {"up": 0, "down": 1}
    asyncio.run(w.check(producer, redis, {"AAA": {"day_pct": -2.0}}, {"AAA": 1e6}, "2026-12-16", at, -1.0))
    assert json.loads(redis.keys[key]) == {"up": 0, "down": 0}


def test_a_sweep_with_no_caps_on_file_leaves_the_count_unknown(monkeypatch) -> None:
    # Code review, 17 Dec 2026: with no cap stored every mover counted as too small, and the headline said "0 stocks up 8%".
    monkeypatch.setenv("DAY_MOVE_EVENTS", "1")
    w, redis, producer = _watch(), _Redis(), MagicMock()
    producer.send = AsyncMock()
    at = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
    key = dm.BREADTH_KEY.format(day="2026-12-16")
    redis.keys[key] = json.dumps({"up": 3, "down": 1})
    asyncio.run(w.check(producer, redis, {"ZZZ": {"day_pct": 40.0}}, {"ZZZ": 1e6}, "2026-12-16", at, -1.0))
    assert key not in redis.keys


def test_the_watch_switch_turns_it_off(monkeypatch) -> None:
    monkeypatch.setenv("DAY_MOVE_EVENTS", "0")
    producer = MagicMock()
    producer.send = AsyncMock()
    out = asyncio.run(_watch().check(producer, _Redis(), {"AAA": {"day_pct": -20.0}}, {"AAA": 1e6}, "2026-12-16",
                                     datetime(2026, 12, 16, tzinfo=timezone.utc), -1.0))
    assert out == 0 and not producer.send.called


def test_a_story_names_the_other_companies_it_exposes_not_its_sector_tags() -> None:
    tags = ["exposes:MS", "exposes:TSLA", "named_company", "exposes:XLY"]
    assert ns.named_tickers(["MS", "TSLA", "Morgan Stanley"], tags, "MS") == ["TSLA"]
    assert ns.named_tickers(["MS"], tags, "MS") == []                 # XLY is an exposure, not a company the story named
    assert ns.named_tickers(["A", "B", "C", "D", "E"], [f"exposes:{t}" for t in "ABCDE"], "A") == ["B", "C", "D"]
    assert ns.names(["MS", "tsla"], "TSLA") and not ns.names(None, "TSLA") and not ns.names(["TSLA"], "")


def test_stablecoin_news_is_crypto_news() -> None:
    assert "crypto_news" in topic_tags("Circle says USDC reserves held at Silicon Valley Bank")
    assert "crypto_news" in topic_tags("Tether pauses redemptions")
    assert topic_tags("Shell reports record profit") == []
