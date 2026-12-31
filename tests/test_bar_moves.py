"""STOCK_MOVES_NEED_TRADING: one stray 500-share print in TLT was stored as six falls of 0.73% (log check, 31 Dec 2026)."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from services.enrichment.enrichers.tradfi import TradFiEnricher
from shared.utils import bar_moves as bm
from shared.utils import candle_score, switches
from tests.test_candle_score import _Scorer, seeded

AT = datetime(2026, 12, 31, 13, 0, 51, tzinfo=timezone.utc)         # 8:00 in New York, before the open


def _enricher():
    e = TradFiEnricher.__new__(TradFiEnricher)
    e.redis_client, e.db, e.scorer = seeded(asset="TLT"), SimpleNamespace(execute=AsyncMock()), _Scorer()
    e.scorer.track_frequency = AsyncMock(return_value=0.0)
    e.scorer.get_hawkes_intensity = lambda *_: 1.0
    e.graph = SimpleNamespace(producer=SimpleNamespace(send=AsyncMock()))
    e._sync_geo_watchlist, e._update_volume_baseline = AsyncMock(), AsyncMock()
    e.redis_client.raw.smembers = AsyncMock(return_value=set())
    return e


def _feed(e, open_p=79.2, close_p=78.62, shares=500.0, at=AT):
    raw = SimpleNamespace(source="finnhub_equities", event_id=f"b{at.timestamp()}", trace_id="t", occurred_at=at, raw_payload={
        "ticker": "TLT", "trade_type": "OHLCV_MINUTE_BAR", "open": open_p, "close": close_p, "high": max(open_p, close_p), "low": min(open_p, close_p),
        "volume": shares})
    return asyncio.run(e._enrich_equity_candle(raw, raw.raw_payload)) or []


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    monkeypatch.delenv(switches.STOCK_MOVES_NEED_TRADING, raising=False)
    monkeypatch.delenv(candle_score.FLAG, raising=False)


@pytest.mark.parametrize("v2", ["0", "1"])
def test_the_tlt_bar_is_six_moves_today_and_none_with_the_switch(monkeypatch, v2):
    monkeypatch.setenv(candle_score.FLAG, v2)
    got = _feed(_enricher())
    assert len(got) == 6 and "fell 0.73% in 4 hours on $0.0M of trading" in got[-1].headline, "the fault as it was seen"
    monkeypatch.setenv(switches.STOCK_MOVES_NEED_TRADING, "1")
    assert _feed(_enricher()) == []


def test_a_real_move_is_told_once_and_again_only_when_it_grows(monkeypatch):
    monkeypatch.setenv(candle_score.FLAG, "1")
    monkeypatch.setenv(switches.STOCK_MOVES_NEED_TRADING, "1")
    e = _enricher()
    first = _feed(e, shares=1_100.0)
    assert [ev.financial_data.trade_type for ev in first] == ["OHLCV_1M_BAR"]
    assert "on $86K of trading" in first[0].headline and "$86K of trading" in first[0].summary
    still = _feed(e, open_p=78.62, close_p=78.6, shares=1_100.0, at=AT + timedelta(minutes=1))
    assert still == [], "the same move is not told again under a longer window's name"
    deeper = _feed(e, open_p=78.6, close_p=76.0, shares=1_100.0, at=AT + timedelta(minutes=2))
    assert [ev.financial_data.trade_type for ev in deeper] == ["OHLCV_1M_BAR", "OHLCV_5M_BAR"], "a larger one is, once a set of bars"


def test_the_shortest_window_that_finds_the_bar_unusual_keeps_it(monkeypatch):
    """47 of 151 repeats counted on 31 Dec 2026 had no one-minute event: asking for two bars would have dropped the move itself."""
    monkeypatch.setenv(candle_score.FLAG, "1")
    monkeypatch.setenv(switches.STOCK_MOVES_NEED_TRADING, "1")
    e = _enricher()
    e.redis_client.raw.lists["tradfi:history1m:TLT:closes"] = []       # the one-minute window has too little history to say
    assert [ev.financial_data.trade_type for ev in _feed(e, shares=1_100.0)] == ["OHLCV_5M_BAR"]


@pytest.mark.parametrize("v2", ["0", "1"])
def test_the_stray_opening_price_does_not_come_back_with_the_next_bar(monkeypatch, v2):
    """TLT's next bar, 2,275 shares at 78.62, brought every longer window over $50,000 with 79.20 still as its opening price."""
    monkeypatch.setenv(candle_score.FLAG, v2)
    monkeypatch.setenv(switches.STOCK_MOVES_NEED_TRADING, "1")
    e = _enricher()
    assert _feed(e, shares=500.0) == []
    assert _feed(e, open_p=78.65, close_p=78.62, shares=2_275.0, at=AT + timedelta(minutes=1)) == []
    real = _feed(e, open_p=78.62, close_p=78.0, shares=2_275.0, at=AT + timedelta(minutes=2))
    assert "OHLCV_5M_BAR" in [ev.financial_data.trade_type for ev in real], "a real fall from there is told"


def test_rules():
    assert bm.traded(39_310.0, 1, False) == "$0.0M" and bm.traded(39_310.0, 1, True) == "$39K" and bm.traded(2_340_000.0, 2, True) == "$2.3M"
