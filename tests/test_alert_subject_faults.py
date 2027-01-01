"""Two faults the daily check found in real alerts on 1 January 2027: a bet on a week that was over, and a news site as an alert's subject."""
import asyncio
from datetime import datetime, timezone

import pytest

from services.correlation import main as corr
from services.correlation.cascade import GeopoliticalCascadeEngine
from shared.models import EntityType, EventType
from shared.utils import market_expiry as mx, switches
from shared.utils.crypto_topics import coin_of
from tests.test_correlation_cascade import _evt

WEEK = "Will 195+ ships transit the Bab el-Mandeb Strait week of December 21?"


def _at(month, day, year=2026):
    return datetime(year, month, day, 18, tzinfo=timezone.utc)


@pytest.fixture
def on(monkeypatch):
    for name in (switches.EXPIRED_BETS_SET_OFF_NOTHING, switches.CRYPTO_NEWS_NAMES_COIN):
        monkeypatch.setenv(name, "1")


def test_a_week_ends_on_its_seventh_day(monkeypatch):
    monkeypatch.delenv(switches.EXPIRED_BETS_SET_OFF_NOTHING, raising=False)
    assert mx.expired(WEEK, None, _at(12, 30)) is False, "off: as today"
    monkeypatch.setenv(switches.EXPIRED_BETS_SET_OFF_NOTHING, "1")
    assert [mx.expired(WEEK, None, _at(*day)) for day in ((12, 20), (12, 27), (12, 28), (1, 3, 2027))] == [False, False, True, True]
    over_new_year = "ships-week-of-december-28"
    assert not mx.expired(over_new_year, None, _at(1, 3, 2027)) and mx.expired(over_new_year, None, _at(1, 4, 2027))
    assert not mx.expired("Ships in the week of January 4?", None, _at(12, 30)), "a week still to come"
    assert mx.expired("week of December 21, 2026", None, _at(6, 1, 2027)) and not mx.expired("week of December 21", None, _at(6, 1, 2027))


def _bet(i, question=WEEK):
    event = _evt(i, EventType.PREDICTION_MARKET_TRADE, "ships-week", 0.95, region="bab")
    return event.model_copy(update={"headline": f'Betting odds: "{question}", 195+ at 60% (Polymarket)', "occurred_at": _at(12, 30)})


class _Store:
    _redis = _db = None
    asked = 0

    async def get_recent(self, *a, **k):
        self.asked += 1
        return []


def test_an_expired_bet_reaches_no_rule_and_no_cluster(monkeypatch, on):
    rule = {"rule_id": "r", "expires_at": 10**12, "trigger_event_type": ["prediction_market_trade"], "correlations": [{"event_types": ["headline"]}]}
    monkeypatch.setattr(corr, "_dynamic_rules_cache", {"r": rule})

    def asked(event):
        store = _Store()
        asyncio.run(corr.evaluate_dynamic_rules(event, store))
        return store.asked

    assert asked(_bet(1)) == 0 and asked(_bet(2, "Will the strait close by March 31, 2027?")) == 1
    engine = GeopoliticalCascadeEngine()
    engine.ingest_event(_bet(3))
    assert not engine._sliding_window.get("bab")
    monkeypatch.delenv(switches.EXPIRED_BETS_SET_OFF_NOTHING)
    assert asked(_bet(4)) == 1, "off: as today"


def test_a_quantum_story_that_names_nobody_is_about_its_coin(monkeypatch, on):
    story = _evt(5, EventType.HEADLINE, "decrypt", 0.9)
    tags = ["crypto_news", "exposes:BTC", "exposes:MSTR", "crypto_threat"]
    story = story.model_copy(update={"tags": tags, "primary_entity": story.primary_entity.model_copy(update={"type": EntityType.MEDIA_SOURCE})})
    named = story.model_copy(update={"primary_entity": story.primary_entity.model_copy(update={"type": EntityType.COMPANY})})
    rule = {"rule_id": "rule_crypto_threat_news"}
    assert corr._coin_for_news_site(rule, story) == "BTC" and corr._coin_for_news_site(rule, named) is None
    assert corr._coin_for_news_site({"rule_id": "other"}, story) is None
    assert coin_of(["exposes:ETH"]) == "ETH" and coin_of(["exposes:MSTR"]) is None
    monkeypatch.delenv(switches.CRYPTO_NEWS_NAMES_COIN)
    assert corr._coin_for_news_site(rule, story) is None
