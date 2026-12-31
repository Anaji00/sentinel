"""BET_HEADLINES_NAME_SIDE and BIG_BETS_NEED_MONEY: a bet on NO is not the odds of YES, and $7 is not a big bet (log check, 31 Dec 2026)."""
import asyncio
from types import SimpleNamespace

import pytest

from services.enrichment.enrichers import prediction
from shared.utils import bet_words as bw
from shared.utils import switches
from tests.test_multi_outcome_predictions import _Redis

QUESTION = "France, UK, or Germany military action against Yemen by December 31?"


class _Scorer:
    def __init__(self, score, z_vol=0.0, z_prob=0.0):
        self.got = {"score": score, "z_score_volume": z_vol, "z_score_prob": z_prob}

    async def score_prediction_anomaly(self, **_):
        return dict(self.got)

    def record_hawkes_event(self, kind):
        return None

    def get_hawkes_intensity(self, *_):
        return 1.0

    async def check_watchlist(self, *_):
        return False


def _event(scorer, outcome="No", price=0.999, notional=7.0, choice="December 31", before=None, volume=300_000.0):
    redis = _Redis()
    if before is not None:
        redis.raw.kv["sentinel:prediction:last_price:yemen:a1"] = str(before)
    payload = {"asset_label": f"yemen | {QUESTION} | {outcome}", "asset_id": "a1", "notional_usd": notional, "size_shares": notional / price,
               "price": price, "total_volume": volume, "outcome_names": ["Yes", "No"], "is_binary": True, "choice_name": choice,
               "choice_space": ["December 31", "January 31"], "is_multi_choice": True, "event_slug": "yemen-by"}
    raw = SimpleNamespace(source="polymarket", event_id="e1", trace_id="t1", occurred_at=None, raw_payload=payload)
    return asyncio.run(prediction.PredictionEnricher(scorer, redis, None).enrich(raw))


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in (switches.BET_HEADLINES_NAME_SIDE, switches.BIG_BETS_NEED_MONEY):
        monkeypatch.delenv(name, raising=False)


def test_a_no_at_99_9_percent_read_as_certain_and_says_no_with_the_switch(monkeypatch):
    assert "December 31 at 100%" in _event(_Scorer(0.1)).headline, "the fault as it was seen"
    monkeypatch.setenv(switches.BET_HEADLINES_NAME_SIDE, "1")
    got = _event(_Scorer(0.1))
    assert "NO on December 31 at >99%" in got.headline
    assert "December 31 at 40%" in _event(_Scorer(0.1), outcome="Yes", price=0.4).headline
    assert "NO on" not in _event(_Scorer(0.1), outcome="Yes", price=0.4).headline


def test_a_dearer_no_is_a_choice_that_got_less_likely(monkeypatch):
    assert "Odds of December 31 jumped 20.0 points" in _event(_Scorer(0.7, z_prob=3.0), price=0.8, before=0.6).headline
    monkeypatch.setenv(switches.BET_HEADLINES_NAME_SIDE, "1")
    assert "Odds of December 31 fell 20.0 points" in _event(_Scorer(0.7, z_prob=3.0), price=0.8, before=0.6).headline
    assert "Odds of December 31 jumped" in _event(_Scorer(0.7, z_prob=3.0), outcome="Yes", price=0.8, before=0.6).headline


def test_seven_dollars_is_not_a_big_bet_with_the_switch(monkeypatch):
    now = _event(_Scorer(0.85, z_vol=4.0))
    assert "Big bet" in now.headline and "whale_bet" in now.tags, "the fault as it was seen"
    monkeypatch.setenv(switches.BIG_BETS_NEED_MONEY, "1")
    small = _event(_Scorer(0.85, z_vol=4.0))
    assert "Betting odds" in small.headline and not {"whale_bet", "volume_spike", "probability_spike"} & set(small.tags)
    assert small.anomaly_score < 0.20, "under the lowest bar of any rule a bet sets off"
    large = _event(_Scorer(0.85, z_vol=4.0), notional=1_000.0)
    assert "Big bet" in large.headline and large.anomaly_score == now.anomaly_score


def test_a_small_bet_still_reports_a_real_move_in_a_well_traded_market_only(monkeypatch):
    monkeypatch.setenv(switches.BIG_BETS_NEED_MONEY, "1")
    moved = _event(_Scorer(0.85, z_vol=4.0, z_prob=3.0), price=0.8, before=0.6)
    assert "probability_spike" in moved.tags and "Big bet" not in moved.headline and moved.anomaly_score >= 0.5
    thin = _event(_Scorer(0.85, z_vol=4.0, z_prob=3.0), price=0.8, before=0.6, volume=900.0)
    assert "odds_update" in thin.tags and thin.anomaly_score < 0.20


def test_a_quiet_kalshi_market_is_under_the_bar_too(monkeypatch):
    assert prediction.kalshi_floor(34.0, 0.0, 0.89, 3.0, 0.0)[0] == 0.3
    monkeypatch.setenv(switches.BIG_BETS_NEED_MONEY, "1")
    assert prediction.kalshi_floor(34.0, 0.0, 0.89, 3.0, 0.0)[0] == bw.SMALL_BET_SCORE


def test_words():
    assert [bw.odds(p) for p in (1.0, 0.999, 0.994, 0.5, 0.001, 0.0)] == ["100%", ">99%", "99%", "50%", "<1%", "0%"]
    assert bw.bet_on("Newsom", "Newsom") == "Newsom" and bw.bet_on(None, "No") == "No" and bw.bet_on("Newsom", "UNKNOWN OUTCOME") == "Newsom"
    assert bw.bet_on("Lakers v Heat", "Under") == "Under on Lakers v Heat"
    assert bw.choice_shift(None, "No", 0.1) == 0.1
