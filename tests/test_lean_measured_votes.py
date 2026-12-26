"""LEAN_MEASURED_VOTES: the stock lean without the votes that matched nothing in the platform's own prices. Off until the owner approves (26 Dec 2026)."""
from datetime import date, datetime, timedelta, timezone

import pytest

from services.api_gateway import lean_log
from shared.utils import lean_record as lr
from shared.utils import stock_signals as ss
from shared.utils import switches

INPUTS = {
    "insider_clusters": [{"side": "buy", "distinct_insiders": 4}],
    "squeeze": {"squeeze_score": 90.0},
    "options_skew": {"regime": "none"},
}


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in lr.SWITCH_VERSIONS:
        monkeypatch.delenv(name, raising=False)


def _trend(regime):
    return {"regime": regime, "ret_5d_pct": 9.0, "volume_zscore": 3.0, "efficiency_ratio": 0.7}


@pytest.mark.parametrize("regime", ["breakout_accumulation", "uptrend_steady", "distribution_breakdown", "downtrend_steady"])
def test_votes_that_matched_nothing_do_not_lean(regime):
    today = ss.synthesize_stock_conviction("KO", trend=_trend(regime), **INPUTS)
    measured = ss.synthesize_stock_conviction("KO", trend=_trend(regime), measured_votes=True, **INPUTS)
    assert today["active_signal_count"] == 3
    assert (measured["conviction_score"], measured["direction"], measured["drivers"]) == (0.0, "neutral", [])
    assert measured["veto_gates"] == today["veto_gates"] == ["short_veto_squeeze"]      # the warning stays, only its vote goes


def test_an_overextended_stock_leans_negative_alone():
    today = ss.synthesize_stock_conviction("KO", trend=_trend("parabolic_exhaustion"))
    measured = ss.synthesize_stock_conviction("KO", trend=_trend("parabolic_exhaustion"), measured_votes=True)
    assert (today["conviction_score"], today["direction"]) == (-8.0, "neutral")
    assert (measured["conviction_score"], measured["direction"]) == (ss.OVEREXTENDED_VOTE, "bearish")


def test_votes_nobody_has_measured_stay():
    args = {"corporate_profile": {"pressure_score": 70.0}, "physical_beta": {"disruption_score": 60.0}, "consensus_prob": 0.3}
    assert ss.synthesize_stock_conviction("KO", measured_votes=True, **args) == ss.synthesize_stock_conviction("KO", **args)


def test_each_set_of_votes_keeps_its_own_version_whichever_is_shown(monkeypatch):
    shown, trial = lr.version_now(), lr.version_on_trial()
    assert (shown, trial) == (lr.LEAN_VERSION, lr.LEAN_VERSION + 400)
    monkeypatch.setenv(switches.LEAN_MEASURED_VOTES, "1")
    assert (lr.version_now(), lr.version_on_trial()) == (trial, shown)
    versions = set()
    for hazards in "01":
        for straits in "01":
            monkeypatch.setenv(switches.HAZARDS_NEED_ASSETS, hazards)
            monkeypatch.setenv(switches.STRAITS_NEED_TIES, straits)
            versions |= {lr.version_now(), lr.version_on_trial()}
    assert len(versions) == 8


def _rows(n_days, gain, differ=10):
    """`differ` stocks a day that only today's votes call positive and that earn `gain` more than the rest."""
    for i in range(n_days):
        for k in range(60):
            odd = k < differ
            yield {"entry_day": date(2027, 1, 4) + timedelta(days=i), "hand_set": "bullish" if odd else "neutral", "measured": "neutral",
                   "excess": (gain + 0.002 * (1 if i % 2 else -1)) if odd else 0.0}


def test_the_comparison_reads_only_where_the_two_disagree_and_only_on_the_set_days():
    assert lr.compare(_rows(249, -0.02)) == {"status": "collecting", "days": 249, "days_needed": 250, "sessions_held": 5}
    better = lr.compare(_rows(250, -0.02))                      # what the hand-set votes liked fell behind
    assert (better["status"], better["read_at_days"]) == ("measured_better", 250) and better["mean_pct"] > 0
    assert lr.compare(_rows(59, 0.02))["status"] == "collecting"
    worse = lr.compare(_rows(60, 0.02))
    assert (worse["status"], worse["read_at_days"]) == ("measured_worse", 60)
    assert lr.compare(list(_rows(60, 0.02)) + [r for r in _rows(300, -0.5) if r["entry_day"] >= date(2027, 1, 4) + timedelta(days=60)]) == worse | {"days": 250}
    assert lr.compare(_rows(250, 0.0))["status"] == "no_difference"
    assert lr.compare(_rows(250, -0.02, differ=0))["days"] == 0


@pytest.mark.anyio
async def test_both_leans_of_one_page_are_stored_and_an_old_cached_page_still_counts(monkeypatch):
    stored = []

    class Db:
        async def query(self, sql, *args):
            return [{"ticker": "NVDA"}, {"ticker": "MSFT"}] if sql == lean_log._NAMES_SQL else []

        async def execute(self, sql, *args):
            stored.append(args[1:5])

    async def page(ticker, db, redis, _user):
        out = {"trend_regime": {"regime": "uptrend_steady"}, "conviction": {"conviction_score": 20.0, "direction": "bullish", "drivers": ["x"]}}
        return out if ticker == "MSFT" else {**out, "lean_on_trial": {"conviction_score": 0.0, "direction": "neutral", "drivers": []}}

    monkeypatch.setattr(lean_log, "get_stock_signals", page)
    monkeypatch.setattr(lean_log, "PAUSE_SEC", 0)
    out = await lean_log.record_once(Db(), None, datetime.now(timezone.utc).date())
    assert out == {"stored": 2, "failed": 0}
    assert stored == [("NVDA", lr.version_on_trial(), 0.0, "neutral"), ("NVDA", lr.version_now(), 20.0, "bullish"), ("MSFT", lr.version_now(), 20.0, "bullish")]
