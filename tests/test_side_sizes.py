"""Separate buy and short sizes (owner, 1 Dec 2026: 100% long, 40% short): the settings, the trimming rule at a ratio, and live-to-replay parity."""
import pytest

from services.agents import auto_trader as tr
from shared.utils import auto_trade as at
from shared.utils import exposure_lens as el
from shared.utils.order_replay import plan_day
from tests.test_order_replay import _case, _live_plans

PX = {t: 10.0 for t in ("L1", "L2", "S1", "S2")}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in ("AUTO_TRADE_LEG_FRACTION", "AUTO_TRADE_LONG_FRACTION", "AUTO_TRADE_SHORT_FRACTION"):
        monkeypatch.delenv(name, raising=False)


def test_unset_sides_are_the_equal_leg_and_set_sides_are_used(monkeypatch):
    assert tr.side_fractions() == (0.5, 0.5)
    monkeypatch.setenv("AUTO_TRADE_LEG_FRACTION", "0.3")
    assert tr.side_fractions() == (0.3, 0.3)
    monkeypatch.setenv("AUTO_TRADE_LONG_FRACTION", "1.0")
    monkeypatch.setenv("AUTO_TRADE_SHORT_FRACTION", "0.4")
    assert tr.side_fractions() == (1.0, 0.4)


@pytest.mark.parametrize("bad", ["abc", "0", "-0.4", "1.5", "nan", "40%"])
@pytest.mark.parametrize("name", ["AUTO_TRADE_LONG_FRACTION", "AUTO_TRADE_SHORT_FRACTION"])
def test_one_unusable_side_puts_both_back_to_equal(monkeypatch, name, bad):
    monkeypatch.setenv("AUTO_TRADE_LONG_FRACTION", "1.0")
    monkeypatch.setenv("AUTO_TRADE_SHORT_FRACTION", "0.4")
    monkeypatch.setenv(name, bad)
    assert tr.side_fractions() == (0.5, 0.5)


def test_weights_come_to_100_long_and_40_short():
    w = at.target_weights(["L1", "L2"], ["S1", "S2"], 1.0, short_tilt=0.4 / 1.0)
    assert w == pytest.approx({"L1": 0.5, "L2": 0.5, "S1": -0.2, "S2": -0.2})


def _balance(target, ratio, unshortable=(), **kw):
    return at.balance_legs(target, {}, set(), PX, set(unshortable), {}, 0.01, short_per_long=ratio, **kw)


def test_a_book_already_at_the_ratio_is_not_cut():
    target = {"L1": 500.0, "L2": 500.0, "S1": -200.0, "S2": -200.0}
    out, report = _balance(target, 0.4)
    assert out == target and report["cut_fraction"] == 0.0 and report["cut_side"] is None


def test_the_equal_ratio_would_have_cut_the_buys_back_to_the_shorts():
    out, report = _balance({"L1": 500.0, "L2": 500.0, "S1": -200.0, "S2": -200.0}, 1.0, max_cut=1.0)
    assert report["cut_side"] == "long" and sum(q for q in out.values() if q > 0) == pytest.approx(400.0)


def test_missing_shorts_cut_the_buys_in_proportion():
    out, report = _balance({"L1": 500.0, "L2": 500.0, "S1": -200.0, "S2": -200.0}, 0.4, unshortable={"S2"}, max_cut=1.0)
    longs, shorts = sum(q for q in out.values() if q > 0), -sum(q for q in out.values() if q < 0)
    assert report["cut_side"] == "long" and shorts == pytest.approx(200.0) and shorts / longs == pytest.approx(0.4)


def test_missing_buys_cut_the_shorts_in_proportion():
    out, report = _balance({"L1": 500.0, "S1": -200.0, "S2": -200.0}, 0.4, max_cut=1.0)
    longs, shorts = sum(q for q in out.values() if q > 0), -sum(q for q in out.values() if q < 0)
    assert report["cut_side"] == "short" and longs == pytest.approx(500.0) and shorts == pytest.approx(200.0)


def test_the_cut_limit_still_holds_at_a_ratio():
    out, report = _balance({"L1": 500.0, "L2": 500.0}, 0.4)
    assert report["capped"] and sum(out.values()) == pytest.approx(1000.0 * (1 - at.MAX_BALANCE_CUT))


def test_the_exposure_lens_sees_both_sizes():
    w = el.book_weights(["A", "B"], ["C"], 1.0, 0.4)
    assert sum(w.values()) == pytest.approx(0.6) and w["C"] == pytest.approx(-0.4)


@pytest.mark.parametrize("seed", range(40))
def test_the_replay_matches_the_live_trader_at_100_40(seed, monkeypatch):
    monkeypatch.setenv("AUTO_TRADE_LONG_FRACTION", "1.0")
    monkeypatch.setenv("AUTO_TRADE_SHORT_FRACTION", "0.4")
    c = _case(seed)
    live = _live_plans(c, monkeypatch)
    replay = plan_day(book=c["book"], allowed=c["allowed"], positions=c["positions"], managed=c["managed"],
                      portfolio_value=c["portfolio_value"], closes=c["closes"], vetoes=c["vetoes"], veto_scale=tr.veto_scale(),
                      leg=1.0, short_leg=0.4, max_name=0.03, capital_cap=c["capital_cap"], unshortable=c["unshortable"],
                      adv_usd=c["adv_usd"], participation=0.01, kept=c["kept"])
    assert replay.plans == live
