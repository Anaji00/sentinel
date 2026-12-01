"""The buy-side study (1 Dec 2026): its groups, forward returns, mix sizes and market fit."""
import numpy as np
import pytest

from scripts import research_buy_side as study
from scripts import research_phase4_replay as replay


def test_groups_follow_b1s_cuts():
    d = replay.synthetic()
    groups = study.groups_at(d.section(300))
    assert len(groups["B1 buys (90-99)"]) == len(groups["ranks 90-95"]) + len(groups["ranks 95-99"])
    assert not set(groups["B1 buys (90-99)"]) & set(groups["B1 shorts"]) and len(groups["ranks 99-100"]) >= 1


def test_forward_returns_and_a_planted_edge_is_found_at_its_horizon():
    close = np.array([[1.0, 2.0], [1.1, np.nan], [1.21, 2.0]])
    assert study.forward(close, 0, 2)[0] == pytest.approx(0.21) and np.isnan(study.forward(close, 0, 1)[1])
    d = replay.synthetic(T=700)
    ret = np.nan_to_num(d.ret.copy())
    rank = np.argsort(np.argsort(d.section(300).score)) / (ret.shape[1] - 1)
    ret[:, rank >= 0.9] += 0.002                                    # the synthetic scores barely move, so the top names keep an edge
    found = study.holding_periods(d, 100 * np.cumprod(1 + ret, axis=0))
    top, bottom = found["B1 buys (90-99)"]["21"], found["B1 shorts"]["21"]
    assert top["excess_bps"] > 150 and top["supported"] and bottom["excess_bps"] < top["excess_bps"]


def test_each_mix_holds_its_sizes_and_the_market_fit_recovers_a_known_beta():
    d = replay.synthetic()
    for longs, shorts in study.MIXES.values():
        book = study.mix_book(d, 300, longs, shorts)
        assert book[book > 0].sum() == pytest.approx(longs) and -book[book < 0].sum() == pytest.approx(shorts)
    market = np.random.default_rng(1).normal(0, 0.01, 2000)
    fit = study.market_fit(0.0004 + 1.5 * market + np.random.default_rng(2).normal(0, 0.0002, 2000), market)      # little noise: the planted figures must come back
    assert fit["beta"] == pytest.approx(1.5, abs=0.02) and fit["alpha_pct"] == pytest.approx(0.0004 * 252 * 100, abs=2.0) and fit["alpha_t"] > 3


def test_the_study_runs_end_to_end_and_reproduces_b1(capsys):
    out = {"holding": study.holding_periods(replay.synthetic(), 100 * np.cumprod(1 + np.nan_to_num(replay.synthetic().ret), axis=0)),
           "mixes": study.mixes(replay.synthetic(), [0, 5])}
    assert set(out["mixes"]) == set(study.MIXES) | {"SPY"} and "| M4 | 100% / 0% |" in study.markdown(out)
    assert out["mixes"]["M4"]["beta"] > out["mixes"]["M0"]["beta"] + 0.5
