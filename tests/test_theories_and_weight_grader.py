"""H1 and H2 (registered 5 Dec 2026) and the grader of the two within-leg weight records."""
from datetime import date, timedelta

import numpy as np
import pytest

from scripts import grade_weight_shadows as gw
from scripts import trial_quant_theories as th
from shared.utils import book_strategies as bs

DAYS = [date(2027, 1, 1) + timedelta(days=i) for i in range(80)]


def _section(n=300, seed=3):
    rng = np.random.default_rng(seed)
    score, beta = rng.normal(size=n), rng.uniform(0.5, 1.8, size=n)
    nan = np.full(n, np.nan)
    cs = bs.CrossSection(np.arange(n), score, np.ones(n, dtype=bool), np.full(n, -1), nan, nan, nan, nan, beta)
    return lambda t: cs


def test_the_simulator_reproduces_the_library_at_equal_sides():
    rng = np.random.default_rng(1)
    ret = rng.normal(0.0004, 0.02, size=(400, 300))
    section = _section()
    got = th.run(section, ret, 10, 8, 21, th.fixed(bs.LEG, bs.LEG))
    ref = bs.simulate(bs.S0, section, ret, ret.mean(axis=1), 10, 8, fee_bps=th.FEE_BPS)
    assert np.allclose(got["blocks"], ref.block_returns, atol=1e-10)
    assert th.run(section, ret, 10, 8, 42, th.fixed(1.0, 0.4))["turnover"] < th.run(section, ret, 10, 8, 21, th.fixed(1.0, 0.4))["turnover"]


def test_the_steady_beta_short_size_hits_the_target_inside_its_limits():
    assert th.steady_short(1.1, 1.2) == pytest.approx((1.1 - 0.6) / 1.2)
    assert th.steady_short(1.7, 1.0) == th.SHORT_MAX and th.steady_short(0.7, 1.2) == th.SHORT_MIN and th.steady_short(1.0, 0.0) == th.SHORT_MAX
    cs = _section()(0)
    long, short = th.steady(cs, bs.strategy_book(bs.S0, cs))
    assert long == 1.0 and th.SHORT_MIN <= short <= th.SHORT_MAX


def test_bars_need_every_condition():
    base = {o: {"sharpe": 0.4, "max_dd_pct": -30.0, "alpha_pct": 2.0} for o in th.OFFSETS}
    good = {o: {"sharpe": 0.5, "max_dd_pct": -26.0, "alpha_pct": 1.8} for o in th.OFFSETS}
    assert all(th.h1_bars(base, good, 0.01).values()) and not all(th.h1_bars(base, good, 0.2).values())
    assert all(th.h2_bars(base, good).values())
    worse = {o: {**good[o], "alpha_pct": 1.0} for o in th.OFFSETS}
    assert th.h2_bars(base, worse)["alpha_not_lower_0.5pt"] is False


def test_firings_count_each_limit_once():
    flat = np.zeros(252)
    crash = flat.copy()
    crash[10] = -0.25
    got = th.firings(crash, flat, 0.6)
    assert got["day"] == pytest.approx(10.0) and got["fall"] == pytest.approx(10.0)
    assert th.firings(flat, flat, 0.6) == {"day": 0.0, "fall": 0.0, "trail": 0.0}


def _records(n, shrink):
    rng = np.random.default_rng(7)
    closes = {t: {} for t in "AB"}
    px = {"A": 100.0, "B": 100.0}
    for d in DAYS:
        for t, sd in (("A", 0.01), ("B", 0.04)):
            px[t] *= 1 + rng.normal(0, sd)
            closes[t][d] = px[t]
    return {d: {"A": [0.5, 0.5 + shrink], "B": [0.5, 0.5 - shrink]} for d in DAYS[:n]}, DAYS, closes


def test_the_weight_grader_computes_nothing_early():
    got = gw.grade(*_records(59, 0.3))
    assert got["scored_sessions"] == 59 and "too early" in got["status"] and "volatility_ratio" not in got


def test_the_weight_grader_reads_the_registered_bar():
    calmer = gw.grade(*_records(65, 0.4))
    assert calmer["status"] == "registered reading" and calmer["volatility_ratio"] < 0.9 and calmer["bars"]["volatility_10pct_lower"] is True
    same = gw.grade(*_records(65, 0.0))
    assert same["volatility_ratio"] == pytest.approx(1.0) and same["met"] is False
