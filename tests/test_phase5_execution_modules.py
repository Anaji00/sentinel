"""Phase 5 modules: record-only, pure. None of them is called by the live trader."""
import math

import numpy as np
import pytest

from shared.utils import champion_gate as cg
from shared.utils import execution_guards as eg
from shared.utils import joint_sizing as js
from shared.utils import trading_costs as tc


# -- shortfall gate ----------------------------------------------------------------------------------------------------


def test_shortfall_cost_formula():
    # 4 bps spread, sigma 2%, trade 1% of ADV: 0.5*4 + 1.0*0.02*sqrt(0.01)*1e4 = 2 + 20
    assert tc.shortfall_cost_bps(4.0, 0.02, 1e5, 1e7) == pytest.approx(22.0)
    # informed flow adds: 0.5 * (0.9 - 0.5) * 0.02 * 1e4 = 40 bps more
    assert tc.shortfall_cost_bps(4.0, 0.02, 1e5, 1e7, vpin=0.9) == pytest.approx(62.0)
    assert tc.shortfall_cost_bps(4.0, 0.02, 1e5, 1e7, vpin=0.3) == pytest.approx(22.0)
    assert tc.shortfall_cost_bps(None, 0.02, 1e5, 1e7) is None
    assert tc.shortfall_cost_bps(4.0, 0.02, 1e5, 0.0) is None


def test_shortfall_gate_vetoes_thin_edges_and_unknowns():
    assert tc.shortfall_gate(40.0, 22.0)[0] is True            # 1.82 >= 1.5
    assert tc.shortfall_gate(30.0, 22.0)[0] is False           # 1.36
    assert tc.shortfall_gate(None, 22.0)[0] is False and tc.shortfall_gate(40.0, None)[0] is False


# -- execution guards --------------------------------------------------------------------------------------------------


def test_crumbling_quote_needs_skew_and_corroboration():
    assert eg.crumbling_quote(1, -0.8, -2.0, None) is True        # a buy resting while the book leans down and sellers flow
    assert eg.crumbling_quote(1, -0.8, None, 0.8) is True         # toxic flow instead
    assert eg.crumbling_quote(1, -0.8, 0.5, 0.2) is False         # skew alone
    assert eg.crumbling_quote(1, 0.8, -2.0, 0.9) is False         # the book leans the right way
    assert eg.crumbling_quote(-1, 0.8, 2.0, None) is True         # mirror for a sell
    assert eg.crumbling_quote(1, None, -2.0, 0.9) is False
    assert eg.crumbling_quote(0, -0.8, -2.0, 0.9) is False


def test_slicing_is_exact_and_leaves_small_orders_alone():
    assert eg.slice_lots(100, 1_000_000) == [100]                  # 0.01% of five-minute volume
    assert eg.slice_lots(100, None) == [100]
    assert eg.slice_lots(0, 1000) == []
    for seed in range(50):
        lots = eg.slice_lots(5000, 100_000, seed=seed)           # 5% of volume
        assert sum(lots) == 5000 and len(lots) >= 2 and all(x >= 1 for x in lots)
    assert eg.slice_lots(5000, 100_000, seed=1) == eg.slice_lots(5000, 100_000, seed=1)
    assert len({tuple(eg.slice_lots(5000, 100_000, seed=s)) for s in range(20)}) > 10       # footprints differ


def test_slicing_tiny_quantity_stays_valid():
    for seed in range(30):
        lots = eg.slice_lots(3, 100, seed=seed)
        assert sum(lots) == 3 and all(x >= 1 for x in lots)


def test_exits():
    assert eg.time_decay_exit(elapsed=10.0, signal_half_life=5.0, progress=-0.001) is True      # 10 > 7.5, no progress
    assert eg.time_decay_exit(7.0, 5.0, -0.001) is False
    assert eg.time_decay_exit(10.0, 5.0, 0.004) is False                                       # it is working
    assert eg.time_decay_exit(10.0, None, -0.1) is False
    assert eg.thesis_flip_exit(1, -1) is True and eg.thesis_flip_exit(1, 1) is False
    assert eg.thesis_flip_exit(1, None) is False


def test_slippage_kill_switch():
    assert eg.slippage_kill([22, 25, 21, 30, 24], 10.0) is True
    assert eg.slippage_kill([22, 25, 21], 10.0) is False                                        # too few fills
    assert eg.slippage_kill([15, 14, 16, 15, 15], 10.0) is False                                # 1.5x, under 2x
    assert eg.slippage_kill([22] * 5, 0.0) is False


def test_passive_fill_haircut_is_off_by_default_and_changes_only_touches():
    assert eg.passive_exit_filled(100.0, 99.0, 100.01, 98.0, enabled=False) == 100.0       # old rule: a touch fills
    assert eg.passive_exit_filled(100.0, 99.0, 99.99, 98.0, enabled=False) is None
    assert eg.passive_exit_filled(100.0, 99.0, 100.01, 98.0, enabled=True) is None        # a bare touch does not fill
    f = eg.passive_exit_filled(100.0, 99.0, 101.0, 98.0, enabled=True)                    # traded through
    assert f == pytest.approx(100.0 * (1 - 2e-4))
    assert eg.passive_exit_filled(100.0, 101.0, 102.0, 100.5, enabled=False) == 101.0      # gap above: fills at the open


def test_backtester_default_behaviour_is_unchanged(monkeypatch):
    monkeypatch.delenv(eg.REPLAY_FLAG, raising=False)
    assert eg.replay_haircut_enabled() is False
    assert eg.passive_exit_filled(100.0, 99.0, 100.0, 98.0) == 100.0


# -- DSR and purged splits ---------------------------------------------------------------------------------------------


def test_deflated_sharpe_falls_with_more_trials():
    one = cg.deflated_sharpe_ratio(0.10, 250, 0.0, 3.0, 1, 0.0)
    many = cg.deflated_sharpe_ratio(0.10, 250, 0.0, 3.0, 100, 0.0004)
    assert one is not None and many is not None and one > many
    assert cg.deflated_sharpe_ratio(0.12, 250, 0.0, 3.0, 1, 0.0) > 0.95
    assert cg.deflated_sharpe_ratio(0.02, 250, 0.0, 3.0, 200, 0.0004) < 0.5
    assert cg.deflated_sharpe_ratio(0.1, 2, 0.0, 3.0, 1, 0.0) is None
    assert cg.expected_max_sharpe(1, 0.01) == 0.0
    assert cg.expected_max_sharpe(100, 0.0004) > cg.expected_max_sharpe(10, 0.0004) > 0


def test_promotion_requires_dsr_over_threshold():
    assert cg.promotion_allowed(0.96)[0] is True
    assert cg.promotion_allowed(0.95)[0] is False
    assert cg.promotion_allowed(None)[0] is False


def test_purged_walk_forward_leaks_nothing():
    splits = list(cg.purged_walk_forward(300, 5, horizon=5, embargo=2))
    assert len(splits) == 5
    for train, test in splits:
        assert max(train) < min(test) - 5 - 2 + 1                  # purged by horizon + embargo
        assert set(train).isdisjoint(test)
    assert list(cg.purged_walk_forward(5, 5, 1)) == []
    assert list(cg.purged_walk_forward(300, 5, 5, min_train=10_000)) == []


# -- joint sizing ------------------------------------------------------------------------------------------------------


def _panel(n=6, t=250, seed=0):
    rng = np.random.default_rng(seed)
    common = rng.normal(0, 0.01, (t, 1))
    vols = np.linspace(0.008, 0.03, n)
    return common + rng.normal(0, 1, (t, n)) * vols


def test_ledoit_wolf_shrinks_and_stays_psd():
    x = _panel(n=20, t=60)
    cov, k = js.ledoit_wolf(x)
    assert 0.0 <= k <= 1.0 and np.linalg.eigvalsh(cov).min() > 0
    assert js.ledoit_wolf(x[:10]) is None


def test_ewma_half_life_forgets_faster():
    rng = np.random.default_rng(1)
    calm = rng.normal(0, 0.005, (200, 2))
    hot = rng.normal(0, 0.03, (20, 2))
    x = np.vstack([calm, hot])
    slow = js.ewma_covariance(x, 60)[0, 0]
    fast = js.ewma_covariance(x, 30)[0, 0]                          # the halved half-life after a changepoint
    assert fast > slow
    assert js.ewma_covariance(x[:10], 30) is None and js.ewma_covariance(x, 0) is None


def test_black_litterman_moves_toward_views_only_where_given():
    cov = np.diag([0.04, 0.04])
    post = js.black_litterman(cov, np.zeros(2), np.array([0.10, 0.0]), np.array([0.01, math.inf]))
    assert 0.0 < post[0] < 0.10 and post[1] == pytest.approx(0.0, abs=1e-9)


def test_joint_weights_keep_b1_shape():
    x = _panel()
    names = [f"S{i}" for i in range(6)]
    longs, shorts = names[:3], names[3:]
    s = np.cov(x.T)
    cov = {a: {b: float(s[i, j]) for j, b in enumerate(names)} for i, a in enumerate(names)}
    mu = {n: 0.01 for n in names}
    w = js.joint_weights(longs, shorts, cov, mu)
    assert all(w[n] > 0 for n in longs) and all(w[n] < 0 for n in shorts)
    assert sum(w[n] for n in longs) == pytest.approx(0.5, abs=1e-6)
    assert -sum(w[n] for n in shorts) == pytest.approx(0.5, abs=1e-6)
    share = 0.5 / 3
    assert all(js.MIN_REL * share - 1e-9 <= abs(w[n]) <= js.MAX_REL * share + 1e-9 for n in names)
    assert abs(w["S0"]) > abs(w["S2"])                              # the calmer long gets more of the leg
    rel = js.relative_weights(w)
    assert sum(rel[n] for n in longs) == pytest.approx(3.0)
    assert js.joint_weights(longs, shorts, {"S0": {}}, mu) == {}      # holes are not guessed
    assert js.joint_weights(["A"], ["A"], cov, mu) == {}


def test_weight_deltas():
    d = js.weight_deltas({"A": 0.1, "B": -0.1}, {"A": 0.1, "C": 0.05})
    assert d == {"B": -0.1, "C": -0.05}
