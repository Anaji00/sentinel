"""Phase 4: vol-surface measures, BOCPD, rank neutralisation, interaction terms, Exp3 weights."""
import math
from datetime import date

import numpy as np
import pytest

from shared.utils import equity_regime as er
from shared.utils import option_chain as oc
from shared.utils import option_iv as oiv
from shared.utils import regime_alpha as ra


def test_risk_reversal_butterfly_vrp():
    assert oiv.risk_reversal_25d(0.28, 0.34) == pytest.approx(-0.06)
    assert oiv.risk_reversal_25d(None, 0.3) is None
    assert oiv.butterfly_25d(0.28, 0.34, 0.27) == pytest.approx(0.04)
    assert oiv.butterfly_25d(0.28, 0.34, None) is None
    assert oiv.variance_risk_premium(0.30, 0.20) == pytest.approx(0.05)
    assert oiv.variance_risk_premium(0.30, None) is None
    assert oiv.variance_risk_premium(0.0, 0.2) is None


def test_charm_matches_a_finite_difference():
    s, k, t, sig = 100.0, 105.0, 0.2, 0.3
    d = lambda tt: oiv.bs_delta("C", s, k, tt, 0.0, sig)
    per_day_fd = d(t - 1 / 365.0) - d(t)
    assert oiv.charm_per_day(s, k, t, sig) == pytest.approx(per_day_fd, rel=0.05)
    assert oiv.charm_per_day(s, k, 0.0, sig) is None


def test_daily_chain_fallback_finds_wings():
    day, spot = date(2026, 11, 2), 100.0
    exp = date(2026, 12, 4)
    t = (exp - day).days / 365.0
    rows = []
    for k in range(70, 135, 5):
        for right in ("C", "P"):
            sigma = 0.25 + (0.0025 * (100 - k) if k < 100 else 0.0005 * (k - 100))     # a skew
            rows.append((exp, float(k), right, oiv.bs_price(right, spot, k, t, 0.045, sigma), 10.0))
    w = oiv.daily_chain_wings(day, spot, rows)
    assert w is not None and w["risk_reversal_25d"] < 0 and w["butterfly_25d"] is not None
    assert oiv.daily_chain_wings(day, spot, []) is None


def test_chain_summary_carries_the_new_fields_without_breaking_the_old():
    opts = []
    for k in range(80, 125, 5):
        for right in ("C", "P"):
            opts.append({"option": f"AAA261218{right}{int(k*1000):08d}", "iv": 0.3, "delta": 0.5 if right == "C" else -0.5,
                         "gamma": 0.02, "open_interest": 100, "volume": 10})
    s = oc.summarize({"data": {"options": opts, "current_price": 100.0, "iv30": 30.0}}, date(2026, 11, 20), rv20=0.2)
    for key in ("net_gex", "gamma_flip", "skew_25d", "risk_reversal_25d", "butterfly_25d", "net_charm", "vrp"):
        assert key in s
    assert s["vrp"] == pytest.approx(0.3 ** 2 - 0.2 ** 2, abs=1e-4)
    assert oc.summarize({"data": {"options": opts, "current_price": 100.0}}, date(2026, 11, 20))["vrp"] is None


def test_bocpd_flags_a_fresh_break_and_not_a_calm_series():
    rng = np.random.default_rng(0)
    calm = rng.normal(0, 0.005, 200)
    assert er.changepoint_probability(calm) < 0.2
    broke = np.concatenate([calm, rng.normal(-0.03, 0.02, 3)])
    assert er.changepoint_probability(broke) > 0.65
    assert er.changepoint_probability(calm[:10]) is None
    assert er.changepoint_probability(np.zeros(100)) is None


def test_halflife_halves_only_on_evidence():
    assert er.covariance_halflife_multiplier(0.9) == 0.5
    assert er.covariance_halflife_multiplier(0.65) == 1.0
    assert er.covariance_halflife_multiplier(None) == 1.0


def test_rank_neutralize_within_groups():
    vals = {"A": 1.0, "B": 2.0, "C": 3.0, "D": 4.0, "X": 100.0, "Y": 101.0, "Z": None}
    groups = {"A": "g1", "B": "g1", "C": "g1", "D": "g1", "X": "g2", "Y": "g2", "Z": "g1"}
    out = ra.rank_neutralize(vals, groups)
    assert out["A"] == pytest.approx(-0.75) and out["D"] == pytest.approx(0.75)
    assert "X" not in out and "Y" not in out and "Z" not in out        # a group of two is not a cross-section
    tied = ra.rank_neutralize({"a": 1, "b": 1, "c": 1, "d": 1}, {k: "g" for k in "abcd"})
    assert set(round(v, 6) for v in tied.values()) == {0.0}
    assert sum(out.values()) == pytest.approx(0.0)


def test_dislocation_term():
    f = ra.unexplained_liquidity_dislocation
    assert f(-2.0, False, 1e6, False) == pytest.approx(2.0 * 1.5)       # fade a drop, both boosts
    assert f(-2.0, False, -1e6, True) == pytest.approx(2.0)            # no boost short gamma, in blackout
    assert f(-2.0, True, 1e6, False) == 0.0                            # explained by a catalyst
    assert f(-0.4, False, 1e6, False) == 0.0                           # not a dislocation
    assert f(None, False, 1.0, False) is None and f(-2.0, None, 1.0, False) is None
    assert f(-2.0, False, None, None) == pytest.approx(2.0)            # unknown state adds nothing


def test_drift_term():
    f = ra.confirmed_catalyst_drift
    assert f(True, 0.02, 0.04, None, -5.0) == pytest.approx(0.03 * 1.25)
    assert f(True, 0.02, None, None, 5.0) == pytest.approx(0.02)
    assert f(False, 0.02, 0.04, None, -5.0) == 0.0
    assert f(True, None, None, None, -5.0) is None and f(None, 0.02, None, None, 1.0) is None


def test_insider_and_supply_terms():
    assert ra.insider_contrarian_confirmation(0.8, -2.0) == pytest.approx(1.6)      # buying into a fall: long
    assert ra.insider_contrarian_confirmation(-0.5, 2.0) == pytest.approx(-1.0)     # selling into a rise: short
    assert ra.insider_contrarian_confirmation(0.8, 2.0) == 0.0
    assert ra.insider_contrarian_confirmation(None, 2.0) is None
    assert ra.supply_chain_lag_impulse(0.025) == pytest.approx(0.5)
    assert ra.supply_chain_lag_impulse(-1.0) == -1.0 and ra.supply_chain_lag_impulse(None) is None


# The Exp3 update was replaced on 27 Nov 2026 (sleeping experts with cash): it divided every observed reward by its probability although
# nothing was sampled, so a family that lost on every trade rose to the cap. The bounds checks below are the earlier test's, kept; the two
# cases after it are the probe that showed the defect.
def test_strategy_weights_are_bounded_and_move_toward_the_winner():
    w = ra.StrategyWeights()
    for _ in range(300):
        p = w.update({"catalyst_drift": 0.02, "liquidity_dislocation": -0.02, "insider_contrarian": None,
                      "supply_chain_lag": 0.0})
        assert sum(p.values()) == pytest.approx(1.0)
        assert all(w.floor - 1e-9 <= v <= w.cap + 1e-9 for v in p.values())
    assert p["catalyst_drift"] > p["liquidity_dislocation"]
    assert p["liquidity_dislocation"] >= w.floor - 1e-9                # never switched off
    assert all(math.isfinite(v) for v in w.weights.values())
    with pytest.raises(ValueError):
        ra.StrategyWeights(floor=0.3)


def test_a_family_that_loses_while_trading_alone_loses_weight():
    w = ra.StrategyWeights()
    for _ in range(200):
        p = w.update({"liquidity_dislocation": -0.002})
    assert p["liquidity_dislocation"] < 0.2 < p["cash"]
    assert p["liquidity_dislocation"] < p["catalyst_drift"]


def test_a_loser_ends_below_families_that_never_traded_and_a_shock_forgets():
    w = ra.StrategyWeights()
    for _ in range(200):
        p = w.update({"liquidity_dislocation": 0.005, "catalyst_drift": -0.005})
    assert p["catalyst_drift"] < p["insider_contrarian"] < p["liquidity_dislocation"]
    shocked = w.shock()
    assert shocked["liquidity_dislocation"] < p["liquidity_dislocation"] and shocked["catalyst_drift"] > p["catalyst_drift"]
    before = w.probabilities()
    idle = w.update({})                                                 # nobody traded: only the small share applies
    assert idle["liquidity_dislocation"] == pytest.approx(before["liquidity_dislocation"], abs=0.005)
