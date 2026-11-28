"""The pure pieces of CP-1, EB-1 and HL-1, and each runner on synthetic data (no database)."""
from __future__ import annotations

import importlib.util
import math
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from shared.utils import research_core as rc  # noqa: E402


def _load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_qlike_is_zero_only_for_a_right_forecast():
    assert rc.qlike(2.0, 2.0) == 0.0 and rc.qlike(2.0, 1.0) > 0 and rc.qlike(1.0, 2.0) > 0
    with pytest.raises(ValueError):
        rc.qlike(0.0, 1.0)


def test_baskets_are_dollar_neutral_and_repeatable():
    W = rc.random_baskets(100, 5, 40, 7)
    assert np.allclose(W.sum(axis=1), 0) and np.allclose(np.abs(W).sum(axis=1), 1.0)
    assert np.array_equal(W, rc.random_baskets(100, 5, 40, 7))
    with pytest.raises(ValueError):
        rc.random_baskets(10, 1, 6, 1)


def test_the_block_bootstrap_separates_a_real_gain_from_noise():
    rng = np.random.default_rng(1)
    assert rc.block_bootstrap_p(rng.normal(0.5, 1, 120)) < 0.01
    assert rc.block_bootstrap_p(rng.normal(0.0, 1, 120)) > 0.05
    with pytest.raises(ValueError):
        rc.block_bootstrap_p([1.0] * 5)


def test_domains_and_the_volatility_regime():
    assert rc.domain_of("8k_dilution") == "supply_distress" and rc.domain_of("insider_cluster_buy") == "insider"
    assert rc.domain_of("earnings_reaction_up") == "earnings" and rc.domain_of("mystery") == "other:mystery"
    rng = np.random.default_rng(2)
    calm = 100 * np.exp(np.cumsum(rng.normal(0, 0.01, 274)))
    wild = calm.copy()
    wild[-21:] = wild[-22] * np.exp(np.cumsum(rng.normal(0, 0.05, 21)))
    assert rc.vol_regime(wild) == "stressed" and rc.vol_regime(calm[:100]) is None


def test_the_half_life_fit_recovers_a_known_curve_and_refuses_a_line():
    u = [1, 2, 3, 5, 10, 15, 20]
    curve = [0.02 * (1 - 2 ** (-x / 4.0)) for x in u]
    fit = rc.fit_half_life(u, curve, [1e-8] * 7)
    assert fit["half_life"] == pytest.approx(4.0, rel=0.02) and fit["a_inf"] == pytest.approx(0.02, rel=0.02)
    assert rc.reportable_half_life(fit, 150, 0.001) == fit["half_life"]
    assert rc.reportable_half_life(fit, 50, 0.001) is None and rc.reportable_half_life(fit, 150, -0.001) is None
    line = rc.fit_half_life(u, [0.001 * x for x in u], [1e-8] * 7)
    assert rc.reportable_half_life(line, 150, 0.001) is None
    assert rc.fit_half_life(u, curve, [0.0] * 7) is None


def test_the_eb_verdict_needs_every_comparison():
    good = [{"T": {"log": 2, "wse": 1}, "R": {"log": 1, "wse": 2}, "H": {"log": 1, "wse": 2}, "P": {"log": 1, "wse": 2}}] * 8
    assert rc.eb_verdict(good, [0.9] * 8)["pass"] is True
    assert rc.eb_verdict(good, [0.7] * 8)["pass"] is False
    assert rc.eb_verdict(good[:7], [0.9] * 7)["pass"] is False
    tied = [{**c, "P": {"log": 2, "wse": 1}} for c in good]
    assert rc.eb_verdict(tied, [0.9] * 8)["pass"] is False


def test_the_eb1_walk_forward_runs_on_eight_calendars():
    # Every cell here has plenty of data and the same truth, so the tree and the raw mean should be nearly the same: this checks the
    # walk-forward's plumbing and calibration, not that shrinkage wins (that is what the registered run on real cells is for).
    eb = _load("run_eb1_halflife")
    rng = np.random.default_rng(3)
    start, rows = date(2020, 1, 6), []
    cells = [("insider", f, b, g) for f in ("insider_a", "insider_b") for b in ("large", "mid") for g in ("calm", "stressed")]
    for k in range(0, 1300, 3):
        day = start + timedelta(days=k)
        for key in cells:
            if rng.random() < 0.25:
                rows.append(("5d", key, day, 0.01 + rng.normal(0, 0.05)))
    out = eb.eb1(rows, {"5d": 5})["5d"]
    assert out["calendars"] == 8 and 0.75 < out["coverage"] <= 1.0
    mean = lambda m: sum(c[m]["wse"] for c in out["per_calendar"]) / 8
    assert mean("T") == pytest.approx(mean("R"), rel=0.02)


def test_cp1_runs_end_to_end_on_a_synthetic_panel():
    cp = _load("run_cp1")
    rng = np.random.default_rng(4)
    T, n = 900, 460
    days = [date(2020, 1, 1) + timedelta(days=int(i * 1.45)) for i in range(T)]
    market = rng.normal(0, 0.01, T)
    ret = market[:, None] * rng.uniform(0.5, 1.5, n)[None, :] + rng.normal(0, 0.015, (T, n))
    close = 100 * np.exp(np.cumsum(ret, axis=0))
    names = ["SPY"] + [f"N{i}" for i in range(n - 1)]
    volume = np.full_like(close, 1e6)
    smoke = cp.run(days, names, close, volume, True)
    assert smoke["months"] > 6 and "passed" not in smoke
    full = cp.run(days, names, close, volume, False)
    assert full["units"] >= 12 and math.isfinite(full["mean_loss_A"]) and math.isfinite(full["mean_loss_B"])
    assert full["passed"] in (True, False) and 0.0 <= full["p"] <= 1.0
