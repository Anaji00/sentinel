"""The record-only statistical pieces built 27 Nov 2026: four-level shrinkage, changepoint-weighted covariance and the model drift checks.
Nothing live calls them."""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from shared.utils import equity_regime as er  # noqa: E402
from shared.utils import hier_tree as ht  # noqa: E402
from shared.utils import joint_sizing as js  # noqa: E402
from shared.utils import model_drift as md  # noqa: E402


# ── four-level shrinkage ─────────────────────────────────────────────────────

def _dense_posterior(leaves, taus, wanted):
    """The same Gaussian model solved the long way: every node a variable, one covariance matrix. node = sum of the increments on its path."""
    nodes = sorted({k[:d] for k in set(leaves) | set(wanted) for d in range(1, 5)})

    def cov(a, b):
        shared = 0
        while shared < min(len(a), len(b)) and a[shared] == b[shared]:
            shared += 1
        return sum(taus[:shared])

    keys = sorted(leaves)
    y = np.array([leaves[k][0] for k in keys])
    S = np.array([[cov(a, b) + (leaves[a][1] if a == b else 0.0) for b in keys] for a in keys])
    out = {}
    for w in wanted:
        assert w in nodes
        c = np.array([cov(w, k) for k in keys])
        sol = np.linalg.solve(S, c)
        out[w] = (float(sol @ y), float(cov(w, w) - sol @ c))
    return out


def test_the_two_pass_posterior_equals_the_dense_gaussian_solution():
    leaves = {("supply", "dilution", "large", "calm"): (0.012, 0.0001), ("supply", "dilution", "large", "stress"): (-0.004, 0.0009),
              ("supply", "dilution", "mid", "calm"): (0.02, 0.0004), ("supply", "delist", "mid", "calm"): (0.03, 0.0016),
              ("earnings", "drift", "large", "calm"): (0.001, 0.0002)}
    taus = [0.0001, 0.00008, 0.00003, 0.00002]
    wanted = list(leaves) + [("supply", "dilution", "small", "calm"), ("earnings", "fade", "mid", "stress")]
    got = ht.smooth(leaves, taus, wanted)
    for key, (mean, var) in _dense_posterior(leaves, taus, wanted).items():
        assert got[key][0] == pytest.approx(mean, abs=1e-10), key
        assert got[key][1] == pytest.approx(var, abs=1e-10), key


def _cells(rng, means, n, sd=0.02):
    return {k: ht.Cell(list(rng.normal(m, sd, n[k] if isinstance(n, dict) else n)), list(range(n[k] if isinstance(n, dict) else n)))
            for k, m in means.items()}


def test_an_empty_cell_gets_its_parents_estimate_with_more_doubt_and_is_never_released():
    rng = np.random.default_rng(1)
    means = {("supply", "dilution", "large", r): 0.012 for r in ("calm", "stress")}
    means.update({("supply", "dilution", "mid", "calm"): 0.012, ("earnings", "drift", "large", "calm"): 0.0})
    empty = ("supply", "dilution", "small", "calm")
    posts, taus = ht.shrink_tree(_cells(rng, means, 80), wanted=[empty])
    by = {p.key: p for p in posts}
    assert len(taus) == 4 and all(t > 0 for t in taus)
    assert by[empty].n_sessions == 0 and by[empty].borrowed == 1.0 and by[empty].mean > 0.005
    assert by[empty].sd > by[("supply", "dilution", "large", "calm")].sd
    released = {p.key for p in ht.release_candidates(posts)}
    assert empty not in released and ("supply", "dilution", "large", "calm") in released


def test_a_thin_cell_is_pulled_toward_its_siblings_and_borrowed_strength_alone_releases_nothing():
    rng = np.random.default_rng(2)
    thin = ("supply", "dilution", "small", "calm")
    means = {("supply", "dilution", "large", "calm"): 0.015, ("supply", "dilution", "mid", "calm"): 0.015, thin: 0.015}
    cells = _cells(rng, means, {k: (3 if k == thin else 100) for k in means})
    posts, _ = ht.shrink_tree(cells)
    by = {p.key: p for p in posts}
    assert by[thin].borrowed > by[("supply", "dilution", "large", "calm")].borrowed
    assert abs(by[thin].mean - 0.015) < abs(by[thin].own_mean - 0.015) + 0.005
    assert thin not in {p.key for p in ht.release_candidates(posts)}, "its own effective sample is under the minimum"


def test_overlapping_sessions_count_for_less_and_gaps_break_the_chain():
    rng = np.random.default_rng(3)
    daily = np.convolve(rng.normal(0, 1, 204), np.ones(5) / 5, mode="valid")         # 200 values with 5-session overlap
    idx = list(range(len(daily)))
    assert ht.design_effect(list(daily), idx, 4) > 2.5
    assert ht.design_effect(list(daily), [10 * i for i in idx], 4) == 1.0              # no two within four sessions
    assert ht.design_effect(list(daily), idx, 0) == 1.0
    with pytest.raises(ValueError):
        ht.leaf_estimates({("a", "b", "c", "d"): ht.Cell([0.1, 0.2], [3, 3])}, 0)
    assert ht.shrink_tree({}) == ([], [])


# ── changepoint-weighted covariance ──────────────────────────────────────────

def test_the_run_length_posterior_moves_to_a_short_run_after_a_variance_break():
    rng = np.random.default_rng(4)
    calm = rng.normal(0, 0.007, 400)
    broke = np.concatenate([calm, rng.normal(0, 0.035, 12)])
    before, after = er.run_length_posterior(calm), er.run_length_posterior(broke)
    assert before.sum() == pytest.approx(1.0) and after.sum() == pytest.approx(1.0)
    assert before[:21].sum() < 0.5 < after[:21].sum()
    two = er.run_length_posterior(np.column_stack([broke, broke * 0.5]))
    assert two[:21].sum() > 0.5
    assert er.run_length_posterior(np.zeros(300)) is None and er.run_length_posterior(calm[:60]) is None


def test_truncation_weights_forget_before_the_break_but_keep_a_usable_sample():
    post = np.zeros(251)
    post[10] = 1.0                                       # the segment is the newest ten observations
    w, n_eff = js.truncation_weights(post, 126)
    assert len(w) == 126 and w.sum() == pytest.approx(1.0) and n_eff >= js.MIN_OBS
    assert w[-1] > w[-30] and w[-10] == pytest.approx(w[-1])
    stable = np.zeros(251)
    stable[250] = 1.0                                    # no change: everything belongs to the segment
    flat, flat_n = js.truncation_weights(stable, 126)
    assert np.allclose(flat, 1 / 126) and flat_n == pytest.approx(126)
    assert js.truncation_weights(post, 20) is None       # too little history even with full slow weighting


def test_weighted_ledoit_wolf_matches_the_unweighted_one_at_equal_weights_and_follows_the_weights():
    rng = np.random.default_rng(5)
    x = rng.normal(0, 0.01, (200, 6))
    cov, shrink = js.weighted_ledoit_wolf(x, np.ones(200))
    plain, plain_shrink = js.ledoit_wolf(x)
    assert shrink == pytest.approx(plain_shrink, rel=1e-6) and np.allclose(cov, plain * 200 / 199)
    x[100:] *= 4
    late = np.concatenate([np.full(100, 1e-9), np.ones(100)])
    assert np.trace(js.weighted_ledoit_wolf(x, late)[0]) > 2 * np.trace(js.weighted_ledoit_wolf(x, np.ones(200))[0]) * 0.8
    assert js.weighted_ledoit_wolf(x, -np.ones(200)) is None


# ── drift checks ─────────────────────────────────────────────────────────────

def test_the_retirement_statistic_follows_the_registered_formula():
    assert md.cusum_step(0.0, 0.02, 0.04) == 0.0
    assert md.cusum_step(1.0, -0.04, 0.04) == pytest.approx(2.036)
    with pytest.raises(ValueError):
        md.cusum_step(0.0, 0.01, 0.0)
    history = [0.04, -0.04] * 12
    rows = md.cusum_series([-0.10] * 4, history)
    assert rows[0]["z"] == pytest.approx(-0.10 / np.std(history, ddof=1), abs=1e-4)
    assert rows[-1]["review"] and not rows[0]["review"]
    assert md.cusum_series([0.01], history[:5])[0]["z"] is None


def test_dissimilarity_is_larger_for_a_row_unlike_the_training_data():
    rng = np.random.default_rng(6)
    train = rng.uniform(-0.5, 0.5, (500, 8))
    di = md.dissimilarity(train, np.vstack([train[0], np.full(8, 3.0)]))
    assert di[0] == pytest.approx(0.0) and di[1] > 1.0
    assert md.dissimilarity(train[:1], train) is None and md.dissimilarity(np.zeros((5, 3)), np.zeros((2, 3))) is None


def test_the_live_ranked_set_does_not_change_when_the_future_is_removed():
    from tests.test_factor_model import _panel
    panel = _panel(n=60, T=420)
    for row in (300, 380):
        assert md.truncation_gap(panel, row) == {"only_full": set(), "only_cut": set()}, row
    assert md.ranked_set(panel, 380)
