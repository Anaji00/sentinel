"""Walk-forward never trains on an unfinished outcome; ridge recovers a signal; ties in a ranking are not decided by row order."""
import numpy as np

from shared.utils import expected_move as em


def test_walk_forward_leaves_a_gap_the_length_of_the_horizon():
    days = list(range(100, 160))
    blocks = list(em.walk_forward(days, horizon=5, first_after=20, refit_every=5))
    assert blocks and all(max(train) + 5 < test[0] for train, test in blocks)
    tested = [d for _, test in blocks for d in test]
    assert tested == sorted(set(tested)) and tested[0] == days[20] and tested[-1] == days[-1]
    assert list(em.walk_forward(days[:20], horizon=1)) == []


def test_ridge_recovers_a_linear_signal_and_survives_a_constant_column():
    rng = np.random.default_rng(1)
    x = rng.normal(size=(500, 3))
    x[:, 2] = 7.0
    y = 2.0 * x[:, 0] - x[:, 1] + 0.1 * rng.normal(size=500)
    model = em.ridge_fit(x, y, lam=0.1)
    assert np.corrcoef(em.ridge_predict(model, x), y)[0, 1] > 0.99


def test_top_k_averages_ties_instead_of_taking_row_order():
    days = [1] * 6
    values = [10.0, 10.0, 10.0, 0.0, 0.0, 0.0]
    assert em.top_k_daily(days, [0.5] * 6, values, k=3) == {1: 5.0}          # a constant ranking is a random pick
    assert em.top_k_daily(days, [9, 8, 7, 1, 1, 1], values, k=3) == {1: 10.0}
    assert em.top_k_daily(days, [9, 1, 1, 1, 1, 1], values, k=2)[1] == (10.0 + 20.0 / 5) / 2
    assert em.top_k_daily([1, 1], [1, 2], [3.0, 4.0], k=50) == {1: 3.5}
    assert em.paired({1: 2.0, 2: 1.0}, {1: 0.5}) == {1: 1.5}
