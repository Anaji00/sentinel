"""Direction grading core (shared/utils/direction_grading.py): signs, beta, forward return, one observation per date, the registered verdicts."""
import math

from shared.utils import direction_grading as dg


def test_ols_beta_recovers_slope_and_clips():
    x = [0.01 * ((i % 7) - 3) for i in range(100)]
    y = [1.5 * v for v in x]
    assert abs(dg.ols_beta(y, x) - 1.5) < 1e-9
    assert dg.ols_beta([3 * v for v in x], x) == 2.0            # clipped to the registered range
    assert dg.ols_beta(y[:20], x[:20]) is None                  # too few pairs
    assert dg.ols_beta([0.0] * 100, [0.0] * 100) is None        # flat reference


def test_gap_sign_and_reversion_sign():
    assert dg.gap_sign(-0.05, [0.02, 0.02, 0.02], 1.0) == -1    # stock below peers
    assert dg.reversion_sign(-1) == 1                           # the gap closes upward
    assert dg.gap_sign(0.03, [0.0, 0.0], 1.0) == 1
    assert dg.gap_sign(None, [0.0], 1.0) is None
    assert dg.gap_sign(0.01, [None, None], 1.0) is None         # no peer return: not measured, not zero
    assert dg.reversion_sign(None) is None


def test_forward_adjusted_uses_next_open_and_beta():
    opens, closes = [10, 10, 10], [10, 11, 12]
    so, sc = [100, 100, 100], [100, 101, 102]
    # one session from the open of session 1: stock +10%, spy +1%, beta 2 -> +8%
    assert abs(dg.forward_adjusted(opens, closes, so, sc, 1, 1, 2.0) - 0.08) < 1e-12
    # five sessions past the end: not measurable
    assert dg.forward_adjusted(opens, closes, so, sc, 1, 5, 2.0) is None
    assert dg.forward_adjusted(opens, closes, so, sc, 1, 1, None) is None


def test_one_observation_per_date():
    units = [("d1", 0.10)] * 50 + [("d2", -0.02)]
    days = dg.per_date_means(units)
    assert set(days) == {"d1", "d2"}                            # 50 alerts on one date count once
    assert math.isclose(days["d1"], 0.10) and math.isclose(days["d2"], -0.02)


def _dates(n, mean, wobble=0.004):
    return [(f"d{i:02d}", mean + (wobble if i % 2 else -wobble)) for i in range(n)]


def test_cell_verdicts():
    rev = dg.cell(_dates(30, 0.004) * 1, k=1)                    # +40 bps, both halves positive, large t
    assert rev["verdict"] == "REVERSION" and rev["dates"] == 30
    cont = dg.cell(_dates(30, -0.004), k=1)
    assert cont["verdict"] == "CONTINUATION"
    flat = dg.cell(_dates(30, 0.0001), k=1)
    assert flat["verdict"] == "no direction"
    few = dg.cell(_dates(10, 0.01), k=1)
    assert few["verdict"] == "not judged"                       # fewer than 20 dates


def test_cell_needs_both_halves_to_agree():
    first = [(f"a{i:02d}", 0.02 + (0.002 if i % 2 else -0.002)) for i in range(15)]
    second = [(f"b{i:02d}", -0.0005 + (0.002 if i % 2 else -0.002)) for i in range(15)]
    r = dg.cell(first + second, k=1)
    assert r["verdict"] != "REVERSION"                          # second half is not positive enough to count


def test_benjamini_hochberg():
    keep = dg.benjamini_hochberg([0.001, 0.2, 0.9], q=0.10)
    assert keep == [True, False, False]
    assert dg.benjamini_hochberg([], q=0.10) == []
    assert math.isclose(dg.two_sided_p(1.96), 0.05, abs_tol=2e-3)
