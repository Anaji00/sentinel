import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import trial_quant_bag as tb  # noqa: E402


def test_rank_average_uses_percentiles_and_skips_misaligned_rows():
    cols = np.array([1, 2, 3, 4])
    a = {5: (cols, np.array([0.1, 0.2, 0.3, 0.4])), 6: (cols, np.array([4.0, 3.0, 2.0, 1.0]))}
    b = {5: (cols, np.array([10.0, 30.0, 20.0, 40.0])), 6: (np.array([1, 2, 3, 9]), np.array([1.0, 2.0, 3.0, 4.0]))}
    out = tb.rank_average([a, b])
    assert set(out) == {5}                                                                       # row 6 has different names: skipped, never mixed
    assert np.allclose(out[5][1], [0.0, (1 / 3 + 2 / 3) / 2, (2 / 3 + 1 / 3) / 2, 1.0])


def test_bh_q_counts_unknown_tests_as_p_one_and_verdict_needs_every_bar():
    assert abs(tb.bh_q(0.01, [0.2, 0.5]) - 0.01 * 35 / 1) < 1e-12                               # smallest known p: rank 1 in a family of 35
    assert tb.bh_q(0.5, [0.01, 0.02]) == 1.0 or tb.bh_q(0.5, [0.01, 0.02]) > 0.1
    good = {str(o): 0.12 for o in range(8)}
    assert tb.verdict(good, 0.001, [])["met"] is True and tb.verdict(good, 0.5, [])["met"] is False   # q fails
    small = {str(o): 0.05 for o in range(8)}
    assert tb.verdict(small, 0.001, [])["met"] is False                                         # mean below two sd of one fit
    few = {str(o): (0.2 if o < 5 else -0.01) for o in range(8)}
    assert tb.verdict(few, 0.001, [])["wins_ok"] is False                                       # only 5 of 8 calendars
