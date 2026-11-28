"""The registered bar of the third five-seed draw (scripts/trial_quant_bag3.py, registered 27 Nov 2026 before its fits)."""
from scripts import trial_quant_bag3 as b3


def _cals(values):
    return {str(i): v for i, v in enumerate(values)}


def test_both_the_mean_and_the_win_count_must_pass():
    assert b3.verdict(_cals([0.07] * 8))["met"] is True
    assert b3.verdict(_cals([0.04] * 8))["met"] is False                          # wins all, too small
    assert b3.verdict(_cals([0.30] * 5 + [-0.01] * 3))["met"] is False            # large mean, five wins
    assert b3.verdict(_cals([0.10] * 6 + [-0.01] * 2))["met"] is True


def test_a_missing_calendar_gives_no_verdict():
    assert b3.verdict(_cals([0.2] * 7))["met"] is None
    assert b3.verdict(_cals([0.2] * 7 + [float("nan")]))["met"] is None


def test_the_draw_is_new_seeds():
    assert b3.SEEDS == (17, 18, 19, 20, 21) and not set(b3.SEEDS) & set(range(7, 17))
