"""Stop-width helpers (shared/utils/stop_width.py)."""
from shared.utils import recommendations as rc
from shared.utils import stop_width as sw


def test_live_width_equals_the_live_stop_rule():
    for direction in (1, -1):
        for horizon in (1, 5, 21):
            live = rc.stock_plan(direction, 50.0, 1.4, horizon, 10.0)["stop"]
            assert sw.stop_price(direction, 50.0, 1.4, horizon, sw.LIVE_M) == live


def test_no_stop_and_missing_atr():
    assert sw.stop_price(1, 50.0, 1.4, 21, None) is None
    assert sw.stop_price(1, 50.0, None, 21, 1.2) is None


def test_wider_multiple_moves_the_stop_further_away():
    a = sw.stop_price(1, 100.0, 2.0, 21, 0.6)
    b = sw.stop_price(1, 100.0, 2.0, 21, 3.0)
    assert b < a < 100.0
    s = sw.stop_price(-1, 100.0, 2.0, 21, 3.0)
    assert s > 100.0                                              # a short's stop sits above


def test_min_stop_percent_floor():
    assert sw.stop_price(1, 100.0, 0.01, 1, 0.6) == 98.0          # pinned name: 2% floor


def test_date_bootstrap_and_one_observation_per_date():
    p_small = sw.date_bootstrap_p([0.02, 0.03, 0.025, 0.04, 0.03], draws=2000)
    p_zero = sw.date_bootstrap_p([0.02, -0.03, 0.025, -0.04, 0.0], draws=2000)
    assert p_small < 0.05 < p_zero
    assert sw.date_bootstrap_p([0.1, 0.2]) is None
    assert sw.by_date([("a", 1.0), ("a", 3.0), ("b", 2.0)]) == {"a": 2.0, "b": 2.0}


def test_candidate_bar():
    assert sw.candidate(150, 0.01, 90, 200, 0.9)
    assert not sw.candidate(80, 0.01, 90, 200, 0.9)               # under +100 bps
    assert not sw.candidate(150, 0.01, -5, 200, 0.9)              # halves disagree
    assert not sw.candidate(150, 0.01, 90, 200, 0.5)              # holding time collapses
    assert not sw.candidate(150, None, 90, 200, 0.9)
