"""Test M-1's estimators and registered reading (28 Nov 2026)."""
import math
import random

from shared.utils import spread_estimators as se
from shared.utils import spread_test as st
from shared.utils.microstructure import corwin_schultz


def _market(spread, days=4000, trades=390, vol=0.02, gap=0.0, seed=7):
    """Daily bars from a random walk whose every trade prints half a spread above or below the mid."""
    rng = random.Random(seed)
    log_mid, bars = math.log(50.0), []
    for _ in range(days):
        log_mid += rng.gauss(0.0, gap)
        prints = []
        for _ in range(trades):
            log_mid += rng.gauss(0.0, vol / math.sqrt(trades))
            prints.append(math.exp(log_mid) * (1 + (spread / 2 if rng.random() < 0.5 else -spread / 2)))
        bars.append((prints[0], max(prints), min(prints), prints[-1]))
    return bars


def test_edge_recovers_a_known_spread_with_and_without_overnight_gaps():
    for gap in (0.0, 0.01):
        got = se.edge(_market(0.01, gap=gap))
        assert abs(got - 0.01) < 0.002, (gap, got)


def test_edge_gives_nothing_it_cannot_compute():
    assert se.edge([(1.0, 1.0, 1.0, 1.0)] * 10) is None           # no day moves
    assert se.edge(_market(0.01, days=2)) is None


def test_the_gap_adjustment_changes_nothing_without_gaps_and_removes_an_overnight_jump():
    flat = [(10.0, 10.2, 9.8, 10.0)] * 20
    assert se.corwin_schultz_gap(flat) == corwin_schultz([b[1] for b in flat], [b[2] for b in flat])
    # The second day is moved back only until its low (after a gap up) or high (after a gap down) touches the first day's close. Here the first day
    # closes on its low (then on its high), so the moved day lands exactly on the first day's range, where the plain estimate is above zero.
    same_range = corwin_schultz([10.2, 10.2], [9.8, 9.8])
    assert same_range > 0.03
    up = [(10.0, 10.2, 9.8, 9.8), (10.2, 10.5, 10.1, 10.3)]
    down = [(10.0, 10.2, 9.8, 10.2), (9.8, 9.9, 9.5, 9.7)]
    for pair in (up, down):
        assert math.isclose(se.corwin_schultz_gap(pair), same_range, rel_tol=1e-9)
        assert corwin_schultz([b[1] for b in pair], [b[2] for b in pair]) < same_range


def _units(days=20, names=8):
    rng = random.Random(3)
    out = []
    for d in range(days):
        for n in range(names):
            quoted = 0.0005 * (n + 1)
            out.append({"day": f"2026-11-{d + 1:02d}", "ticker": f"T{n}", "quoted": quoted,
                        "cs": quoted * 3 * math.exp(rng.gauss(0, 0.8)),          # right on average after scaling, noisy
                        "cs_gap": quoted * 3 * math.exp(rng.gauss(0, 0.8)),
                        "edge": quoted * 5 * math.exp(rng.gauss(0, 0.1))})       # biased by a constant, tight
    return out


def test_a_tight_estimate_passes_after_scaling_even_when_biased():
    out = st.reading(_units())
    assert out["state"] == "read" and out["winner"] == "edge" and out["estimators"]["edge"]["passed"]
    assert out["estimators"]["edge"]["unscaled_error"] > out["estimators"]["cs"]["unscaled_error"]
    assert 0.18 < out["estimators"]["edge"]["scale_applied_by_half"][0] < 0.22


def test_an_estimate_missing_too_often_cannot_pass_and_its_units_are_dropped_for_all():
    units = _units()
    for u in units[:20]:                                           # 20 of 160 is over a tenth
        u["edge"] = None
    out = st.reading(units)
    assert out["kept"] == 140 and out["not_computable"]["edge"] == 20 and not out["estimators"]["edge"]["passed"]


def test_nothing_to_read_is_said_so():
    assert st.reading([])["state"] == "no units"
