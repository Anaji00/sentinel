"""Phase 3: hierarchical hit rates, conditioned diurnal baselines, event-time Hawkes, multi-hop shock diffusion."""
from datetime import date, datetime

import pytest

from shared.utils import bayes, diurnal
from shared.utils import shock_diffusion as sd
from shared.utils.reaction_study import CellResult, hierarchical_family_rates
from shared.utils.streaming_detectors import HawkesIntensityTracker


# -- hierarchical Bayes ---------------------------------------------------------------------------------------------------


def _cells():
    return {
        ("news", "guidance", "large", "calm"): (60, 90),
        ("news", "guidance", "mid", "calm"): (55, 85),
        ("news", "guidance", "small", "calm"): (58, 88),
        ("news", "guidance", "small", "stress"): (4, 5),          # sparse cell in a strong family
        ("news", "noise", "large", "calm"): (45, 90),
        ("news", "noise", "mid", "calm"): (44, 88),
        ("news", "noise", "small", "stress"): (1, 5),            # sparse cell in a null family
    }


def test_sparse_cell_inherits_its_parent_not_a_coin_flip():
    out = bayes.hierarchical_hit_rates(_cells())
    sparse = out[("news", "guidance", "small", "stress")]
    flat = bayes.posterior_hit_rate(4, 5)                        # the old shrinkage toward 0.5
    assert sparse.parent_rate > 0.6
    assert sparse.posterior > flat                               # the high-IC family is not starved
    null = out[("news", "noise", "small", "stress")]
    assert null.posterior < sparse.posterior
    assert abs(null.parent_rate - 0.5) < 0.08


def test_n_eff_is_bounded_by_the_parents_own_evidence():
    out = bayes.hierarchical_hit_rates(_cells())
    for r in out.values():
        assert r.trials <= r.n_eff <= r.trials + r.strength + 1e-9
    lone = bayes.hierarchical_hit_rates({("a", "b", "c", "d"): (3, 5)})
    only = lone[("a", "b", "c", "d")]
    assert only.n_eff == pytest.approx(5.0)                       # nothing outside the cell to borrow
    assert 0.4 < only.posterior < 0.8


def test_strength_follows_sibling_agreement():
    agree = bayes.cell_strength([(50, 100), (51, 100), (49, 100), (50, 100)], 0.5)
    differ = bayes.cell_strength([(20, 100), (80, 100), (30, 100), (70, 100)], 0.5)
    assert agree > differ
    assert bayes.cell_strength([(5, 10)], 0.5) == bayes.DEFAULT_CELL_STRENGTH


def test_reaction_study_wrapper_skips_unmapped_families():
    cells = [CellResult("f1", "1d", 50, 90, [], hit_rate=0.62), CellResult("f2", "1d", 50, 90, [], hit_rate=0.6),
             CellResult("f3", "1d", 50, 90, [], hit_rate=0.9)]
    out = hierarchical_family_rates(cells, {"f1": ("news", "x"), "f2": ("news", "x")})
    assert set(out) == {("f1", "1d"), ("f2", "1d")}


# -- diurnal ---------------------------------------------------------------------------------------------------------------


def test_bands_do_not_call_unknown_far():
    assert diurnal.iv_band(None) == "iv_unknown"
    assert diurnal.iv_band(10) == "iv_low" and diurnal.iv_band(50) == "iv_mid" and diurnal.iv_band(90) == "iv_high"
    assert diurnal.earnings_band(None) == "earn_unknown"
    assert diurnal.earnings_band(0) == "earn_near" and diurnal.earnings_band(5) == "earn_pre"
    assert diurnal.earnings_band(40) == "earn_far"


def test_conditioned_baseline_excludes_self_and_falls_back():
    b = diurnal.ConditionedBaseline()
    noon = datetime(2026, 11, 20, 12, 0)
    for i in range(40):                                           # quiet names with low IV, far from earnings
        b.score_then_add("AAA", noon, 100.0 + (i % 5), iv_percentile=10, days_to_earnings=40)
    s = b.score_then_add("AAA", noon, 300.0, iv_percentile=10, days_to_earnings=40)
    assert s.level == "conditioned" and s.z > 10
    # the same reading in a cell with no history falls back to the bucket baseline, not to a fabricated score
    fb = b.score_then_add("AAA", noon, 300.0, iv_percentile=90, days_to_earnings=1)
    assert fb.level == "bucket" and fb.z is not None
    # the scored value never contributed to its own score
    assert s.z == pytest.approx(diurnal.robust_z(300.0, [100.0 + (i % 5) for i in range(40)]))
    none = diurnal.ConditionedBaseline().score_then_add("ZZZ", noon, 1.0)
    assert none.z is None and none.level == "none"


# -- Hawkes event-time hygiene --------------------------------------------------------------------------------------------


def test_late_event_goes_where_it_happened():
    t = HawkesIntensityTracker()
    t.record_event("crypto", 1000.0)
    t.record_event("crypto", 1100.0)
    t.record_event("crypto", 1050.0)                              # a late flush of an earlier event
    assert list(t._history["crypto"]) == [1000.0, 1050.0, 1100.0]


def test_late_event_does_not_corrupt_the_baseline_window():
    t = HawkesIntensityTracker()
    for ts in (1000.0, 1010.0, 1020.0):
        t.record_event("news", ts)
    seen = t._last_seen["news"]
    t.record_event("news", 500.0)
    assert t._last_seen["news"] == seen


def test_nonfinite_time_is_counted_not_recorded():
    t = HawkesIntensityTracker()
    out = t.record_event("news", float("nan"))
    assert out["excitation_ratio"] == 1.0 and len(t._history["news"]) == 0


# -- diffusion -------------------------------------------------------------------------------------------------------------


def test_series_is_damped_and_bounded():
    links = [sd.Link("A", "B", 1.0, "customer_link", "p1"), sd.Link("B", "C", 1.0, "customer_link", "p2"),
             sd.Link("C", "D", 1.0, "customer_link", "p3"), sd.Link("D", "E", 1.0, "customer_link", "p4")]
    out = sd.propagate(links, {"A": 0.10}, gamma=0.5)
    assert out["B"][0] == pytest.approx(0.05)
    assert out["C"][0] == pytest.approx(0.025)
    assert out["D"][0] == pytest.approx(0.0125)
    assert "E" not in out                                          # a fourth hop is out of range
    assert out["D"][1][0].path == ("A", "B", "C", "D")


def test_loops_stay_bounded():
    links = [sd.Link("A", "B", 1.0, "peer_of", "w"), sd.Link("B", "A", 1.0, "peer_of", "w")]
    out = sd.propagate(links, {"A": 0.1}, gamma=0.9)
    assert all(abs(v) <= 0.1 * (0.9 + 0.81 + 0.729) + 1e-12 for v, _ in out.values())


def test_incoming_weight_is_normalised():
    links = [sd.Link(f"S{i}", "T", 0.8, "customer_link", "x") for i in range(5)]
    out = sd.propagate(links, {f"S{i}": 0.10 for i in range(5)}, gamma=0.5)
    assert abs(out["T"][0]) <= 0.10 * 0.5 + 1e-12


def test_catch_up_needs_a_gap_and_a_realised_move():
    links = [sd.Link("CUST", "SUPP", 0.6, "customer_link", "10-K filed 2026-02-20")]
    shock = {"CUST": 0.10}
    sig = sd.catch_up_signals(links, shock, {"SUPP": 0.005})
    assert [s.ticker for s in sig] == ["SUPP"]
    assert sig[0].implied == pytest.approx(0.03) and sig[0].gap == pytest.approx(0.025)
    rec = sd.provenance_record(sig[0])
    assert rec["paths"][0]["provenance"] == ["10-K filed 2026-02-20"] and rec["paths"][0]["kinds"] == ["customer_link"]
    assert sd.catch_up_signals(links, shock, {"SUPP": 0.03}) == []         # already absorbed
    assert sd.catch_up_signals(links, shock, {"SUPP": 0.05}) == []         # moved further than implied
    assert sd.catch_up_signals(links, shock, {}) == []                     # unknown is not zero


def test_adapters():
    cl = sd.customer_links({"SUPP": [(date(2026, 2, 1), "OLD", 30.0), (date(2026, 3, 1), "CUST", 40.0)]},
                           date(2026, 11, 1))
    assert [(l.src, l.dst, l.weight) for l in cl] == [("CUST", "SUPP", 0.4)]
    assert sd.customer_links({"SUPP": [(date(2027, 1, 1), "CUST", 40.0)]}, date(2026, 11, 1)) == []
    co = sd.commodity_links({"XOM": [("brent", 0.7), ("gas", 0.0)]})
    assert [(l.src, l.weight) for l in co] == [("cmdty:brent", 0.7)]
    pl = sd.peer_links([("A", "B", -0.7, "40 bars")])
    assert {(l.src, l.dst) for l in pl} == {("A", "B"), ("B", "A")}
