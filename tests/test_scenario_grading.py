"""P6 Phase 1 grading (reports/P6 scenario probabilities design - 21 Nov.md), on synthetic data."""
import random
from datetime import date

from shared.utils import scenario_grading as sg


def _rows(n_days=60, per_day=4, informative=True, seed=3):
    rnd = random.Random(seed)
    rows = []
    for d in range(n_days):
        for _ in range(per_day):
            conf = rnd.randint(20, 90)
            chance = conf / 100.0 * 0.6 if informative else 0.22
            rows.append({"day": f"d{d:03d}", "family": f"F{rnd.randint(1, 3)}", "confirmed": rnd.random() < chance, "confidence": conf, "lead": conf})
    return rows


def test_auc_is_one_for_perfect_ranking_half_for_ties_and_none_without_both_classes() -> None:
    assert sg.auc([1, 2, 3, 4], [False, False, True, True]) == 1.0
    assert sg.auc([5, 5, 5, 5], [False, True, False, True]) == 0.5
    assert sg.auc([1, 2], [True, True]) is None


def test_the_family_prior_uses_only_earlier_days() -> None:
    rows = [{"day": "d1", "family": "A", "confirmed": True}, {"day": "d1", "family": "A", "confirmed": True}, {"day": "d2", "family": "A", "confirmed": False}]
    p = sg.family_priors(rows)
    assert p[0] == p[1] == 0.5                                    # nothing earlier: no look-ahead to the same day's other row
    assert abs(p[2] - (2 + 20 * 1.0) / (2 + 20)) < 1e-9          # two earlier confirmations, base rate 1.0, strength 20


def test_an_informative_confidence_gets_an_auc_interval_above_one_half() -> None:
    g = sg.grade(_rows(informative=True), resamples=300)
    assert g["M1_auc_confidence"]["lo"] > 0.5 and g["n"] == 240 and g["days"] == 60
    assert g["M2_brier_model"] is not None and g["M2_model_minus_base_rate"]["point"] is not None


def test_an_uninformative_confidence_has_an_interval_that_includes_one_half_and_is_never_kept() -> None:
    g = sg.grade(_rows(informative=False), resamples=300)
    assert g["M1_auc_confidence"]["lo"] <= 0.5 <= g["M1_auc_confidence"]["hi"]
    assert sg.decision(g)["verdict"] != "keep model confidence; fix order bias only"


def test_the_decision_rule_follows_the_registration() -> None:
    weak = {"M2_model_minus_family_prior": {"point": 0.03, "lo": 0.01, "hi": 0.05}, "M1_auc_confidence": {"point": 0.52, "lo": 0.45, "hi": 0.6}}
    assert sg.decision(weak)["verdict"] == "switch to packet prior"
    strong = {"M2_model_minus_family_prior": {"point": 0.03, "lo": 0.01, "hi": 0.05}, "M1_auc_confidence": {"point": 0.7, "lo": 0.6, "hi": 0.8}}
    assert sg.decision(strong)["verdict"].startswith("keep model confidence")
    tie = {"M2_model_minus_family_prior": {"point": 0.005, "lo": -0.01, "hi": 0.02}, "M1_auc_confidence": {"point": 0.55, "lo": 0.48, "hi": 0.62}}
    assert sg.decision(tie)["verdict"] == "no change"
    assert sg.decision({})["verdict"] == "not gradable"


def test_ordering_is_reported_as_circular_and_the_projection_uses_the_rate() -> None:
    m3 = sg.ordering_agreement([{"initial": [60, 30, 10], "final": [70, 20, 10]}, {"initial": [60, 30, 10], "final": [20, 70, 10]}, {"initial": [50, 50], "final": [50, 50]}])
    assert m3["n"] == 2 and m3["first_is_top"] == 0.5 and m3["circular"] is True
    assert sg.projected_date(20, 10.0, 0.8, date(2026, 11, 22)) == date(2026, 12, 14)      # 180 more at 8 a day: 22.5 days, whole days kept
    assert sg.projected_date(0, 0.0, 0.8, date(2026, 11, 22)) is None


def test_the_script_refuses_before_200_and_writes_nothing() -> None:
    src = open("scripts/grade_scenario_initial_state.py", encoding="utf-8").read().upper()
    assert "SG.MIN_RESOLVED AND NOT PEEK" in src and "INSERT " not in src and "UPDATE " not in src and "DELETE " not in src
