from datetime import date, timedelta

from shared.utils import shadow_grading as sg


def sig(day, gap, implied, fwd, same=True, kind="peer_of", ticker="X"):
    return {"day": day, "ticker": ticker, "gap": gap, "implied": implied, "fwd": fwd, "same_direction": same, "kind": kind}


def test_closure_is_the_share_of_the_gap_closed_in_the_implied_direction_and_clipped():
    assert abs(sg.closure(0.04, 0.02) - 0.5) < 1e-12                       # half the outstanding gap closed
    assert abs(sg.closure(-0.04, -0.04) - 1.0) < 1e-12                    # a negative gap closed downward
    assert sg.closure(0.03, -0.03) == -1.0                                # moved the wrong way by the gap's size
    assert sg.closure(0.003, 0.9) == sg.CLIP                              # clipped, so a tiny gap cannot dominate the mean
    assert sg.closure(0.0, 0.01) is None and sg.closure(0.03, float("nan")) is None


def test_grade_refuses_below_the_registered_sample_and_grades_same_direction_only():
    days = [date(2026, 11, 2) + timedelta(days=i) for i in range(40)]
    rows = [sig(d, 0.04, 0.05, 0.02 + 0.001 * (i % 5), ticker=f"T{i}") for i, d in enumerate(days) for _ in range(6)]          # 240 same-direction
    rows += [sig(d, 0.04, 0.05, -0.04, same=False) for d in days]                                                     # opposite-direction: never pooled
    out = sg.grade(rows)
    assert out["ready"] is True and out["primary"]["n"] == 240 and out["primary"]["days"] == 40
    assert out["primary"]["mean_closure"] > 0 and out["primary"]["ci95"][0] > 0
    assert out["other_cells"]["opposite_direction"]["n"] == 40 and out["other_cells"]["opposite_direction"]["mean_closure"] < 0
    assert out["primary"]["met"] is True or out["primary"]["met"] is False
    few = sg.grade(rows[:50])
    assert few["ready"] is False and few["why"].startswith("needs") and "primary" not in few            # not graded until 200 signals over 30 days


def test_top_gap_quintile_must_close_at_least_as_much_as_the_bottom_and_kinds_are_judged_alone():
    days = [date(2026, 11, 2) + timedelta(days=i) for i in range(40)]
    rows = []
    for i, d in enumerate(days):
        for j in range(6):
            big = j >= 4
            rows.append(sig(d, 0.10 if big else 0.01, 0.10 if big else 0.01, (0.10 if big else 0.0), kind="peer_of" if j % 2 else "customer_link", ticker=f"T{i}{j}"))
    out = sg.grade(rows)
    assert out["primary"]["top_vs_bottom_quintile"]["ok"] is True
    assert set(out["by_kind"]) == {"peer_of", "customer_link"} and all(v["n"] > 0 for v in out["by_kind"].values())
