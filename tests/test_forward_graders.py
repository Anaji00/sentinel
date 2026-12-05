"""The graders of the two forward records, built from their registered rules (4 Dec 2026): neither computes a result early."""
from datetime import date, timedelta

import pytest

from scripts import grade_fair_combined as fc
from scripts import grade_no_trade_t4 as t4

DAYS = [date(2027, 1, 1) + timedelta(days=i) for i in range(140)]


def _record(n, f5_turn=0.0, b1_turn=0.0, side=0.5):
    rows, closes = {}, {t: {} for t in ("A", "B", "C", "D")}
    for i, d in enumerate(DAYS):
        for t, px in zip("ABCD", (100.0, 100.0, 100.0, 100.0)):
            closes[t][d] = px
    for i, d in enumerate(DAYS[:n]):
        flip = i % 2
        f5 = {"A": 0.5 - f5_turn * flip, "B": f5_turn * flip, "C": -0.5}
        b1 = {"A": 0.5 - b1_turn * flip, "B": b1_turn * flip, "C": -0.5}
        rows[d] = {"weights": {"F5": f5, "B1": b1}, "held": {"F5": {"long": side, "short": side}}}
    return rows, DAYS[: n + 1], closes


def test_nothing_is_computed_before_60_scored_sessions():
    got = fc.grade(*_record(59))
    assert got["scored_sessions"] == 59 and "too early" in got["status"] and "books" not in got and "first_60" not in got


def test_sixty_gives_a_description_and_no_verdict():
    got = fc.grade(*_record(90, f5_turn=0.05, b1_turn=0.1))
    assert got["status"] == "description only" and set(got["first_60"]) == {"F5", "B1"} and "supports_promotion_discussion" not in got


def test_the_reading_at_126_uses_the_four_registered_bars():
    got = fc.grade(*_record(130, f5_turn=0.05, b1_turn=0.1))
    assert got["status"] == "registered reading" and got["supports_promotion_discussion"] is True
    assert got["books"]["F5"]["turnover"] == pytest.approx(got["books"]["B1"]["turnover"] / 2)
    assert fc.grade(*_record(130, f5_turn=0.09, b1_turn=0.1))["bars"]["turnover_at_least_30pct_lower"] is False
    assert fc.grade(*_record(130, f5_turn=0.05, b1_turn=0.1, side=0.7))["bars"]["sides_within_bounds_every_row"] is False


def test_a_missing_price_leaves_the_day_out_of_both_books_but_its_trade_is_still_paid():
    rows, sessions, closes = _record(5, f5_turn=0.1, b1_turn=0.1)
    del closes["B"][DAYS[2]], closes["B"][DAYS[3]]
    days, left_out = fc.scored_days(rows, sessions, closes)
    assert left_out == 2 and [d["day"] for d in days] == [DAYS[0], DAYS[2], DAYS[4]]      # B is held on rows 1 and 3 only
    assert days[1]["traded"]["F5"] == pytest.approx(0.4)                                    # row 1's change, carried, plus row 2's
    assert days[2]["traded"]["F5"] == pytest.approx(0.4)


def test_a_missing_row_is_left_out():
    rows, sessions, closes = _record(5)
    del rows[DAYS[2]]
    assert fc.scored_days(rows, sessions, closes)[1] == 1


def test_the_rule_lets_forced_orders_through_and_needs_both_tests_otherwise():
    assert t4.goes(0.0, 10.0, 10.0) == (True, True) and t4.goes(10.0, 0.0, 10.0) == (True, True) and t4.goes(5.0, -5.0, 10.0) == (True, True)
    assert t4.goes(100.0, 101.0, 10.0) == (False, False)                 # 1% of target
    assert t4.goes(10.0, 20.0, 10.0) == (False, False)                   # half of target but $100
    assert t4.goes(100.0, 200.0, 10.0) == (True, False)


def test_a_skipped_trim_is_judged_again_and_counted_as_deviation():
    days = [(date(2026, 12, 1), [{"symbol": "A", "side": "buy", "qty": 1, "filled_qty": 1, "reason": "add", "ref_price": 100.0}]),
            (date(2026, 12, 2), [{"symbol": "A", "side": "buy", "qty": 1, "filled_qty": 1, "reason": "add", "ref_price": 100.0}])]
    got = t4.replay({"A": 100.0}, days, {}, {d: 100_000.0 for d, _ in days})
    assert got["add_trim_orders_actual"] == 2 and got["add_trim_orders_rule"] == 0 and got["order_cut"] == 1.0
    assert got["mean_deviation_bps"] == pytest.approx((10.0 + 20.0) / 2)
    assert got["saving_bps_per_21_sessions"] == pytest.approx((100 + 100) / 100_000 * 8 * 21 / 2)


def test_days_stop_at_the_first_order_without_an_outcome():
    orders = [{"day": date(2026, 11, 30), "order_id": "x", "fill_status": None},
              {"day": date(2026, 12, 1), "order_id": "a", "fill_status": "filled"},
              {"day": date(2026, 12, 2), "order_id": "b", "fill_status": None},
              {"day": date(2026, 12, 3), "order_id": "c", "fill_status": "filled"}]
    assert t4.complete_days(orders) == [date(2026, 12, 1)]
