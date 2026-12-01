"""The rule scorecard and the 100/40 yardstick (1 Dec 2026)."""
from datetime import date

import pytest

from shared.utils import rule_scorecard as rs
from shared.utils import yardstick as ys

TODAY = date(2026, 12, 1)


def _rule(name, trigger="headline", **over):
    return {"rule_id": name.lower(), "rule_name": name, "trigger_event_type": [trigger], "correlations": [], "seed": True, **over}


def _grades(family, n=200, verdict="beats a headline", days=12):
    return {"family_lift_1d": [{"group": family, "n": n, "lift": 1.4, "verdict": verdict}], "family_days": {family: days}}


def _row(rule, fired=(), grades=None):
    return rs.scorecard([rule], fired, grades, TODAY)[0]


def test_a_verdict_counts_only_on_enough_alerts_over_enough_days():
    fired = [{"rule_name": "A", "n": 200, "days": 12, "names": 50}]
    assert _row(_rule("A"), fired, _grades("A"))["standing"] == "ahead"
    assert _row(_rule("A"), fired, _grades("A", verdict="no better than a headline"))["standing"] == "not_ahead"
    assert _row(_rule("A"), fired, _grades("A", n=49))["standing"] == "collecting"
    assert _row(_rule("A"), [{"rule_name": "A", "n": 200, "days": 9, "names": 5}], _grades("A", days=9))["standing"] == "collecting"
    assert _row(_rule("A"))["standing"] == "silent"


def test_a_rule_with_no_stock_says_prices_cannot_judge_it():
    assert _row(_rule("Ships", trigger="vessel_dark"))["standing"] == "no_stock"


def test_variants_are_one_family_and_their_shared_days_are_not_added_up():
    fired = [{"rule_name": "Cluster (Msft)", "n": 4, "days": 3, "names": 1}, {"rule_name": "Cluster (Nvda)", "n": 5, "days": 4, "names": 1}]
    got = _row(_rule("Cluster"), fired)
    assert (got["alerts_30d"], got["alert_days"], got["names_30d"]) == (9, 4, 2)


def test_kinds_and_a_due_review_comes_first():
    rules = [_rule("Old"), _rule("T", trial=True, trial_review="2026-11-30"), _rule("S", standalone=True, review="2026-12-29")]
    got = rs.scorecard(rules, [], None, TODAY)
    assert [r["name"] for r in got] == ["T", "S", "Old"] and [r["kind"] for r in got] == ["trial", "single event", "built in"]
    assert got[0]["review_due"] is True and got[1]["review_due"] is False


ROWS = [(date(2026, 11, 30), 100_000.0, 100.0), (date(2026, 12, 1), 101_000.0, 102.0), (date(2026, 12, 2), 99_990.0, 100.98)]


def test_the_yardstick_compares_from_the_record_before_the_change():
    got = ys.compare(ROWS, ys.SINCE, 0.6)
    assert got["sessions"] == 2 and got["account"] == pytest.approx(99_990 / 100_000 - 1) and got["spy"] == pytest.approx(0.0098)
    assert got["matched"] == pytest.approx(1.012 * 0.994 - 1) and got["replay_matched"] == pytest.approx((1 + 0.72 * 0.02) * (1 - 0.72 * 0.01) - 1)
    assert got["over_matched"] == pytest.approx(got["account"] - got["matched"]) and got["last_day"] == "2026-12-02"


def test_a_session_with_a_missing_figure_is_counted_and_loses_no_move():
    got = ys.compare([ROWS[0], (date(2026, 12, 1), 101_000.0, None), ROWS[2]], ys.SINCE, 0.6)
    assert got["skipped"] == 1 and got["sessions"] == 1 and got["spy"] == pytest.approx(0.0098)


def test_no_starting_point_or_no_day_since_gives_no_figure():
    for rows in ([], ROWS[:1], ROWS[1:]):
        got = ys.compare(rows, ys.SINCE, 0.6)
        assert got["sessions"] == 0 and got["account"] is None and got["matched"] is None
