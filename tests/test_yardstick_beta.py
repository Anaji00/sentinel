"""The third yardstick (4 Dec 2026): the account beside the beta it was expected to carry, from positions and closes known before each interval."""
from datetime import date, timedelta

import pytest

from shared.utils import yardstick as ys

DAYS = [date(2026, 7, 1) + timedelta(days=i) for i in range(160)]


def _closes():
    spy, hot, px_s, px_h = {}, {}, 100.0, 50.0
    for i, d in enumerate(DAYS):
        m = 0.01 if i % 2 else -0.008
        px_s *= 1 + m
        px_h *= 1 + 2 * m                      # twice SPY's move every day: beta 2
        spy[d], hot[d] = px_s, px_h
    return {"SPY": spy, "HOT": hot}


def test_positions_net_the_recorded_fills_up_to_the_day():
    fills = [(DAYS[1], "A", "buy", 10), (DAYS[2], "A", "sell", 10), (DAYS[2], "B", "sell", 3), (DAYS[5], "B", "buy", 1)]
    assert ys.positions_after(fills, DAYS[1]) == {"A": 10.0}
    assert ys.positions_after(fills, DAYS[4]) == {"B": -3.0}


def test_expected_beta_uses_only_closes_before_the_day():
    c, day = _closes(), DAYS[150]
    base = ys.expected_beta({"HOT": 10.0}, c, 10_000.0, day)
    weight = 10.0 * c["HOT"][DAYS[149]] / 10_000.0
    assert base["beta"] == pytest.approx(weight * 2.0, abs=1e-3)
    spoiled = {k: {d: (v * 7 if d >= day else v) for d, v in series.items()} for k, series in c.items()}
    assert ys.expected_beta({"HOT": 10.0}, spoiled, 10_000.0, day) == base


def test_a_short_lowers_it_no_position_is_zero_and_thin_coverage_is_unknown():
    c, day = _closes(), DAYS[150]
    assert ys.expected_beta({"HOT": -10.0}, c, 10_000.0, day)["beta"] < 0
    assert ys.expected_beta({}, c, 10_000.0, day)["beta"] == 0.0
    assert ys.expected_beta({"HOT": 1.0, "NOBARS": 1.0}, c, 10_000.0, day)["beta"] is None


def test_the_third_benchmark_compounds_only_intervals_with_a_beta():
    rows = [(date(2026, 11, 30), 100_000.0, 100.0), (date(2026, 12, 1), 101_000.0, 102.0), (date(2026, 12, 2), 99_990.0, 100.98)]
    got = ys.compare(rows, ys.SINCE, 0.6, betas={date(2026, 12, 1): 1.0, date(2026, 12, 2): None})
    assert got["beta_sessions"] == 1 and got["beta_missing"] == 1 and got["expected_beta"] == 1.0
    assert got["beta_matched"] == pytest.approx(0.02) and got["beta_account"] == pytest.approx(0.01)
    assert got["over_beta_matched"] == pytest.approx(0.01 - 0.02)
    assert got["series"][1]["beta_matched"] is None and got["sessions"] == 2
    plain = ys.compare(rows, ys.SINCE, 0.6)
    assert plain["beta_matched"] is None and plain["beta_missing"] == 2 and plain["matched"] == got["matched"]


def test_interval_betas_key_each_interval_by_its_last_day():
    c = _closes()
    rows = [(DAYS[149], 10_000.0, 100.0), (DAYS[150], 10_100.0, 101.0), (DAYS[151], 10_050.0, 100.5)]
    fills = [(DAYS[150], "HOT", "buy", 10)]                    # filled on day 150: it counts from the interval that starts there
    got = ys.interval_betas(rows, fills, c, DAYS[150])
    assert got[DAYS[150]] == 0.0 and got[DAYS[151]] > 0


def test_spy_read_with_the_equity_is_used_only_when_both_ends_have_it():
    rows = [(date(2026, 11, 30), 100_000.0, 100.0, None), (date(2026, 12, 1), 101_000.0, 102.0, 200.0), (date(2026, 12, 2), 99_990.0, 100.98, 202.0)]
    got = ys.compare(rows, ys.SINCE, 1.0)
    assert got["spy_timed"] == 1 and got["spy_from_close"] == 1
    assert got["spy"] == pytest.approx(1.02 * 1.01 - 1)                        # first interval from closes, second from the timed reading
    three = ys.compare([r[:3] for r in rows], ys.SINCE, 1.0)                    # old rows and old callers: closes only
    assert three["spy_timed"] == 0 and three["spy"] == pytest.approx(1.02 * 0.99 - 1)
    assert "to_jsonb(t) ->> 'spy_at_equity'" in ys.EQUITY_SQL                    # the query works before the column exists


def test_intervals_starting_on_a_backfilled_row_are_labelled_approximate():
    days = (date(2026, 12, 3), date(2026, 12, 4), date(2026, 12, 7), date(2026, 12, 8))
    got = ys.compare([(d, 100_000.0, 100.0, 100.0 + i) for i, d in enumerate(days)], days[1], 1.0)
    assert got["sessions"] == 3 and got["spy_timed"] == 3 and got["spy_approximate"] == 2            # starting 3 and 4 Dec; 7 Dec is a real read
    assert ys.compare([(d, 100_000.0, 100.0) for d in days], days[1], 1.0)["spy_approximate"] == 0
