"""The forward record of H2 (steady beta), built from the stored B1 weights; nothing is computed before 126 sessions."""
from datetime import date, timedelta

import numpy as np
import pytest

from scripts import grade_steady_beta as sb
from scripts import trial_quant_theories as th

DAYS = [date(2026, 5, 1) + timedelta(days=i) for i in range(400)]
START_I = DAYS.index(sb.START)


def _closes():
    rng = np.random.default_rng(5)
    m = rng.normal(0, 0.01, len(DAYS))
    out = {}
    for name, beta in (("SPY", 1.0), ("HI", 1.5), ("LO", 0.75)):
        out[name] = dict(zip(DAYS, 100 * np.cumprod(1 + beta * m)))
    return out


def _rows(n):
    return {d: {"weights": {"B1": {"HI": 0.5, "LO": -0.5}}} for d in DAYS[START_I:START_I + n]}


def test_betas_come_from_closes_up_to_the_day_and_unknown_is_one():
    c = _closes()
    assert sb.name_beta("HI", c, DAYS[START_I]) == pytest.approx(1.5, abs=1e-6)
    assert sb.name_beta("NEW", c, DAYS[START_I]) == 1.0


def test_both_books_keep_the_long_side_at_one_and_h2_sets_the_short():
    got = sb.books(_rows(3), _closes())[sb.START]["weights"]
    assert got["B1"] == pytest.approx({"HI": 1.0, "LO": -0.4})
    assert got["F5"]["HI"] == pytest.approx(1.0) and got["F5"]["LO"] == pytest.approx(-th.steady_short(1.5, 0.75))


def test_rows_before_the_start_are_ignored_and_nothing_is_read_early():
    rows = {**_rows(100), DAYS[START_I - 1]: {"weights": {"B1": {"HI": 0.5, "LO": -0.5}}}}
    got = sb.grade(rows, DAYS[START_I - 5:], _closes())
    assert got["rows"] == 100 and "too early" in got["status"] and "books" not in got


def test_the_reading_at_126_sessions():
    got = sb.grade(_rows(140), DAYS[START_I:START_I + 140], _closes())
    assert got["status"] == "registered reading" and got["bars"]["beta_nearer_0.6"] is True and set(got["books"]) == {"fixed", "steady"}
