"""The second measure for the late-December agent read: it can block a registered pass and can never create one."""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from shared.utils import agent_read_check as arc
from shared.utils.preregistered_reads import AGENT_FIRST_LOOK, AGENT_FIRST_LOOK_UNTIL, AGENT_READ_NOT_BEFORE

NY = ZoneInfo("America/New_York")
HOLIDAYS = {date(2026, 11, 26), date(2026, 12, 25), date(2027, 1, 1)}
SESSIONS = [d for d in (date(2026, 11, 23) + timedelta(days=i) for i in range(45)) if d.weekday() < 5 and d not in HOLIDAYS]
LATER = AGENT_READ_NOT_BEFORE + timedelta(days=5)


def _at(day, hour, minute=0):
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=NY)


@pytest.mark.parametrize("at, entry, exit_", [
    (_at(date(2026, 12, 1), 11), date(2026, 12, 1), date(2026, 12, 2)),          # in session: today's close, not yesterday's
    (_at(date(2026, 12, 1), 16), date(2026, 12, 1), date(2026, 12, 2)),          # exactly at the close
    (_at(date(2026, 12, 1), 16, 1), date(2026, 12, 2), date(2026, 12, 3)),
    (_at(date(2026, 12, 4), 18), date(2026, 12, 7), date(2026, 12, 8)),          # Friday evening
    (_at(date(2026, 12, 5), 12), date(2026, 12, 7), date(2026, 12, 8)),          # Saturday
    (_at(date(2026, 11, 27), 14), date(2026, 11, 30), date(2026, 12, 1)),        # an hour after a half-day close
    (_at(date(2026, 12, 23), 17), date(2026, 12, 24), date(2026, 12, 28)),
])
def test_a_call_enters_at_the_first_close_after_it(at, entry, exit_):
    assert arc.after_call_window(at, SESSIONS) == (entry, exit_)


def test_a_window_that_has_not_closed_is_not_placed():
    assert arc.after_call_window(_at(date(2026, 12, 2), 11), [date(2026, 12, 1), date(2026, 12, 2)]) is None


def _sample(next_day_move, registered=0.01):
    """20 sessions of one mid-session call each; the graded move is `registered`, the session after the call moves `next_day_move`."""
    calls, stock = [], {}
    price = 100.0
    for i, d in enumerate(SESSIONS):
        stock[d] = price
        price *= 1 + next_day_move + 0.0001 * (i % 3)
    for i in range(1, 21):
        calls.append(arc.ReadCall("quant", "X", _at(SESSIONS[i], 11), "up", SESSIONS[i - 1], registered + 0.0001 * (i % 3), 1.0))
    return calls, {"X": stock, "SPY": {d: 500.0 for d in SESSIONS}}


def test_a_pass_needs_both_measures():
    calls, closes = _sample(0.01)
    assert arc.checked_read(calls, SESSIONS, closes, LATER)[0]["verdict"] == arc.CONFIRMED
    calls, closes = _sample(-0.0001)
    row = arc.checked_read(calls, SESSIONS, closes, LATER)[0]
    assert row["registered"]["verdict"] == "beats the market" and row["verdict"] == arc.BLOCKED


def test_it_never_turns_a_registered_miss_into_a_pass():
    calls, closes = _sample(0.01, registered=-0.01)
    row = arc.checked_read(calls, SESSIONS, closes, LATER)[0]
    assert row["second"]["verdict"] == "beats the market" and row["verdict"] == "trails the market"


def test_only_counts_before_the_date():
    calls, closes = _sample(0.01)
    row = arc.checked_read(calls, SESSIONS, closes, AGENT_READ_NOT_BEFORE - timedelta(days=1))[0]
    assert row["second"] is None and "mean_bps" not in row["registered"] and row["verdict"] == "not judged yet"


def test_it_waits_for_the_last_exit_and_does_not_pass_a_session_it_cannot_price():
    calls, closes = _sample(0.01)
    assert arc.checked_read(calls, SESSIONS[:21], closes, LATER)[0]["verdict"] == arc.WAITING
    del closes["X"][SESSIONS[5]]
    row = arc.checked_read(calls, SESSIONS, closes, LATER)[0]
    assert row["second"]["calls_unpriced"] == 2 and row["verdict"] == arc.UNPRICED


def test_the_market_is_taken_out_by_beta():
    call = arc.ReadCall("a", "X", _at(date(2026, 12, 1), 11), "up", date(2026, 11, 30), 0.0, 2.0)
    window = (date(2026, 12, 1), date(2026, 12, 2))
    closes = {"X": {window[0]: 100.0, window[1]: 103.0}, "SPY": {window[0]: 500.0, window[1]: 505.0}}
    assert arc.after_call_excess(call, window, closes) == pytest.approx(0.01)
    assert arc.after_call_excess(call._replace(beta=None), window, closes) is None


# ── one look (reports/Agent read timing pre-registration - 25 Dec.md) ───────

def _look(names, today=LATER, short=(), sessions=SESSIONS):
    calls, closes = _sample(0.01)
    rows = [c._replace(agent=n) for n in names for c in (calls[:19] if n in short else calls)]
    return {r["agent"]: r for r in arc.one_look(arc.checked_read(rows, sessions, closes, today), today)}


def _figures(row):
    return "mean_bps" in str(row) or "market" in row["verdict"]


def test_no_first_look_agent_shows_a_result_until_all_of_them_can_be_judged():
    late = AGENT_FIRST_LOOK[-1]
    for out in (_look(AGENT_FIRST_LOOK, short=(late,)), _look(AGENT_FIRST_LOOK[:-1])):       # one short, and one with no graded call at all
        assert not any(_figures(r) for r in out.values()) and out[AGENT_FIRST_LOOK[0]]["verdict"] == arc.HELD
        assert out[AGENT_FIRST_LOOK[0]]["sessions"] == 20
    assert all(r["verdict"] == arc.CONFIRMED for r in _look(AGENT_FIRST_LOOK).values())


def test_a_stalled_member_stops_holding_the_others_on_the_registered_date():
    late = AGENT_FIRST_LOOK[-1]
    assert not _figures(_look(AGENT_FIRST_LOOK, AGENT_FIRST_LOOK_UNTIL - timedelta(days=1), (late,))[AGENT_FIRST_LOOK[0]])
    out = _look(AGENT_FIRST_LOOK, AGENT_FIRST_LOOK_UNTIL, (late,))
    assert out[AGENT_FIRST_LOOK[0]]["verdict"] == arc.CONFIRMED and out[late]["verdict"] == arc.NOT_YET and not _figures(out[late])


def test_the_registered_measure_is_not_shown_before_the_second():
    out = _look(AGENT_FIRST_LOOK, sessions=SESSIONS[:21])
    assert not any(_figures(r) for r in out.values()) and {r["verdict"] for r in out.values()} == {arc.WAITING}


def test_every_other_agent_is_read_alone():
    out = _look((*AGENT_FIRST_LOOK, "quant_trading_engine"), short=("quant_trading_engine",))
    assert not _figures(out["quant_trading_engine"]) and _figures(out[AGENT_FIRST_LOOK[0]])
