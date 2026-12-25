"""Agent calls followed over 1 to 20 sessions, the shadow confidence and the figure check (24 December 2026)."""
import asyncio
import random
from datetime import date, datetime, timedelta, timezone

import pytest

from services.agents import call_horizons_job as job
from services.agents.grades_v2_job import GradesV2Job
from shared.utils import call_confidence as cc
from shared.utils import call_horizons as ch
from shared.utils import figure_check as fc
from shared.utils.preregistered_reads import AGENT_CALLS_SINCE, AGENT_FIRST_LOOK

SESSIONS = [d for i in range(700) if (d := date(2026, 1, 5) + timedelta(days=i)).weekday() < 5]


def _noon(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 17, tzinfo=timezone.utc)


# ── the held-back sample ───────────────────────────────────────────────────

def test_the_december_sample_is_left_out_until_the_owner_says_the_read_is_done(monkeypatch):
    monkeypatch.delenv(ch.RELEASE_ENV, raising=False)
    macro, quant = "macro_intelligence_engine", "quant_trading_engine"
    assert ch.held_back(AGENT_CALLS_SINCE, 24, macro)
    assert not ch.held_back(AGENT_CALLS_SINCE - timedelta(seconds=1), 24, macro) and not ch.held_back(AGENT_CALLS_SINCE, 168, macro)
    monkeypatch.setenv(ch.RELEASE_ENV, "1")               # the first look only: an agent still collecting stays unread (25 Dec 2026)
    assert ch.december_read_done() and not ch.held_back(AGENT_CALLS_SINCE, 24, macro)
    assert ch.held_back(AGENT_CALLS_SINCE, 24, quant) and ch.held_back(AGENT_CALLS_SINCE, 24, "stock_correlation_agent")
    monkeypatch.setenv(ch.RELEASE_ENV, "all")
    assert ch.december_read_done() and not ch.held_back(AGENT_CALLS_SINCE, 24, quant)


def test_the_graded_agents_page_leaves_the_december_sample_out_too(monkeypatch):
    class _Db:
        async def query(self, sql, *_a):
            if "agent_predictions" not in sql:
                return [{"day": d, "ticker": "SPY", "open": 1, "close": 1} for d in SESSIONS]
            days = [d for d in SESSIONS if d >= date(2026, 11, 30)][:6]
            return [{"agent_name": "macro_intelligence_engine", "h": 24, "d": d, "occurred_at": _noon(d), "direction": "up", "excess_spy": 0.02, "excess_beta": 0.02,
                     "after_call_entry": d, "after_call_beta": 0.001 * i} for i, d in enumerate(days)]

    monkeypatch.delenv(ch.RELEASE_ENV, raising=False)
    assert asyncio.run(GradesV2Job(_Db()).agent_rows()) == []
    monkeypatch.setenv(ch.RELEASE_ENV, "1")
    assert asyncio.run(GradesV2Job(_Db()).agent_rows())


# ── horizons ───────────────────────────────────────────────────────────────

def test_a_usual_move_is_the_stocks_own_past_only():
    rng = random.Random(1)
    spy = {d: 100.0 for d in SESSIONS}
    price, stock = 100.0, {}
    for d in SESSIONS:
        price *= 1 + rng.choice((-0.02, 0.02))
        stock[d] = price
    before = SESSIONS[100]
    first = ch.usual_move(stock, spy, 1.0, before)
    assert first == pytest.approx(0.02, rel=0.05)
    for d in SESSIONS[100:]:
        stock[d] *= 5                                     # what happens from the entry on must not change it
    assert ch.usual_move(stock, spy, 1.0, before) == first
    assert ch.usual_move(stock, spy, 1.0, SESSIONS[10]) is None and ch.usual_move(spy, spy, 0.0, before) is None


def _calls(edge: float, start: date, n: int, held: int = 1, seed: int = 0):
    rng = random.Random(seed)
    days = [d for d in SESSIONS if d >= start][:n]
    return [ch.HorizonCall("a", _noon(d), "down", d, held, -(edge + rng.gauss(0, 0.02)), 0.02) for d in days for _ in range(5)]


def test_registered_calls_show_only_counts_until_the_sample_is_full_and_are_then_judged_on_it_alone():
    start = ch.REGISTERED_FROM.date() + timedelta(days=1)
    short = ch.horizon_rows(_calls(0.02, start, 39))[0]
    assert short["entry_sessions"] == 39 and short["verdict"] == "not judged yet" and "mean_bps" not in short
    full = ch.horizon_rows(_calls(0.02, start, 41))[0]
    assert full["entry_sessions"] == 40 and full["verdict"] == "right at this horizon" and full["mean_usual_moves"] > 0.7
    assert ch.horizon_rows(_calls(-0.02, start, 40))[0]["verdict"] == "wrong at this horizon"


def test_earlier_calls_are_shown_but_never_judged():
    row = ch.horizon_rows(_calls(0.05, date(2026, 3, 2), 60))[0]
    assert row["sample"] == "earlier" and row["mean_bps"] > 400 and row["verdict"] == "exploratory, not judged"


def test_calls_with_no_skill_rarely_pass_even_when_their_windows_overlap():
    """One price path, a call every session held 20 sessions: neighbouring results are nearly the same number. At a bar of 3 about 5% of these passed."""
    days = [d for d in SESSIONS if d > ch.REGISTERED_FROM.date()][:120]
    verdicts = []
    for seed in range(300):
        rng = random.Random(seed)
        moves = [rng.gauss(0, 0.02) for _ in range(140)]
        rows = [ch.HorizonCall("a", _noon(d), "up", d, 20, sum(moves[i:i + 20]), 0.02) for i, d in enumerate(days)]
        verdicts.append(ch.horizon_rows(rows)[0]["verdict"])
    assert "not judged yet" not in verdicts and verdicts.count("right at this horizon") <= 3


class _Bars:
    """A database holding bars, waiting (call, horizon) pairs and what was stored."""

    def __init__(self, pairs, closes) -> None:
        self.pairs, self.closes, self.stored, self.limits, self.args = pairs, closes, {}, [], None

    async def query(self, sql, *args):
        if sql == job._PENDING_SQL:
            self.args = args
            self.limits.append(args[2])
            left = [p for p in self.pairs if self.stored.get((p["id"], p["held"]), (None,) * 5)[2] is None]
            return left[:args[2]]
        return [{"ticker": t, "day": d, "close": c} for t in args[0] for d, c in self.closes.get(t, {}).items() if args[1] <= d <= args[2]]

    async def execute(self, _sql, call, held, *rest):
        self.stored[(call, held)] = rest


def test_each_horizon_is_graded_from_the_close_after_the_call_in_even_batches():
    spy = {d: 100.0 for d in SESSIONS}
    stock = {d: 100.0 + (i % 2) + i for i, d in enumerate(SESSIONS)}
    day = SESSIONS[120]
    pairs = [{"id": i, "ticker": "AAA" if i else "HALT", "occurred_at": _noon(day), "beta_126d": 1.0, "held": h, "attempts": 0}
             for i in range(30) for h in ch.HORIZONS]
    db = _Bars(pairs, {"SPY": spy, "AAA": stock})
    out = asyncio.run(job.grade_horizons_pending(db, limit=10))
    assert out["selected"] == 150 and out["graded"] == 145 and out["no_bars"] == 5
    assert db.limits[0] == 10 and max(db.limits) == 15    # the five that cannot be priced, never the graded ones
    entry, exit_, excess, usual = db.stored[(3, 5)]
    assert (entry, exit_) == (day, SESSIONS[125]) and excess == pytest.approx(stock[SESSIONS[125]] / stock[day] - 1) and usual > 0
    assert db.stored[(0, 1)][2] is None


def test_the_grader_is_told_to_leave_the_december_sample_alone(monkeypatch):
    monkeypatch.delenv(ch.RELEASE_ENV, raising=False)
    db = _Bars([], {})
    asyncio.run(job.grade_horizons_pending(db))
    assert db.args[3:] == (False, AGENT_CALLS_SINCE, 24, [])
    monkeypatch.setenv(ch.RELEASE_ENV, "1")
    asyncio.run(job.grade_horizons_pending(db))
    assert db.args[3] is False and db.args[6] == list(AGENT_FIRST_LOOK)
    monkeypatch.setenv(ch.RELEASE_ENV, "all")
    asyncio.run(job.grade_horizons_pending(db))
    assert db.args[3] is True


# ── shadow confidence ──────────────────────────────────────────────────────

def _call(i: int, right: bool, agent: str = "a", trigger: str = "news", base: int = 0, stated: float = 0.6) -> cc.ConfidenceCall:
    entry = SESSIONS[base + i]
    return cc.ConfidenceCall(agent, _noon(entry), "up", 24, trigger, entry, SESSIONS[base + i + 1], 0.01 if right else -0.01, stated)


def test_a_figure_uses_only_what_was_known_when_the_call_was_made():
    calls = [_call(i, True) for i in range(5)]
    rows, _ = cc.replay(calls)
    assert [p for _, p, _ in rows[:2]] == [0.5, 0.5]      # the first call's exit close is on the second call's own day: not known yet at noon
    assert rows[2][1] > 0.5
    flipped, _ = cc.replay([*calls[:4], _call(4, False)])
    assert [p for _, p, _ in flipped] == [p for _, p, _ in rows]


def test_a_thin_record_stays_near_even_and_a_session_counts_once():
    crowd = [_call(0, True)] * 50
    _, record = cc.replay(crowd)
    assert record.sessions(("a",)) == 1 and 0.5 < record.chance(("a", "24", "news")) < 0.56
    _, long_record = cc.replay([_call(i, i % 10 < 7) for i in range(200)])
    assert 0.64 < long_record.chance(("a", "24", "news")) < 0.70


def test_the_shadow_beats_an_overconfident_figure_and_is_judged_only_on_a_full_registered_sample():
    base = next(i for i, d in enumerate(SESSIONS) if d > ch.REGISTERED_FROM.date())
    history = [_call(i, i % 2 == 0, stated=0.9) for i in range(150)]
    short = cc.confidence_report([*history, *[_call(i, i % 2 == 0, base=base, stated=0.9) for i in range(20)]])
    assert short["registered"]["verdict"] == "not judged yet" and "brier_shadow" not in short["registered"]
    assert short["earlier"]["brier_shadow"] < short["earlier"]["brier_today"] and short["earlier"]["verdict"] == "exploratory, not judged"
    assert short["now"][0]["agent"] == "a" and abs(short["now"][0]["chance_right"] - 0.5) < 0.03


# ── figures ────────────────────────────────────────────────────────────────

def test_figures_not_in_the_input_are_listed_and_names_dates_and_times_are_not_claims():
    given = "Revenue rose 12.4% to $3.1B on 2026-12-22 at 14:30. Usual day 1.80%."
    answer = {"ticker": "A12", "event_id": "99 77", "summary": "Revenue rose 12.4% to $3.1B on 2026-12-19 by 09:45.", "risks": [{"text": "Margin of 41% may fall 1.8%"}],
              "conviction": 0.6}
    got = fc.check_answer(answer, given, "run-1")
    assert got.checked == 4 and got.unsupported == ["41%"]
    assert fc.check_answer({"summary": "12.4%"}, given, "run-1").inputs is None


def test_the_input_is_kept_for_a_share_of_the_flagged_answers_only():
    kept = [fc.check_answer({"s": "77%"}, "nothing", f"r{i}").inputs for i in range(1000)]
    assert 60 <= sum(k == "nothing" for k in kept) <= 140


def test_one_failing_report_leaves_the_others(monkeypatch):
    class _Db:
        async def query(self, sql, *_a):
            if sql == job._FIGURES_SQL:
                raise RuntimeError("no such column")
            return []

    out = asyncio.run(job.reports(_Db()))
    assert out["horizons"] == [] and "now" in out["confidence"] and "figures" not in out
