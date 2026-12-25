"""The agent-layer changes of 24 December 2026 (reports/Agent layer changes - 24 Dec.md)."""
import asyncio
import logging
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import yaml

from services.agents import analyst_agent as aa
from services.agents import excess_grading as eg
from services.agents import prediction_scoring as ps
from services.agents.base import SentinelAgent
from services.agents.grades_v2_job import GradesV2Job
from services.reasoning.context_builder import ContextBuilder
from shared.utils import agent_clusters as ac
from shared.utils import agent_standing as st
from shared.utils import ollama
from shared.utils.excess_return import after_call_window, aligned_window, sessions_held

ROOT = Path(__file__).resolve().parents[1]
NY = ZoneInfo("America/New_York")
SESSIONS = [date(2026, 11, 30) + timedelta(days=i) for i in range(18) if (date(2026, 11, 30) + timedelta(days=i)).weekday() < 5]


def _at(day, hour):
    return datetime(day.year, day.month, day.day, hour, tzinfo=NY)


def test_a_week_long_call_is_held_seven_sessions_from_the_close_after_it():
    assert after_call_window(_at(SESSIONS[0], 11), SESSIONS, sessions_held(168)) == (SESSIONS[0], SESSIONS[7])
    assert sessions_held(24) == sessions_held(6) == sessions_held(None) == 1


def test_following_the_days_move_earns_nothing_once_the_move_before_the_call_is_left_out():
    """Pure chance: the caller says "up" when the stock is up so far. The older window credits it with that move, this one does not."""
    rng, old, new = random.Random(3), [], []
    for _ in range(3000):
        before, after, tomorrow = (rng.gauss(0, 0.012) for _ in range(3))
        closes = {SESSIONS[0]: 100.0, SESSIONS[1]: 100.0 * (1 + before + after)}
        closes[SESSIONS[2]] = closes[SESSIONS[1]] * (1 + tomorrow)
        sign, call = (1 if before > 0 else -1), _at(SESSIONS[1], 13)
        for out, (a, b) in ((old, aligned_window(call, 24, SESSIONS)), (new, after_call_window(call, SESSIONS))):
            out.append(sign * (closes[b] / closes[a] - 1))
    assert sum(old) / len(old) > 0.008 and abs(sum(new) / len(new)) < 0.001


class _GradeDb:
    """Holds agent_predictions rows and applies the pass's two updates."""

    def __init__(self, rows, bars):
        self.rows, self.bars, self.set = {r["id"]: {"after_call_attempts": 0, **r} for r in rows}, bars, {}

    async def query(self, sql, *args):
        if sql == eg._AFTER_PENDING_SQL:
            return [dict(r) for r in self.rows.values() if r["id"] not in self.set and r["after_call_attempts"] < args[0]][:args[1]]
        return [b for b in self.bars if b["ticker"] in args[0] and args[1] <= b["day"] <= args[2]]

    async def execute(self, sql, *args):
        if sql == eg._AFTER_SET_SQL:
            self.set[args[0]] = args[1:]
        elif sql == eg._AFTER_ATTEMPT_SQL:
            self.rows[args[0]]["after_call_attempts"] += 1


def _bars(ticker, closes):
    return [{"ticker": ticker, "day": d, "close": c} for d, c in zip(SESSIONS, closes)]


def test_the_grade_enters_after_the_call_and_a_stock_without_closes_is_given_up_after_three_passes():
    bars = _bars("AAA", [100, 110, 121, 121]) + _bars("SPY", [500, 505, 510.05, 510.05]) + _bars("HALT", [10])
    rows = [{"id": 1, "ticker": "AAA", "occurred_at": _at(SESSIONS[1], 11).isoformat(), "horizon_hours": 24, "beta_126d": 2.0},
            {"id": 2, "ticker": "HALT", "occurred_at": _at(SESSIONS[1], 11), "horizon_hours": 24, "beta_126d": None}]
    db = _GradeDb(rows, bars)
    got = asyncio.run(eg.grade_after_call_pending(db, limit=1))
    assert got["graded"] == 1 and got["no_bars"] == 1 and got["selected"] == 2       # one attempt a pass, however many batches
    entry, exit_, over_spy, over_beta = db.set[1]
    assert (entry, exit_) == (SESSIONS[1], SESSIONS[2]) and over_spy == pytest.approx(0.09) and over_beta == pytest.approx(0.08)
    assert asyncio.run(eg.grade_after_call_pending(db))["given_up"] == 0
    assert asyncio.run(eg.grade_after_call_pending(db))["given_up"] == 1
    assert asyncio.run(eg.grade_after_call_pending(db))["selected"] == 0


def test_monday_midday_and_the_weekend_are_one_entry_session_on_the_older_bases():
    friday, monday = date(2026, 12, 4), date(2026, 12, 7)
    calls = [_at(friday, 18), _at(date(2026, 12, 5), 12), _at(monday, 11)]
    assert {ac.graded_entry_day(SESSIONS, c, 24) for c in calls} == {friday}
    assert ac.graded_entry_day(SESSIONS, _at(monday, 17), 24) == monday


def test_the_page_carries_the_after_call_grade_clustered_by_its_own_entry(monkeypatch):
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "all")        # these made-up calls fall in the held-back sample, by an agent read alone

    class _Db:
        async def query(self, sql, *args):
            if "agent_predictions" not in sql:
                return [{"day": d, "ticker": "SPY", "open": 1, "close": 1} for d in SESSIONS]
            return [{"agent_name": "a", "h": 24, "d": d, "occurred_at": _at(d, 11), "direction": "up", "excess_spy": 0.02, "excess_beta": 0.02,
                     "after_call_entry": d, "after_call_beta": 0.001 * i} for i, d in enumerate(SESSIONS[1:6])]

    rows = {(r["basis"], r["horizon_h"]): r for r in asyncio.run(GradesV2Job(_Db()).agent_rows())}
    assert set(b for b, _ in rows) == {"excess_spy", "excess_beta", "after_call"}
    assert rows[("after_call", 24)]["mean_signed_bps"] == 20.0 and rows[("excess_beta", 24)]["mean_signed_bps"] == 200.0


class _Agent(SentinelAgent):
    async def handle(self, *a, **k):
        return None

    @property
    def output_topic(self):
        return None


def test_the_answering_model_is_stored_with_a_model_call_and_never_with_a_rule(monkeypatch):
    async def large(*a, **k):
        return True

    monkeypatch.setattr(ps, "is_large_cap", large)

    class _Raw:
        def __getattr__(self, name):
            async def call(*a, **k):
                return True if name == "set" else None
            return call

    class _Redis:
        raw = _Raw()

    class _Db:
        rows = []

        async def execute(self, sql, *a):
            if sql == ps._INSERT_PENDING_SQL:
                self.rows.append(a)

        async def query_one(self, *a):
            return None

    agent = _Agent.__new__(_Agent)
    agent.name, agent.db, agent.redis, agent.logger = "stock_correlation_agent", _Db(), _Redis(), logging.getLogger("t")

    async def run():
        ps.set_prediction_source({})
        ps.CURRENT_ANSWERED_BY.set("groq/openai/gpt-oss-20b")
        for strategy in (None, "baseline:CL=F", "disagree:XOM"):
            await agent.record_prediction(ticker="XOM", direction="up", conviction=0.6, entry_price=100.0, strategy=strategy)
        ps.set_prediction_source({})
        await agent.record_prediction(ticker="CVX", direction="up", conviction=0.6, entry_price=100.0)

    asyncio.run(run())
    column = [c.strip() for c in ps._CALL_COLUMNS.split(",")].index("answered_by")
    assert [(r[4], r[column]) for r in _Db.rows] == [
        ("stock_correlation_agent", "groq/openai/gpt-oss-20b"), ("stock_correlation_agent.baseline", None),
        ("stock_correlation_agent.disagree", "groq/openai/gpt-oss-20b"), ("stock_correlation_agent", None)]


def test_a_hosted_answer_names_its_step(monkeypatch):
    async def complete(*a, **k):
        return "{}", "gemini/gemini-3.5-flash-lite", {"done_reason": "stop"}

    async def usage(*a, **k):
        return None

    monkeypatch.setattr(ollama.hosted_llm, "route_for", lambda *a, **k: ["x"])
    monkeypatch.setattr(ollama.hosted_llm, "complete", complete)
    monkeypatch.setattr(ollama, "record_usage", usage)

    async def run():
        client = ollama.OllamaClient.__new__(ollama.OllamaClient)
        client._session = None
        await client._call_ollama("p", 0.1, "groq/openai/gpt-oss-20b")
        return ollama.last_answered_by.get()

    assert asyncio.run(run()) == "gemini/gemini-3.5-flash-lite"


def test_the_scenario_writer_is_given_an_agents_own_record():
    asked = []

    class _Db:
        async def query(self, sql, *args):
            asked.append(sql)
            return [{"agent": "stock_correlation_agent", "graded": 20, "hit_rate": 0.3}]

    out = asyncio.run(ContextBuilder(_Db())._with_records([{"agent_name": "stock_correlation_agent"}]))
    assert out[0]["agent_record"] == "right 30% of 20 graded calls in 30 days"
    where = asked[0].split("WHERE", 1)[1]
    assert "agent_name = ANY($1::text[])" in where and "%.disagree" in where and "NOT LIKE" not in where


def test_a_promotion_that_would_change_nothing_says_so(monkeypatch):
    known = ["stock_correlation_agent", "consensus_engine"]
    monkeypatch.setenv(st.PROVEN_ENV, "")
    assert st.promotion_problems(known, ["consensus_engine"]) == []
    monkeypatch.setenv(st.PROVEN_ENV, "stock_correlation_agent.baseline,stock_correlation_agent,typo")
    # Later on 24 Dec 2026 a promoted side series got its own bulletin, so naming one is no longer a mistake; one agent alone is.
    got = " | ".join(st.promotion_problems(known, ["consensus_engine"], ["baseline"]))
    assert "baseline" not in got and "typo: no such agent" in got and "consensus_engine is switched off" in got
    assert "only stock_correlation_agent is proven" in got
    monkeypatch.setenv(st.PROVEN_ENV, "stock_correlation_agent.basline")
    assert "basline: no such agent or series" in " ".join(st.promotion_problems(known, [], ["baseline"]))
    monkeypatch.setenv(st.PROVEN_ENV, "stock_correlation_agent.baseline,quant_trading_engine")
    assert st.promotion_problems([*known, "quant_trading_engine"], [], ["baseline"]) == []


def test_the_hosted_trial_ends_unless_it_is_proven(monkeypatch):
    monkeypatch.delenv(st.PROVEN_ENV, raising=False)
    shadow, local = aa.AnalystAgent.__new__(aa.AnalystAgent), aa.AnalystAgent.__new__(aa.AnalystAgent)
    shadow.name, local.name = "analyst_shadow", "analyst_agent"
    after = aa.SHADOW_UNTIL + timedelta(days=1)
    assert shadow._trial_over(after) and not shadow._trial_over(aa.SHADOW_UNTIL) and not local._trial_over(after)
    monkeypatch.setenv(st.PROVEN_ENV, "analyst_shadow")
    assert not shadow._trial_over(after)


def test_the_tier_that_runs_an_agent_is_the_one_that_switches_it_off():
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    fast, heavy = (dict(e.split("=", 1) for e in services[s]["environment"]) for s in ("agents-fast", "agents-heavy"))
    assert heavy["AGENTS_DISABLED"] == "${AGENTS_DISABLED_HEAVY:-adversarial_wargamer,analyst_agent,consensus_engine}"
    assert fast["AGENTS_DISABLED"] == "none"        # over .env, so the knowledge-graph engine stays on (owner, 13 Dec 2026)
    assert fast["STOCK_CORR_SAMPLE_ON_DISAGREEMENT"] == "${STOCK_CORR_SAMPLE_ON_DISAGREEMENT:-1}"


def test_the_schedule_runs_the_after_call_pass_after_the_beta_pass():
    src = (ROOT / "services/agents/grader.py").read_text(encoding="utf-8")
    assert src.index("await grade_beta_pending(") < src.index("await grade_after_call_pending(")
    assert "after_call_graded" in src


def test_a_backlog_is_regraded_in_even_batches_past_rows_that_cannot_be_graded(monkeypatch):
    class _Backlog:
        def __init__(self) -> None:
            self.waiting = list(range(60))
            self.batches: list = []

        async def query(self, _sql, _max_attempts, limit):
            return [{"id": i} for i in self.waiting[:limit]]

    async def grade(db, rows, out):
        db.batches.append(len(rows))
        done = {r["id"] for r in rows if r["id"] >= 3}              # the three oldest never get a price
        db.waiting = [i for i in db.waiting if i not in done]
        out["graded"] += len(done)

    monkeypatch.setattr(eg, "_grade_after_call", grade)
    db = _Backlog()
    out = asyncio.run(eg.grade_after_call_pending(db, limit=10))
    assert db.batches == [10] * 6                                    # was 10, 20, 30: it counted the graded rows as still waiting
    assert out["selected"] == 60 and out["graded"] == 57 and db.waiting == [0, 1, 2]
