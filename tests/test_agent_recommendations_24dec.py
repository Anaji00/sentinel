"""What the agent layer reviews of 24 December 2026 recommended: the fuller evidence card in shadow, evidence cited per call, the test that may be read every
day, the stock agent against its free rule, promotion of a side series, and the figure check for jobs that ask a model directly."""
from __future__ import annotations

import asyncio
import json
import logging
import random
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.agents import call_horizons_job as chj
from services.agents import edge_validator as ev
from services.agents import figure_log
from services.agents import filing_extractor as fe
from services.agents import fuller_answer as fa
from services.agents import prediction_scoring as ps
from services.agents.stock_correlation_agent import DynamicCorrelationAssessment
from shared.utils import early_stop as es
from shared.utils import fuller_card as fc
from shared.utils import stock_agent_reads as reads
from shared.utils import stock_evidence as se
from shared.utils import switches
from shared.utils.call_horizons import HorizonCall
from shared.utils.inference_budget import InferenceShed
from shared.utils.ollama import before_local_inference, last_answered_by

UTC = timezone.utc
WED = datetime(2027, 1, 13, 15, 0, tzinfo=UTC)              # a Wednesday, 10:00 in New York
DAYS = [date(2027, 1, d) for d in (8, 11, 12)]
STOCK, SPY = dict(zip(DAYS, (100.0, 102.0, 110.0))), dict(zip(DAYS, (500.0, 505.0, 505.0)))


# ── the fuller card ─────────────────────────────────────────────────────────

def _live_card():
    return se.build_card("ACME", [], tape={"d1": 0.01, "d5": 0.02, "d20": 0.03, "vol": 0.02}, cp_rank=0.9, headlines=["Acme wins"])


def test_a_move_is_measured_from_the_last_close_before_the_item() -> None:
    monday_evening = datetime(2027, 1, 11, 22, 0, tzinfo=UTC)                      # 17:00 in New York: Monday's close is already in
    assert fc.moved_since(monday_evening, STOCK, SPY) == pytest.approx(110 / 102 - 1)
    monday_noon = datetime(2027, 1, 11, 17, 0, tzinfo=UTC)
    assert fc.moved_since(monday_noon, STOCK, SPY) == pytest.approx(0.10 - 0.01)
    assert fc.moved_since(WED, STOCK, SPY) is None                                  # nothing has closed since


def test_the_fuller_card_adds_other_layers_and_dates_the_news() -> None:
    at = datetime(2027, 1, 11, 22, 0, tzinfo=UTC)
    card = fc.extend(_live_card(), STOCK, SPY,
                     alerts=[{"rule_name": "Insider cluster", "at": at, "evidence": {"distinct_events": 4, "independent_sources": 2,
                                                                                     "rule_rarity": {"weeks_checked": 4, "weeks_matched": 1}}}],
                     guidance={"direction": "raised", "summary": 'We "raise" our outlook', "at": at},
                     filings=[{"at": at, "item_text": {"9.01": "Exhibits", "5.02": "The chief financial officer resigned."}, "release_text": None}],
                     board={"readings": [{"kind": "options_flow", "count": 6, "usual": 0.5}]}, headlines=[{"headline": "Acme wins", "at": at}])
    assert [e["id"] for e in card] == [f"E{i + 1}" for i in range(len(card))]
    assert [e["kind"] for e in card] == ["own_move", "call_put_spread", "alert", "guidance", "filing", "board", "news"]
    text = se.card_lines(card)
    assert "4 separate observations from 2 sources" in text and "in 1 of the 4 weeks before" in text and "+7.8% against SPY" in text
    assert "chief financial officer resigned" in text and "Exhibits" not in text and "2027-01-11 17:00 New York" in text
    assert "quoted text, unverified" in text and fc.added(card) == ["alert", "guidance", "filing", "board"] and fc.added(_live_card()) == []


def test_one_ask_in_three_is_the_control_and_nothing_can_choose_it() -> None:
    arms = [fc.arm_for(f"T{i}", date(2027, 1, 4) + timedelta(days=i % 40)) for i in range(3000)]
    assert 0.30 < arms.count(fc.REPEAT) / 3000 < 0.37 and fc.arm_for("acme", DAYS[0]) == fc.arm_for("ACME", DAYS[0])


def test_the_report_counts_the_control_and_judges_returns_once() -> None:
    sessions, d = [], date(2027, 1, 4)
    while len(sessions) < 160:
        if d.weekday() < 5:
            sessions.append(d)
        d += timedelta(days=1)
    rng = random.Random(5)
    spy, own = {s: 100.0 for s in sessions}, {}
    price = 100.0
    for s in sessions:
        own[s] = price
        price *= 1.01 + rng.gauss(0, 0.005)
    rows = []
    for s in sessions[:130]:
        at = datetime(s.year, s.month, s.day, 15, 0, tzinfo=UTC)
        rows += [fc.ShadowAnswer(at, "ACME", fc.FULLER, "neutral", "up", True, True), fc.ShadowAnswer(at, "ACME", fc.REPEAT, "up", "up", False, True),
                 fc.ShadowAnswer(at, "ACME", fc.REPEAT, "up", "down", False, False)]              # another model: left out
    out = fc.report(rows, {"ACME": own, "SPY": spy}, sessions)
    assert out["fuller"]["differ"] == 1.0 and out["repeat"] == {"answers": 130, "differ": 0.0, "opposite": 0.0} and out["changes_the_answer"] is True
    assert out["returns"]["entry_sessions"] == 126 and out["returns"]["verdict"] == "better than the live card"
    early = fc.report(rows[:60], {"ACME": own, "SPY": spy}, sessions)
    assert early["changes_the_answer"] is None and early["returns"]["verdict"] == "not judged yet" and "mean_bps" not in early["returns"]


# ── asking it ───────────────────────────────────────────────────────────────

class _Raw:
    def __init__(self) -> None:
        self.sets, self.kv = {}, {}

    async def scard(self, k):
        return len(self.sets.get(k, ()))

    async def sismember(self, k, v):
        return v in self.sets.get(k, ())

    async def sadd(self, k, v):
        new = v not in self.sets.setdefault(k, set())
        self.sets[k].add(v)
        return int(new)

    async def expire(self, k, s):
        return True

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None, nx=False):
        if nx and k in self.kv:
            return None
        self.kv[k] = v
        return True


class _Db:
    def __init__(self, broken=()) -> None:
        self.saved, self.broken = [], broken

    async def execute(self, sql, *args):
        if any(b in sql for b in self.broken):
            raise RuntimeError("no such column")
        self.saved.append((sql, args))


class _Llm:
    def __init__(self, **answer) -> None:
        self.asked, self.answer, self.wants_local = [], answer, False

    def is_circuit_open(self, model):
        return False

    async def infer(self, **kw):
        self.asked.append(kw)
        if self.wants_local:
            await before_local_inference.get()()
        last_answered_by.set(kw["model"])
        base = dict(macro_asset="TLT", equity_ticker="ACME", correlation_type="x", agentic_rationale="It moved.", transmission_channel="rates",
                    key_risk="none", invalidation="a fall", expected_direction="up", evidence_for=["E3"], conviction=0.9)
        return SimpleNamespace(**{**base, **self.answer}, model_dump=lambda mode="json": {"agentic_rationale": "It moved."})


@pytest.fixture
def asked(monkeypatch):
    card = _live_card()
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "1")
    monkeypatch.setattr(fa.fc, "arm_for", lambda t, d: fc.FULLER)

    async def room(*a, **k):
        assert k["reserve"] == fa.HOSTED_RESERVE
        return True

    monkeypatch.setattr(fa.hosted_llm, "has_capacity", room)
    return fa.Asked("ACME", "TLT", "system", f"Before\n{se.card_lines(card)}\nAfter", card, "neutral", 0.4, "groq/x", WED)


def _agent(llm, db=None, alerts=1):
    async def read(name, sql, *args):
        if name == "fuller_alerts":
            return [{"rule_name": "Insider cluster", "at": "2027-01-11T22:00:00+00:00", "evidence": json.dumps({"distinct_events": 4, "independent_sources": 2})}] * alerts
        if name == "fuller_closes":
            return [{"ticker": t, "day": d.isoformat(), "close": v} for t, s in (("ACME", STOCK), ("SPY", SPY)) for d, v in s.items()]
        return []
    return SimpleNamespace(name="stock_correlation_agent", redis=SimpleNamespace(raw=_Raw()), db=db or _Db(), _llm=llm, _read=read)


def _stored(agent):
    return [a for sql, a in agent.db.saved if "agent_fuller_answers" in sql]


def test_the_second_answer_is_stored_apart_and_asked_once_a_day(asked) -> None:
    llm = _Llm()
    agent = _agent(llm)
    assert asyncio.run(fa.ask(agent, asked, DynamicCorrelationAssessment, 500)) == fc.FULLER
    call = llm.asked[0]
    assert call["model"] == "groq/x" and call["max_retries"] == 1 and call["fallback_model"] is None
    assert call["user_prompt"].startswith("Before\n  E1") and call["user_prompt"].endswith("\nAfter") and "Insider cluster" in call["user_prompt"]
    row = _stored(agent)[0]
    assert row[1:4] == ("ACME", "TLT", "fuller") and row[4] == "neutral" and row[7] == "up" and row[8] == se.MAX_FORECAST_CONVICTION
    assert row[10] == ["alert"] and row[11] == ["alert"]
    assert not [1 for sql, _ in agent.db.saved if "agent_predictions" in sql]
    assert asyncio.run(fa.ask(agent, asked, DynamicCorrelationAssessment, 500)) is None and len(llm.asked) == 1


def test_the_control_asks_the_live_question_again(asked, monkeypatch) -> None:
    monkeypatch.setattr(fa.fc, "arm_for", lambda t, d: fc.REPEAT)
    llm = _Llm(evidence_for=["E1"])
    agent = _agent(llm)
    assert asyncio.run(fa.ask(agent, asked, DynamicCorrelationAssessment, 500)) == fc.REPEAT
    assert llm.asked[0]["user_prompt"] == asked.prompt and _stored(agent)[0][10:12] == (["own_move"], [])


@pytest.mark.parametrize("answer", [{"evidence_for": ["E9"]}, {"agentic_rationale": "Revenue rose 41.7% and margin 63.2% and orders 88.8%."}])
def test_the_live_answer_s_rules_apply_to_the_second_one(asked, answer) -> None:
    agent = _agent(_Llm(**answer))
    asyncio.run(fa.ask(agent, asked, DynamicCorrelationAssessment, 500))
    assert _stored(agent)[0][7] == "neutral"


def test_it_is_not_asked_before_the_december_read_nor_of_a_local_model_nor_without_news(asked, monkeypatch) -> None:
    llm = _Llm()
    assert asyncio.run(fa.ask(_agent(llm, alerts=0), asked, DynamicCorrelationAssessment, 500)) is None
    assert asyncio.run(fa.ask(_agent(llm), asked._replace(answered_by="qwen3:4b"), DynamicCorrelationAssessment, 500)) is None
    full = _agent(llm)
    full.redis.raw.sets[fa.DAY_KEY.format(day="2027-01-13")] = {f"T{i}" for i in range(fa.PER_DAY)}
    assert asyncio.run(fa.ask(full, asked, DynamicCorrelationAssessment, 500)) is None
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "")
    assert asyncio.run(fa.ask(_agent(llm), asked, DynamicCorrelationAssessment, 500)) is None
    assert llm.asked == []


def test_a_refused_hosted_model_never_becomes_a_local_call(asked) -> None:
    llm = _Llm()
    llm.wants_local = True
    agent = _agent(llm)
    with pytest.raises(InferenceShed):
        asyncio.run(fa.ask(agent, asked, DynamicCorrelationAssessment, 500))
    asyncio.run(fa.ask_beside(_agent(llm), asked, DynamicCorrelationAssessment, 500))     # contained: the live answer is already out
    assert _stored(agent) == []


# ── evidence cited per call, and promotion ──────────────────────────────────



def _scorer(db):
    from services.agents.base import SentinelAgent

    class Agent(SentinelAgent):
        output_topic = None

        async def handle(self, message):
            return None

    agent = Agent.__new__(Agent)
    agent.name, agent.db, agent.redis, agent.logger = "stock_correlation_agent", db, SimpleNamespace(raw=_Raw()), logging.getLogger("t")
    return agent


def _prediction(strategy=None, **features):
    return ps.AgentPrediction(agent_name="stock_correlation_agent", ticker="ACME", direction="up", conviction=0.5, entry_price=10.0,
                              time_horizon_hours=24, strategy=strategy, features=features)


def test_what_a_call_cited_is_stored_by_kind_and_cannot_lose_the_call() -> None:
    card = _live_card()
    assert se.cited_kinds(["E3", "E1", "E7"], card) == ["own_move", "news"] and "kind" not in se.card_lines(card)
    db = _Db()
    asyncio.run(_scorer(db)._persist_pending_prediction(_prediction(evidence_cited=["own_move"])))
    assert [sql.split()[0] for sql, _ in db.saved] == ["INSERT", "UPDATE"] and db.saved[1][1][1] == ["own_move"]
    broken = _Db(broken=("evidence_cited",))
    asyncio.run(_scorer(broken)._persist_pending_prediction(_prediction(evidence_cited=["own_move"])))
    assert len(broken.saved) == 1
    plain = _Db()
    asyncio.run(_scorer(plain)._persist_pending_prediction(_prediction()))
    assert len(plain.saved) == 1


def test_the_kinds_do_not_carry_over_to_the_next_message() -> None:
    ps.CURRENT_EVIDENCE_CITED.set(["news"])
    ps.set_prediction_source({"event_id": "e"})
    assert ps.CURRENT_EVIDENCE_CITED.get() is None


def test_a_side_series_speaks_only_once_the_owner_names_it(monkeypatch) -> None:
    agent, pred = _scorer(_Db()), _prediction(strategy="baseline:ACME")
    monkeypatch.delenv("AGENT_PROVEN", raising=False)
    asyncio.run(agent._publish_side_series(pred, "baseline"))
    monkeypatch.setenv("AGENT_PROVEN", "stock_correlation_agent")
    asyncio.run(agent._publish_side_series(pred, "baseline"))
    assert agent.redis.raw.kv == {}
    monkeypatch.setenv("AGENT_PROVEN", "stock_correlation_agent.baseline")
    asyncio.run(agent._publish_side_series(pred, None))
    assert agent.redis.raw.kv == {}
    asyncio.run(agent._publish_side_series(pred, "baseline"))
    (key, blob), = agent.redis.raw.kv.items()
    said = json.loads(blob)
    assert key == "sentinel:bulletins:stock_correlation_agent.baseline:signal:ACME"
    assert said["agent_name"] == "stock_correlation_agent.baseline" and said["expected_direction"] == "up" and said["ttl_seconds"] == 86400


# ── the test that may be read every day ─────────────────────────────────────

def test_looking_every_day_rarely_condemns_an_agent_that_is_worth_nothing() -> None:
    rng, bar = random.Random(11), 1.0 / es.ALPHA
    false_alarms = sum(es.wealth([rng.gauss(0, 0.7) for _ in range(250)]) >= bar for _ in range(1200))
    assert false_alarms <= 12                                                       # allowed: 0.5% of 1,200 is 6, however often it is read
    caught = sum(es.wealth([rng.gauss(-0.25, 0.7) for _ in range(250)]) >= bar for _ in range(200))
    assert caught > 150


def test_the_early_test_reads_only_new_one_session_results() -> None:
    entries = [date(2027, 1, 4) + timedelta(days=i) for i in range(200)]
    bad = [HorizonCall("a", datetime(2027, 1, 4, tzinfo=UTC), "up", d, 1, -0.02, 0.02) for d in entries]
    old = [c._replace(at=datetime(2026, 12, 24, tzinfo=UTC)) for c in bad]
    longer = [c._replace(held=5) for c in bad]
    assert es.rows(old) == [] and es.rows(longer) == []
    (row,) = es.rows(bad)
    assert row["entry_sessions"] == 200 and row["verdict"] == "stop: worse than nothing" and row["needed"] == 200.0
    assert es.rows([c._replace(excess_beta=0.02) for c in bad])[0]["verdict"] == "worth more than nothing so far"


# ── the stock agent against its rule, and by evidence ───────────────────────

def test_the_model_is_judged_against_the_rule_once_and_only_counts_show_before() -> None:
    rng = random.Random(2)
    rows = [(date(2027, 1, 4) + timedelta(days=i), 0.004 + rng.gauss(0, 0.01)) for i in range(200)]
    early = reads.against_rule(rows[:100])
    assert early["verdict"] == "not judged yet" and "mean_bps" not in early
    done = reads.against_rule(rows)
    assert done["entry_sessions"] == 126 and done["verdict"].startswith("keep") and done == reads.against_rule(rows[:126])
    assert reads.against_rule([(d, -x) for d, x in rows])["verdict"] == "stop the model's direction call"


def test_results_by_evidence_need_enough_days_before_a_figure_shows() -> None:
    calls = [("a", date(2027, 1, 1) + timedelta(days=i), 0.01, ["news", "news", "peers"] if i < 5 else ["news"]) for i in range(25)]
    news, peers = reads.cited_rows(calls)
    assert news["calls"] == 25 and news["mean_bps"] == 100.0 and peers["calls"] == 5 and "mean_bps" not in peers


def test_one_failed_report_leaves_the_others(monkeypatch) -> None:
    class Db:
        async def query(self, sql, *args):
            if "agent_fuller_answers" in sql:
                raise RuntimeError("missing table")
            return []

    out = asyncio.run(chj.reports(Db()))
    assert "fuller_card" not in out and out["early_stop"] == [] and out["against_rule"]["calls"] == 0 and out["cited_evidence"] == []


def test_reports_hold_the_december_sample_back(monkeypatch) -> None:
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "")
    row = {"agent_name": "a", "occurred_at": "2026-12-28T15:00:00+00:00", "direction": "up", "horizon_hours": 24, "after_call_entry": "2026-12-28",
           "after_call_beta": 0.01, "evidence_cited": ["news"], "entry_day": "2026-12-28", "held": 1, "excess_beta": 0.01, "usual_move": 0.02}

    class Db:
        async def query(self, sql, *args):
            return [row]

    assert asyncio.run(chj.cited_report(Db())) == [] and asyncio.run(chj.early_stop_report(Db())) == []
    assert asyncio.run(chj.against_rule_report(Db()))["calls"] == 0
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "1")   # the first look frees only its own four series (25 Dec 2026)
    assert asyncio.run(chj.cited_report(Db())) == [] and asyncio.run(chj.against_rule_report(Db()))["calls"] == 0
    monkeypatch.setenv("AGENT_DECEMBER_READ_DONE", "all")
    assert asyncio.run(chj.cited_report(Db()))[0]["calls"] == 1 and asyncio.run(chj.against_rule_report(Db()))["calls"] == 1


# ── figures, filings, edges ─────────────────────────────────────────────────

def test_a_job_s_answer_is_checked_and_a_failed_write_is_contained() -> None:
    answer = SimpleNamespace(model_dump=lambda mode="json": {"note": "Revenue rose 12% to $5 billion."})
    db = _Db()
    asyncio.run(figure_log.record_figures(db, "job", answer, "Revenue rose 12%.", "t1"))
    args = db.saved[0][1]
    assert args[0:2] == ("job", "t1") and args[3] == 2 and len(args[4]) == 1
    asyncio.run(figure_log.record_figures(_Db(broken=("model_job_checks",)), "job", answer, "", "t1"))


def test_every_job_that_asks_a_model_directly_checks_its_figures() -> None:
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[1] / "services/agents"
    # Labels and scores only, no sentences: nothing to check. The base class has its own check, stored with its telemetry.
    exempt = {"base.py", "extract_audit_job.py", "llm_news_job.py"}
    unchecked = [p.name for p in root.glob("*.py") if p.name not in exempt and "llm.infer(" in (s := p.read_text(encoding="utf-8")) and "record_figures(" not in s]
    assert unchecked == [], "call services/agents/figure_log.record_figures after the answer"


def test_a_stored_release_is_read_like_the_document_itself(monkeypatch) -> None:
    from shared.utils import eight_k_text, filing_extract

    html = "<html><p>Acme reported results.</p><p>" + "The quarter was busy. " * 30 + "The company raises its full-year revenue guidance to $5 billion.</p></html>"
    kept, cut = eight_k_text.release_text(html)
    whole = filing_extract.guidance_passages(filing_extract.text_of(html))
    assert not cut and whole and filing_extract.guidance_passages(kept).rstrip(".") == whole.rstrip(".")      # the store drops the last full stop

    class Db:
        rows = [{"release_text": kept}]

        async def query(self, sql, *args):
            assert "release_truncated IS FALSE" in sql and "text_status = 'stored'" in sql
            return self.rows

    job = fe.FilingExtractor(Db(), _Raw())

    async def documents(*a):
        raise AssertionError("the stored release needs no SEC request")

    monkeypatch.setattr(job, "_documents", documents)
    assert asyncio.run(job._stored_release("acc")) == kept
    assert "raises its full-year" in (asyncio.run(job._stored_release("acc")) or "")


def test_a_link_may_not_be_confirmed_by_the_event_it_is_tested_on(monkeypatch) -> None:
    import inspect

    monkeypatch.delenv(switches.EDGE_LATER_REACTIONS, raising=False)
    assert not switches.set_on(switches.EDGE_LATER_REACTIONS)                      # off by default: it changes which links count as confirmed
    monkeypatch.setenv(switches.EDGE_LATER_REACTIONS, "1")
    assert switches.set_on(switches.EDGE_LATER_REACTIONS)
    assert '">" if switches.set_on(switches.EDGE_LATER_REACTIONS) else ">="' in inspect.getsource(ev.validate_edges)


def test_the_first_consensus_review_runs_on_a_machine_that_has_just_started(monkeypatch) -> None:
    from services.agents import consensus_engine as ce

    engine, runs = ce.ConsensusEngine.__new__(ce.ConsensusEngine), []

    async def analyze(publish=False):
        runs.append(1)
        return ce.ConsensusReport()

    engine.analyze = analyze
    clock = SimpleNamespace(monotonic=lambda: clock.now, now=5.0)              # five seconds after the machine started
    monkeypatch.setattr(ce, "time", clock)

    async def go():
        for clock.now in (5.0, 6.0, 126.0):
            await engine.handle({})
    asyncio.run(go())
    assert len(runs) == 2
