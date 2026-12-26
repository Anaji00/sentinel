"""The reasoning changes of 24 Dec 2026 that wait for the owner: off they change nothing, on they do what they say."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from services.reasoning import scenario_generator as sg
from shared.utils import alert_evidence, evidence_trail, reasoning_switches
from shared.utils.ollama import InferenceError, before_local_inference
from shared.utils.waiting_alerts import WaitingAlerts
from tests.test_scenario_prompt_evidence import HOSTED, _cluster, _context, _events

RECORD = {"evidence": {"v": 1, "items": [], "order": "evidence_first", "gap_minutes": 12.0, "distinct_events": 3, "independent_sources": 2,
                       "confidence_one_story": 0.61, "rule_vs_earlier": None, "rule_rarity": {"weeks_matched": 1, "weeks_checked": 4}}}


@pytest.fixture(autouse=True)
def _all_off(monkeypatch):
    for name in reasoning_switches.ALL:
        monkeypatch.delenv(name, raising=False)
    for name in ("LLM_HOSTED_MODE", "LLM_ROUTES", "LLM_FALLBACKS", "LLM_FALLBACK_SITES"):
        monkeypatch.delenv(name, raising=False)


def _answer(schema, mechanism="NVDA sweep of 3000 contracts", headline="NVDA sweep", **kw):
    def signal(what):
        return {"entity": "NVDA", "observable": what, "comparator": "above", "threshold": 5, "unit": "%"}

    return schema(headline=headline, significance="s", confidence_overall=80, confidence_rationale="r", recommended_monitoring=["NVDA"],
                  hypotheses=[{"label": f"h{i}", "probability": p, "mechanism": mechanism, "watch_signals": [signal(f"price rise {i}")],
                               "deny_signals": [signal(f"price drop {i}")], "time_horizon": "72h", **kw} for i, p in enumerate((60, 30, 10))])


def _run(monkeypatch, infer, model=HOSTED, cluster=None, stored=None, **answer):
    """(scenario, context, the calls the model received, the generator)."""
    monkeypatch.setenv("SCENARIO_MODEL", model)
    calls = []

    class DB:
        async def query(self, sql, *_a):
            return [{"metrics_summary": stored}] if "FROM correlations" in sql and stored else []

    async def seen(**kw):
        calls.append(kw)
        return await infer(kw) if infer else _answer(kw["schema"], **answer)

    async def learnt(_model):                              # asked before a local model's prompt is sized
        pass

    monkeypatch.setattr(sg, "OllamaClient", lambda *a, **k: SimpleNamespace(infer=seen, learn_context_window=learnt))
    gen = sg.ScenarioGenerator(DB())
    gen._get_session = lambda: None
    context = _context(_events(4))
    scenario = asyncio.run(gen.generate(cluster or _cluster(), context, []))
    return scenario, context, calls, gen


# -- off -----------------------------------------------------------------------

def test_every_switch_is_off_and_needs_a_one(monkeypatch) -> None:
    assert not any(reasoning_switches.on(n) for n in reasoning_switches.ALL) and reasoning_switches.in_prompt() == []
    monkeypatch.setenv(reasoning_switches.CITE_EVIDENCE, "true")
    assert not reasoning_switches.on(reasoning_switches.CITE_EVIDENCE)


def test_off_the_writer_is_sent_what_it_was_sent_before(monkeypatch) -> None:
    scenario, context, (call,), _ = _run(monkeypatch, None, cluster=_cluster(metrics_summary=RECORD), stored=RECORD)
    assert scenario and call["schema"] is sg.ScenarioOutput and call["user_prompt"] == context["writer_prompt"]
    assert "[E1]" not in call["user_prompt"] and "separate event" not in call["user_prompt"] and "writer_citations" not in context


# -- the prompt fits the model that answers --------------------------------------

def test_a_refused_route_gets_a_prompt_built_for_the_local_model(monkeypatch) -> None:
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=groq/openai/gpt-oss-120b")

    async def infer(kw):
        if kw.get("allow_hosted", True):
            await before_local_inference.get()()              # where the client stands when every hosted step has refused
        return _answer(kw["schema"])

    scenario, context, (hosted, local), _ = _run(monkeypatch, infer, model="qwen2.5:3b")
    limit = sg.deliverable_prompt_chars("qwen2.5:3b", sg.SCENARIO_TOKEN_BUDGET)
    assert scenario and local["allow_hosted"] is False and context["writer_prompt"] == local["user_prompt"]
    assert len(local["user_prompt"]) < len(hosted["user_prompt"])
    assert "=== TASK ===" in local["user_prompt"] and sg._writer_prompt_chars("qwen2.5:3b", local=True) == limit
    assert before_local_inference.get() is None


def test_a_scenario_the_quota_had_no_room_for_is_named(monkeypatch) -> None:
    async def infer(_kw):
        raise InferenceError("Hosted model unavailable")

    scenario, _, _, gen = _run(monkeypatch, infer)
    assert scenario is None and gen.lost_to_quota == {"c-1"}


# -- citations -------------------------------------------------------------------

def test_on_the_evidence_is_numbered_and_the_ids_reach_the_trail(monkeypatch) -> None:
    monkeypatch.setenv(reasoning_switches.CITE_EVIDENCE, "1")
    _, context, (call,), _ = _run(monkeypatch, None, evidence=["E2", "[E999]"])
    items = evidence_trail.items_of(context["writer_prompt"], {})
    assert "[E1]" not in context["writer_prompt"], "the kept prompt is the plain one, which the number checks read"
    for n, item in enumerate(items, 1):
        assert any(f"[E{n}] " in line and item["text"] in line for line in call["user_prompt"].splitlines())
    assert len(sg.SCENARIO_SYSTEM_PROMPT) + len(call["user_prompt"]) <= sg.HOSTED_PROMPT_CHARS
    scenario = SimpleNamespace(headline="", significance="", hypotheses=[], confidence_rationale="")
    trail = evidence_trail.build(scenario, context["writer_prompt"], {}, [], context["writer_citations"])
    assert trail["writer_citations"][0] == {"items": ["e2"], "unknown": ["e999"]} and trail["items"]["e2"]["text"]


# -- what the match rests on -----------------------------------------------------

def test_on_the_match_record_is_worded_and_the_stored_row_wins(monkeypatch) -> None:
    monkeypatch.setenv(reasoning_switches.MATCH_RECORD, "1")
    live = {"evidence": {k: v for k, v in RECORD["evidence"].items() if k != "rule_rarity"}}
    _, _, (call,), _ = _run(monkeypatch, None, cluster=_cluster(metrics_summary=live), stored=RECORD)
    assert "3 separate event(s) stand behind the trigger" in call["user_prompt"] and "from 2 source(s)" in call["user_prompt"]
    assert "In 1 of the 4 earlier weeks" in call["user_prompt"] and "0.61" not in call["user_prompt"]
    assert alert_evidence.match_record(None) == [] == alert_evidence.match_record({"evidence": {}})
    assert not any("weeks" in line for line in alert_evidence.match_record(live)), "not checked is not mentioned"


# -- the market's price ----------------------------------------------------------

def test_on_the_writer_starts_from_the_market_that_names_the_subject(monkeypatch) -> None:
    def trade(question, p, volume=2e6, **kw):
        return {"source": "polymarket", "data": {"question": question, "yes_probability": p, "total_volume": volume, **kw}}

    rows = [trade("Will NVDA close above $300 in January?", 0.37), trade("Will NVDA split its stock?", 0.05, 9e6), trade("NVDA by Friday?", 0.5, 1e6),
            trade("Thin?", 0.4, 10.0)]
    asked = []

    async def query(self, sql, *args):
        if "prediction_market_trade" not in sql:
            return []
        asked.append(args)
        return rows

    plain = _run(monkeypatch, None)[2][0]["user_prompt"]
    assert "Prediction markets" not in plain and "start that hypothesis" not in plain
    monkeypatch.setenv(reasoning_switches.MARKET_FIRST, "1")
    assert reasoning_switches.in_prompt() == [reasoning_switches.MARKET_FIRST], "left out of the stock-facts comparison"
    assert _run(monkeypatch, None)[2][0]["user_prompt"] == plain, "no market, no change"
    gen = sg.ScenarioGenerator(type("DB", (), {"query": query})())
    lines = asyncio.run(gen._market_prices(_cluster(), []))
    assert asked and [("yes 5%" in lines[0], "$9.0m" in lines[0]), ("yes 37%" in lines[1], "$2.0m" in lines[1])] == [(True, True)] * 2 and len(lines) == 2
    prompt = gen._build_user_prompt(_cluster(), {**_context(_events(4)), "market_prices": lines}, [], _events(4))
    assert all(line in prompt for line in lines) and "start that hypothesis from the market's price" in prompt
    assert len(sg.SCENARIO_SYSTEM_PROMPT) + len(prompt) <= sg.HOSTED_PROMPT_CHARS


# -- the stricter number check ---------------------------------------------------

def test_on_a_headline_with_the_wrong_direction_is_capped_and_says_why(monkeypatch) -> None:
    told = _cluster(description="NVDA fell 5.3% on the day")
    wrong = dict(cluster=told, headline="NVDA rose 5.3%", mechanism="NVDA sweep of 3000 contracts")
    monkeypatch.setenv("SCENARIO_MOVE_CHECK", "0")
    before = _run(monkeypatch, None, **wrong)[0]
    monkeypatch.setenv(reasoning_switches.UNITS_GATE, "1")
    after = _run(monkeypatch, None, **wrong)[0]
    assert before.confidence_overall > sg.UNSUPPORTED_CONFIDENCE_CAP == after.confidence_overall and "5.3%" in after.confidence_rationale
    right = _run(monkeypatch, None, **{**wrong, "headline": "NVDA fell 5.3%"})[0]
    assert right.confidence_overall == before.confidence_overall


# -- the waiting list ------------------------------------------------------------

def test_a_full_list_drops_the_newcomer_unless_it_is_ranked() -> None:
    waiting = WaitingAlerts(rank=float, limit=2)
    assert waiting.add("a", 1) is None and waiting.add("b", 5) is None
    assert waiting.add("c", 9) == 9, "first come, first kept"
    assert waiting.add("c", 9, ranked=True) == 1 and waiting.add("d", 2, ranked=True) == 2
    assert waiting.add("b", 6) is None, "the same alert again takes no second place"
    assert waiting.take_all() == [("b", 6), ("c", 9)] and len(waiting) == 0


def test_an_alert_gets_one_second_try() -> None:
    waiting = WaitingAlerts(rank=float)
    assert waiting.grant_second_try("a") and waiting.on_second_try("a") and not waiting.grant_second_try("a")
    for i in range(400):
        waiting.grant_second_try(str(i))
    assert len(waiting._second_tries) == 200 and not waiting.on_second_try("a")


# -- sizing ----------------------------------------------------------------------

@pytest.mark.parametrize("switch,holds,ratio,expected", [
    (None, None, 2.0, 2.0),            # off: as it was
    ("1", None, 2.0, 1.0),             # too few later trades to say: no credit above even
    ("1", False, 2.0, 1.0),
    ("1", True, 2.0, 2.0),
    ("1", False, 0.6, 0.6),            # a poor ratio still shrinks the size
])
def test_a_payoff_ratio_above_one_needs_later_data_once_on(monkeypatch, switch, holds, ratio, expected) -> None:
    import json

    from services.agents.quant_trading_engine import BACKTEST_STRATEGIES, QuantTradingEngine

    if switch:
        monkeypatch.setenv(reasoning_switches.PAYOFF_LATER_DATA, switch)
    report = {"data_provenance": "authentic_market_data", "performance_metrics": {"total_trades": 40}, "risk_metrics": {"payoff_ratio": ratio},
              "validation_gate": {"later_data": {"holds": holds}}}

    class Raw:
        async def get(self, key):
            return json.dumps(report) if BACKTEST_STRATEGIES[0] in key else None

    engine = SimpleNamespace(redis=SimpleNamespace(raw=Raw()))
    assert asyncio.run(QuantTradingEngine._fetch_realized_payoff_ratio(engine, "NVDA")) == expected
