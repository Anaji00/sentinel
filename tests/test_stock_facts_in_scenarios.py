"""The stock facts in the scenario prompt (23 Dec 2026): dated facts, 13F included, no score, and nothing pushed out by them."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services.reasoning import context_builder as cb
from services.reasoning import scenario_generator as sg
from shared.models import AlertTier, CorrelationCluster
from shared.utils import stock_brief as sb
from shared.utils import stock_context, valuation
from shared.utils import stock_section_trial as trial

TODAY = date(2026, 12, 23)
HOSTED = "groq/openai/gpt-oss-120b"


def _card(as_of: date = TODAY) -> dict:
    """Built by the functions that write the live card, so a renamed field fails here instead of reading as empty."""
    days = [as_of - timedelta(days=299 - i) for i in range(300)]
    closes = [100 + i * 0.2 for i in range(300)]
    price = valuation.price_block(days, closes, [c * 1.02 for c in closes], [c * 0.98 for c in closes], [1e6] * 300,
                                  {d: 400 + i * 0.1 for i, d in enumerate(days)})
    context = {
        "short_interest": [{"settlement_date": date(2026, 11, 28), "short_qty": 2e6, "days_to_cover": 1.9, "change_pct": 3.0}],
        "borrow": [{"day": as_of, "fee_rate": 0.31, "available": 5e6}],
        "thirteen_f": [{"period": date(2026, 6, 30), "public_day": date(2026, 8, 14), "holders": 900, "shares": 60e6},
                       {"period": date(2026, 9, 30), "public_day": date(2026, 11, 14), "holders": 950, "shares": 66e6}],
        "insider": {"through": date(2026, 9, 30), "buy_value": 2e5, "sell_value": 3.1e7, "buyers": 1, "sellers": 9},
        "surprises": [{"period": date(2026, 9, 30), "eps_actual": 1.1, "eps_estimate": 1.0, "surprise_pct": 10.0}],
        "iv": [{"day": as_of, "atm_iv": 0.48, "iv_skew": 0.02, "put_call_ratio": 0.8, "call_volume": 10, "put_volume": 8}],
    }
    snaps = [(as_of - timedelta(days=40), date(2027, 2, 24), 1.0, (2026, 4)), (as_of, date(2027, 2, 24), 1.05, (2026, 4))]
    return {"price": price, "estimates": valuation.revisions(snaps, as_of), **stock_context.blocks(context, 100e6, 30.0, as_of)}


def _facts(splits=None, ticker: str = "NVDA") -> str:
    return " | ".join(sb.stocks([{"ticker": ticker, "day": TODAY, "card": _card()}], [ticker], TODAY, splits)[0]["facts"])


def _cluster(correlation_id: str = "c-1", **kw) -> CorrelationCluster:
    return CorrelationCluster(**{**dict(
        correlation_id=correlation_id, rule_id="R", rule_name="Insider cluster", alert_tier=AlertTier.CRITICAL, trigger_event_id="e",
        supporting_event_ids=[], entity_ids=["NVDA"], entity_names=["NVIDIA"], primary_entity_id="NVDA", primary_domain="financial",
        description="Insider cluster in NVDA", tags=[], detected_at=datetime(2026, 12, 23, tzinfo=timezone.utc)), **kw})


def _id_for(arm: str) -> str:
    return next(f"c-{n}" for n in range(100) if trial.arm(f"c-{n}") == arm)


def _full_context() -> dict:
    return {
        "compressed_events_table": "EVENT " * 2000, "instrument_exposure": "EXPOSED " * 300, "recent_headlines": ["headline " * 30] * 5,
        "agent_intel_briefs": [{"brief": "agent " * 300}], "consensus_analysis": {"text": "consensus " * 300},
        "entity_graph": ["graph link " * 9] * 10,
        "stock_facts": sb.stocks([{"ticker": t, "day": TODAY, "card": _card()} for t in ("NVDA", "TSM", "AMD")], ["NVDA", "TSM", "AMD"], TODAY, {}),
    }


def _prompt(model: str, correlation_id: str, context: dict) -> str:
    gen = sg.ScenarioGenerator(None, None)
    gen.model = model
    return gen._build_user_prompt(_cluster(correlation_id), context, [{"p": "precedent " * 200}], [])


@pytest.fixture(autouse=True)
def _defaults(monkeypatch):
    monkeypatch.delenv(trial.MODE_ENV, raising=False)
    monkeypatch.setenv("LLM_HOSTED_MODE", "off")


# --- the facts ---------------------------------------------------------------------------------------------------------

def test_every_block_of_the_live_card_reaches_the_facts():
    text = _facts({})
    assert "13F at 2026-09-30: 950 institutions (+50 on the quarter) holding 66.0% of shares, shares held +10.0%" in text
    for part in ("close ", "trend up", "usual daily range", "next report 2027-02-24, EPS estimate +5.0% in 30 days", "beat estimates in 1 of 1",
                 "bought $200.0K, sold $31.0M", "short interest at 2026-11-28: 2.0% of shares, 1.9 days to cover", "borrow fee 0.3%",
                 "implied volatility 48%"):
        assert part in text, part
    assert not any(w in text.lower() for w in ("neutral", "bullish", "bearish", "conviction", "verdict", "none", "nan"))


def test_a_split_leaves_only_the_number_of_holders():
    for splits in ({"NVDA": ["2026-08-10"]}, None):                       # in the quarter, or split dates unreadable
        text = _facts(splits)
        assert "950 institutions (+50 on the quarter)" in text and "shares held" not in text
    assert "holding 66.0%" in _facts({"NVDA": ["2026-08-10"]})            # before the later quarter end: that share is still right
    after = _facts({"NVDA": ["2026-12-01"]})
    assert "holding" not in after and "% of shares" not in after and "1.9 days to cover" in after


def test_no_card_an_old_card_or_an_empty_card_is_absent_not_neutral():
    old = TODAY - timedelta(days=sb.CARD_MAX_AGE_DAYS + 1)
    rows = [{"ticker": "OLD", "day": old, "card": _card(old)}, {"ticker": "EMPTY", "day": TODAY, "card": {}},
            {"ticker": "BAD", "day": TODAY, "card": {"price": {"close": float("nan")}, "ownership": None}}]
    assert sb.stocks(rows, ["OLD", "EMPTY", "BAD", "NONE"], TODAY, {}) == []
    assert sb.block([], 5000) == ""


def test_the_block_keeps_to_its_room_and_never_cuts_a_fact():
    found = _full_context()["stock_facts"]
    whole = {f for s in found for f in s["facts"]}
    for room in (0, 100, 200, 400, 778, 1500, 5000):
        text = sb.block(found, room)
        assert len(text) <= room
        for line in text.splitlines():
            if "• " in line:
                assert all(f in whole for f in line.split(": ", 1)[1].split("; "))
    assert all("13F at" in line for line in sb.block(found, 1100).splitlines() if "• " in line)


# --- the prompt --------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("model,chars", [(HOSTED, None), ("qwen2.5:3b", 24_500)])
def test_the_section_is_shown_and_costs_the_signal_data_nothing(monkeypatch, model, chars):
    if chars:                                                             # the local model once its window is known
        monkeypatch.setattr(sg, "deliverable_prompt_chars", lambda *_: chars)
    shown, held = _full_context(), _full_context()
    with_it, without = _prompt(model, _id_for(trial.SHOWN), shown), _prompt(model, _id_for(trial.HELD_OUT), held)
    assert "=== STOCK FACTS ===" in with_it and "13F at 2026-09-30" in with_it and "Not a signal" in with_it
    assert "STOCK FACTS" not in without
    assert with_it.count("EVENT ") == without.count("EVENT ") > 100
    limit = sg._writer_prompt_chars(model) - len(sg.SCENARIO_SYSTEM_PROMPT)
    assert len(with_it) <= limit and len(without) <= limit
    for heading in ("ENTITY GRAPH", "graph link", "EXPOSED", "headline", "agent ", "consensus ", "precedent ", "Return the JSON assessment now:"):
        assert heading in with_it, heading
    assert shown["stock_section"] == {"version": 1, "arm": "shown", "tickers": ["NVDA", "TSM", "AMD"]}
    assert held["stock_section"]["arm"] == "held_out"


def test_a_window_with_no_room_drops_the_section_and_says_so(monkeypatch):
    monkeypatch.setattr(sg, "deliverable_prompt_chars", lambda *_: 4000)
    context = _full_context()
    assert "STOCK FACTS" not in _prompt("qwen2.5:3b", _id_for(trial.SHOWN), context)
    assert context["stock_section"]["arm"] == "no_room"


def test_a_hosted_writer_is_sized_by_its_own_limit_not_the_local_guess(monkeypatch):
    """Until 23 Dec 2026 every section of a hosted writer's prompt shared 512 characters."""
    assert sg._writer_prompt_chars(HOSTED) == sg.HOSTED_PROMPT_CHARS > sg.deliverable_prompt_chars(HOSTED, sg.SCENARIO_TOKEN_BUDGET)
    assert sg.HOSTED_PROMPT_CHARS // 4 + sg.SCENARIO_TOKEN_BUDGET < 8000  # Groq's free tokens a minute
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.setenv("LLM_ROUTES", f"qwen2.5:3b={HOSTED}")
    assert sg._writer_prompt_chars("qwen2.5:3b") == sg.HOSTED_PROMPT_CHARS


# --- reading the cards -------------------------------------------------------------------------------------------------

class _Raw:
    def __init__(self, exists=1, fail=False):
        self.there, self.fail = exists, fail

    async def exists(self, _key):
        if self.fail:
            raise ConnectionError("redis")
        return self.there

    async def hmget(self, _key, tickers):
        return [json.dumps(["2026-08-10"]) if t == "NVDA" else None for t in tickers]


@pytest.mark.asyncio
async def test_cards_are_read_once_for_at_most_three_stocks(monkeypatch):
    calls = []

    async def query(sql, *args):
        calls.append(args)
        now = datetime.now(timezone.utc).date()
        return [{"ticker": "NVDA", "day": now, "card": json.dumps(_card(now))}]

    async def redis():
        return SimpleNamespace(raw=_Raw())
    monkeypatch.setattr(cb, "get_redis", redis)
    builder = cb.ContextBuilder(SimpleNamespace(query=query))
    found = await builder._fetch_stock_facts(["NVDA", "TSM", "AMD", "INTC"])
    assert calls == [(["NVDA", "TSM", "AMD"], sb.CARD_MAX_AGE_DAYS)] and [s["ticker"] for s in found] == ["NVDA"]
    monkeypatch.setenv(trial.MODE_ENV, "off")
    assert await builder._fetch_stock_facts(["NVDA"]) == [] and len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", [_Raw(exists=0), _Raw(fail=True)])
async def test_unreadable_split_dates_are_unknown_not_none_recorded(monkeypatch, raw):
    async def redis():
        return SimpleNamespace(raw=raw)
    monkeypatch.setattr(cb, "get_redis", redis)
    assert await cb.ContextBuilder(None)._split_dates(["NVDA"]) is None


@pytest.mark.asyncio
async def test_a_failed_card_read_is_counted(monkeypatch):
    seen = []

    async def query(*_):
        raise ConnectionError("db")
    monkeypatch.setattr(cb, "swallowed", lambda site, *a, **k: seen.append(site))
    assert await cb.ContextBuilder(SimpleNamespace(query=query))._fetch_stock_facts(["NVDA"]) == []
    assert seen == ["reasoning.context_builder._fetch_stock_facts"]


# --- the comparison ----------------------------------------------------------------------------------------------------

def test_a_third_is_held_out_and_an_alert_keeps_its_arm(monkeypatch):
    arms = [trial.arm(f"id-{n}") for n in range(3000)]
    assert 0.30 < arms.count(trial.HELD_OUT) / 3000 < 0.37
    assert arms == [trial.arm(f"id-{n}") for n in range(3000)]
    monkeypatch.setenv(trial.MODE_ENV, "on")
    assert {trial.arm(f"id-{n}") for n in range(50)} == {trial.SHOWN}


@pytest.mark.asyncio
async def test_the_arm_is_saved_with_the_scenario():
    from services.reasoning import main as rm
    saved = []

    async def execute(_sql, *args):
        saved.append(args)
    scenario = SimpleNamespace(
        scenario_id="s", correlation_id="c", status=SimpleNamespace(value="active"), headline="h", significance="s", hypotheses=[],
        recommended_monitoring=[], confidence_overall=50, confidence_rationale="r", supporting_event_ids=[], trace_id="",
        primary_entity_id="NVDA", primary_entity_name="NVIDIA")
    section = {"version": 1, "arm": "held_out", "tickers": ["NVDA"]}
    assert await rm._save_scenario(SimpleNamespace(execute=execute), scenario, stock_section=section)
    assert await rm._save_scenario(SimpleNamespace(execute=execute), scenario)
    assert saved[0][-1]["stock_section"] == section and "stock_section" not in saved[1][-1]


def _scenarios(arm: str, n: int, threshold: float) -> list:
    claim = {"ticker": "NVDA", "kind": "price_up", "bound": "reaches", "threshold": threshold, "sessions": 5}
    return [{"arm": arm, "claims": [claim], "usual": {"NVDA": 0.02}} for _ in range(n)]


def test_the_grade_waits_for_its_size_and_then_applies_the_registered_bar():
    from shared.utils.scenario_claims import PRICE_UP
    small, big = 0.005, 0.10
    make = lambda arm, n, t: [{**s, "claims": [{**s["claims"][0], "kind": PRICE_UP}]} for s in _scenarios(arm, n, t)]  # noqa: E731
    early = trial.grade(make("shown", 200, big) + make("held_out", trial.MIN_HELD_OUT - 1, small))
    assert early["ready"] is False and "drop" not in early
    assert trial.grade(make("shown", 80, big) + make("held_out", 40, small))["passed"] is True
    same = trial.grade(make("shown", 40, big) + make("shown", 40, small) + make("held_out", 20, big) + make("held_out", 20, small))
    assert same["ready"] and same["passed"] is False


def test_the_comparison_counts_one_prompt_from_its_restart() -> None:
    """The switches of the second log check stay on, and one written with any switch was left out: the count could never have reached its size."""
    from scripts import grade_stock_section, scenario_shadow_report
    from shared.utils import reasoning_switches, trial_register

    assert trial.COUNTS_FROM == trial_register.LOG_CHECK_2.at
    assert list(trial.PROMPT_NOW) == [s for s in reasoning_switches.PROMPT if s in trial.PROMPT_NOW], "in the order they are stored"
    assert "= $4::text::jsonb" in grade_stock_section._SQL and "created_at >= $3" in grade_stock_section._SQL
    assert reasoning_switches.ODDS_LAST in scenario_shadow_report._PROBABILITIES
