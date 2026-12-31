"""Three scenario faults from the second output check of 31 Dec 2026: a bet three days past its date leading a scenario, buying said to add selling
pressure, and odds that copy the example in the prompt."""
import asyncio
import re
from datetime import date, datetime, timedelta, timezone

import pytest

from services.reasoning import scenario_generator as sg
from services.reasoning import scenario_research as research
from services.reasoning import wider_sources as wide
from shared.utils import hosted_llm, llm_output_checks, market_expiry
from shared.utils import reasoning_switches as switches
from tests.test_reasoning_switches import _cluster, _run

NOW = datetime(2026, 12, 31, 20, 2, tzinfo=timezone.utc)
AAPL = "Will Apple (AAPL) dip to $332 by December 28?"


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in switches.ALL:
        monkeypatch.delenv(name, raising=False)


# -- a market past its deadline --------------------------------------------------

@pytest.mark.parametrize("question,resolves,over", [
    (AAPL, None, True), (AAPL, "2026-12-28T00:00:00Z", True), ("will-aapl-dip-to-332-by-december-28", None, True),
    ("Will it happen by December 31, 2026?", "2026-12-31T00:00:00Z", False),                    # open until the end of the day
    ("Will Tesla (TSLA) finish week of December 28 above $375?", "2027-01-02T00:00:00Z", False),  # names a week, not a deadline
    ("Will Tesla (TSLA) finish week of December 21 above $375?", "2026-12-26T00:00:00Z", True),
    ("US x Cuba effective ceasefire continues through January 15, 2027?", "2026-12-20T00:00:00Z", False),
    ("Will the Fed cut by September 15?", "2027-09-15T00:00:00Z", False), ("Will the Fed cut by September 15?", None, False),
    ("Fed cut by December 9 or by January 30, 2027?", None, False), ("Who wins in 2028?", None, False), ("Will it by February 31, 2026?", None, False),
    (None, "soon", False),
])
def test_when_a_market_is_over(question, resolves, over):
    assert market_expiry.expired(question, resolves, NOW) is over


def test_the_last_day_is_new_yorks():
    question, evening = "Will it by December 31, 2026?", datetime(2027, 1, 1, 4, 30, tzinfo=timezone.utc)
    assert not market_expiry.expired(question, None, evening) and market_expiry.expired(question, None, evening + timedelta(hours=1))
    assert market_expiry.deadline("by December 28", date(2027, 1, 3)) == date(2026, 12, 28)


def test_only_markets_are_read():
    trade = {"type": "prediction_market_trade", "headline": "x", "prediction_market_data": '{"question": "' + AAPL + '"}'}
    assert market_expiry.event_expired(trade, NOW) and market_expiry.event_expired({**trade, "prediction_market_data": "{", "headline": AAPL}, NOW)
    assert not market_expiry.event_expired({"type": "headline", "headline": "Deal to close by December 28"}, NOW) and not market_expiry.event_expired(None, NOW)
    assert not market_expiry.alert_expired("tradfi", "AAPL", "Apple said it would file by December 28", NOW)
    assert market_expiry.alert_expired("tradfi", "AAPL", f'Betting odds: "{AAPL}", $332 at 99% (Polymarket)', NOW)
    assert market_expiry.alert_expired("prediction", "will-aapl-dip-to-332-by-december-28", "", NOW)


def _row(subject, headline, domain):
    return {"correlation_id": f"c-{subject}", "rule_id": "r", "rule_name": "Unusual Move", "tier": 2, "detected_at": NOW, "subject": subject,
            "headline": headline, "domain": domain}


def test_an_alert_on_a_finished_market_is_not_offered_with_the_switch(monkeypatch):
    class Db:
        async def query(self, *_):
            return [_row("old", "Will it by December 1, 2025?", "prediction"), _row("AAPL", "AAPL fell 3%", "tradfi")]

    assert [r.subject for r in asyncio.run(wide._alerts(Db()))] == ["old", "AAPL"]
    monkeypatch.setenv(switches.NO_EXPIRED_BETS, "1")
    assert [r.subject for r in asyncio.run(wide._alerts(Db()))] == ["AAPL"]


def test_a_single_alert_on_a_finished_market_is_refused_before_a_place_is_taken(monkeypatch):
    from services.reasoning import main

    class Redis:
        async def get(self, *_):
            return None

    async def none(_redis):
        return set()

    monkeypatch.setattr(main, "retired_rules", none)
    cluster = _cluster(primary_domain="prediction", summary_headline="Will it by December 1, 2025?")
    before = asyncio.run(main.scenario_refusal(cluster, Redis()))
    monkeypatch.setenv(switches.NO_EXPIRED_BETS, "1")
    assert before != "expired_bet" and asyncio.run(main.scenario_refusal(cluster, Redis())) == "expired_bet"


def test_the_writer_is_not_called_for_a_scenario_a_finished_market_leads(monkeypatch):
    asked = []

    class Client:
        def __init__(self, *_a, **_k):
            asked.append(1)
            raise RuntimeError("reached the writer")

    async def no_events(self, _ids):
        return []

    monkeypatch.setattr(sg, "OllamaClient", Client)
    monkeypatch.setattr(sg.ScenarioGenerator, "_fetch_events", no_events)
    trigger = {"type": "prediction_market_trade", "prediction_market_data": {"question": "Will it by December 1, 2025?"}}
    gen = sg.ScenarioGenerator(None)
    with pytest.raises(RuntimeError):
        asyncio.run(gen._synthesize(_cluster(), {"trigger_event": trigger}, []))
    monkeypatch.setenv(switches.NO_EXPIRED_BETS, "1")
    assert asyncio.run(gen._synthesize(_cluster(), {"trigger_event": trigger}, [])) is None and len(asked) == 1


# -- buying and selling ----------------------------------------------------------

@pytest.mark.parametrize("text", ["Large buying blocks increase sell pressure on AAPL", "A buyer-initiated $50M block signals selling pressure",
                                  "The block sale creates upward pressure"])
def test_a_side_turned_round_is_found(text):
    assert llm_output_checks.reversed_sides(f"AAPL was quiet. {text}, so the stock drifts.") == [text]


@pytest.mark.parametrize("text", [
    "Seller-initiated blocks increase selling pressure", "Heavy put buying adds selling pressure", "Buying fades and sellers create selling pressure",
    "Buyers returned, while funds add selling pressure", "Block buying does not create selling pressure", "Buyers absorb the sell pressure",
    "Selling pressure eases as buyers return", "Short covering creates buying pressure after the sale", "", None])
def test_ordinary_sentences_are_left_alone(text):
    assert llm_output_checks.reversed_sides(text) == []


# -- odds ------------------------------------------------------------------------

def test_the_prompt_changes_only_with_its_switches(monkeypatch):
    assert sg.writer_system() == sg.SCENARIO_SYSTEM_PROMPT and sg.writer_schema() is sg.ScenarioOutput and sg.writer_schema(True) is sg.CitedScenarioOutput
    for name in (switches.SIGNED_SIGNALS, switches.BUYER_SELLER, switches.ODDS_LAST):
        monkeypatch.setenv(name, "1")
    prompt = sg.writer_system()
    assert "threshold -3" in prompt and "can only add selling pressure" in prompt and research.revised_system(prompt) != prompt
    assert not re.search(r"\d\d/\d\d/\d\d", prompt), "no split is left to copy"
    assert prompt.count('"probability"') == 1 and prompt.index('"mechanism"') < prompt.index('"time_horizon"') < prompt.index('"probability"')
    assert set(switches.in_prompt()) == {switches.SIGNED_SIGNALS, switches.BUYER_SELLER, switches.ODDS_LAST}


@pytest.mark.parametrize("cite,name", [(False, "OddsLastHypothesisOutput"), (True, "OddsLastCitedHypothesisOutput")])
def test_the_probability_is_generated_last(monkeypatch, cite, name):
    monkeypatch.setenv(switches.ODDS_LAST, "1")
    schema = hosted_llm.strict_schema(sg.writer_schema(cite).model_json_schema())
    fields = list(schema["$defs"][name]["properties"])
    assert fields[-1] == "probability" and {"label", "mechanism", "watch_signals"} < set(fields) and "probability" in schema["$defs"][name]["required"]


def test_a_whole_run_with_all_three_on_writes_a_scenario(monkeypatch):
    for name in (switches.NO_EXPIRED_BETS, switches.BUYER_SELLER, switches.ODDS_LAST):
        monkeypatch.setenv(name, "1")
    scenario, _, calls = _run(monkeypatch, None)[:3]
    assert scenario and calls[0]["schema"] is sg.OddsLastScenarioOutput and calls[0]["system_prompt"] == sg.writer_system()
