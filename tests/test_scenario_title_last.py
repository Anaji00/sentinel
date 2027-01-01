"""SCENARIO_TITLE_LAST (1 Jan 2027): "Quantum computing news pressures ETH venues" led with 55% on ordinary market stress unrelated to that news. The title was
written before any hypothesis; with the switch it is written after them and states the most probable one."""
import json
import logging

import pytest

from services.reasoning import scenario_generator as sg
from services.reasoning import scenario_research as research
from shared.utils import hosted_llm
from shared.utils import reasoning_switches as switches
from shared.utils.llm_output_checks import title_hides_ordinary_lead
from tests.test_reasoning_switches import _run


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    for name in switches.ALL:
        monkeypatch.delenv(name, raising=False)


def _example(prompt):
    return json.loads(prompt[prompt.index("{\n"):prompt.rindex("}") + 1].replace("5.0", "5"))


@pytest.mark.parametrize("odds_last", [False, True])
def test_the_prompt_asks_for_the_title_after_the_hypotheses(monkeypatch, odds_last):
    monkeypatch.setenv(switches.ODDS_LAST, "1" if odds_last else "0")
    before = sg.writer_system()
    assert list(_example(before))[0] == "headline"
    monkeypatch.setenv(switches.TITLE_LAST, "1")
    prompt = sg.writer_system()
    assert list(_example(prompt)) == ["significance", "hypotheses", "headline", "recommended_monitoring", "confidence_overall", "confidence_rationale"]
    assert "highest probability" in _example(prompt)["headline"] and len(prompt) - len(before) < 250 and research.revised_system(prompt) != prompt
    assert switches.in_prompt()[-1] == switches.TITLE_LAST and prompt.count('"headline"') == 1


@pytest.mark.parametrize("odds_last", [False, True])
@pytest.mark.parametrize("cite", [False, True])
def test_the_shape_has_the_same_order_and_loses_no_field(monkeypatch, odds_last, cite):
    monkeypatch.setenv(switches.ODDS_LAST, "1" if odds_last else "0")
    plain = sg.writer_schema(cite)
    monkeypatch.setenv(switches.TITLE_LAST, "1")
    shape = sg.writer_schema(cite)
    was, now = (hosted_llm.strict_schema(s.model_json_schema()) for s in (plain, shape))
    fields = list(now["properties"])
    assert issubclass(shape, plain) and fields.index("headline") == fields.index("hypotheses") + 1 and list(was["properties"])[0] == "headline"
    assert was["properties"] == now["properties"] and was["$defs"] == now["$defs"] and set(was["required"]) == set(now["required"])


def test_a_whole_run_with_it_on_writes_a_scenario(monkeypatch):
    monkeypatch.setenv(switches.ODDS_LAST, "1")
    monkeypatch.setenv(switches.TITLE_LAST, "1")
    scenario, _, calls = _run(monkeypatch, None)[:3]
    assert scenario and calls[0]["schema"] is sg.TitleAndOddsLastScenarioOutput and calls[0]["system_prompt"] == sg.writer_system()


def test_a_title_that_hides_the_ordinary_lead_is_found():
    lead = [("Quantum breakthrough sell-off", 30), ("Routine market stress", 55), ("Exchange failure", 15)]
    assert title_hides_ordinary_lead("Quantum computing news pressures ETH venues", lead) == "Routine market stress"
    assert title_hides_ordinary_lead("ETH stress looks routine, not tied to the quantum news", lead) is None
    assert title_hides_ordinary_lead("Court win lifts MRNA", [("Court win", 60), ("Market noise", 30)]) is None, "the ordinary one does not lead"
    assert title_hides_ordinary_lead("x", []) is None and title_hides_ordinary_lead(None, [(None, None)]) is None


def test_it_is_counted_and_changes_nothing(monkeypatch, caplog):
    seen = []
    monkeypatch.setattr(sg, "noted", lambda site, *_a, **_k: seen.append(site))
    with caplog.at_level(logging.INFO):
        scenario = _run(monkeypatch, None)[0]
        monkeypatch.setattr(sg.llm_output_checks, "title_hides_ordinary_lead", lambda *_a: "Routine")
        flagged = _run(monkeypatch, None)[0]
    site = "reasoning.scenario_title_hides_ordinary_lead"
    assert seen.count(site) == 1 and (flagged.headline, flagged.confidence_overall) == (scenario.headline, scenario.confidence_overall)
