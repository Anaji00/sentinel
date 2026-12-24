"""The hosted scenario writer is sent its evidence, and a section that does not fit is counted (24 Dec 2026)."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from services.reasoning import scenario_generator as sg
from services.reasoning.context_builder import ContextBuilder
from shared.models import AlertTier, CorrelationCluster
from shared.utils import quiet_failures

HOSTED = "groq/openai/gpt-oss-120b"


def _cluster(**kw) -> CorrelationCluster:
    return CorrelationCluster(**{**dict(
        correlation_id="c-1", rule_id="R", rule_name="Options Sweep", alert_tier=AlertTier.CRITICAL, trigger_event_id="e",
        supporting_event_ids=[], entity_ids=["NVDA"], entity_names=["NVIDIA"], primary_entity_id="NVDA", primary_domain="financial",
        description="Call sweep in NVDA", tags=[], detected_at=datetime(2026, 12, 23, tzinfo=timezone.utc)), **kw})


def _events(n: int) -> list:
    return [{"type": "options_flow", "source": "alpaca", "occurred_at": f"2026-12-22T1{i % 9}:05:00", "primary_entity_id": "NVDA",
             "primary_entity_name": "NVIDIA", "anomaly_score": 0.9,
             "headline": f"NVDA sweep number {i} of {1000 * (i + 3)} contracts at strike {170 + i}, premium $4.{i}M"} for i in range(n)]


def _generator(monkeypatch, model: str = HOSTED) -> sg.ScenarioGenerator:
    monkeypatch.setenv("SCENARIO_MODEL", model)
    return sg.ScenarioGenerator(None)


def _context(events: list) -> dict:
    return {"compressed_events_table": ContextBuilder._compress_event_sequence(None, events),
            "recent_headlines": [f"Supplier news {i} says demand is ahead of plan" for i in range(5)],
            "consensus_analysis": {"text": "consensus " * 200}, "subject_evidence": ["- NVDA reports on 24 Feb"],
            "active_bulletins": [{"bulletin": "b" * 300}] * 3}


def test_every_event_row_of_an_ordinary_alert_reaches_the_hosted_writer(monkeypatch):
    events = _events(10)
    context = _context(events)
    prompt = _generator(monkeypatch)._build_user_prompt(_cluster(), context, [], events)
    rows = context["compressed_events_table"].split("\n")[2:]
    assert [r for r in rows if r not in prompt] == []
    assert "NVDA reports on 24 Feb" in prompt
    assert len(prompt) + len(sg.SCENARIO_SYSTEM_PROMPT) <= sg.HOSTED_PROMPT_CHARS


def test_a_headline_keeps_the_number_at_its_end():
    table = ContextBuilder._compress_event_sequence(None, _events(1))
    assert "premium $4.0M" in table


def test_a_section_that_does_not_fit_is_counted(monkeypatch, caplog):
    monkeypatch.setattr(sg, "HOSTED_PROMPT_CHARS", 8160)       # the window a hosted model was given until 23 December
    quiet_failures.reset()
    events = _events(10)
    _generator(monkeypatch)._build_user_prompt(_cluster(), _context(events), [], events)
    assert "reasoning.scenario_section_starved" in quiet_failures.snapshot()
    assert "events x1" in caplog.text


def test_text_put_in_front_of_the_prompt_comes_out_of_its_room(monkeypatch):
    events = _events(10)
    big = {**_context(events), "compressed_events_table": "EVENT " * 4000}
    gen = _generator(monkeypatch)
    prompt = gen._build_user_prompt(_cluster(), big, [], events, reserve_chars=800)
    assert len(prompt) + 800 + len(sg.SCENARIO_SYSTEM_PROMPT) <= sg.HOSTED_PROMPT_CHARS


@pytest.mark.asyncio
async def test_a_requested_scenario_with_many_facts_keeps_its_task(monkeypatch):
    class _Raw:
        async def get(self, _key):
            return '{"ticker": "X"}'

    from shared.utils import case_file
    monkeypatch.setattr(case_file, "readable", lambda case: case)
    monkeypatch.setattr(case_file, "fact_lines", lambda case: ["a long stored fact about this company " * 12] * 8)
    gen = _generator(monkeypatch)
    gen.redis = type("R", (), {"raw": _Raw()})()
    prompt = await gen._request_prompt(_cluster(summary_headline="Oil export ban", entity_ids=[f"T{i}X" for i in range(10)]))
    assert len(prompt) + len(sg.SCENARIO_SYSTEM_PROMPT) <= sg.HOSTED_PROMPT_CHARS
    assert "facts truncated to fit" in prompt and "Task: if this development happened" in prompt
