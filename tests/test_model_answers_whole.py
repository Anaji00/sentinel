"""MODEL_ANSWERS_WHOLE: an answer cut at its token limit is not a finished answer (31 Dec 2026)."""
import asyncio
import json
from typing import Any, Dict, List, Optional, Tuple

import pytest
from pydantic import BaseModel

from shared.utils import ollama, switches
from shared.utils.ollama import OllamaClient, SchemaViolationError
from tests.test_hosted_local_slot import _agent, _Budget

HOSTED = "groq/openai/gpt-oss-120b"


class Item(BaseModel):
    name: str
    size: int


class Answer(BaseModel):
    ticker: str
    confidence: int
    items: List[Item] = []


FULL = {"ticker": "GOOGL", "confidence": 85, "items": [{"name": "one", "size": 10}, {"name": "two", "size": 20}]}
TEXT = json.dumps(FULL)


@pytest.fixture(autouse=True)
def _on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(switches.MODEL_ANSWERS_WHOLE, "1")

    async def no_wait(*a: Any) -> None:
        return None

    monkeypatch.setattr(ollama.asyncio, "sleep", no_wait)


def _client(answers: List[Tuple[str, bool]]) -> Tuple[OllamaClient, List[Tuple[Optional[int], bool]]]:
    """(client, calls): each call takes the next (text, was it cut), the last one for ever."""
    client, calls = OllamaClient(None, model=HOSTED), []

    async def call(prompt: str, temperature: float, model: str, format: Any = None, num_predict: Optional[int] = None, **k: Any) -> str:
        text, cut = answers[min(len(calls), len(answers) - 1)]
        calls.append((num_predict, isinstance(format, dict)))
        client.last_truncated, client.last_effective_predict = cut, num_predict or 0
        return text

    client._call_ollama = call  # type: ignore[method-assign]
    return client, calls


def _ask(client: OllamaClient, **k: Any) -> Answer:
    return asyncio.run(client.infer("s", "u", Answer, num_predict=512, **k))


def test_no_cut_of_an_answer_yields_a_value_the_model_did_not_finish() -> None:
    whole_values = {"ticker": ["GOOGL"], "confidence": [85]}
    for end in range(1, len(TEXT)):
        got = OllamaClient._finished_part(TEXT[:end]) or {}
        for key, value in got.items():
            if key == "items":
                assert value in ([], [{"name": "one"}], FULL["items"][:1], FULL["items"]), TEXT[:end]
            else:
                assert value in whole_values[key], TEXT[:end]
    assert OllamaClient._finished_part(TEXT + " and then") == FULL


def test_brackets_commas_and_quotes_inside_text_do_not_end_a_value() -> None:
    assert OllamaClient._finished_part(r'{"a": "x, \"y\" } ]", "b": "half, of') == {"a": 'x, "y" } ]'}


def test_a_cut_number_is_asked_again_with_more_room_and_the_same_grammar() -> None:
    client, calls = _client([('{"ticker": "GOOGL", "confidence": 8', True), (TEXT, False)])
    assert _ask(client).confidence == 85
    assert calls == [(512, True), (1024, True)]


def test_a_cut_list_keeps_its_finished_items_without_another_call() -> None:
    client, calls = _client([(TEXT[:TEXT.index('20}')], True)])
    assert [i.name for i in _ask(client).items] == ["one"] and len(calls) == 1


def test_an_answer_that_is_only_malformed_is_retried_as_before() -> None:
    client, calls = _client([('{"ticker": "GOOGL"}', False)])
    with pytest.raises(SchemaViolationError):
        _ask(client)
    assert calls == [(512, True), (512, False), (512, False)]


def test_off_nothing_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(switches.MODEL_ANSWERS_WHOLE)
    client, calls = _client([('{"ticker": "GOOGL", "confidence": 8', True)])
    assert _ask(client).confidence == 8 and calls == [(512, True)]


@pytest.mark.parametrize("on,rounds", [(True, [None, 1]), (False, [None, None])])
def test_an_agent_that_names_no_budget(monkeypatch: pytest.MonkeyPatch, on: bool, rounds: List[Optional[int]]) -> None:
    monkeypatch.setenv(switches.MODEL_ANSWERS_WHOLE, "1" if on else "")
    asked: List[Dict[str, Any]] = []

    class Llm:
        async def infer(self, **k: Any) -> Any:
            asked.append(k)
            raise SchemaViolationError("cut")

    from services.agents.rule_agent import RuleList

    agent = _agent(monkeypatch, _Budget(free=True), Llm())
    with pytest.raises(SchemaViolationError):
        asyncio.run(agent._execute_with_telemetry({"event_id": "e"}, "s", "u", schema=RuleList))
    budgets = [k["num_predict"] for k in asked]
    assert budgets == ([ollama.LARGE_MODEL_MAX_TOKENS] * 2 if on else [512, 1024])
    assert [k.get("max_retries") for k in asked] == rounds
