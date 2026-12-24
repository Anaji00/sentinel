"""
tests/test_hosted_writer_retries.py

A scenario survives one bad answer (24 Dec 2026). The retry of a malformed hosted answer was refused by this client's own per-minute
bucket about a second later, so the scenario was lost; and the hosted endpoints were only asked for "some JSON", which made such answers
likelier than they need be. A fake provider answers here, and a fake clock stands in for the minute.
"""
import asyncio
import json
from types import SimpleNamespace
from typing import Optional

import pytest
from pydantic import BaseModel

from shared.utils import hosted_llm as hl
from shared.utils import ollama

STEP = "groq/openai/gpt-oss-120b"


class Leaf(BaseModel):
    name: str
    size: Optional[float] = None


class Answer(BaseModel):
    """Notes for whoever reads the code."""
    items: list[Leaf]


GOOD = json.dumps({"items": [{"name": "a", "size": None}]})


class _Response:
    def __init__(self, status, body):
        self.status, self.body, self.headers = status, body, {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return None

    async def text(self):
        return self.body

    async def json(self, **_k):
        return {"choices": [{"message": {"content": self.body}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 3000, "completion_tokens": 1700}}


class _Session:
    def __init__(self, *replies):
        self.replies, self.sent = list(replies), []

    def post(self, _url, json=None, **_k):
        self.sent.append(json)
        return _Response(*self.replies.pop(0))


@pytest.fixture()
def clock(monkeypatch):
    """Time that moves only when something sleeps."""
    t = SimpleNamespace(now=1_800_000_005.0, slept=0.0)

    async def sleep(seconds, *_a):
        t.now += seconds
        t.slept += seconds

    fake = SimpleNamespace(time=lambda: t.now, monotonic=lambda: t.now)
    monkeypatch.setattr(hl, "time", fake)
    monkeypatch.setattr(ollama, "time", fake)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(ollama, "_tok_rate_redis", None)
    monkeypatch.setenv("GROQ_API_KEY", "test")
    monkeypatch.setenv("LLM_QUOTAS", f"{STEP}=30,1000,8000,200000")
    monkeypatch.setenv("LLM_STRICT_SCHEMA_SITES", "test_hosted_writer_retries")
    for store in (hl._local_counts, hl._local_cooldown, hl._strict_refused):
        store.clear()
    yield t
    for store in (hl._local_counts, hl._local_cooldown, hl._strict_refused):
        store.clear()


def _infer(session, wait=150.0, **kw):
    client = ollama.OllamaClient(session, STEP)

    async def ask():                # awaited from this file, which is how a caller is known by name
        return await client.infer("system", "x" * 12000, Answer, num_predict=1800, max_retries=2, hosted_wait_sec=wait, **kw)
    return asyncio.run(ask())


def test_a_malformed_answer_is_asked_for_again_once_the_minute_has_room(clock):
    session = _Session((200, '{"items": "none"}'), (200, GOOD))
    assert _infer(session).items[0].name == "a"
    assert len(session.sent) == 2 and 20 < clock.slept <= 150


def test_without_the_wait_the_retry_is_refused_as_before(clock):
    with pytest.raises(ollama.InferenceError):
        _infer(_Session((200, '{"items": "none"}'), (200, GOOD)), wait=0.0)


@pytest.mark.parametrize("state", ["cooling", "day", "size"])
def test_only_a_full_minute_is_waited_for(clock, monkeypatch, state):
    if state == "cooling":
        hl._local_cooldown[STEP] = clock.now + 60
    if state == "day":
        monkeypatch.setenv("LLM_QUOTAS", f"{STEP}=30,1000,8000,100")
    if state == "size":
        monkeypatch.setenv("LLM_QUOTAS", f"{STEP}=30,1000,1000,200000")
    assert asyncio.run(hl.wait_for_room(None, STEP, 3000, 150.0)) is False
    assert clock.slept == 0


def test_a_timeout_is_not_sent_again(clock):
    class _Slow(_Session):
        def post(self, *_a, **_k):
            self.sent.append(1)
            raise TimeoutError()

    session = _Slow()
    with pytest.raises(ollama.InferenceError):
        _infer(session)
    assert len(session.sent) == 1


def test_the_schema_is_the_decoders_and_is_sent_once(clock):
    session = _Session((200, GOOD))
    _infer(session)
    sent = session.sent[0]
    shape = sent["response_format"]["json_schema"]
    assert sent["response_format"]["type"] == "json_schema" and shape["strict"] is True
    assert "JSON SCHEMA" not in sent["messages"][-1]["content"]
    leaf = shape["schema"]["$defs"]["Leaf"]
    assert leaf["required"] == ["name", "size"] and leaf["additionalProperties"] is False


def test_other_callers_still_get_json_mode(clock, monkeypatch):
    monkeypatch.setenv("LLM_STRICT_SCHEMA_SITES", "scenario_generator")
    session = _Session((200, GOOD))
    _infer(session)
    assert session.sent[0]["response_format"] == {"type": "json_object"} and "JSON SCHEMA" in session.sent[0]["messages"][-1]["content"]


def test_a_refused_schema_falls_to_json_mode_and_is_not_offered_again(clock):
    session = _Session((400, '{"error": {"message": "invalid JSON schema"}}'), (200, GOOD), (200, GOOD))
    assert _infer(session).items
    assert [s["response_format"]["type"] for s in session.sent] == ["json_schema", "json_object"]
    assert STEP not in hl._local_cooldown
    clock.now += 200
    _infer(session)
    assert session.sent[2]["response_format"]["type"] == "json_object"


def test_an_answer_the_provider_rejects_is_a_bad_sample_not_a_bad_key(clock):
    body = json.dumps({"error": {"code": "json_validate_failed", "message": "Failed to validate JSON", "failed_generation": "{oops"}})
    session = _Session((400, body), (200, GOOD))
    assert _infer(session).items
    assert len(session.sent) == 2 and STEP not in hl._local_cooldown


def test_a_cut_off_answer_does_not_ask_for_more_than_a_minute_holds(clock):
    body = json.dumps({"error": {"code": "json_validate_failed", "message": "max completion tokens reached before generating a valid document"}})
    session = _Session((400, body), (200, GOOD))
    assert _infer(session).items
    second = session.sent[1]
    assert 1800 < second["max_tokens"] and hl.estimate_tokens("".join(m["content"] for m in second["messages"]), second["max_tokens"]) <= 8000


def test_every_real_schema_has_a_strict_form_with_its_bounds_kept_in_words():
    from services.reasoning.scenario_generator import ScenarioOutput
    from services.reasoning.scenario_research import sc

    strict = hl.strict_schema(ScenarioOutput.model_json_schema())
    hyp = strict["$defs"]["HypothesisOutput"]
    assert set(hyp["required"]) == set(hyp["properties"]) and "at most 2 items" in hyp["properties"]["watch_signals"]["description"]
    assert hl.strict_schema(sc.KindAnswers.model_json_schema()) is not None
    text = json.dumps(strict)
    assert not any(f'"{k}"' in text for k in ("maxItems", "minLength", "default", "title"))


def test_a_free_form_map_has_no_strict_form():
    class Loose(BaseModel):
        notes: dict

    assert hl.strict_schema(Loose.model_json_schema()) is None
