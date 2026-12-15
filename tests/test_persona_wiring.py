"""Each caller's persona reaches a hosted model in the system role, and is not left inside the user text."""
from __future__ import annotations

import asyncio

from pydantic import BaseModel

from shared.utils import ollama


class _Out(BaseModel):
    ok: bool = True


def test_the_persona_is_sent_as_the_system_message(monkeypatch) -> None:
    seen: dict = {}

    async def complete(session, raw, model, prompt, temperature, fmt, max_tokens, system=None, site=""):
        seen.update(prompt=prompt, system=system)
        return '{"ok": true}', model, {}

    async def nothing(*a, **k):
        return None

    monkeypatch.setattr(ollama.hosted_llm, "complete", complete)
    monkeypatch.setattr(ollama, "record_usage", nothing)
    client = ollama.OllamaClient(None, "groq/openai/gpt-oss-120b")
    asyncio.run(client.infer("You are SENTINEL's tester.", "DATA: one line", _Out, cache_ttl=0))
    assert seen["system"] == "You are SENTINEL's tester." and seen["prompt"].startswith("DATA: one line")
    assert "You are SENTINEL" not in seen["prompt"]


def test_the_scenario_persona_covers_what_it_is_now_given() -> None:
    from services.reasoning.scenario_generator import SCENARIO_SYSTEM_PROMPT

    assert "crypto" in SCENARIO_SYSTEM_PROMPT and "DEVELOPMENTS block" in SCENARIO_SYSTEM_PROMPT


def _built(monkeypatch, **kwargs) -> dict:
    from types import SimpleNamespace

    import services.agents.main as agents_main

    monkeypatch.setattr(agents_main, "SentinelConsumer", lambda **kw: SimpleNamespace(**kw))
    monkeypatch.setattr(agents_main, "SentinelProducer", lambda **kw: SimpleNamespace(**kw))
    seen: dict = {}

    class _Agent:
        def __init__(self, **kw):
            seen.update(kw)

    shared = {"redis": SimpleNamespace(), "db": SimpleNamespace(), "neo4j": SimpleNamespace()}
    agents_main.build_agent(_Agent, "stock_correlation_agent", [], "grp", shared, **kwargs)
    return seen


def test_agents_run_on_hosted_models_when_hosted_calls_are_on(monkeypatch) -> None:
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.delenv("AGENT_HOSTED_POOL", raising=False)
    got = _built(monkeypatch, model="qwen2.5:3b", fallback_model="qwen2.5:7b")
    assert got["model"] == "groq/openai/gpt-oss-20b" and got["fallback_model"] == "gemini/gemini-3.5-flash-lite"
    pinned = _built(monkeypatch, model="gemini/gemini-3.5-flash-lite", fallback_model=None)
    assert pinned["model"] == "gemini/gemini-3.5-flash-lite" and pinned["fallback_model"] is None
    monkeypatch.setenv("LLM_HOSTED_MODE", "off")
    assert _built(monkeypatch, model="qwen2.5:3b", fallback_model="qwen2.5:7b")["model"] == "qwen2.5:3b"


def test_a_call_uses_the_agents_own_fallback_unless_it_names_one() -> None:
    import inspect

    from services.agents.base import SentinelAgent

    assert inspect.signature(SentinelAgent._execute_with_telemetry).parameters["fallback_model"].default is None
