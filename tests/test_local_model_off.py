"""The local model retired (LOCAL_LLM=0) and OpenRouter held to its free models (owner, 31 Dec 2026)."""
from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Dict, List, Optional

import pytest
from pydantic import BaseModel

from shared.utils import hosted_llm as h
from shared.utils import quiet_failures as qf
from shared.utils.llm_policy import local_model_on
from shared.utils.ollama import InferenceError, LocalModelOff, OllamaClient

FREE = "openrouter/nvidia/nemotron-3.5-super-vl:free"
SITE = "edgar_fundamentals_job.py:_read"
PAID = ["openrouter/openai/gpt-oss-120b", "openrouter/nvidia/nemotron-3.5-super-vl", "openrouter/openrouter/auto", "openrouter/openrouter/free",
        "openrouter/openai/gpt-oss-120b:nitro", "openrouter/a/b:free:nitro", "openrouter/a/b,c/d:free"]


class Answer(BaseModel):
    ok: bool


class _Reply:
    def __init__(self, status: int, data: Dict[str, Any]):
        self.status, self._data, self.headers = status, data, {}

    async def __aenter__(self) -> "_Reply":
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None

    async def json(self, content_type: Optional[str] = None) -> Dict[str, Any]:
        return self._data

    async def text(self) -> str:
        return json.dumps(self._data)


class _Web:
    """Answers in turn, and keeps what was asked. Any call to Ollama is a failure of the test."""

    def __init__(self, *replies: _Reply):
        self.replies, self.sent = list(replies), []      # type: ignore[var-annotated]

    def post(self, url: str, json: Any = None, **_: Any) -> _Reply:
        assert "11434" not in url, "the local model was called"
        self.sent.append((url, json))
        return self.replies.pop(0)

    def get(self, url: str, **_: Any) -> _Reply:
        raise AssertionError(f"asked {url}")


def _said(text: str, finish: str = "stop", **usage: Any) -> _Reply:
    return _Reply(200, {"choices": [{"message": {"content": text}, "finish_reason": finish}],
                        "usage": {"prompt_tokens": 5, "completion_tokens": 3, **usage}})


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for k in ("LLM_QUOTAS", "LLM_FALLBACKS", "LLM_FALLBACK_SITES"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.setenv("GROQ_API_KEY", "k")
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    monkeypatch.setattr(h, "_local_counts", {})
    monkeypatch.setattr(h, "_local_cooldown", {})
    monkeypatch.setattr("shared.utils.ollama._tok_rate_redis", None)
    qf.reset()


def test_the_switch_defaults_to_on(monkeypatch):
    monkeypatch.delenv("LOCAL_LLM", raising=False)
    assert local_model_on()
    monkeypatch.setenv("LOCAL_LLM", "0")
    assert not local_model_on()


@pytest.mark.parametrize("raw", [False, True])
def test_a_refused_call_fails_once_and_never_reaches_ollama(monkeypatch, raw):
    monkeypatch.setenv("LOCAL_LLM", "0")
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=groq/x")
    web = _Web(_Reply(503, {}))
    client = OllamaClient(web, model="qwen2.5:3b")
    began = time.monotonic()
    with pytest.raises(LocalModelOff):
        asyncio.run(client.infer_raw("s", "u") if raw else client.infer("s", "u", Answer))
    assert len(web.sent) == 1 and time.monotonic() - began < 0.9, "it was retried"
    assert issubclass(LocalModelOff, InferenceError), "callers catch InferenceError"


def test_a_model_without_a_route_fails_at_once(monkeypatch):
    monkeypatch.setenv("LOCAL_LLM", "0")
    monkeypatch.setenv("LLM_ROUTES", "")
    with pytest.raises(LocalModelOff):
        asyncio.run(OllamaClient(_Web(), model="qwen2.5:7b").infer("s", "u", Answer))


def test_a_hosted_fallback_is_still_tried(monkeypatch):
    monkeypatch.setenv("LOCAL_LLM", "0")
    monkeypatch.setenv("LLM_ROUTES", "")
    web = _Web(_said('{"ok": true}'))
    got = asyncio.run(OllamaClient(web, model="qwen2.5:3b").infer("s", "u", Answer, fallback_model="groq/x"))
    assert got.ok and len(web.sent) == 1


@pytest.mark.parametrize("step", PAID)
def test_a_paid_openrouter_model_is_refused_before_anything_is_sent(monkeypatch, step):
    monkeypatch.setenv("LLM_ROUTES", f"qwen2.5:3b={step}")
    monkeypatch.setenv("LLM_FALLBACKS", f"groq/x={step}")
    monkeypatch.setenv("LLM_FALLBACK_SITES", "a")
    web = _Web()
    assert not h.free_only(step)
    assert asyncio.run(h.complete(web, None, step, "p", 0.1, None, 50, site=SITE)) is None, "named directly, as a model setting does"
    assert asyncio.run(h.complete(web, None, "qwen2.5:3b", "p", 0.1, None, 50, site=SITE)) is None
    assert not [s for s in h.route_for("groq/x", "a") if s.startswith("openrouter/") and not h.free_only(s)]
    assert not asyncio.run(h.has_capacity(None, step, site=SITE))
    with pytest.raises(ValueError):
        h.request_body(step.partition("/")[2], "p", 0.1, None, 50, provider="openrouter")
    assert web.sent == []
    assert any("paid_step" in k for k in qf.snapshot()), "a refused paid model is counted"


def test_a_free_request_carries_a_zero_price_ceiling_and_one_model():
    body = h.request_body(FREE.partition("/")[2], "p", 0.1, None, 50, provider="openrouter")
    assert body["provider"]["max_price"] == {"prompt": 0, "completion": 0, "request": 0}
    assert body["model"].endswith(":free") and "models" not in body and "route" not in body
    assert "provider" not in h.request_body("x", "p", 0.1, None, 50, provider="groq")


@pytest.mark.parametrize("cost, paused", [(0, False), (0.0001, True)])
def test_a_free_model_that_charges_is_paused(cost, paused):
    got = asyncio.run(h.complete(_Web(_said("hi", cost=cost)), None, FREE, "p", 0.1, None, 50, site=SITE))
    assert got is not None and got[1] == FREE
    assert (h._local_cooldown.get(FREE, 0) > time.time() + 3000) is paused


def test_a_cut_off_openrouter_answer_reads_as_cut_off():
    got = asyncio.run(h.complete(_Web(_said("{", finish="length")), None, FREE, "p", 0.1, None, 50, site=SITE))
    assert got is not None and got[2]["done_reason"] == "length"


def test_the_backup_reads_a_filing_when_the_first_model_is_overloaded(monkeypatch):
    monkeypatch.setenv("LLM_ROUTES", f"qwen2.5:3b=groq/x,{FREE}")
    web = _Web(_Reply(503, {}), _said("ok"))
    got = asyncio.run(h.complete(web, None, "qwen2.5:3b", "p", 0.1, None, 50, site=SITE))
    assert got is not None and got[1] == FREE


@pytest.mark.parametrize("site", ["", "unknown", "knowledge_graph_engine", "stock_correlation_agent", "researcher.py:_propose", "stock_thesis.py:_run",
                                  "scenario_generator.py:_infer"])
def test_text_that_is_not_a_published_filing_never_reaches_openrouter(monkeypatch, site):
    """The free models may train on what they are sent."""
    monkeypatch.setenv("LLM_ROUTES", f"qwen2.5:3b={FREE}")
    monkeypatch.setenv("LLM_FALLBACKS", f"groq/x={FREE}")
    monkeypatch.setenv("LLM_FALLBACK_SITES", site or "x")
    monkeypatch.setenv("AGENT_HOSTED_POOL", FREE)            # a caller that rotates (llm_rotation.py) must not find it in the pool either
    web = _Web()
    for model in ("qwen2.5:3b", FREE):
        assert asyncio.run(h.complete(web, None, model, "p", 0.1, None, 50, site=site)) is None
        assert not asyncio.run(h.has_capacity(None, model, site=site))
    assert h.route_for("groq/x", site) == ["groq/x"] and web.sent == []


def test_the_backlog_of_customer_filings_leaves_groq_to_the_agents(monkeypatch):
    """At 192 calls a day it would have spent two Groq models' 100 each (1 Jan 2027)."""
    monkeypatch.setenv("LLM_ROUTES", f"qwen2.5:3b=groq/x,gemini/y,{FREE}")
    web = _Web(_Reply(503, {}))
    assert asyncio.run(h.complete(web, None, "qwen2.5:3b", "p", 0.1, None, 50, site="customer_links_job.py:_filing")) is None
    assert [url for url, _ in web.sent] == [h.PROVIDERS["openrouter"][0]], "and it does not fall back to them"
    assert h.route_for("qwen2.5:3b", SITE)[0] == "groq/x", "the other filing jobs keep their order"
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=groq/x")
    assert h.route_for("qwen2.5:3b", "customer_links_job.py:_filing") == ["groq/x"], "without OpenRouter on the route, as before"


def test_each_allowed_job_is_named_by_the_meter_as_listed():
    """The rule goes by the caller's name; a job that gained a `name` attribute, or was renamed, would lose its backup silently."""
    from pathlib import Path

    folder = Path(__file__).resolve().parents[1] / "services" / "agents"
    for site in h.OPENROUTER_SITES:
        text = (folder / f"{site}.py").read_text(encoding="utf-8")
        assert ".infer(" in text and "self.name" not in text, site


def test_the_last_resort_alert_reading_is_off_with_the_local_model(monkeypatch):
    from services.alert_manager import reader

    monkeypatch.setenv("LOCAL_LLM", "0")

    class Cluster:
        alert_tier = reader.AlertTier.CRITICAL
        metrics_summary: Dict[str, Any] = {}

    calls: List[str] = []
    monkeypatch.setattr(reader, "_hosted_models", lambda: calls.append("asked") or [])
    assert asyncio.run(reader.read_locally(Cluster(), _Web(), None, None)) is None      # type: ignore[arg-type]
    assert calls == []
