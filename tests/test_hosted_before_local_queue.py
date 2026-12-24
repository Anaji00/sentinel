"""A call with a hosted route does not wait behind local calls until every hosted step has refused it (24 Dec 2026)."""
import asyncio

from pydantic import BaseModel

from shared.utils import ollama


class Answer(BaseModel):
    ok: bool


def _client(monkeypatch, hosted_answers):
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=groq/some-model")
    client = ollama.OllamaClient(None, "qwen2.5:3b")
    lock = []
    monkeypatch.setattr(ollama, "get_ollama_semaphore", lambda *_: lock[0] if lock else lock.append(asyncio.Semaphore(1)) or lock[0])

    async def complete(*a, **k):
        return ('{"ok": true}', "groq/some-model", {"done_reason": "stop"}) if hosted_answers else None

    monkeypatch.setattr(ollama.hosted_llm, "complete", complete)
    return client


def test_it_answers_while_the_local_model_is_busy(monkeypatch):
    client = _client(monkeypatch, hosted_answers=True)

    async def go():
        async with ollama.get_ollama_semaphore("qwen2.5:3b"):
            return await asyncio.wait_for(client.infer("s", "u", Answer), 5)

    assert asyncio.run(go()).ok


def test_refused_by_every_step_it_waits_for_the_local_model(monkeypatch):
    client = _client(monkeypatch, hosted_answers=False)
    reached = []

    async def resolve(*a, **k):
        reached.append(ollama.get_ollama_semaphore("qwen2.5:3b").locked())
        raise ollama.InferenceTimeout("stop here")

    monkeypatch.setattr(client, "_resolve_model", resolve)

    async def go():
        lock = ollama.get_ollama_semaphore("qwen2.5:3b")
        await lock.acquire()
        call = asyncio.create_task(client.infer("s", "u", Answer))
        await asyncio.sleep(0.05)
        waited = not reached
        lock.release()
        try:
            await asyncio.wait_for(call, 5)
        except ollama.InferenceError:
            pass
        return waited

    assert asyncio.run(go()) and reached == [True]
