"""A call admitted on a hosted route claims the local slot before it ever reaches the local model, and bulletins are read in one scan (28 Nov 2026)."""
import asyncio
import json

import pytest

from services.agents import base
from shared.utils import ollama


class _Concrete(base.SentinelAgent):
    async def handle(self, message):
        return None

    def output_topic(self):
        return "t"


class _Budget:
    def __init__(self, free):
        self.free, self.claims, self.finished, self.last_pass = free, [], 0, ""

    async def passes_bar(self, score, domain=None):
        return True

    async def try_acquire(self, score=None, domain=None, skip_bar=False):
        self.claims.append(skip_bar)
        return self.free

    async def finish(self):
        self.finished += 1


class _Producer:
    _started = True

    async def send(self, *a, **k):
        pass


class _Llm:
    """Stands in for the client's fall from a hosted route to the local model: the gate is awaited exactly where _call_ollama awaits it."""

    def __init__(self, local_runs, falls=True, calls=1):
        self.local_runs, self.falls, self.calls = local_runs, falls, calls

    async def infer(self, **kw):
        if self.falls:
            for _ in range(self.calls):
                gate = ollama.before_local_inference.get()
                if gate is not None:
                    await gate()
                self.local_runs.append(kw["model"])
        return {"ok": True}


def _agent(monkeypatch, budget, llm, hosted=True):
    agent = object.__new__(_Concrete)
    agent.name, agent.model, agent.fallback_model = "t_agent", "qwen2.5:3b", None
    agent.redis, agent._producer, agent._llm = object(), _Producer(), llm
    agent.logger = base.logging.getLogger("t")
    agent.gate_rows = []
    agent._log_gate = lambda message, score, admitted, route, reason, *a: agent.gate_rows.append((admitted, route, reason))

    async def yes(*a, **k):
        return hosted

    agent._hosted_turn = agent._hosted_share_left = yes
    monkeypatch.setattr(base.SentinelAgent, "_inference_budget", property(lambda self: budget))
    monkeypatch.setattr(base.hosted_llm, "has_capacity", yes)
    monkeypatch.setattr(base, "llm_disabled_for", lambda name: False)
    monkeypatch.setattr(base, "random_admit_share", lambda: 0)
    return agent


def _run(agent):
    async def go():
        try:
            return await agent._execute_with_telemetry({"event_id": "e"}, "s", "u")
        finally:
            assert ollama.before_local_inference.get() is None          # never left set for the next call

    return asyncio.run(go())


def test_a_hosted_call_that_stays_hosted_never_touches_the_slot(monkeypatch):
    budget, runs = _Budget(free=True), []
    _run(_agent(monkeypatch, budget, _Llm(runs, falls=False)))
    assert budget.claims == [] and budget.finished == 0 and runs == []


def test_a_hosted_call_that_falls_to_local_claims_the_slot_once_and_gives_it_back(monkeypatch):
    budget, runs = _Budget(free=True), []
    _run(_agent(monkeypatch, budget, _Llm(runs, calls=2)))
    assert budget.claims == [True] and budget.finished == 1 and len(runs) == 2


def test_a_busy_slot_sheds_the_fallback_without_running_the_local_model(monkeypatch):
    budget, runs = _Budget(free=False), []
    agent = _agent(monkeypatch, budget, _Llm(runs))
    with pytest.raises(base.InferenceShed):
        _run(agent)
    assert runs == [] and budget.finished == 0 and agent.gate_rows[-1] == (False, "local", "hosted_unavailable_slot_busy")


def test_a_locally_admitted_call_claims_once_at_admission(monkeypatch):
    budget, runs = _Budget(free=True), []
    _run(_agent(monkeypatch, budget, _Llm(runs), hosted=False))
    assert len(budget.claims) == 1 and budget.finished == 1 and len(runs) == 1


def test_the_client_awaits_the_gate_before_the_local_model(monkeypatch):
    client = ollama.OllamaClient(None, "qwen2.5:3b")
    monkeypatch.setattr(ollama.hosted_llm, "route_for", lambda *a: [])

    async def must_not_resolve(*a, **k):
        raise AssertionError("reached the local model")

    monkeypatch.setattr(client, "_resolve_model", must_not_resolve)

    class Busy(BaseException):
        pass

    async def go():
        async def gate():
            raise Busy()

        ollama.before_local_inference.set(gate)
        await client._call_ollama("p", 0.0, "qwen2.5:3b")

    with pytest.raises(Busy):
        asyncio.run(go())


class _Redis:
    def __init__(self, rows):
        self.rows, self.scans = rows, []

    async def scan(self, cursor=0, match="", count=0):
        self.scans.append(match)
        return 0, list(self.rows)

    async def mget(self, keys):
        return [self.rows[k] for k in keys]


def test_bulletins_of_several_types_are_read_in_one_scan_newest_first():
    def row(kind, at):
        return json.dumps({"agent_name": "a", "bulletin_type": kind, "summary": kind, "published_at": at})

    redis = _Redis({"k1": row("signal", "2026-11-28T01:00:00+00:00"), "k2": row("thesis", "2026-11-28T03:00:00+00:00"),
                    "k3": row("insider_cluster", "2026-11-28T04:00:00+00:00"), "k4": "not json"})
    agent = object.__new__(_Concrete)
    agent.redis, agent.logger = type("R", (), {"raw": redis})(), base.logging.getLogger("t")
    got = asyncio.run(agent.subscribe_bulletins(["signal", "thesis"], limit=5))
    assert [b.bulletin_type for b in got] == ["thesis", "signal"] and redis.scans == ["sentinel:bulletins:*"]
    assert asyncio.run(agent.subscribe_bulletins([], limit=5)) == []
