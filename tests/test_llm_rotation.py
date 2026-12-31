"""A call whose model fails tries the others, then waits once for one to reopen (owner, 31 Dec 2026)."""
from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any, Dict, List

import pytest

from shared.utils import hosted_llm as h
from shared.utils import llm_rotation as rot
from shared.utils import quiet_failures as qf
from shared.utils.llm_policy import DEFAULT_AGENT_POOL
from tests.test_local_model_off import _Reply, _said, _Web

KG, FILING, GRADED = "knowledge_graph_engine", "filing_extractor.py:_read", "stock_correlation_agent"
LITE = "gemini/gemini-3.5-flash-lite"
ONE_MODEL = ("llm_news_job.py:run_once", "analyst_shadow", "adversarial_wargamer_v2_hosted", "ripple_job.py:_propose", "fuller_answer.py:ask", "alert_reader",
             "", "unknown")


@pytest.fixture(autouse=True)
def slept(monkeypatch) -> List[float]:
    """No key is missing, nothing is counted yet, and a sleep moves the clocks instead of passing."""
    for k in ("LLM_QUOTAS", "LLM_FALLBACKS", "LLM_FALLBACK_SITES", "AGENT_HOSTED_POOL", rot.LAST_RESORT, rot.GRADED):
        monkeypatch.delenv(k, raising=False)
    for k in ("GROQ_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY"):
        monkeypatch.setenv(k, "k")
    monkeypatch.setenv("LLM_HOSTED_MODE", "on")
    monkeypatch.setenv("LOCAL_LLM", "0")
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=groq/a,groq/b")
    monkeypatch.setattr(h, "_local_counts", {})
    monkeypatch.setattr(h, "_local_cooldown", {})
    naps: List[float] = []
    clock, wall = h.time.monotonic, h.time.time

    class Clock:
        monotonic = staticmethod(lambda: clock() + sum(naps))
        time = staticmethod(lambda: wall() + sum(naps))

    async def nap(seconds: float) -> None:
        naps.append(seconds)

    monkeypatch.setattr(h, "time", Clock)
    monkeypatch.setattr(h.asyncio, "sleep", nap)
    qf.reset()
    return naps


def _ask(web: Any, model: str, site: str) -> Any:
    return asyncio.run(h.complete(web, None, model, "p", 0.1, None, 50, site=site))


def test_an_overloaded_model_hands_the_call_to_the_next_in_the_pool(slept):
    """Gemini answered 503 about 70 times in the week to 31 Dec 2026, and a call that names one model had nowhere else to go."""
    web = _Web(_Reply(503, {}), _said("ok"))
    got = _ask(web, LITE, KG)
    assert got is not None and got[1] == DEFAULT_AGENT_POOL[0], "and the answer names the model that gave it"
    assert slept == []


@pytest.mark.parametrize("site", ONE_MODEL)
def test_a_record_tied_to_one_model_never_moves_or_waits(monkeypatch, slept, site):
    monkeypatch.setenv(rot.GRADED, "1")
    web = _Web(_Reply(503, {}))
    assert _ask(web, LITE, site) is None
    assert len(web.sent) == 1 and slept == []


def test_graded_callers_wait_for_the_owner(monkeypatch):
    assert h.route_for(LITE, GRADED) == [LITE] and rot.plan_for("scenario_generator.py:ask") == rot.NONE
    monkeypatch.setenv(rot.GRADED, "1")
    assert set(h.route_for(LITE, GRADED)) == set(DEFAULT_AGENT_POOL)
    assert rot.plan_for("scenario_generator.py:ask").wait_sec and not rot.plan_for("scenario_generator.py:ask").rotate
    monkeypatch.setenv(rot.LAST_RESORT, "0")
    assert h.route_for(LITE, GRADED) == [LITE] and rot.plan_for(FILING) == rot.NONE


def test_when_all_refuse_it_waits_for_the_first_to_reopen_and_asks_once_more(slept):
    web = _Web(_Reply(503, {}), _Reply(503, {}), _said("ok"))
    got = _ask(web, "qwen2.5:3b", FILING)
    assert got is not None and got[1] == "groq/a" and len(web.sent) == 3
    assert 25 <= sum(slept) <= 40, "the pause after a 503, no longer"
    assert qf.snapshot()


def test_the_last_round_is_the_last(slept):
    web = _Web(*[_Reply(503, {}) for _ in range(4)])
    assert _ask(web, "qwen2.5:3b", FILING) is None
    assert len(web.sent) == 4 and any("last_resort_failed" in k for k in qf.snapshot())


def test_a_spent_day_or_a_long_reset_is_not_waited_for(monkeypatch, slept):
    monkeypatch.setenv("LLM_QUOTAS", "groq/a=10,1,0,0")
    asyncio.run(h._reserve(None, "groq/a", h.Quota(10, 1, 0, 0), 1))
    h._local_cooldown["groq/b"] = h.time.time() + 840          # Groq's own word when the day's 100 are gone: one back in 14 minutes
    web = _Web()
    assert _ask(web, "qwen2.5:3b", FILING) is None
    assert web.sent == [] and slept == []


def test_a_full_minute_is_waited_for(monkeypatch, slept):
    monkeypatch.setenv("LLM_QUOTAS", "groq/a=1,0,0,0;groq/b=1,0,0,0")
    for step in ("groq/a", "groq/b"):
        asyncio.run(h._reserve(None, step, h.Quota(1, 0, 0, 0), 1))
    web = _Web(_said("ok"))
    assert _ask(web, "qwen2.5:3b", FILING) is not None
    assert len(web.sent) == 1 and 0 < sum(slept) <= 130


def test_one_call_never_sends_more_than_its_cap(monkeypatch, slept):
    monkeypatch.setenv("LLM_ROUTES", "qwen2.5:3b=" + ",".join(f"groq/m{i}" for i in range(9)))
    web = _Web(*[_Reply(503, {}) for _ in range(9)])
    assert _ask(web, "qwen2.5:3b", FILING) is None
    assert len(web.sent) == rot.FIRST_ROUND_SENDS + rot.LAST_ROUND_SENDS


def test_with_the_local_model_on_it_answers_instead_of_a_wait(monkeypatch, slept):
    monkeypatch.setenv("LOCAL_LLM", "1")
    assert _ask(_Web(_Reply(503, {}), _Reply(503, {})), "qwen2.5:3b", FILING) is None
    assert slept == []


def test_the_providers_reset_time_is_read_from_redis():
    class Raw:
        def __init__(self, left: int):
            self.left = left

        async def exists(self, key: str) -> int:
            return 1

        async def ttl(self, key: str) -> int:
            return self.left

    assert asyncio.run(h._opens_in(Raw(17), "groq/a", 10, 0.0)) == 17
    assert asyncio.run(h._opens_in(Raw(-1), "groq/a", 10, 0.0)) is None, "a pause with no end is not waited for"


def test_every_planned_caller_exists():
    """A renamed file or agent would lose its plan silently."""
    root = Path(__file__).resolve().parents[1] / "services"
    files = {p.stem for p in root.rglob("*.py")}
    agents = set(re.findall(r'agent_name="(\w+)"', (root / "agents" / "main.py").read_text(encoding="utf-8")))
    assert not [s for s in rot.PLANS if s not in files | agents]
    unplanned: Dict[str, rot.Plan] = {s: rot.PLANS[s.partition(".py")[0]] for s in ONE_MODEL if s.partition(".py")[0] in rot.PLANS}
    assert not unplanned


class _Bar:
    last_pass = last_refusal = ""

    def __init__(self, passes: bool):
        self.passes, self.asked = passes, 0

    async def passes_bar(self, score: Any, domain: Any = None) -> bool:
        self.asked += 1
        return self.passes


@pytest.mark.parametrize("graded_on, passes, room, outcome", [
    (True, True, True, "groq/b"),                    # waited for, and answered by the model that reopened
    (True, True, False, "hosted_unavailable"),       # none reopened: shed as before
    (True, False, True, "below_bar"),                # not worth a wait
    (False, True, True, "hosted_unavailable"),       # the owner has not turned it on for graded agents
])
def test_an_agent_waits_for_a_model_only_for_a_candidate_worth_it(monkeypatch, graded_on, passes, room, outcome):
    from services.agents import base
    from tests.test_hosted_local_slot import _agent

    monkeypatch.setenv(rot.GRADED, "1" if graded_on else "0")
    asked: List[str] = []
    waits: List[float] = []

    class Llm:
        async def infer(self, **kw: Any) -> Dict[str, bool]:
            asked.append(kw["model"])
            return {"ok": True}

    bar = _Bar(passes)
    agent = _agent(monkeypatch, bar, Llm())
    agent.name, agent.model, agent.fallback_model = GRADED, "groq/a", "groq/b"
    opened: List[str] = []

    async def has_capacity(raw: Any, model: str, *a: Any, **k: Any) -> bool:
        return model in opened

    async def wait_for_any(raw: Any, steps: Any, tokens: int, max_wait: float, reserve: float = 0.0) -> Any:
        waits.append(reserve)
        if room:
            opened.append("groq/b")
        return "groq/b" if room else None

    monkeypatch.setattr(base.hosted_llm, "has_capacity", has_capacity)
    monkeypatch.setattr(base.hosted_llm, "wait_for_any", wait_for_any)
    call = agent._execute_with_telemetry({"event_id": "e"}, "s", "u")
    if outcome == "groq/b":
        asyncio.run(call)
        assert asked == ["groq/b"] and agent.gate_rows[-1][:2] == (True, "hosted")
    else:
        with pytest.raises(base.InferenceShed):
            asyncio.run(call)
        assert asked == [] and agent.gate_rows[-1][2] == outcome
    assert bar.asked <= 1, "each look at the bar records the score again"
    assert waits == ([base.HOSTED_RESERVE] if graded_on and passes else [])
