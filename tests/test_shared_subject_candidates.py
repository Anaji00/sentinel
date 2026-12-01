"""The rule idea source counts shared subjects as well as types (1 Dec 2026): a rule can only join what its two events have in common."""
import asyncio

from shared.utils import cooccurrence as co
from tests.test_rule_candidates import FakeRedis


class Redis(FakeRedis):
    """The suite's double, with the three calls the subject count adds."""

    def __init__(self):
        super().__init__()
        self.kv = {}

    async def set(self, key, value, nx=False, **_kw):
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def get(self, key):
        return self.kv.get(key)

    async def expire(self, *_a):
        return True

    async def zscore(self, key, member):
        return self.z.get(key, {}).get(member)


KEY = co.pair_key("vessel_dark|maritime", "vessel_sts|maritime")


def _see(r, kind, subject, at, score=0.9):
    return asyncio.run(co.record_shared_subjects(r, kind, "maritime", [subject], score, now=at))


def test_a_pair_counts_only_when_both_concern_one_subject_in_one_window():
    r = Redis()
    assert _see(r, "vessel_dark", "111", 1000.0) == 0
    assert _see(r, "vessel_sts", "222", 1010.0) == 0                  # another ship
    assert _see(r, "vessel_sts", "111", 1020.0) == 1                  # the same ship
    assert _see(r, "vessel_sts", "111", 1030.0) == 0                  # counted once a window
    assert r.z[co.SHARED_KEY] == {KEY: 1}


def test_quiet_events_unknown_subjects_and_a_broken_store_count_nothing():
    r = Redis()
    assert _see(r, "vessel_dark", "111", 1000.0, score=0.2) == 0 and _see(r, "vessel_dark", "unknown", 1000.0) == 0
    assert asyncio.run(co.record_shared_subjects(None, "vessel_dark", "maritime", ["111"], 0.9)) == 0

    class Broken:
        async def set(self, *_a, **_k):
            raise RuntimeError("down")

    assert _see(Broken(), "vessel_dark", "111", 1000.0) == 0


def test_a_zero_is_reported_only_after_the_count_has_run_a_day():
    r = Redis()
    _see(r, "vessel_dark", "111", 1000.0)
    other = co.pair_key("filing|tradfi", "headline|news")
    assert asyncio.run(co.shared_counts(r, [KEY, other], now=1000.0 + 3600)) == {}
    assert asyncio.run(co.shared_counts(r, [KEY, other], now=1000.0 + co.SHARED_MEASURED_AFTER_SEC + 1)) == {KEY: 0, other: 0}
    assert asyncio.run(co.shared_counts(Redis(), [KEY])) == {}


def test_a_candidate_that_never_shares_a_subject_costs_no_model_call_and_one_that_does_says_so(monkeypatch):
    from unittest.mock import AsyncMock

    from services.agents import rule_agent
    from tests.test_rule_synthesizer_waits_for_a_slot import CANDIDATE, _agent

    monkeypatch.setattr(rule_agent, "_observed_vocabulary", AsyncMock(return_value=([], [])))
    agent = _agent(capacity=True)
    asyncio.run(agent.handle({**CANDIDATE, "times_shared_subject": rule_agent.MIN_SHARED_SUBJECT - 1}))
    assert agent._execute_with_telemetry.await_count == 0 and not agent.queue
    asyncio.run(agent.handle({**CANDIDATE, "times_shared_subject": 9}))
    prompt = agent._execute_with_telemetry.await_args.kwargs["user_prompt"]
    assert "same company, ship or place in 9 windows" in prompt and "counted by TYPE only" not in prompt
