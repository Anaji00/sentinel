"""Three defects found on 26 Nov 2026 while asking whether the anomaly score picks tradable events.

1. A call named its source only when the triggering message was a correlation. Most calls start from a raw event, which has an event_id and
   no correlation_id, so 10 of 686 baseline calls (14 to 21 Nov) could be traced to anything.
2. The importance bar for hosted calls passed everything: it read the LOCAL slot's holdback clock, which a hosted call never resets, and
   the local slot being idle, which says nothing about a hosted model.
3. A candidate refused by that bar had already been counted against the agent's hourly hosted share.
"""
import asyncio
import time
from pathlib import Path

import pytest

from services.agents.prediction_scoring import source_of, with_source
from shared.utils.inference_budget import HOSTED_GATE_FLAG, MAX_HOLDBACK_SEC, InferenceBudget

ROOT = Path(__file__).resolve().parents[1]


# -- 1. lineage ----------------------------------------------------------------------------------------------------------------------

def test_a_raw_event_names_itself_as_the_source():
    got = source_of({"event_id": "e1", "type": "equity_block", "anomaly_score": 0.91, "source": "finnhub_equities"})
    assert got == {"source_kind": "event", "source_event_id": "e1", "source_type": "equity_block", "source_score": 0.91}


def test_a_correlation_names_its_trigger_event_and_rule():
    got = source_of({"correlation_id": "c1", "rule_id": "rule_x", "trigger_event_id": "e9", "confidence_score": 0.4})
    assert got == {"source_kind": "correlation", "source_event_id": "e9", "source_type": "rule_x", "source_score": 0.4}


def test_a_message_that_names_nothing_gives_no_source():
    assert source_of({"headline": "x"}) == {} and source_of(None) == {} and source_of({"event_id": ""}) == {}
    assert "source_score" not in source_of({"event_id": "e1", "type": "headline", "anomaly_score": "bad"})


def test_features_keep_what_the_caller_set():
    assert with_source({"a": 1}, {"source_event_id": "e1"}) == {"a": 1, "source_event_id": "e1"}
    assert with_source({"source_event_id": "mine"}, {"source_event_id": "e1"})["source_event_id"] == "mine"
    assert with_source(None, None) == {}


def test_dispatch_sets_the_source_and_the_insert_stores_it():
    base = (ROOT / "services/agents/base.py").read_text(encoding="utf-8")
    assert "set_prediction_source(raw)" in base
    scoring = (ROOT / "services/agents/prediction_scoring.py").read_text(encoding="utf-8")
    assert "source_event_id, source_type, source_score" in scoring
    migrations = (ROOT / "shared/db/migrate.py").read_text(encoding="utf-8")
    assert "0104_agent_prediction_source" in migrations


def test_each_message_gets_its_own_source_and_none_leaks_to_the_next():
    from services.agents.prediction_scoring import CURRENT_CORRELATION_ID, CURRENT_SOURCE, set_prediction_source

    async def run():
        set_prediction_source({"correlation_id": "c1", "rule_id": "r", "trigger_event_id": "e1"})
        first = (CURRENT_CORRELATION_ID.get(), CURRENT_SOURCE.get()["source_event_id"])
        set_prediction_source({"headline": "nothing to name"})
        return first, (CURRENT_CORRELATION_ID.get(), CURRENT_SOURCE.get())

    first, second = asyncio.run(run())
    assert first == ("c1", "e1") and second == (None, {})


# -- 2. the hosted bar ---------------------------------------------------------------------------------------------------------------

async def _warmed() -> InferenceBudget:
    budget = InferenceBudget(None, "test-model")
    for i in range(80):
        await budget._passes_admission_bar(0.5 + (i % 7) * 0.01)
    return budget


@pytest.mark.asyncio
async def test_a_weak_hosted_candidate_is_held_back_although_the_local_slot_is_idle_and_unclaimed(monkeypatch):
    monkeypatch.setenv(HOSTED_GATE_FLAG, "1")
    budget = await _warmed()
    budget._last_admit = time.monotonic() - 10 * MAX_HOLDBACK_SEC      # no local claim for a long time: hosted work does not claim

    async def idle():
        return False

    monkeypatch.setattr(budget, "_slot_is_held", idle)
    assert await budget.passes_bar(0.05) is False
    assert await budget.passes_bar(0.99) is True


@pytest.mark.asyncio
async def test_the_hosted_bar_still_cannot_starve(monkeypatch):
    monkeypatch.setenv(HOSTED_GATE_FLAG, "1")
    budget = await _warmed()
    assert await budget.passes_bar(0.05) is False
    budget._last_hosted_pass = time.monotonic() - (MAX_HOLDBACK_SEC + 1)
    assert await budget.passes_bar(0.05) is True
    assert await budget.passes_bar(0.05) is False, "the pass restarts the clock"


@pytest.mark.asyncio
async def test_the_local_idle_rail_is_unchanged(monkeypatch):
    budget = await _warmed()

    async def idle():
        return False

    monkeypatch.setattr(budget, "_slot_is_held", idle)
    assert await budget._passes_admission_bar(0.05) is True


# -- 3. the hosted share ------------------------------------------------------------------------------------------------------------

class _Counter:
    def __init__(self):
        self.kv = {}

    async def get(self, k):
        return self.kv.get(k)

    async def incr(self, k):
        self.kv[k] = int(self.kv.get(k, 0)) + 1
        return self.kv[k]

    async def expire(self, *_):
        return True


def test_looking_at_the_share_does_not_spend_it():
    from services.agents import base
    from services.agents.analyst_agent import AnalystAgent

    a = AnalystAgent.__new__(AnalystAgent)
    a.name, a.logger = "stock_correlation_agent", __import__("logging").getLogger("t")
    raw = _Counter()
    share = base.hosted_share("stock_correlation_agent")
    for _ in range(share * 3):
        assert asyncio.run(a._hosted_share_left(raw)) is True
    assert raw.kv == {}
    for _ in range(share):
        assert asyncio.run(a._hosted_turn(raw)) is True
    assert asyncio.run(a._hosted_share_left(raw)) is False


def test_with_the_fix_on_the_share_is_counted_only_after_the_bar():
    src = (ROOT / "services/agents/base.py").read_text(encoding="utf-8")
    assert src.index("self._inference_budget.passes_bar(") < src.index("_hosted = await self._hosted_turn(_raw)")
    assert "_share = self._hosted_share_left if _gate_fix else self._hosted_turn" in src


# -- the flag is off by default and off means the old behaviour ---------------------------------------------------------------------

@pytest.mark.asyncio
async def test_by_default_the_hosted_bar_behaves_as_before(monkeypatch):
    monkeypatch.delenv(HOSTED_GATE_FLAG, raising=False)
    stale = await _warmed()
    stale._last_admit = time.monotonic() - (MAX_HOLDBACK_SEC + 1)           # the local clock governs, as it did
    assert await stale.passes_bar(0.05) is True
    idle_budget = await _warmed()

    async def idle():
        return False

    monkeypatch.setattr(idle_budget, "_slot_is_held", idle)                    # an idle local slot still opens the hosted route
    before = idle_budget._last_hosted_pass
    assert await idle_budget.passes_bar(0.05) is True and idle_budget._last_hosted_pass == before
    fresh = await _warmed()
    assert await fresh.passes_bar(0.05) is False and await fresh.passes_bar(0.99) is True
