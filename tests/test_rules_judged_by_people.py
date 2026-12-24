"""tests/test_rules_judged_by_people.py: a rule is retired on people's verdicts alone, and one retired earlier is not let back in (24 Dec 2026)."""
import asyncio
import logging

import pytest

from shared.utils import rule_feedback as rf

RULE = "rule_x"
KEY = f"{rf.RULE_FEEDBACK_KEY}:{RULE}"


class _Raw:
    def __init__(self, counts):
        self.hashes = {KEY: {k.encode(): str(v).encode() for k, v in counts.items()}}

    async def hgetall(self, key):
        return self.hashes.get(key, {})

    async def hsetnx(self, key, field, value):
        self.hashes.setdefault(key, {}).setdefault(field, value)

    async def hexists(self, key, field):
        return field in self.hashes.get(key, {})

    async def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)

    async def delete(self, key):
        self.hashes.pop(key, None)


def _retired(raw, **kw):
    return asyncio.run(rf.deprecated_by_evidence(raw, RULE, **kw))


@pytest.fixture(autouse=True)
def _frozen(monkeypatch):
    monkeypatch.delenv("SCENARIO_LABELS_TEACH", raising=False)


def test_old_labels_no_longer_push_a_rule_over():
    # 10 of 12 from the tracker, then two people: 12 of 14 used to retire it for good.
    raw = _Raw({"total": 14, "negative": 12, "positive": 2, "wrong": 2})
    assert _retired(raw) is False and rf.RETIRED_RULES_KEY not in raw.hashes
    record = asyncio.run(rf.feedback_for_rule(raw, RULE))
    assert (record["total"], record["negative"], record["needs_review"]) == (2, 2, False)


def test_people_alone_retire_a_rule_whatever_the_labels_said():
    assert _retired(_Raw({"total": 58, "negative": 8, "positive": 50, "wrong": 5, "duplicate": 3})) is True


def test_a_rule_the_labels_had_retired_stays_retired_until_reinstated():
    raw = _Raw({"total": 34, "negative": 33, "positive": 1})
    assert _retired(raw) is True and RULE in raw.hashes[rf.RETIRED_RULES_KEY]
    asyncio.run(rf.reinstate_rule(raw, RULE))
    assert _retired(raw) is False


def test_a_missing_rule_both_kinds_retired_together_is_not_reinstalled():
    counts = {"total": 14, "negative": 12, "positive": 2, "wrong": 2}
    assert _retired(_Raw(counts), absent=True) is True
    assert _retired(_Raw({"total": 3, "negative": 3}), absent=True) is False      # never retired: a new shipped rule still installs


def test_the_switch_brings_the_mixed_record_back(monkeypatch):
    monkeypatch.setenv("SCENARIO_LABELS_TEACH", "1")
    assert _retired(_Raw({"total": 14, "negative": 12, "positive": 2, "wrong": 2})) is True


def test_a_label_still_on_the_topic_is_not_added():
    from services.agents.rule_agent import RuleSynthesizerAgent

    agent = RuleSynthesizerAgent.__new__(RuleSynthesizerAgent)
    agent.logger, agent.redis = logging.getLogger("test"), object()               # any use of it would raise
    asyncio.run(agent.handle({"type": "rule_failure", "rule_id": RULE}))


def test_the_list_names_only_rules_people_would_not_have_retired():
    none = rf.split_counts({})
    assert rf.retired_without_people({"total": 34, "negative": 33}, (0, 0), none) is True
    assert rf.retired_without_people({"total": 34, "negative": 33}, (9, 9), none) is False
    assert rf.retired_without_people({"people_total": 8, "people_negative": 8}, (0, 0), none) is False
