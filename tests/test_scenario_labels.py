"""
tests/test_scenario_labels.py

What the scenario tracker's "confirmed" may mean, and who may learn from it (24 Dec 2026). Driven through the real tracker with a database
that answers from a list of headlines, because every fault here was in what a match was taken to say.
"""
import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.reasoning import scenario_tracker as st
from shared.utils import scenario_labels


class _Db:
    """Entity lookups against (entity, headline) pairs; hourly rows for the observed hours."""

    def __init__(self, events):
        self.events = events

    async def query(self, sql, *args):
        if "date_trunc('hour'" in sql:
            now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
            return [{"h": now - timedelta(hours=i)} for i in range(700)]
        if "upper(primary_entity_id)" in sql:
            words = [w.strip("%") for w in args[2]]
            return [1] if any(e == args[1] and all(w in h.lower() for w in words) for e, h in self.events) else []
        return []


def _tracker(events):
    t = st.ScenarioTracker.__new__(st.ScenarioTracker)
    t._db, t._redis = _Db(events), None
    t._producer = MagicMock(send=AsyncMock())
    t._library = SimpleNamespace(record_outcome=AsyncMock())
    t._get_scenario_event_sources = AsyncMock(return_value=[])
    t._record_correlation_confidence_outcome = AsyncMock()
    t._record_hypothesis_outcome = AsyncMock()
    t.saved = []

    async def save(sid, confidence, status, notes, hypotheses=None, counted=None):
        t.saved.append(SimpleNamespace(confidence=confidence, status=status, notes=notes, counted=counted or []))
    t._update_scenario = save
    return t


def _sig(observable, comparator="occurs", threshold=None):
    return {"entity": "NVDA", "observable": observable, "comparator": comparator, "threshold": threshold}


def _row(hypotheses, confidence=70, history=(), age_hours=1):
    return {"scenario_id": uuid.uuid4(), "hypotheses": hypotheses, "confidence_overall": confidence, "confidence_history": list(history),
            "created_at": datetime.now(timezone.utc) - timedelta(hours=age_hours), "updated_at": None}


def _hyp(p, watch=(), deny=()):
    return {"label": f"p{p}", "probability": p, "watch_signals": list(watch), "deny_signals": list(deny), "time_horizon": "24h"}


@pytest.mark.parametrize("signal, headline", [
    (_sig("shares surge sharply", "above", 5.0), "NVDA shares surge sharply lower, down 3%"),
    (_sig("guidance statement", "absent"), "NVDA guidance statement cut"),
    (_sig("closing price rises"), "NVDA closing price rises in name only"),
])
def test_a_signal_the_words_cannot_settle_is_not_matched(signal, headline):
    t = _tracker([("NVDA", headline)])
    asyncio.run(t._check_scenario(_row([_hyp(60, [signal])], confidence=80)))
    assert t.saved == []


def test_one_event_moves_a_scenario_once():
    signal = _sig("export licence granted")
    t = _tracker([("NVDA", "NVDA export licence granted")])
    asyncio.run(t._check_scenario(_row([_hyp(50, [signal]), _hyp(30)], confidence=50)))
    first = t.saved[0]
    assert first.counted[0].startswith("0:watch:")
    # Both shapes a history entry comes back in.
    for entry in ({"counted": first.counted}, json.dumps({"counted": first.counted})):
        t.saved.clear()
        asyncio.run(t._check_scenario(_row([_hyp(50, [signal]), _hyp(30)], confidence=50, history=[entry], age_hours=600)))
        assert t.saved == [], "the same event counted twice, or silence was charged after a hit"


def test_evidence_against_a_rival_does_not_confirm():
    t = _tracker([("NVDA", "NVDA merger talks collapse")])
    row = _row([_hyp(60, [_sig("export licence granted")]), _hyp(30, [], [_sig("merger talks collapse")])], confidence=90)
    asyncio.run(t._check_scenario(row))
    assert t.saved[0].counted and t.saved[0].status is not st.ScenarioStatus.CONFIRMED


def test_the_leading_hypothesis_own_signal_confirms_and_is_named():
    t = _tracker([("NVDA", "NVDA export licence granted")])
    asyncio.run(t._check_scenario(_row([_hyp(60, [_sig("export licence granted")]), _hyp(30)], confidence=85)))
    assert t.saved[0].status is st.ScenarioStatus.CONFIRMED and "confirmed on H1" in t.saved[0].notes


def test_silence_denies_only_what_was_being_looked_for():
    looked = _tracker([])
    asyncio.run(looked._check_scenario(_row([_hyp(60, [_sig("export licence granted")])], confidence=20, age_hours=600)))
    assert looked.saved and looked.saved[0].confidence < 20
    not_looked = _tracker([])
    asyncio.run(not_looked._check_scenario(_row([_hyp(60, [_sig("shares gain", "above", 5.0)])], confidence=20, age_hours=600)))
    assert not_looked.saved == []


def test_a_label_is_stored_and_teaches_no_one(monkeypatch):
    monkeypatch.delenv(scenario_labels.SWITCH, raising=False)
    t = _tracker([("NVDA", "NVDA export licence granted")])
    asyncio.run(t._check_scenario(_row([_hyp(60, [_sig("export licence granted")])], confidence=85)))
    assert t.saved[0].status is st.ScenarioStatus.CONFIRMED
    t._library.record_outcome.assert_awaited_once()
    for learner in (t._record_correlation_confidence_outcome, t._record_hypothesis_outcome, t._get_scenario_event_sources, t._producer.send):
        learner.assert_not_awaited()


def test_nothing_reads_a_stored_label(monkeypatch):
    monkeypatch.delenv(scenario_labels.SWITCH, raising=False)
    from services.reasoning.pattern_library import PatternLibrary
    from services.reasoning.signal_attribution import attribute_signals
    from shared.utils import confidence_calibration as cc
    from shared.utils.source_scorecard import get_source_scorecard

    class _Unread:
        def __getattr__(self, name):
            raise AssertionError(f"read through {name}")

    cc._cached_model, cc._cached_at = MagicMock(), 1e18
    try:
        out = asyncio.run(cc.calibrate(_Unread(), 0.61))
    finally:
        cc._cached_model, cc._cached_at = None, 0.0
    assert out["calibrated"] is False and out["calibration_samples"] == 0 and 0.61 in out.values()
    assert asyncio.run(get_source_scorecard(_Unread(), "reuters")).reliability_weight == 0.5
    library = PatternLibrary.__new__(PatternLibrary)
    library._db = _Unread()
    assert asyncio.run(library.find_similar(["x"], "R")) == [] and asyncio.run(library.outcome_base_rate("R")) is None
    assert asyncio.run(attribute_signals(_Unread()))["available"] is False


def test_the_prompt_leaves_the_precedents_out_when_there_are_none():
    from services.reasoning.scenario_generator import ScenarioGenerator
    from shared.models import AlertTier, CorrelationCluster

    cluster = CorrelationCluster(correlation_id="c-1", rule_id="R", rule_name="Sweep", alert_tier=AlertTier.ALERT, trigger_event_id="e",
                                 supporting_event_ids=[], entity_ids=["NVDA"], entity_names=["NVIDIA"], description="d", tags=[],
                                 detected_at=datetime(2026, 12, 23, tzinfo=timezone.utc))
    assert "PRECEDENTS ===" not in ScenarioGenerator(None)._build_user_prompt(cluster, {}, [], [])
