"""
Round 23: RuleSynthesizerAgent Expansion & Hardening Verification.

Tests:
1. score_rule_quality (high-quality 3-domain joined rule vs low-quality noise rule)
2. rule_semantic_signature (near-duplicate detection across different names/windows)
3. evaluate_rule_lifecycle (promote_to_active, retire_low_precision, retire_never_fired, keep_on_probation)
4. MACRO_ASSESSMENT & active crisis playbook routing in RuleSynthesizerAgent.handle()
5. _enforce_rule_ceiling(reserve=1) keeping synthetic rule count strictly <= MAX_ACTIVE_SYNTHETIC_RULES
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from services.agents.rule_agent import (
    MAX_ACTIVE_SYNTHETIC_RULES,
    MIN_RULE_QUALITY_SCORE,
    RuleSynthesizerAgent,
    evaluate_rule_lifecycle,
    rule_semantic_signature,
    score_rule_quality,
)


def test_rule_quality_scoring_and_semantic_dedup():
    strong_rule = {
        "rule_id": "syn_hormuz_1",
        "rule_name": "WTI Tanker Dark & Airspace Corridor Convergence",
        "trigger": {"event_type": "vessel_dark", "region": "Strait of Hormuz", "min_anomaly_score": 0.6},
        "required_corroboration": [
            {"event_type": "flight_diversion", "region": "Strait of Hormuz", "min_anomaly_score": 0.5},
            {"event_type": "options_flow", "min_anomaly_score": 0.55},
        ],
        "time_window_minutes": 180,
        "tags": ["maritime", "energy", "aviation"],
    }
    q_strong = score_rule_quality(strong_rule)
    assert q_strong["quality_score"] == 100.0
    assert len(q_strong["domains"]) == 3

    weak_rule = {
        "rule_id": "syn_noise",
        "rule_name": "Generic Headline Noise",
        "trigger": {"event_type": "headline", "min_anomaly_score": 0.1},
        "required_corroboration": [],
        "time_window_minutes": 10000,
        "tags": [],
    }
    q_weak = score_rule_quality(weak_rule)
    assert q_weak["quality_score"] < MIN_RULE_QUALITY_SCORE

    # Near-duplicate with different name & window_minutes matches same semantic signature
    near_dup = dict(strong_rule, rule_id="syn_hormuz_2", rule_name="Different Title", time_window_minutes=240)
    assert rule_semantic_signature(strong_rule) == rule_semantic_signature(near_dup)


def test_rule_lifecycle_evaluation():
    assert evaluate_rule_lifecycle({"rule_id": "r1", "probation": True}, confirmed=4, denied=1, age_days=5.0)["action"] == "promote_to_active"
    assert evaluate_rule_lifecycle({"rule_id": "r2", "probation": True}, confirmed=1, denied=5, age_days=6.0)["action"] == "retire_low_precision"
    assert evaluate_rule_lifecycle({"rule_id": "r3", "probation": True}, confirmed=0, denied=0, age_days=30.0)["action"] == "retire_never_fired"
    assert evaluate_rule_lifecycle({"rule_id": "r4", "probation": True}, confirmed=1, denied=0, age_days=2.0)["action"] == "keep_on_probation"


@pytest.mark.asyncio
async def test_rule_agent_routes_macro_assessment_and_enforces_exact_ceiling():
    enqueued = []

    class _FakeRaw:
        def __init__(self):
            self.rules = {
                f"syn_{i}": json.dumps({"rule_id": f"syn_{i}", "expires_at": 1000 + i})
                for i in range(MAX_ACTIVE_SYNTHETIC_RULES)
            }
            self.published = []

        async def exists(self, key):
            return 1  # Slot busy -> stop right after enqueue so we verify routing cleanly

        async def hgetall(self, key):
            return dict(self.rules)

        async def hdel(self, key, field):
            self.rules.pop(field, None)

        async def publish(self, ch, msg):
            self.published.append((ch, msg))

    raw = _FakeRaw()
    agent = object.__new__(RuleSynthesizerAgent)
    agent.redis = SimpleNamespace(raw=raw)
    agent.db = None
    agent.logger = SimpleNamespace(debug=lambda *a, **k: None, info=lambda *a, **k: None, warning=lambda *a, **k: None)

    async def _fake_enqueue(ctx, prio):
        enqueued.append((ctx, prio))

    agent._enqueue = _fake_enqueue

    # 1. MACRO_ASSESSMENT shape is routed (no longer dropped as unrouted_message)
    await agent.handle({
        "strategic_summary": "Credit spreads widening rapidly with inverted 2s10s curve.",
        "rates_regime": "bear_steepening",
        "risk_regime": "credit_stress_crisis",
        "drivers": ["HYG spread", "VIX spike"],
    })
    assert len(enqueued) == 1 and "credit_stress_crisis" in enqueued[0][0]

    # 2. Active crisis playbook shape is routed
    await agent.handle({
        "playbook_id": "hormuz_kinetic",
        "title": "Strait of Hormuz Escalation",
        "status": "active",
        "score": 88.0,
        "matched_domains": ["maritime", "aviation"],
        "exposed_tickers": ["DAL", "CCL"],
        "beneficiaries": ["XOM", "LMT"],
    })
    assert len(enqueued) == 2 and "Strait of Hormuz Escalation" in enqueued[1][0]

    # 3. _enforce_rule_ceiling(reserve=1) retires 1 rule so inserting 1 new rule keeps count == MAX_ACTIVE_SYNTHETIC_RULES
    await agent._enforce_rule_ceiling(reserve=1)
    assert len(raw.rules) == MAX_ACTIVE_SYNTHETIC_RULES - 1
    assert len(raw.published) == 1
