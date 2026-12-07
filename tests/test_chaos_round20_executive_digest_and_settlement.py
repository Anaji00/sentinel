"""
Round 20: Executive Intelligence Digest, Closed-Loop Prediction Settlement,
and Remaining Reasoning/Correlation/Agent Hardening.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared.utils import user_intel as ui


def _load_collector_prediction():
    mod_name = "_collector_prediction_main_r20"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    path = Path(__file__).resolve().parents[1] / "services" / "collector-prediction" / "main.py"
    spec = importlib.util.spec_from_file_location(mod_name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.asyncio
async def test_closed_loop_prediction_settlement_feeds_market_calibration():
    cp = _load_collector_prediction()
    from services.reasoning.market_calibration import MarketCalibrationTracker, PairedForecast

    # 1. Pure outcome extraction for Kalshi & Polymarket
    assert cp.extract_settled_outcome("kalshi", {"ticker": "KXFED-26DEC", "status": "settled", "result": "yes"}) == ("KXFED-26DEC", 1)
    assert cp.extract_settled_outcome("kalshi", {"ticker": "KXFED-26DEC", "status": "open", "result": ""}) is None
    assert cp.extract_settled_outcome("polymarket", {
        "slug": "hormuz-closure-2026",
        "closed": True,
        "outcomes": '["Yes", "No"]',
        "outcomePrices": '["0.00", "1.00"]',
    }) == ("hormuz-closure-2026", 0)
    assert cp.extract_settled_outcome("polymarket", {
        "slug": "hormuz-closure-2026",
        "closed": False,
        "outcomes": '["Yes", "No"]',
        "outcomePrices": '["0.65", "0.35"]',
    }) is None

    # 2. End-to-end sync_settled_outcomes -> MarketCalibrationTracker -> real Brier skill_score
    store = {}

    class _FakePipe:
        def hset(self, k, f, v):
            store.setdefault(k, {})[f] = v
        def hdel(self, k, f):
            store.get(k, {}).pop(f, None)
        def expire(self, k, ttl):
            pass
        async def execute(self):
            return []

    class _FakeRedis:
        def pipeline(self):
            return _FakePipe()
        async def hget(self, k, f):
            return store.get(k, {}).get(f)
        async def hgetall(self, k):
            return store.get(k, {})

    redis = _FakeRedis()
    tracker = MarketCalibrationTracker(redis_client=redis)
    await tracker.record_forecast(PairedForecast("KXFED-26DEC", "Fed cuts in Dec?", 0.85, 0.55))
    await tracker.record_forecast(PairedForecast("hormuz-closure-2026", "Hormuz closed?", 0.10, 0.45))

    n_k = await cp.sync_settled_outcomes(redis, "kalshi", [{"ticker": "KXFED-26DEC", "status": "settled", "result": "yes"}])
    n_p = await cp.sync_settled_outcomes(redis, "polymarket", [{
        "slug": "hormuz-closure-2026", "closed": True, "outcomes": '["Yes","No"]', "outcomePrices": '["0.00","1.00"]'
    }])
    assert n_k == 1 and n_p == 1

    skill = await tracker.skill_report()
    assert skill["resolved_count"] == 2
    assert skill["skill_score"] is not None and skill["skill_score"] > 0.5


def test_executive_intelligence_digest_crisis_and_calm():
    digest = ui.synthesize_intelligence_digest(
        playbooks={
            "active_count": 1,
            "playbooks": [
                {
                    "playbook_id": "hormuz_kinetic_escalation",
                    "title": "Strait of Hormuz Kinetic Escalation",
                    "status": "active",
                    "score": 88.0,
                    "matched_domains": ["maritime", "aviation", "gnss", "news"],
                    "exposed_tickers": ["CCL", "DAL"],
                    "beneficiaries": ["XOM", "LMT"],
                },
                {
                    "playbook_id": "gnss_blackout_false_alarm",
                    "title": "GNSS Blackout Alert",
                    "status": "debunked_false_alarm",
                    "score": 15.0,
                    "debunk_reason": "NOAA G4 geomagnetic storm active (Kp=8)",
                },
            ],
        },
        macro_regime={"regime": "geopolitical_stagflation_shock", "stress_score": 78.0, "recommended_posture": "hedge energy"},
        consensus_report={
            "consensus_signals": [
                {"ticker": "LMT", "direction": "up", "contributing_agents": 3, "agreement_ratio": 0.9, "consensus_score": 0.72},
            ],
            "contradictions": [
                {"ticker": "XOM", "conflict_score": 0.68, "summary": "Macro bullish on crude vs Quant mean-reversion short"},
            ],
        },
        historical_precedents=[
            {"event": "2019 Abqaiq-Khurais Oil Attack", "similarity": 0.74, "outcome": "Brent +14% intraday, defense outperformed"},
        ],
    )
    assert digest["threat_posture"] == "CRITICAL"
    assert digest["active_crisis_count"] == 1
    assert digest["debunked_false_alarm_count"] == 1
    assert digest["divergence_count"] == 1
    assert any(c["kind"] == "crisis_playbook" for c in digest["top_convergences"])
    assert any(c["kind"] == "swarm_consensus" for c in digest["top_convergences"])
    assert digest["active_divergences"][0]["ticker"] == "XOM"
    assert "G4 geomagnetic storm" in digest["false_alarm_debunks"][0]["reason"]
    assert digest["top_historical_analog"]["event"] == "2019 Abqaiq-Khurais Oil Attack"
    assert len(digest["recommended_actions"]) >= 2

    # Calm + NaN resilience
    calm = ui.synthesize_intelligence_digest(
        playbooks={"active_count": 0, "playbooks": []},
        macro_regime={"regime": "calm_expansion", "stress_score": float("nan")},
        consensus_report=None,
    )
    assert calm["threat_posture"] == "CALM"
    assert calm["active_crisis_count"] == 0
    assert calm["recommended_actions"]


def test_build_agent_preserves_explicit_none_fallback_model(monkeypatch):
    import services.agents.main as agents_main

    monkeypatch.setattr(agents_main, "SentinelConsumer", lambda **kw: SimpleNamespace(**kw))
    monkeypatch.setattr(agents_main, "SentinelProducer", lambda **kw: SimpleNamespace(**kw))

    captured = {}

    class _DummyAgent:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    shared = {"redis": SimpleNamespace(), "db": SimpleNamespace(), "neo4j": SimpleNamespace()}
    agents_main.build_agent(_DummyAgent, "analyst_shadow", [], "grp", shared, model="groq/llama3", fallback_model=None)
    assert captured["fallback_model"] is None

    captured.clear()
    agents_main.build_agent(_DummyAgent, "analyst_shadow", [], "grp", shared, model="groq/llama3")
    assert captured["fallback_model"] is not None
    assert agents_main._FALLBACK_UNSET is not None
