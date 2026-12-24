"""
Round 18: Legacy Intelligence Deepening & Older Quant/Fusion Hardening.

Verifies that our newer stock-domain conviction, veto gates, and 1st->2nd->3rd
order causal intelligence briefs flow directly into the older ScenarioGenerator
LLM prompt, and that older pre-existing reasoning, agent, fusion, and quant
modules no longer silently drop, fabricate, or crash on real-world edge cases.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from types import SimpleNamespace

import numpy as np
import pytest

from shared.models import AlertTier, CorrelationCluster
from shared.utils import corroboration, evidence_fusion, move_cause, robust_cov, trading_costs, triple_barrier
from shared.utils.microstructure import TickState


def _make_nvda_cluster() -> CorrelationCluster:
    return CorrelationCluster(
        correlation_id="corr-nvda-r18-001",
        rule_id="RULE_CROSS_DOMAIN_STOCK",
        rule_name="Cross-Domain Semiconductor Export & Governance Cascade",
        alert_tier=AlertTier.CRITICAL,
        trigger_event_id="evt-001",
        supporting_event_ids=["evt-002", "evt-003"],
        entity_ids=["NVDA", "TSM"],
        entity_names=["NVIDIA Corp", "TSMC"],
        primary_entity_id="NVDA",
        primary_entity_name="NVIDIA Corp",
        description="Export-control news converging with insider cluster and elevated options put skew.",
        tags=["semiconductors", "export_controls", "insider_cluster"],
        detected_at=datetime(2026, 12, 6, 14, 0, tzinfo=timezone.utc),
    )


def test_the_untested_conviction_score_stays_out_of_the_scenario_prompt():
    """Until 23 Dec 2026 this test required the section. It had been added to every scenario prompt without a trial (CLAUDE.md: a producer's input
    changes only on evidence), so it was taken out; even a context that carries the data must not bring it back unnoticed. The dated facts that replaced it carry no score
    and are tested in tests/test_stock_facts_in_scenarios.py."""
    from services.reasoning.scenario_generator import ScenarioGenerator, as_percent

    gen = ScenarioGenerator(db_client=None, redis_client=None)
    cluster = _make_nvda_cluster()
    context = {
        "entity_graph": None,
        "recent_headlines": None,
        "agent_intel_briefs": None,
        "active_bulletins": None,
        "consensus_analysis": None,
        "rule_base_rate": {"sufficient": True, "confirmed": 7, "resolved": 10, "confirmation_rate": None},
        "exposed_tickers": ["NVDA", "TSM"],
        "instrument_exposure": "NVDA (semiconductors), TSM (foundry)",
        "stock_domain_context": {
            "NVDA": {
                "conviction": {
                    "score": 28.5,
                    "verdict": "veto",
                    "veto_gates": ["export_control_revenue_risk", "insider_cluster_selling"],
                },
                "trend_regime": "bearish_breakdown",
                "squeeze_regime": "elevated_short_stress",
                "options_skew_regime": "heavy_put_skew",
                "causal_brief": {
                    "causal_chain": [
                        {"order": 1, "effect": "Export license curbs cut China data-center shipments"},
                        {"order": 2, "effect": "CoWoS wafer orders at TSM soften"},
                        {"order": 3, "effect": "AI server OEMs re-rate on margin compression"},
                    ]
                },
            }
        },
    }

    prompt = gen._build_user_prompt(cluster, context, patterns=None, raw_events=None)
    assert "STOCK-DOMAIN" not in prompt and "verdict=veto" not in prompt
    assert "export_control_revenue_risk" not in prompt and "CoWoS wafer orders" not in prompt
    assert "NVDA (semiconductors), TSM (foundry)" in prompt          # the measured exposure section stays

    with pytest.raises(ValueError):
        as_percent(float("nan"))
    with pytest.raises(ValueError):
        as_percent(float("inf"))


@pytest.mark.asyncio
async def test_scenario_tracker_handles_jsonb_string_hypotheses():
    from services.reasoning.scenario_tracker import ScenarioTracker, _parse_hypotheses

    raw_hyps = json.dumps([
        {
            "label": "Hormuz Chokepoint Escalation",
            "probability": 60,
            "watch_signals": [{"entity": "XOM", "observable": "crude spike", "comparator": "above", "threshold": 5.0}],
            "deny_signals": [{"entity": "CL=F", "observable": "spread collapses", "comparator": "below", "threshold": 1.0}],
        }
    ])
    parsed = _parse_hypotheses(raw_hyps)
    assert len(parsed) == 1
    assert _parse_hypotheses("not-json") == []

    fake_redis = SimpleNamespace(raw=SimpleNamespace())
    tracker = ScenarioTracker(db=None, producer=None, redis=fake_redis)
    offered = []

    async def _fake_offer(redis_client, entity, conviction, offered_by):
        offered.append((entity, offered_by))

    import services.reasoning.scenario_tracker as st_mod
    orig_offer = st_mod.offer_focus
    st_mod.offer_focus = _fake_offer
    try:
        await tracker._offer_open_questions([{"scenario_id": "scn-1", "hypotheses": raw_hyps}])
    finally:
        st_mod.offer_focus = orig_offer

    assert ("XOM", "scenario_tracker") in offered
    assert ("CL=F", "scenario_tracker") in offered


@pytest.mark.asyncio
async def test_market_calibration_rejects_bad_probs_and_bins_one_point_zero():
    from services.reasoning.market_calibration import MarketCalibrationTracker, PairedForecast, ResolvedForecast

    store = {}

    class _FakePipe:
        def hset(self, k, f, v):
            store.setdefault(k, {})[f] = v
        def expire(self, k, ttl):
            pass
        async def execute(self):
            return []

    class _FakeRedis:
        def pipeline(self):
            return _FakePipe()
        async def hgetall(self, k):
            return store.get(k, {})

    tracker = MarketCalibrationTracker(redis_client=_FakeRedis())
    assert await tracker.record_forecast(PairedForecast("m1", "Q?", None, 0.5)) is False
    assert await tracker.record_forecast(PairedForecast("m2", "Q?", float("nan"), 0.5)) is False
    assert await tracker.record_forecast(PairedForecast("m3", "Q?", True, 0.5)) is False
    assert await tracker.record_forecast(PairedForecast("m4", "Q?", 1.0, 0.7)) is True

    from services.reasoning.market_calibration import RESOLVED_KEY
    store[RESOLVED_KEY] = {
        "m4": json.dumps(ResolvedForecast("m4", "Q?", 1.0, 0.7, 1).__dict__),
    }
    report = await tracker.skill_report()
    assert report["resolved_count"] == 1
    last_bin = report["reliability_curve"][-1]
    assert last_bin["bin"] == "90-100%"
    assert last_bin["count"] == 1


def test_evidence_fusion_corroboration_and_move_cause_hardening():
    # 1. evidence_fusion deduplicates newer stock/civic families and handles mixed timestamps
    assert evidence_fusion.source_of("short_squeeze") == "shorts"
    assert evidence_fusion.source_of("lobbying_roi") == "policy"
    assert evidence_fusion.source_of("policy_catalyst") == "policy"

    obs = [
        SimpleNamespace(instrument="NVDA", family="short_squeeze", direction=1, known_at=datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)),
        SimpleNamespace(instrument="NVDA", family="short_volume_spike", direction=1, known_at="2026-12-06T12:30:00+00:00"),
        SimpleNamespace(instrument="NVDA", family="lobbying_roi", direction=1, known_at=None),
        SimpleNamespace(instrument="", family="short_squeeze", direction=1, known_at=None),
    ]
    dossiers = evidence_fusion.build_dossiers(obs, records={})
    assert "NVDA" in dossiers
    # short_squeeze + short_volume_spike share source "shorts" (1 vote); lobbying_roi is "policy" (1 vote) -> 2 agreeing sources
    assert dossiers["NVDA"].agreeing == 2

    # 2. corroboration does not inflate NaN reliability to 1.0
    tracker = corroboration.CorroborationTracker()
    tracker.observe("Strait of Hormuz oil tankers disable AIS transponders near Bandar Abbas", "reuters", reliability=float("nan"), now=1000.0)
    res = tracker.observe("Shipping monitor reports Hormuz oil tankers disable transponders near Bandar Abbas", "bloomberg", reliability=None, now=1100.0)
    assert res.independent_sources == 2
    assert math.isfinite(res.corroboration_score)
    # 2 sources at default 0.5 reliability => weight=1.0 => 1 - exp(-1.0) ~= 0.6321 (NOT 1 - exp(-2.0) ~= 0.8647)
    assert abs(res.corroboration_score - (1.0 - math.exp(-1.0))) < 1e-3

    # 3. move_cause rejects headline_number=0 and handles NaN move cleanly
    headlines = [{"headline": "Acme closes $500M secondary share offering", "created_at": "2026-12-05T10:00:00Z"}]
    bad_n = move_cause.Cause.model_construct(kind="capital_raise", headline_number=0, quote="closes $500M secondary share")
    assert move_cause.checked(bad_n, headlines, move=0.25)["status"] == "rejected"

    ok_cause = move_cause.Cause(kind="capital_raise", headline_number=1, quote="closes $500M secondary share")
    assert move_cause.checked(ok_cause, headlines, move=0.25)["status"] == "against_the_move"
    assert move_cause.checked(ok_cause, headlines, move=float("nan"))["status"] == "found"


def test_legacy_quant_and_microstructure_hardening():
    from shared.utils.factor_model import Panel, features, rank_horizons

    # 1. factor_model.features on short panel (T=60 < 252) does not crash on lag(252)
    T, N = 60, 3
    rng = np.random.default_rng(42)
    close = 100.0 + np.cumsum(rng.normal(0.0, 1.0, size=(T, N)), axis=0)
    high = close + 1.0
    vol = np.full((T, N), 1_000_000.0)
    panel = Panel(dates=[f"2026-01-{i+1:02d}" for i in range(T)], tickers=["SPY", "AAPL", "NVDA"], close=close, high=high, volume=vol)
    feats = features(panel)
    assert feats["mom_12_1"].shape == (T, N)
    assert np.isnan(feats["mom_12_1"]).all()

    # 2. rank_horizons preserves net_sharpe=0.0 above negative Sharpe
    ranked = rank_horizons({
        "weekly": {"support": "unproven", "net_sharpe": 0.0},
        "monthly": {"support": "unproven", "net_sharpe": -0.5},
    })
    assert ranked[0] == "weekly"

    # 3. robust_cov.min_variance on zero covariance + betas_to with NaN market rows
    w = robust_cov.min_variance(np.zeros((3, 3)))
    assert np.allclose(w, [1 / 3, 1 / 3, 1 / 3])

    mkt = np.array([0.01, np.nan, -0.02, 0.03, -0.01])
    rets = np.column_stack([2.0 * np.nan_to_num(mkt), -1.0 * np.nan_to_num(mkt)])
    betas = robust_cov.betas_to(rets, mkt)
    assert np.allclose(betas, [2.0, -1.0])

    # 4. triple_barrier.label never fabricates -1 on NaN close
    closes_with_nan = [100.0] * 9 + [float("nan")]
    assert triple_barrier.label(100.0, closes_with_nan, daily_sigma=0.02, max_sessions=10) is None

    # 5. trading_costs.shortfall_gate vetoes negative/zero/NaN edge even when cost_bps == 0
    ok, _ = trading_costs.shortfall_gate(-100.0, 0.0)
    assert ok is False
    ok_zero, _ = trading_costs.shortfall_gate(0.0, 0.0)
    assert ok_zero is False
    ok_nan, _ = trading_costs.shortfall_gate(float("nan"), 0.0)
    assert ok_nan is False
    ok_pos, _ = trading_costs.shortfall_gate(25.0, 0.0)
    assert ok_pos is True

    # 6. microstructure.TickState.on_quote ignores NaN bid_size so OFI stays clean
    ts = TickState()
    ts.on_quote(1000.0, 100.0, 50.0, 100.1, 40.0)
    ts.on_quote(1001.0, 100.0, float("nan"), 100.1, 40.0)
    for i in range(12):
        ts.on_quote(1010.0 + i * 10.0, 100.0 + i * 0.01, 50.0 + i, 100.1 + i * 0.01, 40.0)
    for bucket in ts.ofi.values():
        z = bucket.z()
        assert z is None or math.isfinite(z)
