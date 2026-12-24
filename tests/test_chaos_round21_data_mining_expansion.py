"""
Round 21: Deep Data-Mining Expansion Verification.

Tests the 4 new intelligence engines built purely on Sentinel's existing free data:
1. compute_smart_money_divergence (4-cohort alignment & battleground detection)
2. detect_cross_domain_lead_lag_anomalies (4 composite cross-table patterns)
3. simulate_multi_hop_contagion (1st->2nd->3rd hop shock propagation + hedges)
4. scan_cross_domain_opportunities (asymmetric longs / fragile avoids / battlegrounds)
   + GET /api/v1/intel/shock-simulator endpoint check.
"""
from __future__ import annotations

import pytest

from shared.utils import stock_signals as ss, user_intel as ui


def test_smart_money_divergence_battleground_and_unanimous():
    # Insiders buying aggressively while short sellers pile in -> battleground
    bg = ss.compute_smart_money_divergence(
        "GME",
        insider_clusters=[{"side": "buy"}, {"side": "buy"}],
        squeeze={"squeeze_score": 82.0, "has_data": True},
    )
    assert bg["smart_money_regime"] == "insider_vs_shorts_battleground"
    assert bg["battleground_intensity"] >= 70.0

    # Unanimous bullish across insiders, 13F, and call skew
    bull = ss.compute_smart_money_divergence(
        "PLTR",
        insider_clusters=[{"side": "buy"}],
        crowding_13f={"holder_change_pct": 8.0},
        options_skew={"regime": "upside_call_chase"},
    )
    assert bull["smart_money_regime"] == "unanimous_bullish"
    assert bull["battleground_intensity"] == 0.0
    assert bull["alignment_score"] > 0.6

    # NaN / empty resilience
    empty = ss.compute_smart_money_divergence("XYZ", crowding_13f={"holder_change_pct": float("nan")})
    assert empty["smart_money_regime"] == "insufficient_data"


def test_cross_domain_composite_pattern_miner():
    # 1. Stealth Institutional Accumulation + Policy Tailwind Inflection
    bull_pat = ss.detect_cross_domain_lead_lag_anomalies(
        "LDOS",
        insider_clusters=[{"side": "buy"}],
        crowding_13f={"holder_change_pct": 6.0},
        squeeze={"squeeze_score": 12.0, "has_data": True},
        trend_regime={"regime": "mean_reverting_chop", "ret_5d_pct": 1.4},
        lobby_roi={"federal_contracts_usd": 45_000_000.0, "lobbying_usd": 1_200_000.0},
    )
    ids = {p["pattern_id"] for p in bull_pat["patterns"]}
    assert "stealth_institutional_accumulation" in ids
    assert "policy_tailwind_inflection" in ids

    # 2. Pre-Event Informed Positioning + Crowded Air-Pocket Fragility
    bear_pat = ss.detect_cross_domain_lead_lag_anomalies(
        "NVDA",
        insider_clusters=[{"side": "sell"}],
        crowding_13f={"regime": "crowded_exit_risk", "days_to_exit": 45.0, "holder_change_pct": -2.0},
        options_skew={"regime": "steep_downside_skew"}, iv_rv_spread_pts=22.0,
        squeeze={"squeeze_score": 55.0, "has_data": True},
        trend_regime={"regime": "distribution_breakdown", "ret_5d_pct": -6.5},
        catalysts=[{"kind": "earnings", "days_until": 5}],
    )
    bear_ids = {p["pattern_id"] for p in bear_pat["patterns"]}
    assert "pre_event_informed_positioning" in bear_ids
    assert "crowded_air_pocket_fragility" in bear_ids


def test_multi_hop_contagion_simulator_and_opportunity_scanner():
    # 1. Hormuz shock propagates across 3 hops with natural hedges
    sim = ui.simulate_multi_hop_contagion("Strait of Hormuz", severity=0.85)
    assert len(sim["hops"]) == 3
    assert any(n["ticker"] == "DAL" for n in sim["most_exposed"])
    assert any(n["ticker"] in ("BZ=F", "CL=F", "XOM", "LMT") for n in sim["natural_hedges"])

    # 2. Taiwan Strait shock hits TSM -> NVDA/AAPL -> INTC/LMT hedges
    tw = ui.simulate_multi_hop_contagion("Taiwan Strait", severity=float("nan"))
    assert tw["severity"] == 0.75
    assert any(n["ticker"] == "TSM" for n in tw["most_exposed"])
    assert any(n["ticker"] == "LMT" for n in tw["natural_hedges"])

    # 3. Cross-domain opportunity scanner partitions universe cleanly
    scan = ui.scan_cross_domain_opportunities([
        {
            "ticker": "PLTR",
            "conviction": {"conviction_score": 56.0, "veto_gates": []},
            "smart_money_divergence": {"smart_money_regime": "unanimous_bullish", "battleground_intensity": 0.0},
            "composite_patterns": {"top_pattern": "policy_tailwind_inflection"},
        },
        {
            "ticker": "NVDA",
            "conviction": {"conviction_score": -42.0, "veto_gates": ["export_control_risk"]},
            "smart_money_divergence": {"smart_money_regime": "options_hedging_crowded_longs", "battleground_intensity": 68.0},
            "composite_patterns": {"top_pattern": "crowded_air_pocket_fragility"},
        },
    ])
    assert [x["ticker"] for x in scan["asymmetric_longs"]] == ["PLTR"]
    assert [x["ticker"] for x in scan["fragile_shorts_or_avoids"]] == ["NVDA"]
    assert [x["ticker"] for x in scan["high_vol_battlegrounds"]] == ["NVDA"]


@pytest.mark.asyncio
async def test_shock_simulator_api_route():
    from services.api_gateway.routes.intel_hub import get_shock_simulator

    res = await get_shock_simulator(shock="NVDA", severity=0.9, _user=None)
    assert res["scenario_label"].startswith("NVIDIA")
    assert len(res["hops"]) == 3
    assert any(n["ticker"] == "SMCI" for n in res["most_exposed"])
