"""
Round 22: Data Richness & Sensor Robustness Expansion Verification.

Tests the 4 new engines built on Sentinel's existing data:
1. compute_cross_market_mispricing_radar (prediction odds vs equity 5d move & options IV)
2. compute_regime_conditioned_move_band (asymmetric gamma/skew/macro/crisis move bands)
3. compute_data_health_and_confidence_haircut (live sensor coverage & stale-feed haircut)
4. compute_governance_litigation_velocity (enforcement/class-action/defensive-lobbying velocity)
"""
from __future__ import annotations

import math

from shared.utils import civic_intel as ci, stock_signals as ss, user_intel as ui


def test_cross_market_mispricing_radar():
    # 1. Prediction odds jump +25% on export ban, implying -2.5%+, while equity is still flat (+0.3%)
    res = ss.compute_cross_market_mispricing_radar(
        "NVDA",
        prediction_markets=[
            {
                "question": "US tightens AI chip export controls before Q2?",
                "yes_probability": 0.68,
                "delta_p_24h": 0.25,
                "equity_impact_direction": "bearish",
                "expected_shock_pct": 12.0,
            }
        ],
        return_5d_pct=0.3,
        options_implied_move_pct=4.5,
    )
    assert res["markets_evaluated"] == 1
    assert res["top_mispricing"]["regime"] == "equity_lagging_prediction_odds"
    assert res["top_mispricing"]["mispricing_score"] >= 50.0

    # 2. Options underpricing event tail when odds are 65% on a 14% shock but implied move is only 3.5%
    tail = ss.compute_cross_market_mispricing_radar(
        "TSM",
        prediction_markets=[
            {
                "question": "Major semiconductor tariff announced?",
                "yes_probability": 0.65,
                "delta_p_24h": 0.02,
                "equity_impact_direction": "bearish",
                "expected_shock_pct": 14.0,
            }
        ],
        return_5d_pct=-1.0,
        options_implied_move_pct=3.5,
    )
    assert tail["top_mispricing"]["regime"] == "options_underpricing_event_tail"


def test_regime_conditioned_asymmetric_move_band():
    # Negative gamma + heavy put skew + geopolitical stagflation + 2 active crises -> wide downside tail
    band = ss.compute_regime_conditioned_move_band(
        "DAL",
        realized_vol_pct=32.0,
        atm_iv_pct=44.0,
        horizon_days=5,
        options_skew_regime="steep_downside_skew",
        gex_regime="negative",
        macro_regime="geopolitical_stagflation_shock",
        active_crisis_count=2,
    )
    assert band["expected_upside_pct"] > 0
    assert band["expected_downside_pct"] < 0
    assert abs(band["expected_downside_pct"]) > band["expected_upside_pct"] * 1.4
    assert band["skew_asymmetry_ratio"] > 1.4
    assert len(band["drivers"]) == 4

    # NaN / missing vol fallback stays finite
    fallback = ss.compute_regime_conditioned_move_band("AAPL", realized_vol_pct=float("nan"), atm_iv_pct=None)
    assert math.isfinite(fallback["expected_upside_pct"])
    assert math.isfinite(fallback["expected_downside_pct"])


def test_data_health_and_confidence_haircut():
    healthy = ui.compute_data_health_and_confidence_haircut({
        "osint_feeds": 600.0,
        "portwatch": 3600.0,
        "realised_vol": 1800.0,
        "swarm_consensus": 300.0,
    })
    assert healthy["health_status"] == "healthy"
    assert healthy["sensor_coverage_pct"] == 100.0
    assert healthy["confidence_haircut_multiplier"] == 1.0

    degraded = ui.compute_data_health_and_confidence_haircut({
        "osint_feeds": 48 * 3600.0,   # stale (> 6h SLA)
        "portwatch": None,            # missing
        "realised_vol": 1200.0,       # fresh
        "swarm_consensus": 600.0,     # fresh
    })
    assert degraded["health_status"] == "degraded"
    assert degraded["sensor_coverage_pct"] == 50.0
    assert degraded["confidence_haircut_multiplier"] == 0.75
    assert len(degraded["stale_sources"]) == 1
    assert degraded["missing_sources"] == ["portwatch"]

    blind = ui.compute_data_health_and_confidence_haircut({})
    assert blind["health_status"] == "blind_spots"
    assert blind["confidence_haircut_multiplier"] == 0.5


def test_governance_litigation_velocity():
    crisis = ci.compute_governance_litigation_velocity(
        "NVDA",
        recent_90d_cases=[
            {"case_name": "DOJ Antitrust Enforcement Action", "nature_of_suit": "Antitrust", "court": "D.D.C."},
            {"case_name": "SEC Disclosure Investigation", "nature_of_suit": "Securities", "court": "S.D.N.Y."},
            {"case_name": "Shareholder Class Action v. NVDA", "nature_of_suit": "Securities Class Action", "court": "N.D.Cal."},
        ],
        prior_270d_case_count=1,
        recent_lobbying_usd=3_500_000.0,
        prior_lobbying_usd=1_200_000.0,
        recent_awards_usd=100_000.0,
    )
    assert crisis["escalation_regime"] == "acute_regulatory_crisis"
    assert crisis["enforcement_cases"] == 2
    assert crisis["class_action_cases"] >= 1
    assert crisis["defensive_lobbying_spike"] is True
    assert crisis["governance_risk_score"] >= 80.0
    assert len(crisis["red_flags"]) >= 3

    calm = ci.compute_governance_litigation_velocity("AAPL", recent_90d_cases=[], prior_270d_case_count=0)
    assert calm["escalation_regime"] == "normal"
    assert calm["governance_risk_score"] == 0.0
