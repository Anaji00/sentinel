"""Round-6 Production-Mimic Anti-Palantir & Alpha Chaos Suite:
  1. Factor P&L Attribution (exact decomposition identity + zero-variance/NaN/Inf chaos)
  2. Dark-Pool Accumulation/Distribution Divergence (stealth accumulation vs distribution + NaN)
  3. Pre-Registered Shadow Signal Standing Bar (rejects first-half-only luck & <20 sessions)
  4. Anti-Palantir Citizen-to-Market Bridge (Watchlight CCOPS + civil-rights dockets -> public vendor risk)
"""
from __future__ import annotations

import math

import pytest

from shared.utils import civic_intel as ci, stock_signals as ss
from services.api_gateway.routes.civic import router as civic_router


def test_factor_pnl_attribution_identity_and_degenerate_series():
    spy = [0.01, -0.005, 0.008, -0.012, 0.004, 0.006, -0.003, 0.009, -0.002, 0.005]
    book = [0.6 * s + 0.002 for s in spy]  # beta ~ 0.6 + +20 bps/day alpha
    attr = ss.compute_factor_pnl_attribution(book, spy, avg_short_borrow_bps_ann=150.0)
    assert attr["sessions"] == 10
    assert attr["market_beta"] == pytest.approx(0.6, abs=0.05)
    # Exact additive identity within rounding tolerance
    reconstructed = (
        attr["market_contrib_pct"]
        + attr["momentum_contrib_pct"]
        + attr["size_contrib_pct"]
        + attr["borrow_carry_pct"]
        + attr["idiosyncratic_alpha_pct"]
    )
    assert reconstructed == pytest.approx(attr["total_return_pct"], abs=0.05)

    # Zero-variance SPY, NaN/Inf, empty inputs must never divide-by-zero
    deg = ss.compute_factor_pnl_attribution([0.01, float("nan"), 0.02, 0.03], [0.0, 0.0, 0.0, 0.0])
    assert all(math.isfinite(v) for k, v in deg.items() if isinstance(v, float))
    assert ss.compute_factor_pnl_attribution([], [])["sessions"] == 0


def test_dark_pool_stealth_accumulation_and_distribution_chaos():
    acc = ss.compute_dark_pool_divergence(
        "NVDA",
        block_prints=[
            {"side": "buy", "notional_usd": 8_000_000},
            {"side": "buy", "notional_usd": 4_000_000},
            {"side": "sell", "notional_usd": 2_000_000},
            {"side": "buy", "notional_usd": float("nan")},
        ],
        price_return_20d_pct=-1.5,
    )
    assert acc["regime"] == "stealth_accumulation"
    assert acc["net_buy_ratio"] > 0.5

    dist = ss.compute_dark_pool_divergence(
        "MEME",
        block_prints=[{"side": "sell", "notional_usd": 10_000_000}, {"side": "buy", "notional_usd": 1_000_000}],
        price_return_20d_pct=1.8,
    )
    assert dist["regime"] == "stealth_distribution"
    assert ss.compute_dark_pool_divergence("EMPTY", block_prints=[None, {}])["regime"] == "neutral"


def test_shadow_signal_trial_enforces_strict_standing_bar():
    # 1. First-half-only luck (+150 bps in H1, -15 bps in H2) -> MUST FAIL both-halves gate!
    h1_only = [150.0] * 15 + [-15.0] * 15
    res_h1 = ss.evaluate_shadow_signal_trial("lucky_signal", h1_only)
    assert res_h1["passes_standing_bar"] is False
    assert res_h1["reason"] == "failed_both_halves"

    # 2. Too few sessions (10 < 20) -> MUST FAIL
    res_short = ss.evaluate_shadow_signal_trial("too_short", [100.0] * 10)
    assert res_short["passes_standing_bar"] is False
    assert res_short["reason"] == "insufficient_sessions"

    # 3. Persistent net-positive edge across 30 sessions (mean +85 bps gross = +65 bps net of 20 bps) -> PASSES
    persistent = [80.0 + (i % 5) * 5.0 for i in range(30)]
    res_pass = ss.evaluate_shadow_signal_trial("persistent_signal", persistent)
    assert res_pass["passes_standing_bar"] is True
    assert res_pass["t_newey_west"] >= 2.5
    assert res_pass["first_half_mean_bps"] > 0 and res_pass["second_half_mean_bps"] > 0

    # 4. NaN / empty / constant-zero chaos
    assert ss.evaluate_shadow_signal_trial("nan_sig", [float("nan")] * 25)["passes_standing_bar"] is False
    assert ss.evaluate_shadow_signal_trial("zero_sig", [20.0] * 25)["passes_standing_bar"] is False


def test_anti_palantir_citizen_vendor_bridge_and_route():
    headwind = ci.compute_surveillance_vendor_alpha_bridge(
        "SSTI",
        "ShotSpotter",
        agency_count=120,
        ccops_covered_agencies=8,
        federal_contracts_usd=15_000_000,
        lobbying_usd=450_000,
        civil_rights_dockets=3,
        device_retention_rate=0.75,
    )
    assert headwind["posture"] == "high_oversight_headwind"
    assert headwind["civic_backlash_risk"] >= 50.0
    # Strict anti-surveillance boundary: zero personal/individual keys
    for forbidden in ("plate", "person", "face", "home_address", "individual"):
        assert forbidden not in headwind

    expanding = ci.compute_surveillance_vendor_alpha_bridge(
        "AXON",
        "Axon",
        agency_count=400,
        ccops_covered_agencies=4,
        federal_contracts_usd=80_000_000,
        lobbying_usd=1_200_000,
        civil_rights_dockets=0,
    )
    assert expanding["posture"] == "expanding_with_scrutiny"
    assert "/api/v1/civic/vendor-bridge/{ticker}" in {r.path for r in civic_router.routes}
