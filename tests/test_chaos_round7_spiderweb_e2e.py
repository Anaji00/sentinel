"""Round-7 Cross-Domain Synthesis Production-Mimic Chaos Suite.

Verifies that Sentinel dynamically synthesizes ALL domains on the fly into coherent,
contradiction-aware, rich intelligence context (`nodes`, `edges`, `convergences`,
`contradictions`) inside `shared.utils.user_intel` and `/api/v1/intel/stock-signals/{ticker}`
while staying 100% crash-proof under corrupted/NaN inputs:
  1. Crisis #1: Hormuz Dual-Shock (`XOM`) across 6+ domains (Maritime/SAR/PortWatch +
     EW/GPSJam + Quiet Sun + IODA + Split OFAC 50% + Options Panic Skew + Kalshi IV Divergence + Dark Pool)
  2. Crisis #2: Solar Storm Confounder + Anti-Palantir Watchlight Backlash (`SSTI`)
     (G4 Solar Storm prevents false EW escalation; Watchlight CCOPS + civil-rights dockets + Lobbying ROI)
  3. Crisis #3: Corrupted / NaN / Inf / Empty Chaos + `/api/v1/intel/stock-signals/{ticker}` route
"""
from __future__ import annotations

import math

import pytest

from shared.utils import (
    civic_intel as ci,
    corporate_dossier as cd,
    stock_signals as ss,
    user_intel as ui,
)
from services.api_gateway.routes.intel_hub import router as intel_hub_router


def test_spiderweb_crisis_1_hormuz_dual_shock_six_domains_coherent():
    corp = cd.compute_corporate_pressure(
        "XOM",
        dockets=[{"docket_id": 1, "is_enforcement": True, "materiality_score": 0.85}],
        subsidiaries=[{"subsidiary_name": "Hormuz JV Tanker", "ownership_pct": 55.0, "sanction_tier": "control_50pct"}],
    )
    skew = ss.compute_options_skew_regime("XOM", put_25d_iv=0.52, call_25d_iv=0.38, front_atm_iv=0.49, back_atm_iv=0.39)
    dp = ss.compute_dark_pool_divergence(
        "XOM",
        block_prints=[{"side": "buy", "notional_usd": 9_000_000}, {"side": "sell", "notional_usd": 1_500_000}],
        price_return_20d_pct=-1.0,
    )
    phys = ui.compute_physical_disruption_beta(
        "XOM",
        assets=[{"asset_id": "term:hormuz", "iso3": "IRN"}],
        portwatch={"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]},
        gdacs_disasters=[{"name": "Hormuz Seismic", "iso3": "IRN"}],
        ioda_outages=[{"entity_name": "Iran", "level": "critical"}],
        sar_dark_candidates=3,
    )
    divs = ui.compute_prediction_iv_divergence(
        kalshi_markets=[{"indicator": "wti_crude_90", "prob": 0.50}],
        option_surfaces=[{"ticker": "XLE", "atm_iv": 0.14}],
    )
    osint_feeds = {
        "space_weather": {"geomagnetic_gnss_interference": False},
        "gpsjam": {"red_count": 14, "yellow_count": 22},
    }

    web = ui.synthesize_cross_domain_context(
        "XOM",
        corporate_profile=corp,
        stock_signals={"options_skew": skew, "dark_pool": dp},
        osint_feeds=osint_feeds,
        physical_beta=phys,
        iv_divergences=divs,
        agent_consensus_prob=0.78,
    )
    assert web["domain_count"] >= 6
    assert web["richness_score"] >= 80.0
    assert len(web["nodes"]) >= 8 and len(web["edges"]) >= 7
    # Coherent convergences detected (physical disruption + panic skew; legal sanctions + disruption)
    assert len(web["convergences"]) >= 2
    # Contradictions detected (bullish dark-pool vs legal sanctions; bullish agent vs panic options skew)
    assert len(web["contradictions"]) >= 2


def test_spiderweb_crisis_2_solar_confounder_and_anti_palantir_backlash():
    vb = ci.compute_surveillance_vendor_alpha_bridge(
        "SSTI",
        "ShotSpotter",
        agency_count=120,
        ccops_covered_agencies=9,
        federal_contracts_usd=18_000_000,
        lobbying_usd=300_000,
        civil_rights_dockets=4,
        device_retention_rate=0.70,
    )
    roi = ui.compute_lobbying_contract_roi(
        "SSTI",
        lobbying_shocks=[{"current_spend_usd": 300_000}],
        contracts=[{"award_usd": 18_000_000}],
        fedreg_rules=[{"is_material": True}],
    )
    assert roi["contract_per_lobby_dollar"] == pytest.approx(60.0)

    corp = cd.compute_corporate_pressure(
        "SSTI",
        dockets=[{"docket_id": 2, "is_enforcement": True, "materiality_score": 0.7}],
        sec_enforcements=[{"doc_id": "lr-2"}],
    )
    # G4 Solar Storm ACTIVE alongside GPSJam red -> MUST flag solar confounder contradiction!
    osint_feeds = {
        "space_weather": {"geomagnetic_gnss_interference": True},
        "gpsjam": {"red_count": 25},
    }
    web = ui.synthesize_cross_domain_context(
        "SSTI",
        corporate_profile=corp,
        vendor_bridge=vb,
        lobby_roi=roi,
        osint_feeds=osint_feeds,
    )
    assert any("solar confounder" in c.lower() for c in web["contradictions"])
    assert any("watchlight" in c.lower() for c in web["convergences"])
    assert "civic_watchlight" in web["connected_domains"]


def test_spiderweb_crisis_3_corrupted_nan_empty_chaos_and_route():
    # Throw total garbage, None, NaN, Inf into every cross-domain builder
    roi_bad = ui.compute_lobbying_contract_roi("BAD", lobbying_shocks=[None, {"current_spend_usd": float("nan")}], contracts=[{"award_usd": float("inf")}])
    assert math.isfinite(roi_bad["lobbying_usd"]) and math.isfinite(roi_bad["federal_contracts_usd"])

    pb_bad = ui.compute_physical_disruption_beta("BAD", assets=[None], portwatch="invalid", gdacs_disasters=[None], ioda_outages=[None], sar_dark_candidates=-5)
    assert 0.0 <= pb_bad["disruption_score"] <= 100.0

    web_bad = ui.synthesize_cross_domain_context(
        "BAD",
        corporate_profile={"pressure_score": float("nan"), "sanctions": None},
        stock_signals={"squeeze": {"squeeze_score": float("inf")}, "options_skew": None},
        osint_feeds={"space_weather": None, "gpsjam": {"red_count": "bad"}},
        vendor_bridge={"civic_backlash_risk": float("nan")},
        lobby_roi=roi_bad,
        physical_beta=pb_bad,
        iv_divergences=[None, {}],
        agent_consensus_prob=float("nan"),
    )
    assert math.isfinite(web_bad["richness_score"]) and 0.0 <= web_bad["richness_score"] <= 100.0
    assert "/api/v1/intel/stock-signals/{ticker}" in {r.path for r in intel_hub_router.routes}
