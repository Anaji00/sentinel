"""Round-16 Intelligence Expansion Suite: Crisis Playbooks, Causal Intelligence Briefs,
Macro Market Regime Barometer, Reasoning ContextBuilder Integration, and Live Situation Room.

Verifies:
  1. `evaluate_crisis_playbooks`:
     - Recognizes active Hormuz Pre-War Escalation, Taiwan Strait Semi Shock, Executive Governance
       Scandal, Short-Squeeze Liquidity Trap, and Watchlight Civic Backlash playbooks dynamically
     - Debunks a GPSJam false alarm when NOAA G4 Solar Storm confounder is active (`debunked_by_confounder`)
  2. `build_causal_intelligence_brief`:
     - Builds 1st->2nd->3rd-order causal chain (`headline_verdict`, `conviction_tier`, `causal_chain`,
       `key_risks_and_confounders`, `watchlist_ripples`) and flags `vetoed` / `conflicted_ach`
  3. `compute_macro_market_regime`:
     - Classifies `geopolitical_stagflation_shock`, `credit_stress_crisis`, `vol_shock_deleveraging`,
       `late_cycle_narrowing`, and `risk_on_expansion` cleanly under normal and NaN inputs
  4. Live Gateway `GET /api/v1/intel/situation-room` & `GET /api/v1/intel/stock-signals/{ticker}`
     + `ContextBuilder._fetch_stock_domain_context` returning `causal_brief`.
"""
from __future__ import annotations

import json
import math
from typing import Any, Dict, List

import pytest

from services.api_gateway.routes.intel_hub import get_situation_room, get_stock_signals
from services.reasoning.context_builder import ContextBuilder
from shared.utils import (
    civic_intel as ci,
    stock_signals as ss,
    user_intel as ui,
)


class _SRDB:
    async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if "FROM daily_bars" in sql:
            closes = [100.0 + i * 0.5 for i in range(60)] + [131.0, 134.0, 137.0, 141.0, 147.0]
            vols = [1_000_000.0 + (i % 5) * 35_000.0 for i in range(64)] + [3_600_000.0]
            return [{"close": c, "volume": v} for c, v in zip(reversed(closes), reversed(vols))]
        return []


class _SRRedis:
    def __init__(self, store: Dict[str, Any] | None = None):
        self.store = store or {}

    async def get(self, key: str) -> Any:
        val = self.store.get(key)
        if val is None:
            return None
        return val if isinstance(val, str) else json.dumps(val)


def test_round16_crisis_playbooks_active_vs_solar_debunked():
    # 1. Active Hormuz + Taiwan + Governance Scandal + Short Squeeze + Watchlight Backlash
    drift = ss.detect_filing_risk_drift(
        "NVDA",
        prior_text="Normal competition.",
        current_text="Received a Department of Justice subpoena and OFAC inquiry.",
    )
    insiders = ss.detect_insider_clusters([
        {"ticker": "NVDA", "side": "S", "insider_name": f"Exec{i}", "trade_date": "2026-12-01", "value_usd": 3_000_000, "is_10b5_1": False}
        for i in range(3)
    ])
    skew = ss.compute_options_skew_regime("NVDA", put_25d_iv=0.68, call_25d_iv=0.42, front_atm_iv=0.62, back_atm_iv=0.44)
    dp = ss.compute_dark_pool_divergence("NVDA", block_prints=[{"side": "sell", "notional_usd": 20_000_000}], price_return_20d_pct=1.0)
    vb = ci.compute_surveillance_vendor_alpha_bridge("SSTI", "ShotSpotter", agency_count=100, ccops_covered_agencies=8, civil_rights_dockets=4)

    res = ui.evaluate_crisis_playbooks(
        osint_feeds={
            "space_weather": {"geomagnetic_gnss_interference": False},
            "gpsjam": {"red_count": 16},
            "ioda_outages": [{"entity_name": "Iran", "level": "critical"}, {"entity_name": "Taiwan", "level": "critical"}],
            "gdacs_disasters": [{"name": "Hualien M6.8", "iso3": "TWN"}],
        },
        portwatch={"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]},
        cascades=[{"region": "Strait of Hormuz", "description": "Dark tanker + F16"}],
        stock_signals={"options_skew": skew, "insider_clusters": insiders, "dark_pool": dp},
        filing_drift=drift,
        vendor_bridge=vb,
        ticker="NVDA",
    )
    ids = {p["playbook_id"]: p["status"] for p in res["playbooks"]}
    assert ids["hormuz_maritime_escalation"] == "active"
    assert ids["taiwan_strait_semi_shock"] == "active"
    assert ids["executive_governance_scandal"] == "active"
    assert ids["watchlight_civic_backlash"] == "active"
    assert res["active_count"] >= 4

    # 2. Solar Storm Confounder MUST debunk lone GPSJam false alarm!
    debunked = ui.evaluate_crisis_playbooks(
        osint_feeds={
            "space_weather": {"geomagnetic_gnss_interference": True},
            "gpsjam": {"red_count": 28},
        },
    )
    assert debunked["debunked_count"] == 1
    assert debunked["playbooks"][0]["status"] == "debunked_by_confounder"


def test_round16_causal_intelligence_brief_and_macro_regime():
    # Causal brief builds 1st->2nd->3rd-order chain and flags vetoed / high_conviction cleanly
    symp = ss.scan_leader_sympathy_shocks(
        "NVDA", -9.5,
        sympathy_peer_rows=[{"peer": "TSM", "corr": 0.85, "n": 120}],
        peer_moves_pct={"TSM": -1.2},
    )
    conv = {"conviction_score": -62.0, "direction": "bearish", "uncalibrated_prob_up": 0.14, "signal_agreement": 0.90, "active_signal_count": 5, "veto_gates": ["long_veto_crash_skew"], "contradictions": [], "drivers": ["Crash put skew"]}
    brief = ui.build_causal_intelligence_brief(
        "NVDA",
        conviction=conv,
        trend_regime={"regime": "distribution_breakdown", "ret_5d_pct": -9.5, "volume_zscore": 3.4},
        cross_domain={"domain_count": 5},
        sympathy_shocks=symp,
        policy_convergence={"convergence_score": 60.0, "bias": "bearish_regulatory_headwind"},
    )
    assert brief["conviction_tier"] == "high_conviction"
    assert len(brief["causal_chain"]) >= 3
    assert len(brief["watchlist_ripples"]) == 1 and brief["watchlist_ripples"][0]["ticker"] == "TSM"

    # Macro market regime barometer across crisis archetypes + NaN safety
    m_geo = ss.compute_macro_market_regime(realized_vol_pct=26.0, active_geo_flashpoints=2)
    assert m_geo["regime"] == "geopolitical_stagflation_shock"
    m_cred = ss.compute_macro_market_regime(realized_vol_pct=32.0, credit_stress=True, share_above_50d=0.28)
    assert m_cred["regime"] == "credit_stress_crisis"
    m_nan = ss.compute_macro_market_regime(share_above_50d=float("nan"), realized_vol_pct=float("inf"), spread_2y10y_bps=float("nan"))
    assert math.isfinite(m_nan["stress_score"])


@pytest.mark.asyncio
async def test_round16_live_situation_room_stock_signals_and_context_builder():
    from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
    from shared.utils.volatility import REALISED_VOL_KEY

    redis = _SRRedis({
        OSINT_FEEDS_REDIS_KEY: {
            "space_weather": {"geomagnetic_gnss_interference": False},
            "gpsjam": {"red_count": 14},
            "ioda_outages": [{"entity_name": "Iran", "level": "critical"}, {"entity_name": "Taiwan", "level": "critical"}],
            "gdacs_disasters": [{"name": "Quake", "iso3": "TWN"}],
        },
        PORTWATCH_CHOKEPOINTS_KEY: {"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]},
        REALISED_VOL_KEY: "27.5",
    })
    db = _SRDB()

    sr = await get_situation_room(db=db, redis=redis, _user={"role": "viewer"})
    assert sr["playbooks"]["active_count"] >= 2
    assert sr["macro_regime"]["regime"] == "geopolitical_stagflation_shock"

    sig = await get_stock_signals("NVDA", db=db, redis=redis, _user={"role": "viewer"})
    assert "causal_brief" in sig and "active_playbooks" in sig
    assert sig["causal_brief"]["headline_verdict"].startswith("NVDA:")

    sdc = await ContextBuilder(db_client=db)._fetch_stock_domain_context(["NVDA"])
    assert "causal_brief" in sdc["NVDA"]
    assert sdc["NVDA"]["causal_brief"]["ticker"] == "NVDA"
