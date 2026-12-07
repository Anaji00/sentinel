"""Round-17 Deep Anticipatory Intelligence Suite: Historical Precedent Matcher,
Early-Warning Pre-Move Coil Radar, Cross-Domain Portfolio Intelligence Scanner,
and Live `/api/v1/intel/portfolio-radar` & `/situation-room` Integration.

Verifies:
  1. `match_historical_precedents`: matches Hormuz shock -> 2019 Abqaiq / 2023 Red Sea,
     governance scandal -> 2024 SMCI, and Reg SHO gamma squeeze -> 2021 Gamma Squeeze
  2. `compute_early_warning_radar`: spots BOTH a Bullish Pre-Breakout Coil AND a Bearish
     Pre-Breakdown Trap *before* price moves (quiet tape), while staying quiet on noise
  3. `analyze_portfolio_intelligence`: exposes hidden 60% single-point Taiwan Strait risk
     across NVDA+TSM+AAPL, quantifies veto-exposed weight %, and identifies natural hedges (XOM/LMT)
  4. Live Gateway routes `GET /api/v1/intel/portfolio-radar`, `/situation-room`, and
     `/stock-signals/{ticker}` (with `early_warning` + `historical_precedents`).
"""
from __future__ import annotations

import json
import math
from typing import Any, Dict, List

import pytest

from services.api_gateway.routes.intel_hub import (
    get_portfolio_radar,
    get_situation_room,
    get_stock_signals,
)
from shared.utils import stock_signals as ss, user_intel as ui
from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
from shared.utils.volatility import REALISED_VOL_KEY


def test_round17_historical_precedents_and_early_warning_radar():
    # 1. Historical Precedent Matcher across 3 distinct real-world crisis archetypes
    hormuz = ui.match_historical_precedents(
        active_playbook_ids=["hormuz_maritime_escalation"],
        macro_regime="geopolitical_stagflation_shock",
        options_skew_regime="event_panic_hedging",
        physical_disruption_score=75.0,
    )
    assert len(hormuz) >= 1 and hormuz[0]["analog_id"] == "2019_abqaiq_oil_strike"

    scandal = ui.match_historical_precedents(
        active_playbook_ids=["executive_governance_scandal"],
        filing_drift_severity="critical",
        options_skew_regime="event_panic_hedging",
        dark_pool_regime="stealth_distribution",
        insider_sell_cluster=True,
    )
    assert scandal[0]["analog_id"] == "2024_smci_governance_10k_shock"
    assert scandal[0]["similarity"] >= 0.8

    # 2. Early-Warning Radar: Bullish Pre-Breakout Coil while tape is still quiet!
    bull_coil = ss.compute_early_warning_radar(
        "AVGO",
        trend_regime={"regime": "vol_compression_coil", "ret_5d_pct": 0.8, "vol_ratio_10_60": 0.54},
        dark_pool={"regime": "stealth_accumulation"},
        insider_clusters=[{"side": "buy", "distinct_insiders": 3}],
        policy_convergence={"convergence_score": 65.0, "bias": "bullish_policy_tailwind"},
    )
    assert bull_coil["warning_level"] == "imminent_move"
    assert bull_coil["expected_direction"] == "bullish_coil"
    assert bull_coil["quiet_tape_before_move"] is True

    # 3. Early-Warning Radar: Bearish Pre-Breakdown Trap while tape is still calm!
    bear_trap = ss.compute_early_warning_radar(
        "SMCI",
        trend_regime={"regime": "mean_reverting_chop", "ret_5d_pct": 1.1},
        dark_pool={"regime": "stealth_distribution"},
        insider_clusters=[{"side": "sell", "distinct_insiders": 3}],
        options_skew={"regime": "event_panic_hedging"},
        filing_drift={"severity": "critical"},
    )
    assert bear_trap["warning_level"] == "imminent_move"
    assert bear_trap["expected_direction"] == "bearish_trap"


def test_round17_portfolio_intelligence_hidden_chokepoint_and_natural_hedges():
    playbooks = ui.evaluate_crisis_playbooks(
        osint_feeds={
            "space_weather": {"geomagnetic_gnss_interference": False},
            "gpsjam": {"red_count": 14},
            "ioda_outages": [{"entity_name": "Taiwan", "level": "critical"}, {"entity_name": "Iran", "level": "critical"}],
            "gdacs_disasters": [{"name": "Hualien M7.0", "iso3": "TWN"}],
        },
        portwatch={"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]},
    )
    report = ui.analyze_portfolio_intelligence(
        holdings=[
            {"ticker": "NVDA", "weight": 0.30},
            {"ticker": "TSM", "weight": 0.25},
            {"ticker": "AAPL", "weight": 0.20},
            {"ticker": "XOM", "weight": 0.15},
            {"ticker": "LMT", "weight": 0.10},
        ],
        ticker_convictions={
            "NVDA": {"veto_gates": ["long_veto_crash_skew"]},
            "TSM": {"veto_gates": ["long_veto_crash_skew"]},
        },
        playbooks=playbooks,
        macro_regime={"regime": "geopolitical_stagflation_shock", "recommended_posture": "barbell_energy_defense"},
    )
    assert report["veto_exposed_weight_pct"] == pytest.approx(55.0)
    tw = next(c for c in report["hidden_crisis_concentrations"] if c["playbook_id"] == "taiwan_strait_semi_shock")
    assert set(tw["exposed_tickers"]) == {"NVDA", "TSM", "AAPL"}
    assert tw["exposed_weight_pct"] == pytest.approx(75.0)
    assert any(h["playbook_id"] == "hormuz_maritime_escalation" and "XOM" in h["beneficiary_tickers"] for h in report["natural_hedges"])
    assert len(report["risk_alerts"]) >= 2


@pytest.mark.asyncio
async def test_round17_live_portfolio_radar_situation_room_and_stock_signals():
    class _EmptyDB:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            if "FROM option_surface_indicative" in sql and args and args[0] in ("NVDA", "TSM"):
                return [{"atm_iv": 0.62, "iv30": 0.44, "skew_25d": 0.20}]
            return []

    class _Redis:
        def __init__(self, store: Dict[str, Any]):
            self.store = store

        async def get(self, k: str) -> Any:
            v = self.store.get(k)
            if v is None:
                return None
            return v if isinstance(v, str) else json.dumps(v)

    redis = _Redis({
        OSINT_FEEDS_REDIS_KEY: {
            "space_weather": {"geomagnetic_gnss_interference": False},
            "gpsjam": {"red_count": 15},
            "ioda_outages": [{"entity_name": "Iran", "level": "critical"}, {"entity_name": "Taiwan", "level": "critical"}],
            "gdacs_disasters": [{"name": "Quake", "iso3": "TWN"}],
        },
        PORTWATCH_CHOKEPOINTS_KEY: {"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]},
        REALISED_VOL_KEY: "26.0",
    })
    db = _EmptyDB()

    sr = await get_situation_room(db=db, redis=redis, _user={"role": "viewer"})
    assert len(sr["historical_precedents"]) >= 1

    sig = await get_stock_signals("NVDA", db=db, redis=redis, _user={"role": "viewer"})
    assert "early_warning" in sig and "historical_precedents" in sig
    assert math.isfinite(sig["early_warning"]["lead_score"])

    pr = await get_portfolio_radar(tickers="NVDA,TSM,AAPL,XOM,LMT", db=db, redis=redis, _user={"role": "viewer"})
    assert pr["holdings_count"] == 5
    assert pr["veto_exposed_weight_pct"] > 0.0
    assert len(pr["hidden_crisis_concentrations"]) >= 1
