"""Round-10 Mass-Wave All-Domain Intertwinement & Untouched-Modules Chaos Suite.

Covers ALL non-cyber domains and previously untouched modules across all 5 layers:
  1. Collection Layer: TradFi (`alpaca_stream`, `commodities`, `earnings_estimates`, `CORE_MACRO_SYMBOLS`),
     Macro (`fred_releases`, `economic_calendar`), Filings (`beneficial`), Crypto (`liquidations`)
  2. Enrichment Layer: `maritime`, `news` (`resolve_news_entity_type`), `anomaly_scorer`
  3. Correlation Layer: `peer_graph`, `cascade`, `soft_correlator`, `theme_watch`
  4. Reasoning & Quant Layer: `quant_calc.periods_per_year("1mth")`, `pattern_library`, `calibration_harness`
  5. Agentic Swarm & Calibration: `consensus_engine` (`SubjectiveOpinion` + ACH preservation),
     `edge_validator`, `confidence_calibration`, `sympathy`, `adversarial_wargamer`
  6. Full All-Domain Intertwinement Mega-Crisis weaving 9+ non-cyber domains together dynamically.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import importlib.util
import math
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from services.agents.adversarial_wargamer import WargameSimulationOutput, _is_worth_simulating
from services.agents.base import AgentBulletin
from services.agents.consensus_engine import SubjectiveOpinion
from services.agents.edge_validator import _evidence, spaced_trials
from services.correlation import cascade, peer_graph, theme_watch
from services.correlation.soft_correlator import ConformalSimilarityCalibrator
from services.enrichment.enrichers.news import resolve_news_entity_type
from services.reasoning.calibration_harness import DynamicBayesianCalibrator
from services.reasoning.pattern_library import PatternLibrary
from shared.models.events import AnomalyBreakdown, Entity, EventType, NormalizedEvent
from shared.utils import (
    beneficial,
    civic_intel as ci,
    confidence_calibration as cc,
    corporate_dossier as cd,
    liquidations,
    quant_calc as qc,
    stock_signals as ss,
    sympathy,
    user_intel as ui,
)


def _load_mod(rel_path: str, name: str) -> Any:
    import sys
    spec = importlib.util.spec_from_file_location(name, str(Path(rel_path).resolve()))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_round10_layer1_collection_hardening_all_non_cyber_collectors():
    # 1. TradFi alpaca_stream.bar_row rejects NaN/Inf/o<=0
    alpaca_stream = _load_mod("services/collector-tradfi/alpaca_stream.py", "r10_alpaca_stream")
    assert alpaca_stream.bar_row({"T": "b", "S": "AAPL", "t": "2026-12-06T15:00:00Z", "o": 0.0, "h": 105.0, "l": 99.0, "c": 102.0, "v": 10}) is None
    assert alpaca_stream.bar_row({"T": "b", "S": "AAPL", "t": "2026-12-06T15:00:00Z", "o": 100.0, "h": float("nan"), "l": 99.0, "c": 102.0, "v": 10}) is None
    assert alpaca_stream.bar_row({"T": "b", "S": "AAPL", "t": "2026-12-06T15:00:00Z", "o": 100.0, "h": 105.0, "l": 99.0, "c": float("inf"), "v": 10}) is None

    # 2. TradFi commodities.yahoo_rows rejects Inf & handles meta=None
    commodities = _load_mod("services/collector-tradfi/commodities.py", "r10_commodities")
    rows = commodities.yahoo_rows("CL=F", {
        "chart": {"result": [{"meta": None, "timestamp": [1700000000, 1700086400], "indicators": {"quote": [{"close": [float("inf"), 72.5]}]}}]}
    })
    assert len(rows) == 1 and rows[0][2] == pytest.approx(72.5)

    # 3. TradFi earnings_estimates._f rejects NaN/Inf
    ee = _load_mod("services/collector-tradfi/earnings_estimates.py", "r10_earnings_est")
    assert ee._f(float("nan")) is None and ee._f(float("inf")) is None and ee._f("2.45") == pytest.approx(2.45)

    # 4. TradFi stream_equities no longer drops CORE_MACRO_SYMBOLS (TLT, HYG, UUP, VIXY, IEF)
    tradfi_src = Path("services/collector-tradfi/main.py").read_text(encoding="utf-8")
    assert "ticker.upper() in CORE_MACRO_SYMBOLS" in tradfi_src

    # 5. Macro fred_releases (no ZeroDivisionError on mom, rejects NaN/Inf) & economic_calendar.compute_surprise
    fred = _load_mod("services/collector-macro/fred_releases.py", "r10_fred")
    rel = fred.release_from_observations(
        fred.FredSeries("CPI", "CPIAUCSL", "yoy"),
        [
            {"date": "2026-11-01", "value": "100"},
            {"date": "2026-10-01", "value": "0"},
            {"date": "2025-11-01", "value": "95"},
            {"date": "2026-09-01", "value": "NaN"},
        ],
    )
    assert rel is not None and math.isfinite(rel["actual"])

    econ = _load_mod("services/collector-macro/economic_calendar.py", "r10_econ")
    cal = econ.EconomicCalendarCollector.__new__(econ.EconomicCalendarCollector)
    s, sp, bias, anom = cal.compute_surprise("CPI", float("nan"), 3.0, 2.9)
    assert math.isfinite(s) and math.isfinite(sp) and math.isfinite(anom)

    # 6. Filings beneficial.parse_schedule(None) & _float("NaN") + Crypto liquidations.aggregate NaN/Inf
    assert beneficial.parse_schedule(None) is None
    assert beneficial._float("NaN") is None
    agg = liquidations.aggregate(
        [{"ts": 2000, "sz": "NaN", "bkPx": "100"}, {"ts": 2000, "sz": "10", "bkPx": "Inf"}],
        contract_value=1.0,
        after_ts=1000,
    )
    assert agg == {}


def test_round10_layer2_and_layer3_enrichment_and_correlation_hardening():
    # Enrichment: News entity resolution on punctuation-only & source=None
    assert resolve_news_entity_type("$", source=None) is not None
    assert resolve_news_entity_type("...", source=None) is not None

    # Correlation: peer_graph.pearson never returns fake (1.0, 0.0) on NaN
    assert peer_graph.pearson([float("nan")] * 25, [float(i) for i in range(25)]) is None
    assert peer_graph.simple_returns([100.0, float("inf"), 102.0]) == []

    # Correlation: cascade._cascade_confidence and _coverage_of reject NaN -> 1.0 trap
    assert cascade._cascade_confidence(float("nan"), True) == 0.05
    ev_nan = NormalizedEvent(
        event_id="e1", type=EventType.VESSEL_DARK, source="ais",
        occurred_at=datetime.now(timezone.utc), primary_entity=Entity(id="123"),
        anomaly_score=0.9, anomaly_breakdown=AnomalyBreakdown(coverage_fraction=float("nan")),
    )
    assert cascade._coverage_of(ev_nan) is None

    # Correlation: SoftCorrelator ConformalSimilarityCalibrator rejects NaN
    cal = ConformalSimilarityCalibrator(min_samples=3)
    for x in (0.5, 0.55, float("nan")):
        cal.observe_null_score(x)
    assert len(cal._null_scores) == 2 and cal.get_status()["calibrated"] is False

    # Correlation: theme_watch._as_date converts datetime -> date (no date - datetime TypeError)
    dt = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    d = theme_watch._as_date(dt)
    assert type(d) is date and d == date(2026, 12, 5)


@pytest.mark.asyncio
async def test_round10_layer4_and_layer5_reasoning_quant_and_swarm_hardening():
    # Quant: "1mth" monthly timeframe MUST return 12.0 (NOT 98280.0 — 8,190x bug fixed!)
    assert qc.periods_per_year("1mth", "equity") == 12.0
    assert qc.periods_per_year("1M", "equity") == 12.0

    # Reasoning: PatternLibrary._balance_outcomes handles created_at=None mixed with datetime
    balanced = PatternLibrary._balance_outcomes(
        [{"status": "confirmed", "created_at": None}, {"status": "denied", "created_at": datetime.now(timezone.utc)}],
        limit=5,
    )
    assert len(balanced) == 2

    # Reasoning: DynamicBayesianCalibrator handles None & Inf probabilities
    recal, conf, _note = DynamicBayesianCalibrator.recalibrate_hypotheses(
        [{"probability": None}, {"probability": float("inf")}, {"probability": 50.0}],
        {},
        {},
    )
    assert sum(h["probability"] for h in recal) == 100 and math.isfinite(conf)

    # Agentic Swarm: SubjectiveOpinion handles Inf weight, None/NaN base_rate, NaN averaging_fuse, None cumulative_fuse
    b = AgentBulletin(agent_name="a", bulletin_type="signal", conviction=1.0, expected_direction="up")
    op = SubjectiveOpinion.from_bulletin(b, weight=float("inf"), base_rate=None)
    assert math.isfinite(op.belief) and math.isfinite(op.disbelief) and math.isfinite(op.uncertainty)
    fused_avg = SubjectiveOpinion.averaging_fuse([
        SubjectiveOpinion(belief=0.5, disbelief=0.0, uncertainty=float("inf")),
        SubjectiveOpinion(belief=0.5, disbelief=0.0, uncertainty=0.5),
    ])
    assert math.isfinite(fused_avg.uncertainty)
    fused_cum = SubjectiveOpinion.cumulative_fuse([op, None])
    assert math.isfinite(fused_cum.projected_probability)

    # Edge Validator: NaN base_rate returns 0.0 (never promotes to 1.0); mixed naive/aware datetimes work
    assert _evidence(3, 10, float("nan")) == 0.0
    spaced = spaced_trials([datetime(2026, 1, 1), datetime(2026, 1, 3, tzinfo=timezone.utc)])
    assert len(spaced) == 2

    # Confidence Calibration: fit filters NaN/Inf cleanly (fits on valid rows, returns None if all NaN); calibrate handles None/NaN
    assert cc.fit([(float("nan"), 1), (0.5, 0)] * 20) is not None
    assert cc.fit([(float("nan"), 1)] * 20) is None
    cc._cached_model = None   # a model fitted by an earlier test file stays cached and maps 0.0 above zero
    cal_none = await cc.calibrate(None, None)
    cal_nan = await cc.calibrate(None, float("nan"))
    assert cal_none["confidence"] == 0.0 and cal_nan["confidence"] == 0.0

    # Sympathy: excess_returns ignores Inf prices; peer_lines skips None rows
    d0, d1, d2 = date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)
    ex = sympathy.excess_returns(
        {"A": [(d0, 10.0), (d1, float("inf")), (d2, 12.0)]},
        [(d0, 100.0), (d1, 101.0), (d2, 102.0)],
    )
    assert not any(math.isinf(v) for v in ex["A"].dropna())
    assert sympathy.peer_lines([{"peer": "MSFT", "corr": None, "n": 80}]) == []

    # Adversarial Wargamer: NaN confidence_score falls through to severity=5; negative cascade_failure_probability rejected
    assert _is_worth_simulating({"confidence_score": float("nan"), "severity": 5}) is True
    with pytest.raises(ValidationError):
        WargameSimulationOutput(
            moves=[{"persona": "Bear", "action": "Short", "rationale": "Risk", "disruption_potential_percent": 50}],
            primary_vulnerability_isolated="Supply",
            cascade_failure_probability=-20,
            predicted_next_target_entity_id="NVDA",
            remediation_recommendation="Hedge",
        )


def test_round10_all_domain_intertwinement_mega_crisis():
    """Weave 9 non-cyber domains dynamically on the fly for a global semiconductor + Hormuz shock."""
    # 1. TradFi Trend/Regime + Sympathy Lag (NVDA -> TSM, MU)
    closes = [100.0 + i * 0.5 for i in range(60)] + [131.0, 134.0, 137.0, 141.0, 147.0]
    vols = [1_000_000.0 + (i % 5) * 35_000.0 for i in range(64)] + [3_600_000.0]
    trend = ss.detect_stock_trend_and_regime("TSM", closes=closes, volumes=vols)
    sym_lag = ss.detect_sector_sympathy_lag("NVDA", 10.5, peers=[{"ticker": "TSM", "move_pct": 1.8, "beta_to_leader": 0.78, "corr": 0.84}])
    assert sym_lag["opportunities"][0]["signal"] == "sympathy_laggard_long"

    # 2. Corporate OSINT + OFAC 50% + Lobbying ROI + Watchlight Civic Bridge
    corp = cd.compute_corporate_pressure(
        "TSM",
        dockets=[{"docket_id": 1, "is_enforcement": True, "materiality_score": 0.75}],
        subsidiaries=[{"subsidiary_name": "Fab Logistics JV", "ownership_pct": 20.0, "sanction_tier": "linked"}],
    )
    roi = ui.compute_lobbying_contract_roi("TSM", lobbying_shocks=[{"current_spend_usd": 500_000}], contracts=[{"award_usd": 50_000_000}])
    vb = ci.compute_surveillance_vendor_alpha_bridge("PLTR", "Palantir", agency_count=80, ccops_covered_agencies=8, federal_contracts_usd=40_000_000, lobbying_usd=1_000_000, civil_rights_dockets=2)

    # 3. Physical OSINT (PortWatch + GDACS + IODA + SAR + GPSJam + Quiet Sun) + Prediction Market IV Divergence
    phys = ui.compute_physical_disruption_beta(
        "TSM",
        assets=[{"asset_id": "fab:hsinchu", "iso3": "TWN"}],
        portwatch={"chokepoints": [{"chokepoint": "Taiwan Strait", "direction": "drop"}]},
        gdacs_disasters=[{"name": "Hualien M6.8", "iso3": "TWN"}],
        ioda_outages=[{"entity_name": "Taiwan", "level": "critical"}],
        sar_dark_candidates=2,
    )
    iv_divs = ui.compute_prediction_iv_divergence(
        kalshi_markets=[{"indicator": "taiwan_blockade", "prob": 0.35}],
        option_surfaces=[{"ticker": "TSM", "atm_iv": 0.22}],
    )

    # 4. Dynamic Cross-Domain Context + Unified Stock Conviction + Swarm Subjective Logic
    skew = ss.compute_options_skew_regime("TSM", put_25d_iv=0.52, call_25d_iv=0.38, front_atm_iv=0.49, back_atm_iv=0.39)
    b1 = AgentBulletin(agent_name="stock_correlation", bulletin_type="thesis", ticker="TSM", summary="AI demand + sympathy", conviction=0.80, expected_direction="up")
    b2 = AgentBulletin(agent_name="geo_intel", bulletin_type="thesis", ticker="TSM", summary="Quake disruption", conviction=0.72, expected_direction="down")
    fused = SubjectiveOpinion.averaging_fuse([SubjectiveOpinion.from_bulletin(b1), SubjectiveOpinion.from_bulletin(b2)])

    cross = ui.synthesize_cross_domain_context(
        "TSM",
        corporate_profile=corp,
        stock_signals={"options_skew": skew},
        osint_feeds={"space_weather": {"geomagnetic_gnss_interference": False}, "gpsjam": {"red_count": 10}},
        vendor_bridge=vb,
        lobby_roi=roi,
        physical_beta=phys,
        iv_divergences=iv_divs,
        agent_consensus_prob=fused.projected_probability,
    )
    conv = ss.synthesize_stock_conviction(
        "TSM",
        trend=trend,
        options_skew=skew,
        corporate_profile=corp,
        physical_beta=phys,
        cross_domain=cross,
        consensus_prob=fused.projected_probability,
    )
    assert cross["domain_count"] >= 6
    assert cross["richness_score"] >= 80.0
    assert "long_veto_crash_skew" in conv["veto_gates"]
    assert conv["active_signal_count"] >= 3
    assert math.isfinite(conv["uncalibrated_prob_up"]) and 0.05 <= conv["uncalibrated_prob_up"] <= 0.95
