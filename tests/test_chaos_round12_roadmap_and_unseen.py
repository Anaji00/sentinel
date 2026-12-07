"""Round-12 All 7 Roadmap Recommendations + Still-Unseen Core Quant/Writers Chaos Suite.

Verifies:
  1. All 7 newly built Roadmap P0-P2 engines & routes:
     - P0 #1: `scan_leader_sympathy_shocks` (wired into `GET /api/v1/intel/stock-signals/{ticker}`)
     - P0 #2: `evaluate_signal_brier_calibration` (Brier, Brier Skill, ECE, per-signal breakdown)
     - P1 #3: `compute_options_gamma_pin_risk` (Max-Pain, positive/negative dealer gamma, OPEX pin risk)
     - P1 #4: `detect_filing_risk_drift` (10-Q/8-K Item 1A risk diff for DOJ/OFAC/going-concern)
     - P1 #5: `detect_policy_catalyst_convergence` (STOCK Act + FedReg + Lobbying ROI + Skew + Insiders)
     - P2 #6: `evaluate_veto_gate_shadow_lift` (shadow-book Sharpe/drawdown lift from risk vetoes)
     - P2 #7: `build_surveillance_vendor_watchlist` + `GET /api/v1/civic/vendor-watchlist`
  2. All newly hardened still-unseen modules:
     - `expected_returns` (`kelly_stock(NaN) == 0.0`, `calibrated(NaN) is None`)
     - `ic_monitor` (`grade(spy_start=NaN)` -> `ic=None`, `health` NaN-safe)
     - `track_record` (`grade(exit=NaN)` -> `hit=None`, `bucket_of(NaN) == "none (0)"`)
     - `model_portfolio` (`leg_return` NaN/None-safe, `summary` nav=0 no ZeroDivisionError)
     - `bayes` (`posterior_hit_rate(NaN)` & `strength=0`), `volatility` (`simple_returns(Inf)`, `threshold_for(NaN)`)
     - `dossier_engine.earnings_reaction` zero-close safe, `knowledge_graph_engine` `severity="inf"`, `db_writer` `trace_id=None`
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import math
from typing import Any, Dict, List

import pytest

from services.agents.dossier_engine import earnings_reaction
from services.agents.knowledge_graph_engine import IntelBriefBatch
from services.api_gateway.routes.civic import surveillance_vendor_watchlist
from services.api_gateway.routes.intel_hub import get_stock_signals
from services.enrichment.db_writer import DBWriter
from shared.models.events import Entity, EventType, NormalizedEvent
from shared.utils import (
    bayes,
    civic_intel as ci,
    expected_returns as er,
    ic_monitor as icm,
    model_portfolio as mp,
    stock_signals as ss,
    track_record as tr,
    volatility as vol,
)


@pytest.mark.asyncio
async def test_round12_all_7_roadmap_recommendations_e2e():
    # P0 #1: Leader Sympathy Shocks from sympathy_peers
    shocks = ss.scan_leader_sympathy_shocks(
        "NVDA",
        9.5,
        sympathy_peer_rows=[{"peer": "TSM", "corr": 0.85, "n": 120}, {"peer": "AMD", "corr": 0.88, "n": 120}],
        peer_moves_pct={"TSM": 1.2, "AMD": 11.5},
    )
    assert shocks["shock_triggered"] is True and shocks["actionable_count"] == 2
    by_t = {o["ticker"]: o["signal"] for o in shocks["opportunities"]}
    assert by_t["TSM"] == "sympathy_laggard_long"
    assert by_t["AMD"] == "sympathy_overextended_fade"

    # P0 #2: Swarm Conviction Brier & ECE Calibration Loop
    cal = ss.evaluate_signal_brier_calibration([
        {"prob_up": 0.82, "outcome_up": True, "active_signals": ["trend", "pead"]},
        {"prob_up": 0.78, "outcome_up": True, "active_signals": ["trend", "insiders"]},
        {"prob_up": 0.20, "outcome_up": False, "active_signals": ["options_skew"]},
        {"prob_up": 0.25, "outcome_up": False, "active_signals": ["options_skew", "corporate_sanction"]},
    ])
    assert cal["samples"] == 4 and cal["brier_skill"] > 0.75
    assert "trend" in cal["by_signal"] and cal["by_signal"]["trend"]["skill"] > 0.75

    # P1 #3: Options Gamma / Pin-Risk & Max-Pain Expiry Magnet
    gamma = ss.compute_options_gamma_pin_risk(
        "NVDA",
        spot=140.5,
        strikes=[
            {"strike": 135.0, "call_oi": 4_000, "put_oi": 1_000},
            {"strike": 140.0, "call_oi": 18_000, "put_oi": 6_000},
            {"strike": 145.0, "call_oi": 5_000, "put_oi": 1_500},
        ],
        dte_days=3,
    )
    assert gamma["max_pain_strike"] == 140.0
    assert gamma["gamma_regime"] == "positive_gamma_dampener"
    assert gamma["pin_risk"] == "high"

    # P1 #4: 8-K / 10-Q Filing Risk-Factor Semantic Drift
    drift = ss.detect_filing_risk_drift(
        "SMCI",
        prior_text="We face normal competitive risks in server manufacturing.",
        current_text="We received a Department of Justice subpoena and identified a material weakness in internal controls raising going concern doubts.",
    )
    assert drift["severity"] == "critical"
    assert {"going_concern", "material_weakness", "doj_investigation", "subpoena"} <= set(drift["newly_added_risks"])

    # P1 #5: Congressional & Regulatory Pre-Catalyst Convergence
    pol = ss.detect_policy_catalyst_convergence(
        "LMT",
        congress_trades=[{"side": "buy"}, {"side": "purchase"}],
        fedreg_rules=[{"is_material": True}],
        lobby_roi={"contract_per_lobby_dollar": 45.0},
        options_skew={"regime": "call_squeeze_chasing"},
    )
    assert pol["convergence_score"] >= 70.0 and pol["bias"] == "bullish_policy_tailwind"

    # P2 #6: Shadow-Book Veto-Gate Lift Evaluator
    lift = ss.evaluate_veto_gate_shadow_lift([
        {"side": "short", "return_bps": -450.0, "veto_gates": ["short_veto_squeeze"]},
        {"side": "long", "return_bps": -320.0, "veto_gates": ["long_veto_ofac_sanction"]},
        {"side": "long", "return_bps": 140.0, "veto_gates": []},
        {"side": "long", "return_bps": 110.0, "veto_gates": []},
    ])
    assert lift["vetoed_count"] == 2
    assert lift["mean_lift_bps"] > 200.0 and lift["drawdown_saved_bps"] > 0.0

    # P2 #7: Watchlight 8-Vendor Surveillance Watchlist route
    wl = await surveillance_vendor_watchlist(db=None, user={"role": "viewer"})
    assert wl["vendor_count"] == 8
    assert {"PLTR", "AXON", "MSI", "SSTI", "LDOS", "BAH", "CACI", "SAIC"} == {v["ticker"] for v in wl["vendors"]}

    # Verify live `get_stock_signals` exposes sympathy_shocks + policy_convergence
    class _EmptyDB:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            return []

    class _EmptyRedis:
        async def get(self, _k: str) -> Any:
            return None

    sig = await get_stock_signals("NVDA", db=_EmptyDB(), redis=_EmptyRedis(), _user={"role": "viewer"})
    assert "sympathy_shocks" in sig and "policy_convergence" in sig


def test_round12_still_unseen_quant_track_record_and_writers_hardening():
    # expected_returns: NaN must NEVER produce max Kelly 0.05 or +288 bps bull-tail forecast!
    assert er.kelly_stock(float("nan"), 0.2, 21) == 0.0
    assert er.kelly_stock(0.05, float("nan"), 21) == 0.0
    assert er.calibrated(float("nan"), "monthly") is None
    assert er.calibrated(0.01, "weekly", cal={}) is None

    # ic_monitor: spy_start=NaN must NOT produce fake 1.0 IC; health handles NaN without crashing
    pcts = {f"T{i}": i / 100.0 for i in range(60)}
    px0 = {f"T{i}": 10.0 for i in range(60)}
    px1 = {f"T{i}": 11.0 for i in range(60)}
    assert icm.grade(pcts, px0, px1, float("nan"), 100.0)["ic"] is None
    assert icm.health([0.05, 0.06, float("nan"), 0.04, 0.05], 0.05, 1)["status"] in ("ok", "weak", "warming_up")

    # track_record: NaN exit -> hit=None (not false miss 0.0); bucket_of(NaN) -> "none (0)"
    g = tr.grade(1, 100.0, float("nan"), 100.0, 100.0)
    assert g["hit"] is None and g["ret"] is None
    assert tr.bucket_of(float("nan")) == "none (0)"

    # model_portfolio: leg_return skips NaN/None; summary nav=0 never raises ZeroDivisionError
    ret, missing = mp.leg_return({"A"}, {"A"}, {"A": 100.0}, {"A": (100.0, float("nan"))})
    assert ret == 0.0 and missing == ["A"]
    summ = mp.summary([{"ret": 0.0, "spy_ret": 0.0, "nav": 0.0, "spy_nav": 1.0}])
    assert summ["sessions"] == 1

    # bayes & volatility
    assert math.isfinite(bayes.posterior_hit_rate(5, 10, prior_mean=float("nan")))
    assert bayes.posterior_hit_rate(0, 0, strength=0.0) == 0.5
    assert vol.simple_returns([100.0, float("inf"), 100.0]) == []
    assert vol.threshold_for(float("nan")) == vol.threshold_for(None)

    # dossier_engine, knowledge_graph_engine, db_writer
    assert earnings_reaction([date(2026, 1, d) for d in range(1, 7)], [0.0, 10.0, 11.0, 12.0, 13.0, 14.0], {}, "2026-01-01T21:00:00Z") == (None, None)
    batch = IntelBriefBatch.model_validate({
        "briefs": [
            {"ref": "H1", "headline": "Ok", "summary": "Ok", "primary_entity": "AAPL", "severity": "inf"},
        ]
    })
    assert len(batch.briefs) == 1 and batch.briefs[0].severity == 3

    ev = NormalizedEvent(
        event_id="11111111-1111-1111-1111-111111111111",
        type=EventType.HEADLINE,
        source="reuters",
        occurred_at=datetime.now(timezone.utc),
        primary_entity=Entity(id="NVDA"),
        trace_id="",
    )
    tup = DBWriter.__new__(DBWriter)._extract_tuple(ev)
    assert tup[-3] is None  # trace_id must stay NULL, never deterministic uuid5("None")
