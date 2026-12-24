"""Round-11 Unseen-Areas Chaos Suite (Alert Manager, Meta-Label, Prediction Scoring,
Streaming Detectors, Options Flow, Exposure Gate, Covered Calls, and API Gateway Routes).

Verifies every newly hardened bug from our 3-way unseen-areas audit:
  1. `meta_label.probability`: None features (recent IPOs < 127 bars) & NaN features (no p=1.0 trap)
  2. `prediction_scoring`: `consensus_weight_for(NaN, resolved=25) == 0.0` (never 1.0 max weight!) & `calibrated_conviction(NaN)`
  3. `alert_manager`: `format_scenario_slack` on Pydantic `ScenarioHypothesis`, `handle_intel_brief` on `brief=None` / `computed_severity=None`
  4. `streaming_detectors`: `KalmanResidualFilter` `heading=inf` & `_haversine_nm` out-of-range lat; `FirstStoryDetector(None, "")`
  5. `options_flow` & `exposure_gate`: `poll_capture_weight(1.0, 0.0)`, `intrinsic_share(NaN)`, `exposure_gate.build_table(None / Inf)`
  6. `quant_calc.generate_covered_call_recommendation`: `dte_days=0` (no ZeroDivisionError) & `z_score=NaN` / `current_price=Inf`
  7. Live API Gateway routes: `portfolio._measured_daily_volatility("nan")`, `alt_data._attention`/`_retail` with NULL/zero, `ownership._stakes` missing ticker
"""
from __future__ import annotations

import json
import math
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest

from services.agents.prediction_scoring import AgentScorecard, calibrated_conviction, consensus_weight_for
from services.alert_manager.formatters.webhook import format_scenario_slack
from services.alert_manager.main import AlertManager
from services.api_gateway.routes import alt_data as alt_route
from services.api_gateway.routes import ownership as own_route
from services.api_gateway.routes import portfolio as port_route
from shared.models.events import Scenario, ScenarioHypothesis
from shared.utils import exposure_gate as eg
from shared.utils import meta_label as ml
from shared.utils import options_flow as ofl
from shared.utils import quant_calc as qc
from shared.utils.streaming_detectors import FirstStoryDetector, KalmanResidualFilter


def test_round11_meta_label_and_prediction_scoring_hardening():
    model = {"coef": [0.5, -0.3], "intercept": 0.1}
    # Recent IPO with <127 bars returns None from live_features -> probability must return None (not TypeError)
    assert ml.probability(model, None) is None
    # NaN feature must return None (NOT max(-50, min(50, nan)) -> p=1.0!)
    assert ml.probability(model, [float("nan"), 0.5]) is None
    p_ok = ml.probability(model, [1.0, 0.2])
    assert p_ok is not None and 0.0 < p_ok < 1.0

    # NaN Brier score on resolved>=20 MUST return 0.0 (NOT min(1.0, nan) == 1.0 max swarm weight!)
    assert consensus_weight_for(float("nan"), resolved=25) == 0.0
    card = AgentScorecard(agent_name="test", predictions_made=25, predictions_correct=15, brier_score=0.20)
    cc = calibrated_conviction(float("nan"), card)
    assert math.isfinite(cc) and 0.0 <= cc <= 1.0


@pytest.mark.asyncio
async def test_round11_alert_manager_formatters_and_null_brief_hardening():
    scen = Scenario(
        correlation_id="c1",
        headline="Hormuz Oil Shock",
        significance="Major chokepoint drop",
        hypotheses=[
            ScenarioHypothesis(
                label="Supply Crunch",
                probability=65,
                mechanism="Tanker rerouting raises freight rates",
                beneficiaries=[],
                watch_signals=[],
                deny_signals=[],
                time_horizon="1w",
            )
        ],
        recommended_monitoring=[],
        confidence_overall=72,
        confidence_rationale="Multi-domain",
    )
    slack = format_scenario_slack(scen)
    # The percentage names whose it is since 24 Dec 2026 (shared/utils/scenario_wording.py): a bare one read as odds.
    assert "attachments" in slack and "Supply Crunch (model weight 65%)" in str(slack)

    am = AlertManager.__new__(AlertManager)
    # Must not raise AttributeError or TypeError on null brief / null computed_severity
    await am.handle_intel_brief({"brief": None, "computed_severity": 1})
    await am.handle_intel_brief({"brief": {"severity": 1}, "computed_severity": None})


def test_round11_streaming_detectors_options_flow_exposure_gate_and_covered_calls():
    # KalmanResidualFilter: Inf heading & out-of-range haversine lat must never raise ValueError
    kf = KalmanResidualFilter()
    kf.predict_and_update(25.0, 55.0, 12.0, 90.0, 1000.0)
    res = kf.predict_and_update(25.1, 55.1, 12.0, float("inf"), 2000.0)
    assert math.isfinite(res["prediction_confidence"])
    assert math.isfinite(KalmanResidualFilter._haversine_nm(100.0, 0.0, 80.0, 180.0))

    # FirstStoryDetector(None, "") on keyword fallback must not raise AttributeError
    fsd = FirstStoryDetector()
    fsd._sklearn_available = False
    assert fsd.score_novelty(None, "") == 0.5

    # options_flow: period_sec=0 & intrinsic_share(NaN)
    assert ofl.poll_capture_weight(1.0, 0.0) == 1.0
    assert ofl.intrinsic_share(float("nan"), "C", 100.0, 110.0) is None
    assert ofl.intrinsic_share(None, "C", 100.0, 110.0) is None

    # exposure_gate: None rows & Inf partial_corr rejected
    assert eg.build_table(None) == {}
    tbl = eg.build_table([{"ticker": "XOM", "macro": "CL=F", "partial_corr": float("inf")}, {"partial_corr": 0.5}])
    assert tbl == {}

    # Covered call overlay: dte_days=0, z_score=NaN, current_price=Inf must return None (no ZeroDivisionError/NaN)
    assert qc.generate_covered_call_recommendation("NVDA", current_price=100.0, z_score=3.0, dte_days=0) is None
    assert qc.generate_covered_call_recommendation("NVDA", current_price=100.0, z_score=float("nan"), dte_days=30) is None
    assert qc.generate_covered_call_recommendation("NVDA", current_price=float("inf"), z_score=3.0, dte_days=30) is None


@pytest.mark.asyncio
async def test_round11_unseen_api_gateway_routes_hardening():
    # 1. portfolio._measured_daily_volatility rejects Redis "nan"/"inf"
    class _RawRedis:
        def __init__(self, val):
            self.val = val
        async def get(self, _k):
            return self.val

    vol, pct = await port_route._measured_daily_volatility(SimpleNamespace(raw=_RawRedis("nan")))
    assert math.isfinite(vol) and pct is None
    vol2, pct2 = await port_route._measured_daily_volatility(SimpleNamespace(raw=_RawRedis("inf")))
    assert math.isfinite(vol2) and pct2 is None

    # 2. alt_data._attention & _retail handle NULL value and sales_year_ago=0
    class _AltDB:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            if "wiki_articles" in sql:
                return [{"ticker": "NVDA", "article": "Nvidia", "value": None, "day": "2026-12-05", "n": 1}]
            return [
                {"naics": "44X72", "label": "Total", "period": "2026-11", "estimate": "adv", "sales": 100.0, "sales_year_ago": 0.0, "published_at": "2026-12-01"},
            ]

    att = await alt_route._attention(_AltDB())
    assert att is not None and att.top == []
    ret = await alt_route._retail(_AltDB())
    assert ret is None

    # 3. ownership._stakes skips holdings missing "ticker" (no KeyError)
    class _OwnRaw:
        async def get(self, _k):
            return json.dumps({"holdings": [{"cusip": "000000000", "pct_outstanding": 2.5}, {"ticker": "AAPL", "pct_outstanding": 7.1}]})

    stakes = await own_route._stakes(_OwnRaw())
    assert all("AAPL" in v for v in stakes.values())
