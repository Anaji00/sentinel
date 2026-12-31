"""Wave 1 regression tests: BFF/session normalizer, anomaly calibration & scorer fixes."""
from __future__ import annotations

import math
import pathlib

from services.api_gateway.dependencies import session_email_from_identity, strip_session_prefix
from shared.utils import score_calibration as scal
from shared.utils import yardstick as ys

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_session_identity_helpers_normalize_cleanly() -> None:
    assert session_email_from_identity("session:Alice@Example.com ") == "Alice@Example.com"
    assert session_email_from_identity("apikey:abc") is None
    assert session_email_from_identity("session:   ") is None
    assert strip_session_prefix("session:Alice@Example.com", lower=True) == "alice@example.com"
    assert strip_session_prefix("apikey:op1", lower=True) == "apikey:op1"


def test_score_calibration_fit_filters_nan_and_inf() -> None:
    samples = [(0.1 + 0.002 * i, 1.0 + (2.0 if i > 250 else 0.0)) for i in range(320)]
    samples += [(math.nan, 3.0), (0.9, math.inf), (math.inf, 2.5)]
    model = scal.fit(samples)
    assert model is not None
    assert model["n"] == 320
    assert all(math.isfinite(e) for e in model["edges"])


def test_grader_calibration_sql_reads_composite_score_and_yardstick_scopes_portfolio(monkeypatch) -> None:
    from services.agents import grader

    monkeypatch.delenv("CALIBRATE_RAW_SCORES", raising=False)
    assert grader.calibration_sql() == grader._CALIBRATION_SQL and "composite_score" not in grader._CALIBRATION_SQL
    monkeypatch.setenv("CALIBRATE_RAW_SCORES", "1")
    assert "anomaly_breakdown->>'composite_score'" in grader.calibration_sql()
    assert "WHERE portfolio = $1" in ys.FILLS_SQL


def test_anomaly_scorer_has_cyber_rrcf_detector(monkeypatch) -> None:
    from services.enrichment.anomaly_scorer import DynamicAnomalyScorer

    before = DynamicAnomalyScorer(redis_client=object())
    assert "cyber" not in before._rrcf_detectors and before._get_domain("cyber_anomaly") != "cyber"   # off: as before
    monkeypatch.setenv("ENRICHMENT_SCORE_FIXES", "1")
    scorer = DynamicAnomalyScorer(redis_client=object())
    assert scorer._get_domain("cyber_anomaly") == "cyber"
    assert "cyber" in scorer._rrcf_detectors
    assert "cyber" in scorer._far_windows
