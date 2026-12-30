"""Wave 1 regression tests: BFF/session normalizer, pub_* source dates, anomaly calibration & scorer fixes."""
from __future__ import annotations

import math
import pathlib
from datetime import date, datetime, timezone

from services.api_gateway.dependencies import session_email_from_identity, strip_session_prefix
from shared.patterns.base import Inputs
from shared.patterns import (
    pub_accounting_distress,
    pub_bank_fragility_pulse,
    pub_barge_grain_chokepoint,
    pub_cyber_cloud_shock,
    pub_grid_nuclear_squeeze,
    pub_policy_insider_trifecta,
)
from shared.utils import score_calibration as scal
from shared.utils import yardstick as ys

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_session_identity_helpers_normalize_cleanly() -> None:
    assert session_email_from_identity("session:Alice@Example.com ") == "Alice@Example.com"
    assert session_email_from_identity("apikey:abc") is None
    assert session_email_from_identity("session:   ") is None
    assert strip_session_prefix("session:Alice@Example.com", lower=True) == "alice@example.com"
    assert strip_session_prefix("apikey:op1", lower=True) == "apikey:op1"


def test_pub_patterns_use_source_dates_not_now_date() -> None:
    now = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
    past = date(2026, 11, 15)

    f1 = pub_accounting_distress.PATTERN.detect(
        Inputs(now=now, closes={}, rows={"red_flags": [{"ticker": "ACME", "form": "8-K", "flag_type": "restatement", "filed_date": past}], "borrow": []})
    )
    assert f1 and f1[0].session == past

    f2 = pub_bank_fragility_pulse.PATTERN.detect(
        Inputs(now=now, closes={}, rows={"fdic": [{"ticker": "BANK", "stress_flag": "failed", "report_date": past}], "cfpb": []})
    )
    assert f2 and f2[0].session == past

    f3 = pub_cyber_cloud_shock.PATTERN.detect(
        Inputs(now=now, closes={}, rows={"cyber": [{"ticker": "CYBR", "severity": "critical", "event_date": past}], "cloud": []})
    )
    assert f3 and f3[0].session == past

    from shared.utils.public_physical_dev import USGS_RIVER_GAUGES

    gauge_series = USGS_RIVER_GAUGES[0][1]
    f4 = pub_barge_grain_chokepoint.PATTERN.detect(
        Inputs(now=now, closes={}, rows={"water": [{"series": gauge_series, "obs_date": past, "value": -10.0}]})
    )
    assert f4 and f4[0].session == past

    f5 = pub_grid_nuclear_squeeze.PATTERN.detect(
        Inputs(now=now, closes={}, rows={"power": [
            {"series": "nrc:US_FLEET:offline_reactors", "obs_date": past, "value": 12.0},
            {"series": "nrc:US_FLEET:avg_power_pct", "obs_date": past, "value": 80.0},
        ]})
    )
    assert f5 and f5[0].session == past

    f6 = pub_policy_insider_trifecta.PATTERN.detect(
        Inputs(now=now, closes={}, rows={
            "congress": [{"ticker": "LMT", "member": "Rep", "committee_conflict": "Armed Services", "filed_date": past}],
            "fedreg": [],
            "pac": [],
        })
    )
    assert f6 and f6[0].session == past


def test_score_calibration_fit_filters_nan_and_inf() -> None:
    samples = [(0.1 + 0.002 * i, 1.0 + (2.0 if i > 250 else 0.0)) for i in range(320)]
    samples += [(math.nan, 3.0), (0.9, math.inf), (math.inf, 2.5)]
    model = scal.fit(samples)
    assert model is not None
    assert model["n"] == 320
    assert all(math.isfinite(e) for e in model["edges"])


def test_grader_calibration_sql_reads_composite_score_and_yardstick_scopes_portfolio() -> None:
    grader_src = (ROOT / "services" / "agents" / "grader.py").read_text(encoding="utf-8")
    assert "anomaly_breakdown->>'composite_score'" in grader_src
    assert "WHERE portfolio = $1" in ys.FILLS_SQL


def test_trial_asset_move_rules_have_distinct_names() -> None:
    src = (ROOT / "services" / "correlation" / "main.py").read_text(encoding="utf-8")
    for expected in (
        '"Trial: Commodity or Country Move With News"',
        '"Trial: Commodity or Country Move With Ships"',
        '"Trial: Commodity or Country Move With Odds"',
    ):
        assert expected in src


def test_anomaly_scorer_has_cyber_rrcf_detector() -> None:
    from services.enrichment.anomaly_scorer import DynamicAnomalyScorer

    scorer = DynamicAnomalyScorer(redis_client=object())
    assert "cyber" in scorer._rrcf_detectors
    assert "cyber" in scorer._far_windows
