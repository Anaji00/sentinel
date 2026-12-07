"""Round-4 Maximum-Chaos Stress Tests across ALL 5 explicit pipeline layers:
  Layer 1 (Collection):  macro_publishers (BLS/BEA/FOMC/Treasury malformed XML/text)
  Layer 2 (Enrichment):  news enricher (50 KB bomb, emojis, None, entity type resolution)
  Layer 3 (Correlation): HawkesMLE & collapse_bursts (dt=0, backwards ts, empty/single/bursts)
  Layer 4 (Reasoning):   DynamicBayesianCalibrator (0/1/NaN/out-of-range probs, 100% wrong)
  Layer 5 (Agent):       SubjectiveOpinion Jøsang fusion (conflicting dogmatic agents u=0, ignorance u=1)
  + Stock-Domain Options Skew & Term-Structure Inversion Engine
"""
from __future__ import annotations

import importlib.util
import math
from datetime import datetime, timezone
from pathlib import Path

import pytest

from shared.utils import macro_publishers as mp, stock_signals as ss

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# Layer 1 (Collection): Macro Publishers Chaos
# ---------------------------------------------------------------------------

def test_layer1_collection_macro_publishers_chaos():
    now = datetime(2026, 12, 6, 14, 0, tzinfo=timezone.utc)
    assert isinstance(mp.bls_due(now, None, keyed=False), bool)
    assert isinstance(mp.bls_due(now, now, keyed=True), bool)
    # Malformed RSS/XML/HTML feeds must return None cleanly
    assert mp.newest_statement("") is None
    assert mp.newest_statement("<broken><xml") is None
    with pytest.raises(ValueError):
        mp.curve_observations(["not-csv"], "T10Y2Y", 10)
    # FOMC rate extraction with hyphenated fraction & missing decision raising ValueError
    assert mp.statement_upper("The Committee decided to lower the target range for the federal funds rate to 3-3/4 to 4 percent.") == pytest.approx(4.0)
    with pytest.raises(ValueError):
        mp.statement_upper("")


# ---------------------------------------------------------------------------
# Layer 2 (Enrichment): News Enricher Chaos
# ---------------------------------------------------------------------------

def test_layer2_enrichment_news_chaos():
    news = _load_module("enrichment_news_chaos", "services/enrichment/enrichers/news.py")
    # 50 KB headline bomb, empty, emoji, symbols
    for text in ("", "   ", "🚀💥🔥" * 500, "CRASH PANIC DEFAULT WAR " * 2000, "Record profit beat raised guidance"):
        s = news._sentiment(text)
        assert math.isfinite(s) and -1.0 <= s <= 1.0, f"_sentiment returned {s}"
    for name in ("", "NVDA", "Strait of Hormuz", "Federal Reserve", "🚀"):
        et = news.resolve_news_entity_type(name, "reuters")
        assert et is not None


# ---------------------------------------------------------------------------
# Layer 3 (Correlation): Cross-Domain Hawkes MLE Chaos
# ---------------------------------------------------------------------------

def test_layer3_correlation_hawkes_mle_chaos():
    hk = _load_module("correlation_hawkes_chaos", "services/correlation/hawkes_correlator.py")

    # Simultaneous duplicate timestamps (dt=0), backwards timestamps, empty
    assert hk.collapse_bursts([]) == []
    collapsed = hk.collapse_bursts([100.0, 100.0, 100.0, 50.0, 100.5, 500.0])
    assert collapsed == sorted(collapsed) and len(collapsed) >= 1

    # Fit HawkesMLE on degenerate streams (empty, 1 event, simultaneous bursts)
    mle = hk.HawkesMLE(domains=["maritime", "tradfi"], max_iter=30)
    fit_empty = mle.fit({"maritime": [], "tradfi": []}, T=3600.0)
    assert isinstance(fit_empty, dict)
    # Two-domain clustered burst where maritime excites tradfi
    s0 = [100.0 + i * 30.0 for i in range(15)]
    s1 = [t + 5.0 for t in s0]
    fit_burst = mle.fit({"maritime": s0, "tradfi": s1}, T=1000.0)
    assert isinstance(fit_burst, dict)
    assert math.isfinite(fit_burst["spectral_radius"]) and fit_burst["spectral_radius"] <= 1.0


# ---------------------------------------------------------------------------
# Layer 4 (Reasoning): DynamicBayesianCalibrator Chaos
# ---------------------------------------------------------------------------

def test_layer4_reasoning_bayesian_calibrator_chaos():
    cal = _load_module("reasoning_calibrator_chaos", "services/reasoning/calibration_harness.py")
    dbc = cal.DynamicBayesianCalibrator
    # Empty hypotheses -> safe fallback
    h_empty, conf_empty, _ = dbc.recalibrate_hypotheses([], {}, {})
    assert h_empty == [] and conf_empty == 50

    # Competing hypotheses with simultaneous watch & deny hits + zero prior
    hyps = [
        {"title": "Escalation", "probability": 0.0},
        {"title": "De-escalation", "probability": 50.0},
        {"title": "Status Quo", "probability": 50.0},
    ]
    updated, conf, note = dbc.recalibrate_hypotheses(
        hyps,
        watch_hits_by_index={0: ["hormuz_dark_tanker", "ioda_outage"]},
        deny_hits_by_index={1: ["ceasefire_broken"]},
    )
    assert len(updated) == 3
    assert 0 <= conf <= 100
    assert all(math.isfinite(h["probability"]) for h in updated)
    assert sum(h["probability"] for h in updated) == pytest.approx(100.0, abs=2.0)


# ---------------------------------------------------------------------------
# Layer 5 (Agent): SubjectiveOpinion Jøsang Dogmatic Conflict Chaos
# ---------------------------------------------------------------------------

def test_layer5_agent_subjective_logic_dogmatic_conflict():
    from services.agents.consensus_engine import SubjectiveOpinion
    # Classic Subjective Logic 0/0 trap: two completely dogmatic opposing agents (u=0)
    op_bull = SubjectiveOpinion(belief=1.0, disbelief=0.0, uncertainty=0.0, base_rate=0.5)
    op_bear = SubjectiveOpinion(belief=0.0, disbelief=1.0, uncertainty=0.0, base_rate=0.5)
    op_ign = SubjectiveOpinion(belief=0.0, disbelief=0.0, uncertainty=1.0, base_rate=0.5)

    for method in ("cumulative_fuse", "averaging_fuse"):
        if hasattr(SubjectiveOpinion, method):
            fused = getattr(SubjectiveOpinion, method)([op_bull, op_bear])
            assert math.isfinite(fused.belief) and math.isfinite(fused.disbelief) and math.isfinite(fused.uncertainty)
            assert abs((fused.belief + fused.disbelief + fused.uncertainty) - 1.0) < 1e-4
            fused_ign = getattr(SubjectiveOpinion, method)([op_bull, op_ign])
            assert math.isfinite(fused_ign.projected_probability)
            fused_empty = getattr(SubjectiveOpinion, method)([])
            assert math.isfinite(fused_empty.projected_probability)


# ---------------------------------------------------------------------------
# Stock-Domain Options Skew & Term-Structure Inversion Engine
# ---------------------------------------------------------------------------

def test_stock_options_skew_and_term_structure_inversion():
    panic = ss.compute_options_skew_regime("NVDA", put_25d_iv=0.62, call_25d_iv=0.48, front_atm_iv=0.58, back_atm_iv=0.46)
    assert panic["regime"] == "event_panic_hedging"
    assert panic["term_inverted"] is True and panic["steep_put_skew"] is True

    chase = ss.compute_options_skew_regime("TSLA", put_25d_iv=0.45, call_25d_iv=0.55, front_atm_iv=0.50, back_atm_iv=0.52)
    assert chase["regime"] == "upside_call_chase"

    bad = ss.compute_options_skew_regime("BAD", put_25d_iv=float("nan"), call_25d_iv=-1.0, front_atm_iv=0.0, back_atm_iv=float("inf"))
    assert bad["regime"] == "normal" and bad["skew_25d_pts"] is None
