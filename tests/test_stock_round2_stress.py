"""Round-2 Stock-Domain & Calibration stress tests + new stock-domain features:
  1. 10-K Customer Concentration Links (`customer_links.py`)
  2. Signal Attribution Wilson Intervals (`signal_attribution.py`)
  3. Strategy Backtester Bar Coercion & Trades/Year (`strategy_backtester.py`)
  4. Pre-Filing Options Sweep + 8-K Divergence & Stock Event Stack (`user_intel.py`)
  5. 5-Scenario Crisis Replay CLI (`scripts/replay_crisis.py`)
"""
from __future__ import annotations

import importlib.util
import math
from pathlib import Path

import pytest

from shared.utils import customer_links as cl, user_intel as ui
from shared.utils.corporate_dossier import compute_corporate_pressure

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_customer_links_10k_concentration_and_adversarial_text():
    text = (
        "During fiscal 2026, Apple Inc. accounted for 24.5% of our total consolidated revenue, "
        "and NVIDIA Corporation accounted for 18% of revenue. No other customer exceeded 10%."
    )
    ps = cl.passages(text)
    assert len(ps) >= 1
    cands = cl.candidates(ps[0])
    assert isinstance(cands, list)
    assert cl.pct_in(24.5, ps[0]) is True
    assert cl.pct_in(99.0, ps[0]) is False
    # Empty / adversarial text must never crash
    assert cl.passages("") == []
    assert cl.clean("   ") is None
    assert isinstance(cl.several("Apple and Microsoft"), bool)


def test_signal_attribution_wilson_interval_and_backtester_extremes():
    sa = _load_module("reasoning_signal_attr_stress", "services/reasoning/signal_attribution.py")
    # n=0, 0/10, 10/10, successes > n, large n
    for succ, n in ((0, 0), (0, 10), (10, 10), (12, 10), (-1, 10), (5000, 10000)):
        lo, hi = sa._wilson_interval(succ, n)
        assert math.isfinite(lo) and math.isfinite(hi)
        assert 0.0 <= lo <= hi <= 1.0, f"_wilson_interval({succ}, {n})=({lo}, {hi})"

    bt = _load_module("reasoning_backtester_stress", "services/reasoning/strategy_backtester.py")
    assert bt._trades_per_year([], total_bars=0, timeframe="1d") == 0.0
    assert math.isfinite(bt._trades_per_year([{"pnl": 1.0}] * 5, total_bars=252, timeframe="1d"))
    # _coerce_bar on missing/NaN/negative OHLC
    assert bt._coerce_bar({}) is None
    assert bt._coerce_bar({"close": float("nan"), "open": 100.0}) is None
    good_bar = bt._coerce_bar({"timestamp": "2026-12-01T16:00:00Z", "open": 100, "high": 105, "low": 99, "close": 104, "volume": 1000})
    assert good_bar is not None and good_bar["close"] == 104.0


def test_pre_filing_flow_divergence_stock_event_stack_and_5_scenario_replay():
    hits = ui.detect_pre_filing_flow_divergence(
        option_sweeps=[
            {"ticker": "SMCI", "occurred_at": "2026-10-28T14:30:00Z", "option_type": "put", "premium_usd": 2_400_000, "vol_oi_ratio": 3.8},
            {"ticker": "SMCI", "occurred_at": "2026-10-10T14:30:00Z", "option_type": "put", "premium_usd": 3_000_000, "vol_oi_ratio": 5.0},  # too old (>5d)
            {"ticker": "SMCI", "occurred_at": "2026-10-29T14:30:00Z", "option_type": "call", "premium_usd": 100_000, "vol_oi_ratio": 1.2},   # too small
        ],
        filings=[
            {"ticker": "SMCI", "filed_at": "2026-10-30T20:00:00Z", "items": ["4.01", "4.02"], "headline": "Auditor change"},
            {"ticker": "SMCI", "filed_at": "2026-10-30T20:00:00Z", "items": ["9.01"], "headline": "Exhibit only"},  # non-material
        ],
    )
    assert len(hits) == 1
    assert hits[0]["lead_days"] == 2
    assert hits[0]["items"] == ["4.01", "4.02"]

    prof = compute_corporate_pressure("SMCI", sec_enforcements=[{"doc_id": "1"}])
    stack = ui.build_stock_event_stack("SMCI", factor_rank_pct=94.0, corporate_profile=prof, atm_iv_pct=62.0, realized_vol_20d_pct=38.0)
    assert len(stack["pills"]) == 4
    assert stack["pills"][0]["value"] == "P94"
    assert stack["iv_rv_spread_pts"] == pytest.approx(24.0)

    # All 15 scenarios in scripts/replay_crisis.py pass (the replay grew from 5 in 3.5.6)
    from scripts.replay_crisis import run_all
    summary = run_all()
    assert summary["failed"] == 0 and summary["total"] == 15
