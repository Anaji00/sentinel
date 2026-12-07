"""Wild end-to-end stress tests specifically targeting Sentinel's STOCK DOMAIN:
  A. TradFi Enrichment (8-K items, earnings surprises, options sweeps, OTM%, Vol/OI, NaN/Inf/zero)
  B. Event Reaction Study (size-matched ETF routing, forward windows, horizon_stats extremes)
  C. Recommendation Engine & Paper Ledger (consensus, bps formatting, flash-crash ATR stops, illiquid caps)
  D. ThemeWatch Basket Rotation & Group Moves (AI Semis vs Utilities rotation, trading hours, zero prices)
  E. Paper Auto-Trader Safety Guards (paper-only default, malformed env vars, bounded risk/veto scales)
  F. Full E2E Stock Crisis Chain (SMCI 8-K 4.01/4.02 auditor shock -> options sweep -> Checker -> Dossier -> Timeline -> Ripple)
"""
from __future__ import annotations

import importlib.util
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.utils import checker, paper_ledger, reaction_study as rs, user_intel as ui
from shared.utils.corporate_dossier import compute_corporate_pressure

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# A. TradFi Enrichment Stress (8-K, Earnings Surprises, Options Sweeps)
# ---------------------------------------------------------------------------

def test_stock_A_tradfi_enrichment_adversarial_edge_cases():
    tf = _load_module("enrichment_tradfi_stock_stress", "services/enrichment/enrichers/tradfi.py")

    # 8-K high-severity items (3.01 delisting, 3.02 dilution, 4.01 auditor, 4.02 non-reliance)
    s_high = tf._filing_form_score("8-K", True, ["4.01", "4.02"])
    s_low = tf._filing_form_score("8-K", True, ["9.01"])
    assert 0.0 <= s_low <= s_high <= 1.0
    assert math.isfinite(tf._eight_k_item_score(None))
    assert math.isfinite(tf._eight_k_item_score(["", None, 123]))

    # Earnings surprise magnitude score: 0, negative, huge, NaN, Inf
    for val in (0.0, -5.0, 25.0, 500.0, float("nan"), float("inf")):
        sc = tf._surprise_magnitude_score(val)
        assert math.isfinite(sc) and 0.0 <= sc <= 1.0, f"_surprise_magnitude_score({val})={sc}"

    # Options premium score: $0, negative, $50M, NaN, Inf
    for prem in (0.0, -1000.0, 50_000.0, 50_000_000.0, float("nan"), float("inf")):
        ps = tf._options_premium_score(prem)
        assert math.isfinite(ps) and 0.0 <= ps <= 1.0, f"_options_premium_score({prem})={ps}"

    # OTM%, Vol/OI, Option notional on zero/negative/NaN/None
    assert tf._otm_percentage(100, 0, "call") is None
    assert tf._otm_percentage(100, -10, "call") is None
    assert tf._otm_percentage(float("nan"), 100, "call") is None
    assert tf._volume_oi_ratio(1000, 0) is None
    assert tf._volume_oi_ratio(float("nan"), 100) is None
    assert tf._option_notional(float("nan"), 100) is None
    assert tf._valid_expiry("not-a-date") is None
    assert tf._valid_expiry("2026-12-18") == "2026-12-18"


# ---------------------------------------------------------------------------
# B. Stock Event Reaction Study Stress
# ---------------------------------------------------------------------------

def test_stock_B_reaction_study_size_benchmarks_and_extremes():
    # Size-matched ETF benchmark routing across liquidity tiers
    assert rs.size_benchmark(500_000_000.0) == "SPY"
    assert rs.size_benchmark(None) in ("SPY", "IJH", "IJR", "IWC")
    assert rs.size_benchmark(0.0) in ("SPY", "IJH", "IJR", "IWC")

    # Horizon stats on empty & constant-zero Series (times, closes)
    assert rs.horizon_stats(([], []), timedelta(days=1)) is None
    t0 = datetime(2026, 11, 2, 14, 30, tzinfo=timezone.utc)
    ts_list = [(t0 + timedelta(days=i)).timestamp() for i in range(45)]
    const_series = (ts_list, [100.0] * 45)
    st_const = rs.horizon_stats(const_series, timedelta(days=1))
    assert st_const is None or all(math.isfinite(v) for v in st_const)

    # Forward window with steady uptrend (no look-ahead)
    closes = [100.0 + i * 0.5 for i in range(45)]
    series = (ts_list, closes)
    fw = rs.forward_window(series, t0, timedelta(days=5))
    assert fw is not None
    ret = rs.window_return(series, fw[0], fw[1])
    assert ret is not None and ret > 0.0


# ---------------------------------------------------------------------------
# C. Recommendation Engine & Paper Ledger Flash-Crash Stress
# ---------------------------------------------------------------------------

def test_stock_C_recommendation_engine_and_paper_ledger_flash_crash():
    re_mod = _load_module("agents_rec_engine_stress", "services/agents/recommendation_engine.py")

    # _bps_words must survive None, NaN, Inf, negative, and huge values
    for v in (None, 0.0, -125.5, 450.0, float("nan"), float("inf")):
        w = re_mod._bps_words(v)
        assert isinstance(w, str)

    # Multi-horizon consensus ranking
    horizons = {
        "daily": {"long": [{"ticker": "NVDA", "score": 0.9}], "short": [{"ticker": "BAD1", "score": -0.8}]},
        "weekly": {"long": [{"ticker": "NVDA", "score": 0.85}], "short": [{"ticker": "BAD1", "score": -0.7}]},
        "monthly": {"long": [{"ticker": "NVDA", "score": 0.80}], "short": []},
    }
    cons = re_mod.consensus(horizons)
    assert isinstance(cons, list)

    # Paper ledger flash crash (-40% overnight gap) & zero-volume illiquid stock
    start = date(2026, 10, 1)
    bars, spy = [], {}
    for i in range(40):
        d = start + timedelta(days=i)
        if d.weekday() >= 5:
            continue
        px = 50.0 if i < 28 else 30.0  # -40% overnight gap crash
        bars.append(paper_ledger.Bar(day=d, open=px, high=px * 1.03, low=px * 0.95, close=px, volume=1_500_000))
        spy[d] = paper_ledger.Bar(day=d, open=500.0, high=502.0, low=498.0, close=500.0, volume=50_000_000)

    idea_at = datetime(2026, 10, 27, 21, 0, tzinfo=timezone.utc)
    fill_long = paper_ledger.simulate(bars, spy, idea_at, direction=1, horizon="5d")
    assert fill_long is not None
    assert math.isfinite(fill_long.cost_bps) and fill_long.cost_bps > 0.0
    # Zero ADV / None vol cost_bps must stay finite and bounded
    c_illiquid = paper_ledger.cost_bps(10_000.0, adv_usd=0.0, daily_vol=None)
    assert math.isfinite(c_illiquid) and c_illiquid >= 0.0


# ---------------------------------------------------------------------------
# D. ThemeWatch Basket Rotation & Trading Hours Stress
# ---------------------------------------------------------------------------

def test_stock_D_theme_watch_rotation_and_edge_cases():
    tw = _load_module("correlation_theme_watch_stress", "services/correlation/theme_watch.py")

    # Trading hours check: Saturday noon UTC -> False; Wednesday 15:00 UTC (10:00 ET) -> True
    assert tw.trading_now(datetime(2026, 12, 5, 16, 0, tzinfo=timezone.utc)) is False  # Saturday
    assert tw.trading_now(datetime(2026, 12, 2, 15, 30, tzinfo=timezone.utc)) is True  # Wednesday 10:30 ET

    # Empty closes & degenerate zero-price series must not crash market()
    res_empty = tw.market({}, [])
    assert isinstance(res_empty, dict)

    # Simulated 25-day AI Semis surge vs Utilities drop
    d0 = date(2026, 11, 1)
    days = [d0 + timedelta(days=i) for i in range(35) if (d0 + timedelta(days=i)).weekday() < 5]
    closes = {}
    for tkr in ("NVDA", "AMD", "AVGO", "TSM", "MRVL"):
        closes[tkr] = {d: (100.0 if idx < len(days) - 1 else 107.5) for idx, d in enumerate(days)}
    for tkr in ("NEE", "DUK", "SO", "D"):
        closes[tkr] = {d: (80.0 if idx < len(days) - 1 else 76.5) for idx, d in enumerate(days)}
    closes["SPY"] = {d: 500.0 for d in days}

    res_rot = tw.market(closes, [])
    assert isinstance(res_rot, dict)


# ---------------------------------------------------------------------------
# E. Paper Auto-Trader Safety Guards (Read-Only Verification)
# ---------------------------------------------------------------------------

def test_stock_E_auto_trader_paper_safety_guards(monkeypatch):
    at = _load_module("agents_auto_trader_stress", "services/agents/auto_trader.py")

    # Disabled by default when AUTO_TRADE_ENABLED is unset
    monkeypatch.delenv("AUTO_TRADE_ENABLED", raising=False)
    assert at.enabled() is False

    # Malformed numeric env overrides must fall back cleanly, never crash
    monkeypatch.setenv("AUTO_TRADE_ALERT_RISK_SCALE", "not-a-float")
    assert math.isfinite(at.alert_risk_scale())
    monkeypatch.setenv("AUTO_TRADE_VETO_SCALE", "NaN")
    assert math.isfinite(at.veto_scale())
    monkeypatch.setenv("AUTO_TRADE_DRAWDOWN_SINCE", "invalid-date")
    assert at.drawdown_since() is None
    lf, sf = at.side_fractions()
    assert 0.0 <= lf <= 1.0 and 0.0 <= sf <= 1.0


# ---------------------------------------------------------------------------
# F. End-to-End Stock Crisis Chain (SMCI Auditor Resignation / 8-K 4.01+4.02)
# ---------------------------------------------------------------------------

def test_stock_F_e2e_auditor_resignation_crisis_chain():
    tf = _load_module("enrichment_tradfi_smci", "services/enrichment/enrichers/tradfi.py")

    # 1. 8-K Item 4.01 + 4.02 scores near maximum filing materiality
    f_score = tf._filing_form_score("8-K", True, ["4.01", "4.02"])
    assert f_score >= 0.70

    # 2. Unusual put sweep ($4.5M notional, 12% OTM, Vol/OI = 4.2x)
    p_score = tf._options_premium_score(4_500_000.0)
    otm = tf._otm_percentage(35.0, 40.0, "put")
    voi = tf._volume_oi_ratio(4200, 1000)
    assert p_score >= 0.50 and otm is not None and otm > 0 and voi == pytest.approx(4.2)

    # 3. Deterministic Checker validates grounded 4.02 non-reliance quote
    src = checker.Source(
        cik="0001375365",
        text="On October 30, 2026, the Audit Committee concluded that previously issued financial statements should no longer be relied upon following auditor resignation.",
    )
    fact = checker.Fact(
        fact_id="smci-402",
        ticker="SMCI",
        cik="0001375365",
        kind="non_reliance",
        direction="stated",
        quote="previously issued financial statements should no longer be relied upon",
        values=[],
        published=date(2026, 10, 30),
    )
    assert checker.check(fact, src).passed is True

    # 4. Corporate OSINT Dossier + Ticker Timeline + Supply-Chain Ripple propagate cleanly
    dossier = compute_corporate_pressure(
        "SMCI",
        dockets=[{"docket_id": 101, "is_enforcement": True, "materiality_score": 0.9}],
        sec_enforcements=[{"doc_id": "sec-402", "title": "SEC inquiry into SMCI accounting"}],
    )
    assert dossier["pressure_score"] >= 30.0
    assert dossier["converging_fronts_count"] == 2

    bars = [{"day": f"2026-10-{d:02d}", "close": 45.0 - d * 0.5, "volume": 5_000_000} for d in range(1, 20)]
    tl = ui.build_ticker_timeline(
        "SMCI",
        bars=bars,
        dockets=[{"date_filed": "2026-10-15", "case_name": "SEC v. SMCI", "nos_code": "850"}],
        filings=[{"filed_at": "2026-10-18", "form_type": "8-K", "headline": "Item 4.01/4.02 Non-Reliance"}],
    )
    assert tl["ticker"] == "SMCI"
    assert len(tl["series"]) == 19
    assert len(tl["markers"]) >= 2

    ripple = ui.simulate_shock_ripple(
        "SMCI",
        customers=[{"supplier": "NVDA", "customer_ticker": "SMCI", "pct": 12.0}],
        peers=[{"source": "SMCI", "target": "DELL", "correlation": 0.72}],
    )
    targets = {x["target"] for x in ripple["hop1"]}
    assert "NVDA" in targets and "DELL" in targets
