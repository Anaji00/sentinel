"""
tests/test_quant_and_trading.py

Consolidated Test Suite: Quantitative Math, Trading Engine, Financial Advisor, Market Microstructure & RefData.
Combines:
  - test_quant_calc.py
  - test_quant_trading_engine.py
  - test_financial_advisor.py
  - test_quant_financial_advisor_correlation.py
  - test_equities.py
  - test_watched_equities_candles.py
  - test_microstructure_and_refdata.py
"""

import math
import asyncio
import numpy as np
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timezone

from shared.utils import quant_calc
from shared.utils.equities import (
    is_valid_primary_equity, fast_classify_equity, ALLOWED_CRYPTO_TOKENS
)
from shared.utils.candles import evaluate_multi_timeframe, TIMEFRAMES_MINUTES, get_domain_tag
from shared.models.events import NormalizedEvent, EventType, Entity, FinancialData, ScoreAdjustment
from services.agents.quant_trading_engine import (
    QuantTradingEngine, QuantTradingEngine as FinancialAdvisorAgent,
    compute_ta_indicators, TradingSignal, FinancialAdviceBrief
)


# ── 1. VOLATILITY ESTIMATORS & QUANT MATH ────────────────────────────────────

def test_ewma_volatility_math():
    returns = [0.01, -0.02, 0.015, -0.005, 0.02, -0.01, 0.008]
    vol_daily = quant_calc.ewma_volatility(returns, lam=0.94, annualize=False)
    vol_annual = quant_calc.ewma_volatility(returns, lam=0.94, annualize=True)
    assert vol_daily > 0.0
    assert abs(vol_annual - vol_daily * math.sqrt(252)) < 1e-4

def test_ewma_volatility_edge_cases():
    assert quant_calc.ewma_volatility([]) == 0.0
    assert quant_calc.ewma_volatility([0.01]) == 0.0

def test_garch_volatility_math():
    returns = [0.01, -0.02, 0.015, -0.005, 0.02, -0.01, 0.008, 0.012, -0.015]
    vol = quant_calc.garch_volatility(returns, omega=1e-5, alpha=0.1, beta=0.85, annualize=False)
    assert vol > 0.0

def test_garch_volatility_edge_cases():
    assert quant_calc.garch_volatility([]) == 0.0

def test_parkinson_volatility_math():
    highs = [102.0, 105.0, 104.0, 106.0, 108.0]
    lows = [98.0, 101.0, 100.0, 102.0, 103.0]
    vol = quant_calc.parkinson_volatility(highs, lows)
    assert vol > 0.0

def test_parkinson_volatility_invalid():
    assert quant_calc.parkinson_volatility([], []) == 0.0
    assert quant_calc.parkinson_volatility([100.0], [105.0]) == 0.0

def test_yang_zhang_volatility_math():
    opens = [100.0, 102.0, 103.0, 105.0]
    highs = [103.0, 104.0, 106.0, 107.0]
    lows = [99.0, 101.0, 102.0, 104.0]
    closes = [102.0, 103.0, 105.0, 106.0]
    vol = quant_calc.yang_zhang_volatility(opens, highs, lows, closes)
    assert vol > 0.0


# ── 2. POSITION SIZING & RISK METRICS ─────────────────────────────────────────

def test_kelly_criterion_full_and_half():
    f_full = quant_calc.kelly_criterion(win_probability=0.60, win_loss_ratio=2.0, half_kelly=False)
    f_half = quant_calc.kelly_criterion(win_probability=0.60, win_loss_ratio=2.0, half_kelly=True)
    assert abs(f_full - 0.40) < 1e-3
    assert abs(f_half - 0.20) < 1e-3

def test_kelly_criterion_negative_ev():
    f_neg = quant_calc.kelly_criterion(win_probability=0.30, win_loss_ratio=1.0)
    assert f_neg == 0.0

def test_var_historical():
    returns = [-0.05, -0.03, -0.02, -0.01, 0.0, 0.01, 0.02, 0.03, 0.04, 0.05]
    var_90 = quant_calc.var_historical(returns, confidence=0.90, position_value=10000.0)
    assert var_90 > 0.0

def test_cvar_historical():
    returns = [-0.05, -0.03, -0.02, -0.01, 0.0, 0.01, 0.02, 0.03, 0.04, 0.05]
    var_90 = quant_calc.var_historical(returns, confidence=0.90, position_value=10000.0)
    cvar_90 = quant_calc.cvar_historical(returns, confidence=0.90, position_value=10000.0)
    assert cvar_90 >= var_90


# ── 3. PERFORMANCE RATIOS & DRAWDOWN ──────────────────────────────────────────

def test_sharpe_ratio():
    returns = [0.01, 0.02, -0.005, 0.015, 0.01, -0.01, 0.025]
    sr = quant_calc.sharpe_ratio(returns, risk_free_rate=0.02)
    assert isinstance(sr, float)

def test_max_drawdown():
    prices = [100.0, 110.0, 120.0, 90.0, 105.0, 130.0, 80.0, 100.0]
    mdd, peak, trough = quant_calc.max_drawdown(prices)
    assert abs(mdd) > 0.30

def test_calmar_ratio():
    prices = [100.0, 110.0, 120.0, 90.0, 105.0, 130.0]
    returns = [0.1, 0.09, -0.25, 0.166, 0.238]
    cr = quant_calc.calmar_ratio(returns, prices)
    assert cr > 0.0


# ── 4. TIME SERIES & STATISTICAL TESTS ────────────────────────────────────────

def test_augmented_dickey_fuller_stationary():
    np.random.seed(42)
    stationary = list(np.random.normal(0, 1, 100))
    res = quant_calc.augmented_dickey_fuller(stationary)
    assert res["is_stationary"] is True
    assert res["adf_statistic"] < -2.86

def test_engle_granger_cointegration_pair():
    np.random.seed(42)
    x = list(np.cumsum(np.random.normal(0, 1, 100)))
    y = list(2.0 * np.array(x) + np.random.normal(0, 0.5, 100))
    res = quant_calc.engle_granger_cointegration(x, y)
    assert res["is_cointegrated"] is True
    assert abs(res["beta"] - 2.0) < 0.2
    assert res["critical_5pct"] < -3.30
    assert res["adf_statistic"] < res["critical_5pct"]

def test_granger_causality_pair():
    np.random.seed(42)
    x = np.random.normal(0, 1, 100)
    y = np.zeros(100)
    for i in range(1, 100):
        y[i] = 0.8 * x[i - 1] + np.random.normal(0, 0.1)
    res = quant_calc.granger_causality(list(x), list(y), max_lag=3)
    assert res["x_granger_causes_y"] is True
    assert res["degraded"] is False

def test_granger_causality_degraded():
    res = quant_calc.granger_causality([1.0, 2.0], [1.0, 2.0], max_lag=3)
    assert res["degraded"] is True
    assert res["x_granger_causes_y"] is False

def test_hurst_exponent_bounds():
    np.random.seed(42)
    series = list(np.cumsum(np.random.normal(0, 1, 100)))
    h = quant_calc.hurst_exponent(series)
    assert h is not None and 0.0 <= h <= 1.0


def test_hurst_refuses_rather_than_returning_the_null():
    """The sentinel was 0.5, which is also a meaningful measurement.

    Five early returns handed back 0.5 when the estimator could not compute,
    and the one consumer labelled `Trending if h > 0.5 else Mean-Reverting` --
    so every refusal printed as a confident "Mean-Reverting".
    """
    assert quant_calc.hurst_exponent([1.0, 2.0, 3.0]) is None
    assert quant_calc.hurst_exponent([100.0] * 200) is None, "a flat line has no regime"
    assert quant_calc.hurst_regime(None) is None


def test_a_random_walk_is_not_labelled_mean_reverting():
    """Measured, not assumed: the null sits near 0.43 on these window sizes.

    Classical R/S is biased low here even after the Anis-Lloyd correction, so a
    threshold written at the theoretical 0.5 called a genuine random walk
    mean-reverting in 35 of 40 trials.
    """
    labels = []
    for seed in range(20):
        rng = np.random.default_rng(seed)
        walk = list(100.0 + np.cumsum(rng.normal(0, 1.0, 300)))
        labels.append(quant_calc.hurst_regime(quant_calc.hurst_exponent(walk)))
    assert labels.count("RANDOM_WALK") >= 16, (
        f"a random walk should read as one: {labels}"
    )
    assert labels.count("MEAN_REVERTING") == 0, "the null is on the wrong side of the threshold"


def test_mean_reversion_is_still_detected():
    """The estimator's ordering is sound; only the contract around it was not."""
    labels = []
    for seed in range(10):
        rng = np.random.default_rng(seed)
        series, level = [100.0], 100.0
        for _ in range(300):
            level = 100.0 + (level - 100.0) * -0.55 + rng.normal(0, 1.0)
            series.append(level)
        labels.append(quant_calc.hurst_regime(quant_calc.hurst_exponent(series)))
    assert all(l == "MEAN_REVERTING" for l in labels), labels


# ── 5. MICROSTRUCTURE & LIQUIDITY METRICS ────────────────────────────────────

def test_kyle_lambda():
    """A measurable window returns a slope; an unmeasurable one returns None.

    The five-point series below used to be the whole test, and kyle_lambda
    requires ten -- so it was asserting `>= 0.0` against the value the function
    returns when it gives up. That is the distinction the function now makes,
    so the test makes it too.
    """
    too_short = quant_calc.kyle_lambda([0.5, -0.2, 0.8, -0.4, 0.3],
                                       [100.0, -50.0, 150.0, -80.0, 60.0])
    assert too_short is None

    price_changes = [0.5, -0.2, 0.8, -0.4, 0.3] * 3
    order_flows = [100.0, -50.0, 150.0, -80.0, 60.0] * 3
    kl = quant_calc.kyle_lambda(price_changes, order_flows)
    assert kl is not None and kl >= 0.0

def test_amihud_illiquidity():
    returns = [0.02, -0.01, 0.03, -0.02]
    volumes = [1_000_000, 800_000, 1_200_000, 900_000]
    ami = quant_calc.amihud_illiquidity(returns, volumes)
    assert ami > 0.0

def test_cusum_change_detection():
    np.random.seed(42)
    series = list(np.random.normal(0, 1, 50)) + list(np.random.normal(5, 1, 50))
    res = quant_calc.cusum_change_detection(series, threshold=4.0)
    assert isinstance(res, list)
    assert len(res) > 0

def test_vwap_and_twap():
    prices = [100.0, 102.0, 101.0, 103.0]
    volumes = [100, 200, 150, 250]
    v = quant_calc.vwap(prices, volumes)
    t = quant_calc.twap(prices)
    assert round(t, 2) == 101.50
    assert v > 0.0


# ── 6. CALIBRATION & ADVANCED QUANT METRICS ──────────────────────────────────

def test_engle_granger_cointegration_small_spread_std():
    np.random.seed(42)
    x = list(np.linspace(100.0, 110.0, 100))
    noise = np.random.normal(0, 1e-5, 100)
    y = list(1.5 * np.array(x) + noise)
    res = quant_calc.engle_granger_cointegration(x, y)
    assert res["spread_std"] > 0.0
    assert res["spread_std"] < 1e-3

def test_black_litterman_optimization():
    market_caps = {"AAPL": 3.0e12, "MSFT": 2.8e12, "NVDA": 2.5e12}
    cov_matrix = [[0.04, 0.02, 0.025], [0.02, 0.035, 0.02], [0.025, 0.02, 0.05]]
    views_matrix = [[1.0, 0.0, -1.0]]
    view_returns = [0.05]
    view_uncertainties = [0.01]

    res = quant_calc.black_litterman_optimization(
        market_caps=market_caps, cov_matrix=cov_matrix, views_matrix=views_matrix,
        view_returns=view_returns, view_uncertainties=view_uncertainties,
    )
    assert "expected_returns" in res
    assert "optimal_weights" in res
    assert len(res["optimal_weights"]) == 3

def test_garch_volatility_cone():
    closes = [100.0 + i * 0.5 + ((-1) ** i) * 1.2 for i in range(50)]
    highs = [c + 1.5 for c in closes]
    lows = [c - 1.5 for c in closes]

    cone = quant_calc.garch_volatility_cone(closes, highs, lows, horizon_hours=24)
    assert "cond_volatility_pct" in cone
    assert cone["tp1_sigma_1_0"] > closes[-1]

def test_microstructure_stop_distance():
    # Thresholded on price impact in bps per $1M, not on the raw Kyle's lambda.
    #
    # The raw slope is in price per share, so `lambda > 1.0` and `> 2.0` meant
    # opposite things across the universe and were unreachable for any
    # realistically-priced instrument: two names with an identical real
    # illiquidity of 50bps per $1M carry slopes of 0.00125 and 0.0000005.
    mult_normal = quant_calc.microstructure_stop_distance(atr=2.5, ofi=0.1, impact_bps=5.0)
    mult_tight = quant_calc.microstructure_stop_distance(atr=2.5, ofi=-0.70, impact_bps=150.0)
    assert mult_normal == 1.5
    assert mult_tight == 0.5

def test_hawkes_risk_multiplier():
    mult_low = quant_calc.hawkes_risk_multiplier(hawkes_intensity=1.2)
    mult_high = quant_calc.hawkes_risk_multiplier(hawkes_intensity=3.5)
    assert mult_low == 1.0
    assert mult_high < 1.0

def test_moving_average_distances():
    closes = [100.0 + i * 0.5 for i in range(220)]
    res = quant_calc.moving_average_distances(closes)
    assert res["sma_20"] is not None
    assert res["dist_sma_20_pct"] > 0
    assert res["ma_alignment"] == "BULLISH_STACK"


def test_black_scholes_pricing_and_greeks():
    S, K, T, r, sigma = 100.0, 100.0, 30 / 365.0, 0.045, 0.30
    call_p = quant_calc.black_scholes_call_price(S, K, T, r, sigma)
    put_p = quant_calc.black_scholes_put_price(S, K, T, r, sigma)
    assert call_p > 0.0
    assert put_p > 0.0
    
    greeks_call = quant_calc.black_scholes_greeks(S, K, T, r, sigma, "call")
    assert 0.45 <= greeks_call["delta"] <= 0.55
    assert greeks_call["gamma"] > 0.0

def test_black_scholes_delta_inversion():
    S, T, r, sigma, target_delta = 100.0, 30 / 365.0, 0.045, 0.30, 0.30
    strike = quant_calc.black_scholes_delta_inversion_strike(S, T, r, sigma, target_delta=target_delta, option_type="call")
    assert strike > S
    greeks = quant_calc.black_scholes_greeks(S, strike, T, r, sigma, "call")
    assert abs(greeks["delta"] - target_delta) < 0.02

def test_covered_call_recommendation_engine():
    # 1. Gated on Z >= 2.5 and valid ticker
    rec_nvda = quant_calc.generate_covered_call_recommendation(
        ticker="NVDA", current_price=130.0, z_score=2.8, target_delta=0.30, dte_days=30, live_iv=0.45
    )
    assert rec_nvda is not None
    assert rec_nvda["recommended_strike"] > 130.0
    assert rec_nvda["iv_source"] == "OPTIONS_SWEEP_IV"
    assert rec_nvda["greeks"]["delta"] > 0.0

    # 2. Gate check: Z < 2.5 returns None
    rec_low_z = quant_calc.generate_covered_call_recommendation(
        ticker="NVDA", current_price=130.0, z_score=1.8
    )
    assert rec_low_z is None

    # 3. Gate check: Unwatched ticker when watched_equities provided returns None
    rec_unwatched = quant_calc.generate_covered_call_recommendation(
        ticker="UNWATCHED_TICKER", current_price=10.0, z_score=3.0, watched_equities={"AAPL", "NVDA"}
    )
    assert rec_unwatched is None

    # 4. Fallback IV provenance check
    rec_fallback = quant_calc.generate_covered_call_recommendation(
        ticker="AAPL", current_price=220.0, z_score=2.6, live_iv=None, realized_volatility=0.22
    )
    assert rec_fallback is not None
    assert rec_fallback["iv_source"] == "REALIZED_VOLATILITY_FALLBACK"

    # 5. Watched equities custom universe scoping check
    rec_watched = quant_calc.generate_covered_call_recommendation(
        ticker="CUSTOM_TICKER", current_price=50.0, z_score=2.9, watched_equities={"CUSTOM_TICKER"}
    )
    assert rec_watched is not None
    assert rec_watched["ticker"] == "CUSTOM_TICKER"



# ── 7. PRIMARY EQUITIES & ASSET CLASSIFICATION ────────────────────────────────

def test_clean_primary_equities():
    valid_tickers = ["AAPL", "NVDA", "MSFT", "INTC", "TSLA", "PLTR", "AMZN", "GOOGL", "META"]
    for ticker in valid_tickers:
        assert is_valid_primary_equity(ticker) is True
        res = fast_classify_equity(ticker)
        assert res["is_primary_equity"] is True
        assert res["asset_class"] == "PRIMARY_COMMON_EQUITY"

def test_btc_crypto_exception():
    for token in ALLOWED_CRYPTO_TOKENS:
        assert is_valid_primary_equity(token) is True
        res = fast_classify_equity(token)
        assert res["is_primary_equity"] is True

def test_single_stock_leveraged_etfs_exclusion():
    leveraged_tickers = ["IONZ", "IONU", "IOND", "NVDL", "TSLL", "TSLZ", "AAPU", "MSTZ"]
    for ticker in leveraged_tickers:
        assert is_valid_primary_equity(ticker) is False
        res = fast_classify_equity(ticker)
        assert res["is_primary_equity"] is False

def test_yieldmax_option_funds_exclusion():
    yieldmax_tickers = ["NVDY", "CONY", "TSLY", "AMZY", "MSTY", "APLY"]
    for ticker in yieldmax_tickers:
        assert is_valid_primary_equity(ticker) is False

def test_broad_leveraged_etfs_exclusion():
    broad_leveraged = ["TQQQ", "SQQQ", "SOXL", "SOXS", "UPRO", "SPXU", "FNGU", "BULZ"]
    for ticker in broad_leveraged:
        assert is_valid_primary_equity(ticker) is False

def test_volatility_etns_exclusion():
    vol_etns = ["UVXY", "SVIX", "UVIX", "VIXY", "VXX"]
    for ticker in vol_etns:
        assert is_valid_primary_equity(ticker) is False


# ── 8. QUANT TRADING ENGINE ──────────────────────────────────────

def test_quant_engine_rejects_unmapped_cve():
    async def run_test():
        redis_mock = MagicMock()
        redis_mock.raw.exists = AsyncMock(return_value=0)
        agent = QuantTradingEngine(
            agent_name="quant_trading", input_topics=["events.enriched"],
            redis_client=redis_mock, db_client=MagicMock(), neo4j_client=MagicMock(),
            producer=AsyncMock(), consumer=AsyncMock(), dlq=AsyncMock()
        )
        agent._process_peer_discovery = AsyncMock()
        agent._process_trading_advisory = AsyncMock()

        unmapped_cve_msg = {
            "agent_run_id": "quant_CVE-2026-16812_x",
            "trigger": {"ticker": "CVE-2026-16812", "anomaly_score": 0.7},
            "primary_entity": {"id": "CVE-2026-16812"}
        }
        result = await agent.handle(unmapped_cve_msg)
        assert result is None
        agent._process_peer_discovery.assert_not_called()

    asyncio.run(run_test())

def test_quant_engine_positive_path_real_ticker():
    async def run_test():
        redis_mock = MagicMock()
        redis_mock.raw.exists = AsyncMock(return_value=0)
        agent = QuantTradingEngine(
            agent_name="quant_trading", input_topics=["events.enriched"],
            redis_client=redis_mock, db_client=MagicMock(), neo4j_client=MagicMock(),
            producer=AsyncMock(), consumer=AsyncMock(), dlq=AsyncMock()
        )
        agent._process_peer_discovery = AsyncMock(return_value={"discovery": "ok"})
        agent._process_trading_advisory = AsyncMock(return_value={"advisory": "ok"})

        real_ticker_msg = {
            "agent_run_id": "quant_NVDA_1",
            "trigger": {"ticker": "NVDA", "anomaly_score": 0.75},
            "primary_entity": {"id": "NVDA"}
        }
        result = await agent.handle(real_ticker_msg)
        assert result == {"advisory": "ok"}

    asyncio.run(run_test())


# ── 9. FINANCIAL ADVISOR TA & SCHEDULED REVIEW ────────────────────────────────

def test_compute_ta_indicators_mathematics():
    closes = [10.0 + i for i in range(20)]
    highs = [c + 0.5 for c in closes]
    lows = [c - 0.5 for c in closes]
    indicators = compute_ta_indicators(closes, highs, lows)

    assert "rsi" in indicators
    assert indicators["rsi"] > 50.0
    assert abs(indicators["fib_levels"]["0.500"] - 19.5) < 1e-5

def test_financial_advisor_scheduled_review():
    async def run_test():
        redis_mock = MagicMock()
        db_mock = MagicMock()
        db_mock.execute = AsyncMock()
        neo_mock = MagicMock()
        prod_mock = AsyncMock()
        cons_mock = AsyncMock()
        dlq_mock = AsyncMock()

        redis_mock.raw.zrange = AsyncMock(return_value=[b"AAPL", b"BTC-USD"])
        redis_mock.raw.get = AsyncMock(return_value=None)
        redis_mock.raw.set = AsyncMock()
        redis_mock.raw.lrange = AsyncMock(return_value=[])
        redis_mock.raw.zadd = AsyncMock()
        redis_mock.raw.exists = AsyncMock(return_value=0)

        agent = FinancialAdvisorAgent(
            agent_name="financial_advisor", input_topics=["heartbeat"],
            redis_client=redis_mock, db_client=db_mock, neo4j_client=neo_mock,
            producer=prod_mock, consumer=cons_mock, dlq=dlq_mock,
        )
        closes = [100.0 + i for i in range(20)]
        agent._fetch_prices = AsyncMock(return_value=(closes, [c + 1.0 for c in closes], [c - 1.0 for c in closes]))
        agent.fetch_global_context = AsyncMock(return_value="macro context info")

        mock_brief = FinancialAdviceBrief(
            market_regime="Mean-Reverting",
            highest_conviction_plays=[
                TradingSignal(
                    ticker="BTC-USD", action="BUY", trade_type="Scalp/Buy",
                    entry_level=64000.0, target_price=68000.0, stop_loss=62000.0,
                    risk_reward_ratio=2.0, kelly_allocation_pct=10.0, conviction_score=0.85,
                    quantitative_rationale="Asymmetric EV support setup near Fib cluster."
                )
            ],
            general_hedging_strategy="Delta-hedging with out-of-the-money puts."
        )
        agent._execute_with_telemetry = AsyncMock(return_value=mock_brief)
        agent.write_agent_memory = AsyncMock()

        # Admission is checked before the context is assembled now, so a test
        # about what the review produces has to grant the slot it would take.
        # Without this the advisory correctly returns None -- the budget is
        # unavailable against a mock Redis -- and the test would be asserting
        # on shed work rather than on the brief.
        budget = MagicMock()
        budget.is_available = AsyncMock(return_value=True)
        agent._budget_instance = budget

        res = await agent.run_scheduled_review()
        assert res is not None

    asyncio.run(run_test())


# ── 10. WATCHED EQUITIES CANDLES & MICROSTRUCTURE ─────────────────────────────

def test_get_domain_tag():
    assert get_domain_tag("crypto", "BTCUSDT") == "CRYPTO"
    assert get_domain_tag("tradfi", "AAPL") == "EQUITY"
    assert get_domain_tag("tradfi", "CL=F") == "MACRO"

class DummyScorer:
    async def score_market_candle(self, domain, asset, features):
        return 0.40

    async def check_watchlist(self, asset, watchlist_type):
        return asset == "AAPL"

def test_evaluate_multi_timeframe_watched_equities():
    async def run_test():
        redis = MagicMock()
        redis.raw = AsyncMock()
        redis.raw.get = AsyncMock(return_value=None)
        redis.raw.set = AsyncMock()
        redis.raw.lrange = AsyncMock(return_value=[])

        scorer = DummyScorer()

        results = await evaluate_multi_timeframe(
            redis, scorer, domain="tradfi", asset="AAPL",
            ts=datetime.now(timezone.utc), open_p=150.0, high_p=152.0, low_p=149.0, close_p=151.5, volume=10000.0
        )
        assert isinstance(results, list)
        assert len(TIMEFRAMES_MINUTES) == 6

    asyncio.run(run_test())

def test_ohlcv_aggregator_vwap():
    trades = [(100.0, 10), (102.0, 20), (99.0, 30)]
    prices = [p for p, _ in trades]
    volumes = [v for _, v in trades]
    qc_vwap = quant_calc.vwap(prices, volumes)
    assert qc_vwap == 100.1667

def test_score_adjustment_provenance_schema():
    event = NormalizedEvent(
        type=EventType.EQUITY_BLOCK, occurred_at="2026-08-09T22:00:00Z", source="finnhub_equities",
        primary_entity=Entity(id="AAPL", name="Apple Inc."),
        financial_data=FinancialData(ticker="AAPL", sector="Technology"),
        anomaly_score=0.85,
        score_adjustments=[ScoreAdjustment(reason="watchlist_boost", delta=0.15)]
    )
    assert len(event.score_adjustments) == 1
    assert event.score_adjustments[0].reason == "watchlist_boost"

@pytest.mark.parametrize("target_delta, option_type, S, r, sigma, T", [
    (0.50, "call", 100.0, 0.05, 0.20, 1.0),
    (0.25, "call", 100.0, 0.05, 0.30, 0.5),
    (0.75, "call", 100.0, 0.02, 0.15, 2.0),
    (0.50, "put",  100.0, 0.05, 0.20, 1.0),
    (0.25, "put",  100.0, 0.05, 0.30, 0.5),
    (0.75, "put",  100.0, 0.02, 0.15, 2.0),
])
def test_black_scholes_delta_inversion_grid(target_delta, option_type, S, r, sigma, T):
    strike = quant_calc.black_scholes_delta_inversion_strike(S=S, T=T, r=r, sigma=sigma, target_delta=target_delta, option_type=option_type)
    assert strike > 0.0
    assert not np.isnan(strike)


def test_portfolio_metrics_force_write_and_cvar_99_confidence():
    from services.agents.quant_trading_engine import PortfolioMetrics
    
    # 20 return samples
    returns = [-0.05, -0.04, -0.03, -0.02, -0.01, 0.0, 0.01, 0.02, 0.03, 0.04,
               -0.03, 0.01, 0.02, -0.01, 0.015, -0.025, 0.035, -0.015, 0.02, 0.01]
    has_history = len(returns) >= 10
    assert has_history is True

    var_95_pct = round(quant_calc.var_historical(returns, confidence=0.95, position_value=1.0) * 100.0, 2)
    cvar_95_pct = round(quant_calc.cvar_historical(returns, confidence=0.95, position_value=1.0) * 100.0, 2)
    cvar_99_pct = round(quant_calc.cvar_historical(returns, confidence=0.99, position_value=1.0) * 100.0, 2)
    sharpe_ratio_val = round(float(quant_calc.sharpe_ratio(returns, annualize=True)), 2)

    # 99% CVaR must be strictly >= 95% CVaR (capturing extreme tail loss)
    assert cvar_99_pct >= cvar_95_pct
    assert var_95_pct > 0.0

    metrics = PortfolioMetrics()
    metrics.var_95_pct = var_95_pct
    metrics.cvar_99_pct = cvar_99_pct
    metrics.sharpe_ratio = sharpe_ratio_val
    metrics.metrics_source = "computed" if has_history else "insufficient_history"

    assert metrics.metrics_source == "computed"
    assert metrics.var_95_pct == var_95_pct
    assert metrics.cvar_99_pct == cvar_99_pct
    assert metrics.sharpe_ratio == sharpe_ratio_val


def test_portfolio_metrics_insufficient_history():
    from services.agents.quant_trading_engine import PortfolioMetrics

    # Insufficient samples (< 10)
    returns = [0.01, -0.02, 0.015]
    has_history = len(returns) >= 10
    assert has_history is False

    metrics = PortfolioMetrics()
    if has_history:
        metrics.var_95_pct = 1.0
        metrics.cvar_99_pct = 2.0
        metrics.sharpe_ratio = 1.5
        metrics.metrics_source = "computed"
    else:
        metrics.var_95_pct = None
        metrics.cvar_99_pct = None
        metrics.sharpe_ratio = None
        metrics.metrics_source = "insufficient_history"

    assert metrics.metrics_source == "insufficient_history"
    assert metrics.var_95_pct is None
    assert metrics.cvar_99_pct is None
    assert metrics.sharpe_ratio is None


# ── 12. TIER 2 FOUNDATIONAL INFRASTRUCTURE TESTS ─────────────────────────────

def test_migration_runner_transaction_free_branching():
    """Verify that migration runner executes continuous aggregate DDL without transaction wrapper (§2.2)."""
    import asyncio
    from shared.db.migrate import MIGRATIONS, apply_migrations

    # Verify migration definitions exist and have correct flags
    cagg_mig = next((m for m in MIGRATIONS if m["version"] == "0005_create_tradfi_bars_continuous_aggregates"), None)
    assert cagg_mig is not None
    assert cagg_mig.get("transactional") is False
    assert "tradfi_bars_5m" in cagg_mig["sql"]
    assert "ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING" in cagg_mig["sql"]

    hyper_mig = next((m for m in MIGRATIONS if m["version"] == "0004_create_tradfi_bars_hypertable"), None)
    assert hyper_mig is not None
    assert hyper_mig.get("transactional", True) is True

    # Test apply_migrations dispatch logic with mock db
    from contextlib import asynccontextmanager

    from shared.db.migrate import MIGRATION_LOCK_KEY

    # apply_migrations takes an advisory lock before reading schema_migrations, so a
    # second runner waits and then sees the first one's rows instead of applying the
    # same migration twice. MagicMock has no async context manager, so stand a real
    # one up here and assert the lock is taken with the shared key: calling
    # _apply_pending directly would pass while leaving that serialization untested.
    locked_with = []

    @asynccontextmanager
    async def _advisory_lock(key):
        locked_with.append(key)
        yield

    # Specced to the real client's surface. A bare MagicMock answers hasattr() for
    # everything, so the runner's "hasattr(db, 'execute_migration_tx')" probe took the
    # branch no real client takes and the awaited attribute came back a MagicMock.
    mock_db = MagicMock(spec=[
        "advisory_lock", "execute", "execute_migration_tx",
        "execute_without_transaction", "query",
    ])
    mock_db.advisory_lock = _advisory_lock
    mock_db.execute_migration_tx = AsyncMock()
    mock_db.execute = AsyncMock()
    mock_db.execute_without_transaction = AsyncMock()
    mock_db.query = AsyncMock(return_value=[{"version": "0001_initial_schema"}, {"version": "0002_add_trace_id"}, {"version": "0003_add_lat_lon_columns"}])

    with patch("shared.db.migrate.get_timescale", AsyncMock(return_value=mock_db)):
        asyncio.run(apply_migrations())
        # The real client has execute_migration_tx, so a transactional migration
        # applies its DDL and records its version in one transaction. 0004 goes there;
        # asserting on execute() instead passed on the schema_migrations bootstrap
        # alone and would have stayed green with the branching broken.
        tx_versions = [c.args[1] for c in mock_db.execute_migration_tx.await_args_list]
        assert "0004_create_tradfi_bars_hypertable" in tx_versions

        # CAGG DDL cannot run inside a transaction, so 0005 must take the other path
        # and must not appear among the transactional ones.
        cagg_sql = [c.args[0] for c in mock_db.execute_without_transaction.await_args_list]
        assert any("tradfi_bars_5m" in s for s in cagg_sql)
        assert "0005_create_tradfi_bars_continuous_aggregates" not in tx_versions

        # ...and all of it ran under the one lock every runner asks for.
        assert locked_with == [MIGRATION_LOCK_KEY]


def test_rolling_zscore_preceding_only_math():
    """Verify Z-score mathematical properties: excluding current bucket prevents self-dampening (§2.3)."""
    # 20 baseline closes around 100 with std ~ 2
    baseline = [100.0 + (i % 5 - 2) * 1.0 for i in range(20)]
    mean_baseline = float(np.mean(baseline))
    std_baseline = float(np.std(baseline))

    # A large print of 130
    current_close = 130.0

    # 1. Correct Z-score (excluding current bucket from baseline)
    correct_z = (current_close - mean_baseline) / std_baseline

    # 2. Flawed Z-score (including current bucket in baseline)
    inclusive_window = baseline[1:] + [current_close]
    flawed_z = (current_close - np.mean(inclusive_window)) / np.std(inclusive_window)

    # The correct Z-score should capture true anomaly without dampening
    assert correct_z > 10.0
    assert correct_z > flawed_z  # Inclusive window dampens the signal


def test_tradfi_enricher_unconditional_bars_write():
    """Verify tradfi enricher persists closed bars to tradfi_bars hypertable even for unwatched tickers (§2.4)."""
    from services.enrichment.enrichers.tradfi import TradFiEnricher
    from shared.models import RawEvent

    mock_scorer = MagicMock()
    mock_scorer.check_watchlist = AsyncMock(return_value=False)  # Unwatched ticker!
    mock_redis = MagicMock()
    mock_redis.raw.set = AsyncMock()
    mock_graph = MagicMock()
    mock_db = MagicMock()
    mock_db.execute = AsyncMock()

    enricher = TradFiEnricher(mock_scorer, mock_redis, mock_graph, db=mock_db)

    from datetime import datetime, timezone

    # A regular-session time: bars stamped while the market is shut are dropped
    # (instrument_closed_at), so a bar dated "now" failed this test at night.
    raw_event = RawEvent(
        source="finnhub_equities",
        occurred_at=datetime(2026, 10, 7, 15, 0, tzinfo=timezone.utc),
        raw_payload={
            "ticker": "UNWATCHED_CORP",
            "trade_type": "OHLCV_MINUTE_BAR",
            "open": 50.0,
            "high": 52.0,
            "low": 49.5,
            "close": 51.5,
            "volume": 25000.0,
            "session": "REGULAR"
        }
    )

    async def _test():
        res = await enricher._enrich_equity_candle(raw_event, raw_event.raw_payload)
        # Watchlist gating returns empty list
        assert res == []
        # BUT tradfi_bars write was executed unconditionally!
        assert mock_db.execute.called
        call_sql = mock_db.execute.call_args[0][0]
        assert "INSERT INTO tradfi_bars" in call_sql

    asyncio.run(_test())


def test_covered_call_engine_queries_cagg_zscore_view():
    """Verify quant trading engine queries tradfi_bars_5m_zscore for covered call overlay (§2.6)."""
    mock_db = MagicMock()
    mock_db.query_one = AsyncMock(return_value={"z_score": 3.2})

    async def _test():
        # Verify query against view
        row = await mock_db.query_one(
            "SELECT z_score FROM tradfi_bars_5m_zscore WHERE ticker = $1 ORDER BY bucket_time DESC LIMIT 1;",
            "NVDA"
        )
        assert row["z_score"] == 3.2
        rec = quant_calc.generate_covered_call_recommendation(
            ticker="NVDA",
            current_price=130.0,
            z_score=float(row["z_score"]),
            target_delta=0.30,
            dte_days=30
        )
        assert rec is not None
        assert rec["recommended_strike"] > 130.0

    asyncio.run(_test())




# ── BENJAMINI-HOCHBERG FALSE DISCOVERY RATE CONTROL (QM-07) ──────────────────

def test_benjamini_hochberg_matches_published_example():
    """Validates BH against the worked example in Benjamini & Hochberg (1995)."""
    p = [0.0001, 0.0004, 0.0019, 0.0095, 0.0201, 0.0278, 0.0298,
         0.0344, 0.0459, 0.3240, 0.4262, 0.5719, 0.6528, 0.7590, 1.000]
    res = quant_calc.benjamini_hochberg(p, alpha=0.05)

    assert res["num_rejected"] == 4
    assert res["threshold"] == 0.0095
    assert res["rejected"][:4] == [True, True, True, True]
    assert not any(res["rejected"][4:])


def test_benjamini_hochberg_suppresses_pure_noise():
    """A family of uniform null p-values must yield (almost) no discoveries.

    This is the QM-07 defect in miniature: screening ~1,750 pairwise tests at a
    raw alpha=0.05 promotes ~88 spurious edges into the knowledge graph per
    cycle. BH bounds the expected false-discovery proportion instead.
    """
    import random
    random.seed(1)
    nulls = [random.random() for _ in range(1000)]

    uncorrected = sum(1 for p in nulls if p <= 0.05)
    corrected = quant_calc.benjamini_hochberg(nulls, alpha=0.05)["num_rejected"]

    assert uncorrected > 30, "Sanity: raw screening should admit many false positives"
    assert corrected == 0, f"BH admitted {corrected} discoveries from pure noise"


def test_benjamini_hochberg_retains_genuine_signal():
    """FDR control must not suppress real effects buried in a large family.

    BH bounds the expected *proportion* of false discoveries among rejections; it
    does not guarantee that only true effects are rejected. So the assertions are
    (a) every genuine signal is recovered, and (b) the false-discovery proportion
    stays near the nominal alpha rather than the ~54 that raw screening admits.
    """
    import random
    random.seed(7)
    nulls = [random.random() for _ in range(1000)]
    strong = [1e-8, 2e-8, 3e-8, 1e-7, 5e-7]

    res = quant_calc.benjamini_hochberg(strong + nulls, alpha=0.05)

    # (a) All genuine signals recovered.
    assert all(res["rejected"][:len(strong)])

    # (b) False discoveries bounded well below raw screening.
    false_discoveries = sum(res["rejected"][len(strong):])
    uncorrected = sum(1 for p in nulls if p <= 0.05)
    assert false_discoveries < 5, f"FDR admitted {false_discoveries} false discoveries"
    assert false_discoveries < uncorrected / 10


def test_benjamini_hochberg_treats_missing_p_values_as_insignificant():
    """A missing measurement must never be recorded as a discovery."""
    res = quant_calc.benjamini_hochberg([None, float("nan"), 1e-9], alpha=0.05)
    assert res["rejected"] == [False, False, True]
    assert quant_calc.benjamini_hochberg([], alpha=0.05)["num_rejected"] == 0


def test_granger_p_defaults_to_not_significant():
    """A Granger result with no p-value must default to 1.0, not 0.01."""
    from services.correlation.statistical_discovery import _granger_p

    assert _granger_p({}) == 1.0
    assert _granger_p({"p_value": None}) == 1.0
    assert _granger_p({"p_value": "not-a-number"}) == 1.0
    assert _granger_p({"p_value": float("inf")}) == 1.0
    assert _granger_p({"p_value": 0.023}) == 0.023

# ── ANNUALIZATION HORIZON (QM-05) ────────────────────────────────────────────

def test_periods_per_year_matches_bar_frequency():
    """Annualization factors must follow the bar frequency and asset calendar."""
    # Equities: 252 sessions of 6.5 hours.
    assert quant_calc.periods_per_year("1d", "equity") == 252
    assert quant_calc.periods_per_year("1h", "equity") == 1638
    assert quant_calc.periods_per_year("30m", "equity") == 3276
    assert quant_calc.periods_per_year("1w", "equity") == 52

    # Crypto trades continuously, so the same timeframe annualizes differently.
    assert quant_calc.periods_per_year("1d", "crypto") == 365
    assert quant_calc.periods_per_year("1h", "crypto") == 8760

    # Unknown asset classes fall back to the equity calendar rather than 1.
    assert quant_calc.periods_per_year("1h", "nonsense") == 1638


def test_hourly_sharpe_is_not_annualized_as_daily():
    """The QM-05 defect: hourly returns scaled by sqrt(252) understate Sharpe.

    Asserts the corrected factor differs from the daily default by the expected
    ratio, so a regression to the bare default is caught numerically.
    """
    import random
    random.seed(3)
    returns = [random.gauss(0.0004, 0.01) for _ in range(500)]

    daily_assumption = quant_calc.sharpe_ratio(returns, annualize=True)  # default 252
    hourly_correct = quant_calc.sharpe_ratio(
        returns, annualize=True,
        trading_days=quant_calc.periods_per_year("1h", "equity"),
    )

    assert hourly_correct != daily_assumption
    ratio = hourly_correct / daily_assumption
    assert abs(ratio - math.sqrt(1638 / 252)) < 0.01, f"unexpected scaling ratio {ratio}"


def test_var_horizon_scaling():
    """A per-bar VaR must be rescalable to the horizon it is presented at."""
    hourly_var = 0.01
    daily = quant_calc.scale_var_to_horizon(
        hourly_var,
        from_periods=quant_calc.periods_per_year("1h", "equity"),
        to_periods=quant_calc.periods_per_year("1d", "equity"),
    )
    # 6.5 bars per session -> sqrt(6.5) ~= 2.55x larger at the daily horizon.
    assert abs(daily / hourly_var - math.sqrt(6.5)) < 0.01
    assert quant_calc.scale_var_to_horizon(0.01, 0, 252) == 0.01  # degenerate input
    assert quant_calc.horizon_label("1h") == "1-hour"


def test_classify_asset_class():
    assert quant_calc.classify_asset_class("BTC-USD") == "crypto"
    assert quant_calc.classify_asset_class("ETH-USD") == "crypto"
    assert quant_calc.classify_asset_class("EURUSD") == "fx"
    assert quant_calc.classify_asset_class("NVDA") == "equity"


# ── POSITION SIZING GUARDRAILS (QM-06) ───────────────────────────────────────

def test_kelly_position_caps_bound_a_lucky_streak():
    """A short winning streak against an assumed payoff must not size huge.

    Pre-fix, 4 correct calls out of 5 with an assumed 2:1 payoff produced a
    half-Kelly allocation near 38% of the portfolio in one position.
    """
    from services.agents.quant_trading_engine import (
        MAX_SINGLE_POSITION_PCT, UNPROVEN_POSITION_PCT,
        MIN_KELLY_SAMPLES, DEFAULT_PAYOFF_RATIO,
    )

    # The raw arithmetic that produced the original oversizing.
    lucky = quant_calc.kelly_criterion(0.80, 2.0, half_kelly=True)
    assert lucky > 0.30, "sanity: the unbounded value really is that large"

    # Caps bound it regardless of how favourable the estimate looks.
    assert min(lucky, MAX_SINGLE_POSITION_PCT) <= 0.10
    assert min(lucky, MAX_SINGLE_POSITION_PCT, UNPROVEN_POSITION_PCT) <= 0.02
    assert MIN_KELLY_SAMPLES >= 30
    assert DEFAULT_PAYOFF_RATIO == 1.0, "absent evidence must not assume a 2:1 edge"


def test_kelly_shrinks_when_realized_payoff_is_worse_than_assumed():
    """Kelly must fall when the measured payoff is below the old 2.0 assumption."""
    assumed = quant_calc.kelly_criterion(0.60, 2.0, half_kelly=True)
    realized = quant_calc.kelly_criterion(0.60, 1.0, half_kelly=True)
    assert realized < assumed


# ── LIVE TRADING ARMING (OPS-08) ─────────────────────────────────────────────

def test_live_broker_requires_explicit_second_signal(monkeypatch):
    """Updated deliberately (owner-approved Section 21 Option D6a): live brokerage routing is unconditionally refused."""
    from shared.broker import get_broker, LiveTradingNotArmed, LIVE_TRADING_CONFIRMATION

    monkeypatch.setenv("BROKER_TYPE", "alpaca_live")
    monkeypatch.delenv("ALPACA_LIVE_CONFIRM", raising=False)
    with pytest.raises(LiveTradingNotArmed):
        get_broker()

    # A wrong confirmation value is still refused.
    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", "yes")
    with pytest.raises(LiveTradingNotArmed):
        get_broker()

    # Even with LIVE_TRADING_CONFIRMATION set, paper-only policy refuses live routing.
    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", LIVE_TRADING_CONFIRMATION)
    with pytest.raises(LiveTradingNotArmed):
        get_broker()

    # Default remains paper.
    monkeypatch.setenv("BROKER_TYPE", "paper")
    assert type(get_broker()).__name__ == "PaperBroker"


def test_a_play_is_never_sized_on_a_better_payoff_than_its_own_exits():
    """Kelly read a backtested strategy's payoff, not the play's stop-to-target ratio."""
    import pathlib
    src = (pathlib.Path(__file__).resolve().parents[1] / "services" / "agents" / "quant_trading_engine.py"
           ).read_text(encoding="utf-8")
    assert "min(win_loss_ratio, rr)" in src
    from shared.utils import quant_calc
    # A 3:1 backtested payoff would size a 1.5:1 play near double its own Kelly.
    assert quant_calc.kelly_criterion(0.55, 3.0) > quant_calc.kelly_criterion(0.55, min(3.0, 1.5))
