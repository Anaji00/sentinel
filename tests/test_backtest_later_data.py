"""tests/test_backtest_later_data.py: a backtest that passes says so of the bars it was tried on, and shows the later part by itself (24 Dec 2026)."""
from services.reasoning import strategy_backtester as sb


def _trades(returns, start=0):
    return [{"entry_time": start + i, "pnl_pct": r} for i, r in enumerate(returns)]


def test_only_later_trades_are_counted():
    out = sb.later_data(_trades([5.0] * 60) + _trades([-1.0, -2.0] * 10, start=75), list(range(100)))
    assert out["trades"] == 20 and out["mean_return_pct"] == -1.5 and out["holds"] is False


def test_a_steady_later_gain_holds_and_a_few_trades_say_nothing():
    assert sb.later_data(_trades([1.0, 2.0] * 10, start=75), list(range(100)))["holds"] is True
    assert sb.later_data(_trades([1.0, 2.0] * 4, start=75), list(range(100)))["holds"] is None


def test_the_report_carries_it_and_approves_nothing_for_live():
    bars = [{"timestamp": f"t{i:04d}", "open": p, "high": p * 1.01, "low": p * 0.99, "close": p, "volume": 1000.0}
            for i, p in enumerate(100.0 * 1.004 ** (i % 40) for i in range(400))]
    for strategy in ("momentum_trend", "mean_reversion", "covered_call"):
        gate = sb.StrategyBacktester().backtest_strategy("X", bars, strategy, timeframe="1d")["validation_gate"]
        assert gate["status"] in ("PASSED_IN_SAMPLE", "REJECTED_GATED") and "holds" in gate["later_data"]
