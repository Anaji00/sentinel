"""Audit fixes of 28 Nov 2026 and the record-only dissimilarity index."""
import asyncio
import inspect
from datetime import date, timedelta

import numpy as np
import pytest

from services.agents import factor_engine as fe
from shared.broker.alpaca import AlpacaBroker
from shared.utils import factor_model as fm
from shared.utils import model_drift as md


def test_a_failed_clock_request_is_an_error_not_a_closed_market(monkeypatch):
    class Response:
        status = 503

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class Session(Response):
        def __init__(self, **kw):
            pass

        def get(self, *a, **k):
            return Response()

    monkeypatch.setattr("shared.broker.alpaca.aiohttp.ClientSession", Session)
    with pytest.raises(RuntimeError, match="clock"):
        asyncio.run(AlpacaBroker("k", "s").is_market_open())


def test_a_run_without_a_monthly_horizon_removes_the_old_monthly_key():
    src = inspect.getsource(fe.FactorEngine.run_once)
    assert 'if "monthly" not in horizon_scores:' in src and 'raw.delete(factor_scores_key("monthly"))' in src
    assert src.index("await raw.set(FACTOR_REPORT_KEY") < src.index("self._record_dissimilarity(panel)") < src.rindex("self._run_lab(")


def _rows(n, shift=0.0, seed=1):
    return np.random.default_rng(seed).uniform(-0.5, 0.5, size=(n, 6)) + shift


def test_stocks_unlike_anything_in_training_score_higher_and_are_named():
    train = _rows(600)
    today = np.vstack([_rows(40, seed=2), _rows(2, shift=3.0, seed=3)])
    names = [f"N{i}" for i in range(40)] + ["ODD1", "ODD2"]
    out = md.di_report(train, [_rows(40, seed=s) for s in range(4, 8)], today, names)
    assert out["applied"] is False and out["names"] == 42 and set(list(out["most_unlike"])[:2]) == {"ODD1", "ODD2"}
    assert out["max"] > 3 * out["median"] and len(out["reference_medians"]) == 4
    shifted = md.di_report(train, [_rows(40, seed=s) for s in range(4, 8)], _rows(40, shift=1.0, seed=9), names[:40])
    assert shifted["median_percentile_of_reference"] == 1.0


def _panel(sessions, tickers=60):
    rng = np.random.default_rng(5)
    names = [f"T{i:02d}" for i in range(tickers - 1)] + ["SPY"]
    close = 50.0 * np.exp(np.cumsum(rng.normal(0, 0.02, size=(sessions, tickers)), axis=0))
    volume = np.full((sessions, tickers), 5e6) * rng.uniform(0.8, 1.2, size=(sessions, tickers))
    dates = [date(2020, 1, 1) + timedelta(days=i) for i in range(sessions)]
    return fm.Panel(dates, names, close.astype(np.float32), (close * 1.01).astype(np.float32), volume.astype(np.float32), {})


def test_the_record_is_built_from_a_panel_and_is_withheld_when_history_is_short():
    out = md.di_record(_panel(900))
    assert out is not None and out["as_of"] == str(_panel(900).dates[-1]) and out["train_rows"] >= md.DI_MIN_TRAIN_ROWS and out["median"] > 0
    assert md.di_record(_panel(320)) is None


def test_a_failed_record_never_reaches_the_publish():
    engine = object.__new__(fe.FactorEngine)

    class Db:
        async def execute(self, *a):
            raise AssertionError("not reached")

    engine.db = Db()
    asyncio.run(engine._record_dissimilarity(None))              # a panel that cannot be read is counted and swallowed
