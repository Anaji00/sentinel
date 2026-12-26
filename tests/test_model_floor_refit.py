"""The floor refit: the corrected mask changes only the floor, the placebo drops as many stock-days, and the study sees a planted flaw."""
from datetime import date, timedelta

import numpy as np
import pytest

from scripts import study_model_floor_refit as s
from shared.utils import factor_model as fm


def _panel(T=420, N=80, seed=1):
    rng = np.random.default_rng(seed)
    mkt = rng.normal(0.0003, 0.008, T)
    close = 30 * np.exp(np.cumsum(0.8 * mkt[:, None] + rng.normal(0, 0.015, (T, N)), axis=0))
    volume = rng.lognormal(14, 0.3, (T, N)) * np.linspace(1, 3, N)
    tickers = [f"T{j:03d}" for j in range(N - 1)] + ["SPY"]
    return fm.Panel([date(2020, 1, 1) + timedelta(days=i) for i in range(T)], tickers, close.astype(np.float32), (close * 1.01).astype(np.float32),
                    volume.astype(np.float32), {"open": close.astype(np.float32), "borrowable": np.ones(N, dtype=bool), "not_a_stock": np.zeros(N, dtype=bool)})


def test_only_the_floor_changes():
    p = _panel()
    assert (s.own_price_mask(p, s.raw_factors(p.dates, p.tickers, {})) == fm.tradable(p)).all()
    ex = p.dates[300]
    own = s.own_price_mask(p, s.raw_factors(p.dates, p.tickers, {"T005": [(ex, 0.01)], "T006": [(ex, 4.0)]}))   # 1-for-100 reverse, 4-for-1 forward
    live = fm.tradable(p)
    assert live[100, 5] and not own[:300, 5].any() and (own[300:, 5] == live[300:, 5]).all()
    assert (np.delete(own, 5, axis=1) == np.delete(live, 5, axis=1)).all()


def test_a_placebo_drops_as_many_stock_days_from_other_names():
    p = _panel()
    live = fm.tradable(p)
    own = live.copy()
    own[100:160, 5] = False
    got = s.placebo_mask(live, own, np.random.default_rng(0))
    assert (live & ~got).sum() == 60 and (got[:, 5] == live[:, 5]).all() and not (got & ~live).any()


def test_the_registered_rule():
    up = {o: 0.1 for o in s.OFFSETS}
    assert s.verdict(up, [0.02, -0.03, 0.01], False)["material"] is True
    assert s.verdict(up, [0.02, -0.12, 0.01], False)["material"] is False              # chance alone moves it further
    assert s.verdict({**up, 0: -0.1, 5: -0.1, 10: -0.1}, [0.0] * 3, False)["material"] is False
    assert s.verdict({o: 0.01 for o in s.OFFSETS}, [0.0] * 3, True)["material"] is True
    assert s.verdict({0: 0.1}, [0.0] * 3, False)["material"] is None and s.verdict(up, [0.0], False)["material"] is None


def test_the_readers_cannot_write():
    assert [m for m in dir(s._ReadOnly) + dir(s._AssetListOnly) if not m.startswith("_")] == ["query", "get"]


def test_the_study_runs_end_to_end(monkeypatch):
    monkeypatch.setattr(fm, "MIN_NAMES", 20)
    p = _panel(T=1000, N=90)
    live = fm.tradable(p)
    same = s.study(p, {"today": live, "own price": live.copy(), **{f"placebo {k}": live.copy() for k in (1, 2, 3)}}, ["ridge"], "ridge", draws=50)
    assert set(same["change"].values()) == {0.0} and same["placebo_changes"] == [0.0] * 3 and same["verdict"]["material"] is False
    assert same["live_calendar"]["ridge"]["today"] == same["live_calendar"]["ridge"]["own price"]
    own = live.copy()
    own[:, 40:60] = False
    moved = s.study(p, {"today": live, "own price": own, **{f"placebo {k}": live.copy() for k in (1, 2, 3)}}, ["ridge"], "ridge", draws=50)
    assert any(v != 0 for v in moved["change"].values())
    at = moved["net_sharpe_per_calendar"][0]
    assert moved["change"][0] == pytest.approx(at["own price"] - at["today"], abs=1e-4)


def test_a_second_fit_on_the_same_rows_is_the_first_one():
    rng = np.random.default_rng(3)
    X, d = rng.normal(size=(400, 4)).astype(np.float32), np.repeat(np.arange(4), 100)
    y = X[:, 0] * 0.1
    plain = fm._fit
    with s.reused_fits() as kept:
        a, b, c = (fm._make("ridge") for _ in range(3))
        fm._fit("ridge", a, X, y, d)
        fm._fit("ridge", b, X, y, d)
        fm._fit("ridge", c, X, -y, d)
        assert len(kept) == 2 and (a.coef_ == b.coef_).all() and (a.coef_ == -c.coef_).all()
    assert fm._fit is plain
