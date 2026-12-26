"""The base-rate study: its trend labels are the stock page's own, its statistics see a planted effect and nothing else."""
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from scripts import study_price_base_rates as s
from shared.utils.stock_signals import detect_stock_trend_and_regime


def _bars(rng, n, drift=0.0, vol=0.02):
    c = 50 * np.exp(np.cumsum(rng.normal(drift, vol, n)))
    o = np.concatenate([[c[0]], c[:-1]]) * np.exp(rng.normal(0, 0.003, n))
    return o, np.maximum(o, c) * 1.002, np.minimum(o, c) * 0.998, c, rng.lognormal(14, 0.6, n)


@pytest.mark.parametrize("seed", range(6))
def test_trend_labels_match_the_stock_page(seed):
    rng = np.random.default_rng(seed)
    _, _, _, c, v = _bars(rng, 260, drift=0.002 * (seed - 2), vol=0.008 + 0.006 * seed)
    got = s.regimes(c, v)
    for i in range(64, 260):
        page = detect_stock_trend_and_regime("X", closes=c[i - 64:i + 1].tolist(), volumes=v[i - 64:i + 1].tolist())["regime"]
        assert [k for k, m in got.items() if m[i]] == [page], i


def _run(plant: float, names=60, n=700):
    rng = np.random.default_rng(5)
    spy = 100 * np.exp(np.cumsum(rng.normal(0, 0.008, n)))
    tally, drops = s.Tally(n), defaultdict(int)
    for _ in range(names):
        o, h, lo, c, v = _bars(rng, n)
        for i in rng.choice(np.arange(70, n - 25), 8, replace=False):
            o[i:] *= 1.07
            h[i:], lo[i:], c[i:] = h[i:] * 1.07, lo[i:] * 1.07, c[i:] * 1.07
            for a in (o, h, lo, c):
                a[i + 1:] *= 1 + plant
        h, lo = np.maximum(h, np.maximum(o, c)), np.minimum(lo, np.minimum(o, c))
        s.one_ticker(tally, np.arange(n), o, h, lo, c, v, spy, {}, None, None, n, drops)
    out = {k: tally.report(k, "any", n // 2) for k in tally.n}
    s.supported(out)
    return out


def test_a_planted_fall_after_a_gap_is_found_and_none_is_invented():
    planted, clean = _run(-0.03)["gap_up 5-10%"]["1d"], _run(0.0)["gap_up 5-10%"]["1d"]
    assert planted["mean_vs_other_stocks_pct"] == pytest.approx(-3.0, abs=0.5) and planted["supported"] and planted["fell"] > 80
    assert abs(clean["mean_vs_other_stocks_pct"]) < 0.5 and not clean["supported"]


def test_a_stock_that_stops_trading_earns_its_last_price():
    rng, n = np.random.default_rng(1), 200
    o, h, lo, c, v = _bars(rng, 100)
    c[-1] = c[-2] * 0.5
    lo[-1] = c[-1]
    tally, drops = s.Tally(n), defaultdict(int)
    s.one_ticker(tally, np.arange(100), o, h, lo, c, v, np.full(n, 100.0), {}, None, None, n, drops)
    assert tally.n["any"][2][98] == 1 and tally.sum["any"][2][98] == pytest.approx(-0.5)
    assert drops["no_later_price"] == 3           # the last bar has nothing after it, at any of the three horizons


def test_an_unadjusted_split_is_not_a_gap():
    assert s.looks_like_split(np.array([0.5, 2.0, 0.1, 1.07, 0.88])).tolist() == [True, True, True, False, False]


def test_a_filing_after_the_close_belongs_to_the_next_session():
    days = [date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]
    assert s.filing_session(datetime(2026, 12, 21, 20, 0, tzinfo=timezone.utc), days, {}) == 0
    assert s.filing_session(datetime(2026, 12, 21, 21, 5, tzinfo=timezone.utc), days, {}) == 1


def test_an_insider_cluster_is_dated_when_it_was_filed():
    d = date(2026, 3, 2)
    rows = [(d, d, "a", 1e5), (d + timedelta(3), d, "b", 1e5), (d + timedelta(5), d + timedelta(1), "c", 1e5), (d + timedelta(6), d, "e", 1e5)]
    assert s.clusters(rows) == [d + timedelta(5)]
    assert s.clusters(rows[:2]) == []


def test_the_price_floor_reads_the_price_of_the_day_not_the_split_adjusted_one():
    days = [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)]
    assert s.raw_factor(days, [(date(2026, 1, 7), 0.01)]).tolist() == [0.01, 0.01, 1.0]          # 1-for-100 reverse split
    rng, n = np.random.default_rng(2), 160
    o, h, lo, c, v = _bars(rng, n)
    tally, drops = s.Tally(n), defaultdict(int)
    s.one_ticker(tally, np.arange(n), o, h, lo, c, v, np.full(n, 100.0), {}, None, None, n, drops, np.full(n, 0.01))
    assert not tally.n["any"].any() and tally.n["floor $3: passes only on the adjusted price"][0].sum() > 50


def test_volatile_stocks_are_compared_with_volatile_stocks():
    rng, n = np.random.default_rng(3), 500
    tally, drops = s.Tally(n), defaultdict(int)
    for k in range(60):                                   # the volatile half falls every day, whatever happened the day before
        o, h, lo, c, v = _bars(rng, n, drift=-0.004 if k % 2 else 0.0, vol=0.04 if k % 2 else 0.008)
        s.one_ticker(tally, np.arange(n), o, h, lo, c, v, np.full(n, 100.0), {}, None, None, n, drops)
    cell = tally.report("day_up 8-15%", "any", n // 2)["5d"]
    assert cell["mean_vs_other_stocks_pct"] < -0.5 and abs(cell["mean_vs_equally_volatile_pct"]) < 0.35


def test_the_model_floor_counts_names_only_a_later_split_let_in(monkeypatch):
    monkeypatch.setattr(s, "MODEL_NAMES", 40)
    T, n, rng = 400, 60, np.random.default_rng(3)
    close = (20 * np.exp(np.cumsum(rng.normal(0, 0.01, (T, n)), axis=0))).astype(np.float32)
    dollars = np.tile(np.linspace(1e7, 2e7, n, dtype=np.float32), (T, 1))
    factor = np.ones((T, n), dtype=np.float32)
    factor[:, -1] = 0.01                       # $200 stored was $2 that day: a 1-for-100 reverse split came later
    close[:, -1] = 4 * np.exp(0.01 * (T - np.arange(T)))
    out = s.model_floor(close, dollars, factor, [2020] * T)
    days = T - s.MODEL_HORIZON - 253
    year = out["by_year"][2020]
    assert (year["days"], year["names"], year["only on the adjusted price"]) == (days, 40 * days, days)
    assert "only on the day's own price" not in out["after_21_sessions_vs_the_rest"]
    whole = out["mean_21_session_return"]["whole universe"]
    assert whole["adjusted_pct"] < whole["own_price_pct"]
    same = s.model_floor(close, dollars, np.ones_like(factor), [2020] * T)
    assert not same["after_21_sessions_vs_the_rest"] and same["mean_21_session_return"]["whole universe"]["difference_pct"] == 0


def test_each_kind_of_filing_is_counted_apart_from_a_results_release():
    rows = [(5, "Material 8-K Event for X: 4.01: Changes in Registrant's Certifying Accountant. Filed on 2026-03-02."),
            (6, "Material 8-K Event for X: 2.02: Results; 5.02: Departure of Directors. Filed on 2026-03-03."),
            (7, "Material 8-K Event for X: 5.02: Departure of Directors; 9.01: Exhibits."), (1, "Material 8-K Event for X: 4.01: too early")]
    assert {k: v.tolist() for k, v in s.filing_kinds(rows, 3).items()} == {
        "8-K 4.01 auditor_change": [5], "8-K 2.02 earnings_release": [6], "8-K 5.02 officer_change": [7]}


def test_the_usual_five_day_move_holds_about_two_thirds_of_an_ordinary_stock():
    rng, n = np.random.default_rng(4), 600
    tally, drops = s.Tally(n), defaultdict(int)
    for _ in range(80):
        o, h, lo, c, v = _bars(rng, n)
        s.one_ticker(tally, np.arange(n), o, h, lo, c, v, np.full(n, 100.0), {}, None, None, n, drops)
    out = s.swing_report(tally)
    assert out["all"]["n"] == sum(x["n"] for k, x in out.items() if k != "all") == tally.n["any"][s.HORIZONS.index(5)].sum()
    assert 64 < out["all"]["inside"] < 70 and 0.95 < out["all"]["multiple_holding_68pct"] < 1.1
    assert 1.6 < out["all"]["multiple_holding_90pct"] < 1.85
