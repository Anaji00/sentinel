"""Phase 5 gaps closed on 30 Nov 2026: option surface, retired skew vote, rank-IC objective, labels, graph cache, burst hygiene, direction and
commodity links."""
import asyncio
import math
from datetime import date, timedelta

import numpy as np
import pytest

from shared.utils import gex as gx
from shared.utils import lead_lag as ll
from shared.utils import neighborhood_cache as nc
from shared.utils import option_chain as oc
from shared.utils import option_iv as oiv
from shared.utils import options_model as om
from shared.utils import rank_ic_objective as ric
from shared.utils import shock_ledger as sl
from shared.utils import signal_matrix as sm
from shared.utils import triple_barrier as tb
from services.correlation.hawkes_correlator import collapse_bursts

DAY = date(2026, 11, 27)


def _occ(expiry, right, strike):
    return f"XYZ{expiry:%y%m%d}{right}{int(strike * 1000):08d}"


def _option(days, right, strike, iv, oi, delta=0.5, gamma=0.02, volume=10):
    return {"option": _occ(DAY + timedelta(days=days), right, strike), "iv": iv, "open_interest": oi, "delta": delta if right == "C" else -delta,
            "gamma": gamma, "volume": volume}


def _chain():
    rows = [_option(30, "C", 106, 0.50, 100, 0.25), _option(30, "C", 112, 0.60, 300, 0.15), _option(120, "C", 118, 0.40, 100, 0.2),
            # junk the band must refuse; delta 0.95 keeps it from being read as the at-the-money contract
            _option(30, "C", 104, 9.0, 999, 0.95), _option(30, "C", 106.5, 6.0, 999, 0.95), _option(30, "C", 125, 0.9, 999, 0.95),
            _option(3, "C", 110, 0.9, 999, 0.95), _option(400, "C", 110, 0.9, 999, 0.95), _option(30, "P", 110, 0.9, 999, 0.95),
            _option(30, "C", 100, 0.30, 50), _option(30, "P", 100, 0.32, 50), _option(60, "C", 100, 0.36, 50), _option(60, "P", 100, 0.38, 50),
            _option(30, "P", 95, 0.34, 50, 0.25), _option(30, "C", 105, 0.31, 50, 0.25)]
    rows += [_option(20, "C", 100 + k, 0.35, 10) for k in range(0, 4)] + [_option(20, "P", 100 - k, 0.35, 10) for k in range(1, 20)]
    return {"data": {"options": rows, "current_price": 100.0, "iv30": 31.0}}


def test_otm_call_iv_takes_only_calls_in_the_money_band_and_weights_by_open_interest():
    got = oc.summarize(_chain(), DAY, rv20=0.2)
    # 106 (oi 100), 112 (300), 118 (100); the 104 and 125 strikes, the 3 and 400 day expiries, the put and the IV of 6 are out
    # and the 105 strike, which sits on the lower edge of the band (inclusive)
    assert got["otm_call_iv"] == pytest.approx((0.50 * 100 + 0.60 * 300 + 0.40 * 100 + 0.31 * 50) / 550, abs=1e-5)
    assert got["otm_call_contracts"] == 4
    assert got["iv_term_30_60"] is not None and got["iv_term_30_60"] > 0
    assert got["oi_gamma"] == pytest.approx(0.02) and -1 < got["oi_delta"] < 1 and got["net_vanna"] is not None


def test_vanna_matches_the_slope_of_delta_in_volatility():
    s, k, t, v, h = 100.0, 110.0, 0.25, 0.4, 1e-5
    numeric = (oiv.bs_delta("C", s, k, t, 0.0, v + h) - oiv.bs_delta("C", s, k, t, 0.0, v - h)) / (2 * h)
    assert oiv.vanna(s, k, t, v) == pytest.approx(numeric, rel=1e-5)
    assert gx.net_vanna(100.0, [("C", 110.0, 10.0, 0.4, 0.25)] * 5) is None


def test_the_daily_bar_fallback_recovers_the_volatility_it_was_priced_with():
    contracts = [(DAY + timedelta(days=60), k, "C", oiv.bs_price("C", 100.0, k, 60 / 365.0, oiv.RISK_FREE, 0.45), 20.0) for k in (106.0, 110.0, 115.0)]
    assert oiv.otm_call_iv_from_closes(DAY, 100.0, contracts) == pytest.approx(0.45, abs=1e-3)
    assert oiv.otm_call_iv_from_closes(DAY, 100.0, contracts[:2]) is None


def test_put_skew_no_longer_votes_either_way():
    for skew, pct in ((0.20, 0.99), (0.001, 0.01), (0.20, None)):
        m = sm.Matrix("X")
        sm.options_signals(m, {"iv_skew": skew}, [], {}, None, "now", {"iv_skew": pct})
        signal = next(s for s in m.signals if s.name.startswith("IV skew"))
        assert signal.direction == 0 and signal.status == "context"


def test_gamma_routes_the_recent_move_and_the_classifier_refuses_a_short_history():
    assert om.routed_move(om.gex_regime_sign(5.0, None, None), 0.04) == -0.04
    assert om.routed_move(om.gex_regime_sign(5.0, 90.0, 100.0), 0.04) == 0.04       # below the flip: negative gamma
    assert om.routed_move(None, 0.04) is None
    row = om.feature_row({"otm_call_iv": 0.5, "spot": 105.0, "gamma_flip": 100.0, "net_gex": 1.0}, 0.02)
    assert row[0] == 0.5 and row[om.SURFACE_FEATURES.index("gex_routed_move")] == -0.02 and math.isnan(row[om.SURFACE_FEATURES.index("vrp")])
    n = 400
    out = om.train_walk_forward(np.zeros((n, len(om.SURFACE_FEATURES))), np.zeros(n), np.ones(n), [DAY - timedelta(days=i % 10) for i in range(n)])
    assert out["trained"] is False and "needs" in out["why"]


def test_the_classifier_trains_once_there_is_history(monkeypatch):
    monkeypatch.setattr(om, "MIN_ROWS", 1500)
    rng = np.random.default_rng(2)
    n_days, per = 70, 40
    X = rng.normal(0, 1, (n_days * per, len(om.SURFACE_FEATURES)))
    fwd = 0.02 * X[:, 0] + rng.normal(0, 0.02, len(X))
    days = [date(2026, 1, 1) + timedelta(days=i // per) for i in range(len(X))]
    out = om.train_walk_forward(X, fwd, np.full(len(X), 0.015), days)
    assert out["trained"] and out["mean_daily_rank_ic"] > 0.4 and 0 <= out["crash_brier"] <= 0.25


def test_the_swap_delta_is_the_exact_change_in_spearman():
    rng = np.random.default_rng(0)
    pred, true = ric.ranks(rng.normal(0, 1, 25)), ric.ranks(rng.normal(0, 1, 25))

    def spearman(p):
        return 1 - 6 * float(((p - true) ** 2).sum()) / (25 * (25 ** 2 - 1))

    for i, j in ((0, 1), (3, 17), (24, 5)):
        swapped = pred.copy()
        swapped[i], swapped[j] = pred[j], pred[i]
        got = ric.swap_delta(pred, true, np.array([i]), np.array([j]))[0]
        assert got == pytest.approx(spearman(swapped) - spearman(pred))


def test_the_gradient_pushes_better_names_up_and_sums_to_zero_in_each_date():
    scores = np.zeros(60)
    target = np.r_[np.arange(30), np.arange(30)[::-1]].astype(float)
    grad, hess = ric.gradients(scores, target, [30, 30], np.random.default_rng(1))
    assert grad[:30].sum() == pytest.approx(0.0, abs=1e-12) and grad[30:].sum() == pytest.approx(0.0, abs=1e-12)
    assert grad[29] < 0 < grad[0] and grad[30] < 0 < grad[59] and (hess > 0).all()
    s = scores.copy()
    for _ in range(200):                                   # descending the gradient orders the scores by the target
        g, _h = ric.gradients(s, target, [30, 30], np.random.default_rng(3))
        s -= 0.5 * g
    assert np.corrcoef(ric.ranks(s[:30]), ric.ranks(target[:30]))[0, 1] > 0.98


def test_triple_barrier_takes_the_first_barrier_and_waits_for_enough_sessions():
    assert tb.label(100.0, [101, 105, 80], 0.01) == (1, pytest.approx(0.05), 2)
    assert tb.label(100.0, [97.5], 0.01)[0] == -1
    assert tb.label(100.0, [100.2] * 9, 0.01) is None
    assert tb.label(100.0, [100.2] * 10, 0.01) == (1, pytest.approx(0.002), 10)
    assert tb.label(100.0, [101.0], 0.0) is None
    assert tb.fit_terms([(DAY, {"a": 1.0}, 1)] * 100, ["a"])["fitted"] is False
    got = tb.family_net_returns({"A": {"x": 2.0}, "B": {"x": -1.0}, "C": {"x": 0.0, "y": None}}, {"A": 0.03, "B": -0.01, "C": 0.5}, ["x", "y"])
    assert got == {"x": pytest.approx(0.02 - 0.002)}


class _Redis:
    def __init__(self):
        self.kv, self.sets = {}, {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None):
        self.kv[k] = v

    async def sadd(self, k, v):
        self.sets.setdefault(k, set()).add(v)

    async def expire(self, k, s):
        return True

    async def smembers(self, k):
        return set(self.sets.get(k, set()))

    async def delete(self, k):
        self.kv.pop(k, None)
        self.sets.pop(k, None)


def test_a_cached_neighbourhood_is_walked_once_and_dropped_when_any_node_on_it_is_written():
    redis, walks = _Redis(), []

    def loader(center):
        async def load():
            walks.append(center)
            return [{"src": center, "rel": "SUPPLIER_TO", "tgt": "C", "path": [center, "B", "C"]}]
        return load

    run = asyncio.run
    first = run(nc.cached(redis, "A", loader("A")))
    assert run(nc.cached(redis, "A", loader("A"))) == first and walks == ["A"]
    run(nc.cached(redis, "Z", lambda: loader("Z")()))
    assert run(nc.invalidate(redis, ["unrelated"])) == 0
    assert run(nc.invalidate(redis, ["b"])) == 2                               # B lies on both cached paths
    run(nc.cached(redis, "A", loader("A")))
    assert walks.count("A") == 2


def test_a_broken_cache_never_stops_the_query():
    class Broken(_Redis):
        async def get(self, k):
            raise ConnectionError()

        async def sadd(self, k, v):
            raise ConnectionError()

    async def load():
        return [{"src": "A"}]

    assert asyncio.run(nc.cached(Broken(), "A", load)) == [{"src": "A"}]


def test_a_flush_carrying_one_stamp_is_one_arrival_and_a_fast_stream_is_kept():
    assert collapse_bursts([10.9, 10.1, 10.1, 10.1, 10.5, 12.4, 12.4]) == [10.1, 10.5, 10.9, 12.4]
    from services.correlation.hawkes_correlator import CrossDomainHawkesCorrelator

    live = CrossDomainHawkesCorrelator()
    recorded = []
    live._tracker.record_event = lambda d, ts: recorded.append((d, ts)) or {"excitation_ratio": 1.0}
    for d, ts in (("maritime", 100.2), ("maritime", 100.4), ("news", 100.2), ("maritime", 101.0), ("maritime", 100.4)):
        out = live.record_event(d, ts)
    assert recorded == [("maritime", 100.2), ("maritime", 100.4), ("news", 100.2), ("maritime", 101.0)] and out["burst_collapsed"] is True


def test_transfer_entropy_points_from_the_leader_to_the_follower():
    rng = np.random.default_rng(5)
    leader = rng.normal(0, 1, 600)
    follower = np.r_[0.0, leader[:-1]] * 0.8 + rng.normal(0, 0.5, 600)
    ahead, back = ll.transfer_entropy(leader, follower), ll.transfer_entropy(follower, leader)
    assert ahead > 0.15 and ahead > 5 * (back + 0.005) and ll.transfer_entropy(leader[:50], follower[:50]) is None


def test_a_commodity_shock_reaches_the_stocks_linked_to_it_with_its_source_named():
    days = [DAY - timedelta(days=80 - k) for k in range(81)]
    rng = np.random.default_rng(1)
    base = np.cumprod(1 + rng.normal(0, 0.005, 81)) * 100
    base[-5:] *= np.linspace(1.03, 1.15, 5)
    group = next(iter(sl.cmd.LINKS))
    series = {s: list(zip(days, base)) for s in ([f"{group}:x"] if sl.cmd.group_of(f"{group}:x") == group else [k for k in sl.cmd.FUTURES if sl.cmd.group_of(k) == group])}
    ticker, sign = next(iter(sl.cmd.LINKS[group].items()))
    flat = list(zip(days, np.cumprod(1 + rng.normal(0, 0.005, 81)) * 50))
    payload = sl.build_payload(DAY, [], {}, {ticker: flat}, series)
    assert payload["links"]["commodity_link"] >= 1 and any(s["ticker"] == f"cmdty:{group}" for s in payload["shocks"])
    hit = [s for s in payload["signals"] if s["ticker"] == ticker]
    assert hit and np.sign(hit[0]["implied"]) == sign and hit[0]["paths"][0]["kinds"] == ["commodity_link"]
    assert sl.build_payload(DAY, [], {}, {ticker: flat})["links"]["commodity_link"] == 0
