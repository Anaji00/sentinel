"""Phase 4 challengers (30 Nov 2026): every new piece of mathematics, and that none of it reaches live B1."""
import asyncio
import json
import pathlib
from datetime import date, timedelta

import numpy as np
import pytest

from scripts import research_pa_pb_sim as pa_sim
from scripts import research_phase4_replay as replay
from shared.utils import conformal_risk as cr
from shared.utils import crowding
from shared.utils import equity_regime as er
from shared.utils import phase4_ledger as p4
from shared.utils import robust_cov as rc
from shared.utils import turnover_control as tc

ROOT = pathlib.Path(__file__).resolve().parents[1]
RNG = np.random.default_rng(11)


# -- turnover --------------------------------------------------------------------------------------------------------------------------

def test_the_rank_buffer_enters_at_b1s_cuts_and_holds_until_well_back_through_them():
    pct = {"NEW": 0.95, "TOP": 0.995, "HELD": 0.82, "GONE": 0.79, "LOWNEW": 0.07, "HARD": 0.05, "SHELD": 0.18, "SGONE": 0.22, "MID": 0.5}
    longs, shorts = tc.buffered_book(pct, {"LOWNEW"}, {"HELD", "GONE", "TOP"}, {"SHELD", "SGONE"})
    assert longs == ["HELD", "NEW", "TOP"] and shorts == ["LOWNEW", "SHELD"]
    assert tc.buffered_book({"HELD": None}, set(), {"HELD"}, set()) == ([], [])


def test_a_crowded_short_gets_the_tighter_exit_and_a_long_never_does():
    pct = {"SQUEEZED": 0.15, "ORDINARY": 0.15, "STILL": 0.09, "LONG": 0.82}
    held_short = {"SQUEEZED", "ORDINARY", "STILL"}
    assert tc.buffered_book(pct, set(), {"LONG"}, held_short, {"SQUEEZED", "STILL", "LONG"}) == (["LONG"], ["ORDINARY", "STILL"])
    assert tc.buffered_book(pct, set(), {"LONG"}, held_short)[1] == ["ORDINARY", "SQUEEZED", "STILL"]


def test_the_ledger_reads_borrow_velocity_and_says_what_the_tighter_exit_would_close():
    book = {"SQUEEZE": -0.1, "QUICK": -0.1, "LONG": 0.2}
    universe = {f"U{k}": float(k) for k in range(100)}
    flat = np.full((10, 3), np.nan)
    out = p4.regime_record(book, np.array([]), flat, np.empty((0, 6)), {"SQUEEZE": 95.0, "QUICK": 60.0, "LONG": 95.0}, universe, {}, [],
                           fee_velocity={"QUICK": 3.0}, percentiles={"SQUEEZE": 0.05, "QUICK": 0.18, "LONG": 0.95})
    assert out["crowded_shorts"] == ["QUICK", "SQUEEZE"] and out["tight_exit_would_close"] == ["QUICK"] and out["borrow_velocity_read"] == 1
    assert out["jump_model_stressed"] is None and out["next_session_band_90"] is None          # no history: unknown, not calm


def test_a_comparable_book_has_b1s_size_no_crumbs_and_at_most_twice_its_names():
    ref = np.array([0.25, 0.25, -0.25, -0.25, 0, 0, 0, 0, 0, 0, 0, 0], dtype=float)       # two names a side: floor 0.025, at most four
    target = np.array([0.40, 0.30, -0.60, -0.02, 0.20, 0.10, 0.05, 0.001, -0.03, 0, 0, 0])
    got = tc.comparable_book(target, ref)
    assert got[got > 0].sum() == pytest.approx(0.5) and got[got < 0].sum() == pytest.approx(-0.5)
    assert set(np.flatnonzero(got > 0)) == {0, 1, 4, 5} and set(np.flatnonzero(got < 0)) == {2, 8}      # 3 and 7 are crumbs; 6 is fifth
    assert got[0] / got[1] == pytest.approx(0.40 / 0.30) and (np.sign(got) * np.sign(target) >= 0).all()
    emptied = tc.comparable_book(np.where(target > 0, target, 0.0), ref)
    assert np.allclose(emptied[ref < 0], -0.25)                                            # an emptied side takes B1's
    assert np.allclose(tc.comparable_book(ref, ref), ref)


def test_the_fair_repeat_holds_b1s_size_and_says_what_it_held():
    from scripts import research_phase4_fair as fair

    out = fair.evaluate(replay.synthetic(), [0, 5])
    for row in fair.ROWS:
        e = out["rows"][row]
        assert e["comparable"] and 0.45 <= e["gross_long"] <= 0.55 and 0.45 <= e["gross_short"] <= 0.55 and e["most_names_vs_b1"] <= 2.0
    assert "| F5 all four together | yes |" in fair.markdown(out) and fair.LOWER_TAIL == pytest.approx(0.05 / 12)
    assert not fair.comparable([{"long": 0.88, "short": 0.70, "breadth": 6.0}])


def test_tranches_share_capital_and_net_opposite_positions():
    got = tc.combine_tranches([{"A": 0.5, "B": -0.5}, {"A": -0.5, "C": 0.5}, {}, {}])
    assert got == {"B": -0.125, "C": 0.125}
    assert tc.TRANCHE_STARTS == (0, 5, 10, 16) and len({s % 21 for s in tc.TRANCHE_STARTS}) == 4


def test_the_tracking_error_buffer_stops_at_the_buffer_and_ignores_trades_inside_it():
    cov = np.diag([0.0004, 0.0004])
    cur, tgt = np.zeros(2), np.array([0.05, -0.05])
    got = tc.tracking_error_buffer(cur, tgt, cov, buffer=0.01)
    assert tc.tracking_error(tgt - got, cov) == pytest.approx(0.01)
    assert np.allclose(tc.tracking_error_buffer(cur, tgt * 0.001, cov, buffer=0.01), cur)
    assert np.allclose(tc.tracking_error_buffer(tgt, tgt, cov), tgt)


def test_a_trade_is_made_only_when_its_marginal_score_points_the_same_way():
    cov = np.diag([0.01, 0.01, 0.01, 0.01])
    cur = np.array([0.0, 0.0, 0.5, 0.01])
    tgt = np.array([0.1, 0.1, 0.9, 0.0])
    expected = np.array([0.02, 0.0005, 0.008, 0.02])
    got = tc.kkt_deadband(cur, tgt, expected, cov, np.full(4, 0.001))
    assert got[0] == 0.1                     # return well above cost: buy
    assert got[1] == 0.0                     # return below cost: stay out
    assert got[2] == 0.5                     # adding is not worth the risk already held (0.008 - 2 x 0.005 - 0.001 < 0)
    assert got[3] == 0.01                    # still expected to earn more than it costs to leave: held
    z = tc.expected_returns(np.array([1.0, 2.0, 3.0, np.nan]), np.array([0.1, 0.1, 0.1, 0.1]))
    assert z[0] < 0 < z[2] and z[1] == pytest.approx(0.0) and z[3] == 0.0


# -- covariance and clustered weights ---------------------------------------------------------------------------------------------------

def test_normal_scores_ignore_the_size_of_a_wild_day():
    x = RNG.normal(0, 1, (126, 3))
    wild = x.copy()
    wild[int(np.argmax(x[:, 0])), 0] = 500.0
    assert np.allclose(rc.normal_scores(x), rc.normal_scores(wild))


@pytest.mark.parametrize("p", [40, 200])
def test_nonlinear_shrinkage_is_positive_definite_and_nearer_the_truth_than_the_sample(p):
    true = 0.3 * np.ones((p, p)) + 0.7 * np.eye(p)
    x = RNG.multivariate_normal(np.zeros(p), true, size=126)
    sample = np.cov(x, rowvar=False)
    shrunk = rc.nonlinear_shrinkage(x)
    assert np.allclose(shrunk, shrunk.T) and np.linalg.eigvalsh(shrunk).min() > 0
    assert np.linalg.norm(shrunk - true) < np.linalg.norm(sample - true)
    assert rc.mens_cov(x[:30]) is None


# Only widths past 2 x 125, where the short route is used. Just past p = 125 the formula itself magnifies rounding (re-centring already centred
# data moves the result by 0.1%), so no reference can be matched there; that range keeps the original route, byte for byte.
@pytest.mark.parametrize("p", [260, 400, 900])
def test_the_short_cut_for_many_names_is_the_full_decomposition(p):
    """More names than days: the thin-SVD route must equal the original p x p eigendecomposition, null space included."""
    x = RNG.normal(0, 1, (126, p)) + RNG.normal(0, 1, (126, 1))
    x = x - x.mean(axis=0)
    n = 125
    values, vectors = np.linalg.eigh(x.T @ x / n)
    lam = values[p - n:]
    L = np.tile(lam[:, None], (1, n))
    h = n ** -0.35
    H = h * L.T
    u = (L - L.T) / H
    root5 = 5.0 ** 0.5
    density = (3.0 / (4.0 * root5)) * np.mean(np.maximum(1.0 - u ** 2 / 5.0, 0.0) / H, axis=1)
    hilbert = (-3.0 / (10.0 * np.pi)) * u + (3.0 / (4.0 * root5 * np.pi)) * (1.0 - u ** 2 / 5.0) * np.log(np.abs((root5 - u) / (root5 + u)))
    edge = np.isclose(np.abs(u), root5)                          # the formula's own limit where the logarithm blows up
    hilbert[edge] = (-3.0 / (10.0 * np.pi)) * u[edge]
    hilbert = np.mean(hilbert / H, axis=1)
    hilbert0 = (1.0 / np.pi) * (3.0 / (10.0 * h ** 2) + 3.0 / (4.0 * root5 * h) * (1.0 - 1.0 / (5.0 * h ** 2))
                                * np.log((1.0 + root5 * h) / (1.0 - root5 * h))) * float(np.mean(1.0 / lam))
    shrunk = np.concatenate([np.full(p - n, 1.0 / (np.pi * (p - n) / n * hilbert0)), lam / (np.pi ** 2 * lam ** 2 * (density ** 2 + hilbert ** 2))])
    full = (vectors * shrunk) @ vectors.T
    assert np.allclose(rc.nonlinear_shrinkage(x), (full + full.T) / 2.0, rtol=1e-7, atol=1e-9)


def test_mens_keeps_each_names_own_volatility():
    x = RNG.normal(0, 1, (126, 5)) * np.array([0.01, 0.02, 0.03, 0.04, 0.05])
    assert np.allclose(np.sqrt(np.diag(rc.mens_cov(x))), x.std(axis=0, ddof=1))


def test_removing_the_market_mode_lets_clusters_find_what_names_share_beyond_it():
    market = RNG.normal(0, 1, (500, 1))
    a, b = RNG.normal(0, 1, (500, 1)), RNG.normal(0, 1, (500, 1))
    x = np.hstack([market * 3 + a + RNG.normal(0, 0.4, (500, 4)), market * 3 + b + RNG.normal(0, 0.4, (500, 4))])
    residual = rc.residual_correlation(rc.correlation(np.cov(x, rowvar=False)))
    labels = rc.clusters(rc.angular_distance(residual), 2)
    assert len(set(labels[:4])) == 1 and len(set(labels[4:])) == 1 and labels[0] != labels[4]


def test_nco_weights_are_long_only_bounded_and_favour_the_quieter_names():
    sd = np.array([0.01, 0.01, 0.04, 0.04, 0.02, 0.02, 0.02, 0.02])
    cov = np.diag(sd ** 2)
    w = rc.nco_weights(cov)
    assert w.sum() == pytest.approx(1.0) and (w >= rc.WEIGHT_BOUNDS[0] / 8 - 1e-9).all() and (w <= rc.WEIGHT_BOUNDS[1] / 8 + 1e-9).all()
    assert w[0] > w[2] and rc.min_variance(np.diag([1.0, 4.0]))[0] == pytest.approx(0.8)


def test_neutralizing_brings_beta_and_sectors_inside_their_bounds_without_flipping_a_side():
    n = 40
    weights = np.r_[np.full(20, 0.025), np.full(20, -0.025)]
    betas = np.r_[RNG.normal(1.4, 0.4, 20), RNG.normal(0.8, 0.4, 20)]
    sectors = ["Tech" if i % 2 == 0 or i < 14 else "Energy" for i in range(n)]
    got, left = rc.neutralize(weights, betas, sectors)
    assert left["met"] == 1.0 and abs(float(got @ betas)) <= 0.05 + 1e-9 and left["max_sector_net"] <= 0.05 + 1e-9
    assert (np.sign(got) * np.sign(weights) >= 0).all()
    assert got[:20].sum() == pytest.approx(0.5) and got[20:].sum() == pytest.approx(-0.5)
    impossible, report = rc.neutralize(np.r_[np.full(4, 0.125), np.full(4, -0.125)], np.r_[np.full(4, 2.0), np.zeros(4)], ["X"] * 8)
    assert report["met"] == 0.0 and report["net_beta"] > 0.05            # said, not hidden


# -- regimes, certificates, distance ------------------------------------------------------------------------------------------------------

def test_the_jump_penalty_keeps_states_from_flickering():
    truth = np.r_[np.zeros(200), np.ones(100), np.zeros(200)]
    z = np.column_stack([truth * 1.5 + RNG.normal(0, 1, 500), truth * 1.5 + RNG.normal(0, 1, 500)])
    free = er.fit_jump_model(z, penalty=0.0)[1]
    sticky = er.fit_jump_model(z, penalty=20.0)[1]
    assert (np.diff(sticky) != 0).sum() <= 4 < (np.diff(free) != 0).sum()
    assert max((sticky == truth).mean(), (sticky != truth).mean()) > 0.9
    cost = np.array([[0.0, 5.0], [5.0, 0.0], [0.0, 5.0]])
    assert list(er.jump_path(cost, 100.0)) == [0, 0, 0] and list(er.jump_path(cost, 1.0)) == [0, 1, 0]


def test_the_online_regime_never_reads_a_later_session():
    spy = 100 * np.cumprod(1 + RNG.normal(0, 0.01, 420))
    hy, ig = 80 * np.cumprod(1 + RNG.normal(0, 0.004, 420)), 110 * np.cumprod(1 + RNG.normal(0, 0.003, 420))
    full = er.stressed_online(er.regime_features(spy, hy, ig))
    spy2 = spy.copy()
    spy2[380:] *= np.linspace(1.0, 0.5, 40)
    part = er.stressed_online(er.regime_features(spy2, hy, ig))
    assert np.array_equal(full[:380], part[:380], equal_nan=True) and np.isnan(full[:200]).all() and set(full[300:]) <= {0.0, 1.0}


def test_standardized_aci_keeps_its_coverage_when_volatility_jumps():
    aci = cr.StandardizedACI()
    sigma = np.r_[np.full(1500, 0.01), np.full(1500, 0.05)]
    y = RNG.standard_t(4, 3000) * sigma
    for k in range(3000):
        aci.update(float(y[k]), 0.0, float(sigma[k]))
    assert aci.coverage() == pytest.approx(0.90, abs=0.02)
    fresh = cr.StandardizedACI()
    assert fresh.interval(0.0, 0.01) is None and fresh.update(0.1, 0.0, 0.0) is None


def test_a_miss_widens_the_band_and_a_hit_narrows_it():
    aci = cr.StandardizedACI()
    for v in RNG.normal(0, 1, 200):
        aci.update(float(v), 0.0, 1.0)
    before = aci.alpha
    aci.update(100.0, 0.0, 1.0)
    assert aci.alpha < before                                  # less alpha: a wider band
    before = aci.alpha
    aci.update(0.0, 0.0, 1.0)
    assert aci.alpha > before


def test_spread_scaling_only_ever_reduces_and_waits_for_history():
    calm = RNG.normal(0, 0.005, 400)
    assert cr.spread_vol_scale(calm[:200]) is None
    assert cr.spread_vol_scale(np.r_[calm, RNG.normal(0, 0.03, 21)]) < 0.35
    assert cr.spread_vol_scale(np.r_[calm, RNG.normal(0, 0.001, 21)]) == 1.0


def test_the_dissimilarity_index_is_near_one_inside_the_training_cloud_and_large_far_outside():
    train = RNG.normal(0, 1, (600, 4))
    inside, outside = cr.dissimilarity_index(train, np.array([[0.1, -0.2, 0.0, 0.3], [9.0, 9.0, 9.0, 9.0]]))
    assert inside < 1.2 and outside > cr.DI_FLAG
    close = 100 * np.cumprod(1 + RNG.normal(0, 0.01, (900, 30)), axis=0)
    states = cr.market_state(close)
    later = close.copy()
    later[850:] *= 2.0
    assert np.array_equal(states[:850], cr.market_state(later)[:850], equal_nan=True)
    assert np.isnan(cr.session_di(states, 300)) and cr.session_di(states, 880) > 0


# -- crowding -----------------------------------------------------------------------------------------------------------------------------

def test_the_crowding_cut_touches_crowded_shorts_and_never_a_momentum_long():
    universe = {f"U{k}": float(k) for k in range(100)}
    book = {"WINNER": 0.1, "BOUNCE": 0.1, "SQUEEZE": -0.1, "QUIET": -0.1, "NODATA": -0.1}
    dtc = {"WINNER": 95.0, "BOUNCE": 95.0, "SQUEEZE": 95.0, "QUIET": 2.0}
    crowded = crowding.crowded_shorts(dtc, universe)
    assert crowded == {"WINNER", "BOUNCE", "SQUEEZE"}
    got = crowding.asymmetric_cut(book, crowded, reversal={"BOUNCE"})
    assert got == {"WINNER": 0.1, "BOUNCE": 0.05, "SQUEEZE": -0.05, "QUIET": -0.1, "NODATA": -0.1}
    assert crowding.crowded_shorts({"QUIET": 60.0}, universe, fee_velocity={"QUIET": 3.0}) == {"QUIET"}
    assert crowding.crowded_shorts(dtc, dict(list(universe.items())[:5])) == set()


def test_factor_decay_and_congestion_readings():
    t = np.arange(60)
    fitted = 1.0 / (1 + 0.02 * t)
    assert crowding.hyperbolic_residual(fitted)[0] == pytest.approx(0.0, abs=0.01)
    broken = np.r_[fitted[:-6], np.full(6, -0.5)]
    assert crowding.hyperbolic_residual(broken)[0] < -0.6 and crowding.hyperbolic_residual(fitted[:20]) is None
    signs = {f"N{k}": 1.0 for k in range(20)}
    assert crowding.peer_congestion(signs, {n: -0.01 for n in signs}) == 1.0 and crowding.peer_congestion(signs, {}) is None


def test_short_interest_counts_only_once_published():
    dates = [date(2026, 3, 1) + timedelta(days=k) for k in range(90)]
    got = replay.publish_matrix(dates, ["A"], [("A", date(2026, 3, 13), 4.0)], crowding.SHORT_INTEREST_LAG_DAYS)[:, 0]
    assert np.isnan(got[dates.index(date(2026, 3, 24))]) and got[dates.index(date(2026, 3, 25))] == 4.0 and np.isnan(got[-1])


# -- the replay and the forward ledger ------------------------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def result():
    return replay.evaluate(replay.synthetic(), [0, 5])      # raises if B0 does not reproduce the existing simulator


def test_the_new_simulator_reproduces_the_existing_one_for_current_b1(result):
    d = replay.synthetic()
    start = replay.calendar_start(d.first_scored, 0)
    mine = replay.measures(replay.path_for("B0", d, start, start + 21 * 9), start + 21, 8)
    assert np.allclose(mine["blocks"], pa_sim.simulate_legs(d.section, d.ret, start, 8).block_returns, atol=1e-10)
    assert set(result["rows"]) == set(replay.ROWS) and "| T5 T1-T4 combined |" in replay.markdown(result)


def test_the_buffers_trade_less_and_a_short_history_is_not_a_result(result):
    rows = result["rows"]
    assert all(rows[r]["turnover"] < rows["B0"]["turnover"] for r in ("T2", "T3", "T4", "T5"))
    assert rows["A1"]["supports"] is False and "not_testable" in rows["A1"]
    assert rows["R1"]["turnover"] <= rows["B0"]["turnover"] + 1e-9


def test_promotion_needs_all_four_bars():
    def cell(sharpe, blocks, drawdown=-0.10):
        return {"sharpe": sharpe, "turnover": 1.0, "max_drawdown": drawdown, "mean_block_pct": 0.0, "blocks": np.array(blocks)}
    base = RNG.normal(0.002, 0.02, 80)
    table = {r: {o: cell(0.5, base) for o in range(8)} for r in replay.ROWS}
    table["C1"] = {o: cell(0.7, base + 0.004) for o in range(8)}
    table["R1"] = {o: cell(0.7, base + 0.004, drawdown=-0.15) for o in range(8)}
    table["R2"] = {o: cell(0.55, base + 0.004) for o in range(8)}
    got = replay.verdicts(table, 80)
    assert got["C1"]["supports"] and not got["R1"]["supports"] and not got["R2"]["supports"] and not got["T1"]["supports"]


def test_cohorts_are_rebuilt_on_their_own_sessions_and_the_ledger_applies_nothing():
    names = [f"N{k:03d}" for k in range(100)]
    pct = {n: k / 99 for k, n in enumerate(names)}
    windows = {n: RNG.normal(0, 0.02, 126) for n in names}
    b0 = {n: (0.5 / 9 if 0.9 <= p < 0.99 else -0.05) for n, p in pct.items() if 0.9 <= p < 0.99 or p <= 0.1}
    previous = None
    due = []
    for session in range(23):
        record = p4.turnover_record(session, session == 0, previous, b0, pct, set(names), set(names), windows)
        due.append(record["cohorts_rebuilt"])
        assert record["applied"] is False
        previous = json.loads(json.dumps(record))                 # as it comes back from the ledger
    assert [k for k, d in enumerate(due) if d] == [0, 5, 10, 16, 21] and due[0] == ["0"] and due[21] == ["0"]
    assert previous["gross"]["T1"] == pytest.approx(1.0, abs=0.01) and previous["traded"]["T2"] == 0.0


def test_the_fair_record_keeps_b1s_size_and_breadth_trades_only_on_cohort_days_and_applies_nothing():
    names = [f"N{k:03d}" for k in range(200)]
    windows = {n: RNG.normal(0, 0.02, 126) for n in names}
    live = {n: (0.5 / 18 if k >= 180 else -0.5 / 20) for k, n in enumerate(names) if k >= 180 and k < 198 or k < 20}
    previous = None
    changed = []
    for session in range(30):
        shuffle = np.random.default_rng(session // 3).normal(0, 0.15, 200)             # scores that move, so there is something to trade
        order = np.argsort(np.arange(200) / 199 + shuffle).argsort()
        pct = {n: float(order[k]) / 199 for k, n in enumerate(names)}
        record = p4.fair_record(session, previous, live, pct, set(names), set(names), windows)
        held = record["held"]["F5"]
        assert record["applied"] is False and held["long"] == pytest.approx(0.5, abs=1e-3) and held["short"] == pytest.approx(0.5, abs=1e-3)
        assert held["names_long"] <= 2 * 18 and held["names_short"] <= 2 * 21 and record["weights"]["B1"] == {n: round(w, 8) for n, w in live.items()}
        if record["traded"] > 0:
            changed.append(session)
        previous = json.loads(json.dumps(record))
    assert changed[0] == 0 and set(changed) <= {0, 5, 10, 16, 21, 26}


def test_the_fair_row_waits_for_that_sessions_own_scores():
    from services.agents import phase4_shadow as ps

    class Raw:
        def __init__(self, as_of):
            self.as_of = as_of

        async def get(self, key):
            return json.dumps({"as_of": self.as_of})

    class Db:
        async def query_one(self, sql, *args):
            raise AssertionError("nothing may be read before the scores are the session's own")

    for stale in ("2026-11-27", None):
        job = ps.Phase4Shadow(Db(), Raw(stale))
        assert asyncio.run(job._fair(date(2026, 11, 30), {}, [], [], {}, set(), set())) is None


def test_the_ledger_job_writes_each_kind_once_and_reports_a_failure(monkeypatch):
    from services.agents import phase4_shadow as ps

    wrote = []

    class Db:
        have: list = []

        async def query(self, sql, *args):
            return [{"kind": k} for k in self.have] if sql == ps._HAVE_SQL else []

        async def execute(self, sql, *args):
            wrote.append(args[1])

    async def session(db, today):
        return date(2026, 11, 27)

    async def inputs():
        return {"long": ["A"], "short": ["B"], "rebalanced_on": "2026-11-23"}, {}, set(), {"A", "B"}

    async def ok(*args):
        return {"applied": False}

    async def broken(*args):
        raise RuntimeError("no bars")

    monkeypatch.setattr(ps, "last_session", session)
    job = ps.Phase4Shadow(Db(), None)
    monkeypatch.setattr(job, "_inputs", inputs)
    monkeypatch.setattr(job, "_turnover", ok)
    monkeypatch.setattr(job, "_nco", broken)
    monkeypatch.setattr(job, "_regime", ok)
    monkeypatch.setattr(job, "_fair", ok)                  # 30 Nov: a fourth kind, the fair combined version
    out = asyncio.run(job.run_once())
    assert out["recorded"] == 3 and out["failed"] == 1 and wrote == ["turnover_challengers", "regime_risk", "fair_combined"]
    job.db.have = list(ps.KINDS)
    assert asyncio.run(job.run_once())["why"] == "already recorded"


def test_both_reading_stages_run_on_one_event_loop(monkeypatch, tmp_path):
    from scripts import research_pa_pb

    loops = []

    async def first(out):
        loops.append(id(asyncio.get_running_loop()))

    async def second(out):
        loops.append(id(asyncio.get_running_loop()))

    monkeypatch.setattr(research_pa_pb, "build_inputs", first)
    monkeypatch.setattr(replay, "build_extras", second)
    asyncio.run(replay.prepare(tmp_path))
    assert len(loops) == 2 and loops[0] == loops[1]
    source = (ROOT / "scripts/research_phase4_replay.py").read_text(encoding="utf-8")
    assert source.count("asyncio.run(") == 1


def test_nothing_in_phase_4_reaches_the_live_trader_or_its_rules():
    for path in ("services/agents/auto_trader.py", "shared/utils/auto_trade.py"):
        text = (ROOT / path).read_text(encoding="utf-8")
        for module in ("turnover_control", "robust_cov", "conformal_risk", "crowding", "phase4", "fit_jump_model", "stressed_online"):
            assert module not in text, (path, module)
