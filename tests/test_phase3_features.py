"""Phase 3 trial features (29 Nov 2026): point in time, split adjustment, the financial-sector exclusion, and that nothing live reads them."""
import asyncio
import math
import pathlib
from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pytest

from services.agents import edgar_fundamentals_job as ej
from services.agents import price_features_job as pj
from services.agents.factor_engine import facts_arrays, facts_points
from shared.utils import edgar_fundamentals as ef
from shared.utils import price_features as pf
from shared.utils import schema_peers as sp
from shared.utils import sec_holdings as sh
from shared.utils import stock_features as sf
from shared.utils import structural_flows as flows
from shared.utils.fundamentals_pit import ALL_TAGS, Fact

ROOT = pathlib.Path(__file__).resolve().parents[1]
RNG = np.random.default_rng(7)


def _sessions(n, start=date(2024, 1, 1)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def _panel(T=320, names=7):
    """SPY first, then stocks sharing one industry: each stock is market + industry + its own noise."""
    market = RNG.normal(0.0004, 0.01, T)
    industry = RNG.normal(0, 0.008, T)
    rets = np.column_stack([market] + [market + industry + RNG.normal(0, 0.012, T) for _ in range(names - 1)])
    close = 100 * np.cumprod(1 + rets, axis=0)
    opens = np.vstack([close[:1], close[:-1]]) * (1 + RNG.normal(0, 0.003, close.shape))
    high = np.maximum(opens, close) * 1.01
    low = np.minimum(opens, close) * 0.99
    volume = np.full(close.shape, 1e6)
    return {"open": opens, "high": high, "low": low, "close": close, "volume": volume}


def _rows(panels, dates, grid, tickers):
    eligible = np.ones(panels["close"].shape, dtype=bool)
    eligible[:, 0] = False
    return {(t, d, f): v for t, d, f, v in pf.feature_rows(dates, tickers, grid, panels, eligible, "SPY", [None] + [73] * (len(tickers) - 1))}


TICKERS = ["SPY", "A", "B", "C", "D", "E", "F"]


def test_price_features_never_read_a_later_session():
    panels, dates = _panel(), _sessions(320)
    before = _rows(panels, dates, [290], TICKERS)
    later = {k: v.copy() for k, v in panels.items()}
    for k in later:
        later[k][291:] *= RNG.uniform(0.2, 3.0, later[k][291:].shape)
    assert before == _rows(later, dates, [290], TICKERS)
    assert {f for _, _, f in before} == set(pf.PRICE_FEATURES)
    assert not any(t == "SPY" for t, _, _ in before)            # not eligible: used as the market only


def test_a_split_applied_to_the_whole_series_changes_no_price_feature():
    panels, dates = _panel(), _sessions(320)
    split = {k: v.copy() for k, v in panels.items()}
    for k in ("open", "high", "low", "close"):
        split[k][:, 1] /= 4.0                                    # a back-adjusted four-for-one: every price, and the volume the other way
    split["volume"][:, 1] *= 4.0
    base, after = _rows(panels, dates, [300], TICKERS), _rows(split, dates, [300], TICKERS)
    assert base.keys() == after.keys() and all(after[k] == pytest.approx(v, rel=1e-6, abs=1e-9) for k, v in base.items())


def test_price_feature_values_match_their_definitions():
    panels, dates = _panel(), _sessions(320)
    got = _rows(panels, dates, [300], TICKERS)
    c, h = panels["close"][:, 1], panels["high"][:, 1]
    r = np.r_[np.nan, c[1:] / c[:-1] - 1]
    mom = c[279] / c[48] - 1                                    # t-21 over t-252
    window = r[49:280]
    assert got[("A", dates[300], "high52_ratio")] == pytest.approx(c[300] / h[49:301].max(), rel=1e-6)
    assert got[("A", dates[300], "fip_id_252")] == pytest.approx(np.sign(mom) * ((window < 0).mean() - (window > 0).mean()), rel=1e-6)
    assert got[("A", dates[300], "max_ret_21")] == pytest.approx(r[280:301].max(), rel=1e-6)
    assert got[("A", dates[300], "mom_x_max")] == pytest.approx(mom * r[280:301].max(), rel=1e-5)
    ratio = np.std(r[280:301], ddof=1) / np.std(r[49:301], ddof=1)
    assert got[("A", dates[300], "mom_vol_atten")] == pytest.approx(mom / max(1.0, ratio), rel=1e-5)
    assert got[("A", dates[300], "amihud_21")] == pytest.approx(np.mean(np.abs(r[280:301]) / (c[280:301] * 1e6)) * 1e6, rel=1e-5)
    overnight = got[("A", dates[300], "ret_overnight_21")] + got[("A", dates[300], "ret_intraday_21")]
    assert overnight == pytest.approx(math.log(c[300] / c[279]), abs=1e-6)


def test_idiosyncratic_momentum_is_what_the_market_and_the_other_names_do_not_explain():
    market, own = RNG.normal(0, 0.01, 231), RNG.normal(0, 0.001, 231) + 0.002
    industry = RNG.normal(0, 0.01, (231, 1))
    y = (1.4 * market + 0.6 * industry[:, 0] + own)[:, None]
    explained = pf.residual_sum(y, market, industry)[0]
    assert explained == pytest.approx(own.sum(), abs=0.05)
    others = pf.industry_returns(np.arange(12, dtype=float).reshape(2, 6), [1, 1, 1, 1, 1, 2])
    assert others[0, 0] == pytest.approx((1 + 2 + 3 + 4) / 4) and np.isnan(others[0, 5])      # never itself; a lone name has none


def test_borrow_features_use_only_snapshots_up_to_the_day():
    days = [date(2026, 11, 1) + timedelta(days=k) for k in range(30)]
    fees = [1.0] * 15 + [1.0 + 0.1 * k for k in range(15)]
    got = pf.borrow_features(days, fees, days[24])
    assert got == pf.borrow_features(days[:25], fees[:25], days[24])
    assert got["borrow_fee_z_21"] > 0 and got["borrow_fee_vel_z_21"] > 0
    assert pf.borrow_features(days[:10], fees[:10], days[9]) == {}                     # too few
    assert pf.borrow_features(days, fees, days[-1] + timedelta(days=20)) == {}         # stale
    assert "borrow_fee_z_21" not in pf.borrow_features(days, [2.0] * 30, days[-1])     # a fee that never moved has no scale


# -- fundamentals ------------------------------------------------------------------------------------------------------------------

def _f(tag, start, end, value, filed, accn=None):
    return Fact(tag, start, end, value, filed, accn or filed.isoformat())


def _company():
    """A calendar-year filer: FY2025 filed in February 2026, then the second quarter of 2026 filed on 1 August with year-to-date flows."""
    fy, q2, filed_fy, filed_q2 = date(2025, 12, 31), date(2026, 6, 30), date(2026, 2, 20), date(2026, 8, 1)
    facts = []
    for tag, now, before in (("Assets", 1200.0, 1000.0), ("AssetsCurrent", 500.0, 400.0), ("LiabilitiesCurrent", 300.0, 260.0),
                             ("CashAndCashEquivalentsAtCarryingValue", 100.0, 90.0), ("DebtCurrent", 50.0, 40.0)):
        facts += [_f(tag, None, date(2025, 6, 30), before, date(2025, 8, 1)), _f(tag, None, q2, now, filed_q2)]
    for tag, year, ytd, prior_ytd in (("Revenues", 1000.0, 600.0, 450.0), ("CostOfRevenue", 600.0, 330.0, 270.0),
                                      ("NetIncomeLoss", 100.0, 70.0, 40.0), ("NetCashProvidedByUsedInOperatingActivities", 150.0, 90.0, 60.0),
                                      ("DepreciationDepletionAndAmortization", 40.0, 22.0, 18.0), ("PaymentsOfDividends", 30.0, 16.0, 14.0),
                                      ("PaymentsOfDividendsPreferredStockAndPreferenceStock", 5.0, 3.0, 2.0),
                                      ("PaymentsForRepurchaseOfCommonStock", 50.0, 30.0, 20.0)):
        facts += [_f(tag, date(2025, 1, 1), date(2025, 6, 30), prior_ytd, date(2025, 8, 1)),
                  _f(tag, date(2025, 1, 1), fy, year, filed_fy), _f(tag, date(2026, 1, 1), q2, ytd, filed_q2)]
    for tag, year, ytd in (("Revenues", 900.0, 400.0), ("CostOfRevenue", 560.0, 250.0)):       # the history a year-ago figure needs
        facts += [_f(tag, date(2024, 1, 1), date(2024, 12, 31), year, date(2025, 2, 20)),
                  _f(tag, date(2024, 1, 1), date(2024, 6, 30), ytd, date(2025, 2, 20))]
    return facts, filed_q2


def test_trailing_twelve_months_are_built_from_year_to_date_figures():
    known = {(date(2025, 1, 1), date(2025, 12, 31)): 150.0, (date(2025, 1, 1), date(2025, 6, 30)): 60.0,
             (date(2026, 1, 1), date(2026, 6, 30)): 90.0}
    assert ef.ttm_from_ytd(known) == (date(2026, 6, 30), 180.0)


def test_fundamentals_are_computed_from_what_each_filing_made_known():
    facts, filed = _company()
    got = ef.feature_series(facts, sic=3571)
    at = {name: dict(points)[filed] for name, points in got.items() if filed in dict(points)}
    revenue, cost = 1000 + 600 - 450, 600 + 330 - 270
    assert at["gross_prof_ta"] == pytest.approx((revenue - cost) / 1200)
    assert at["asset_growth_yoy"] == pytest.approx(0.2)
    assert at["roa_pit"] == pytest.approx((100 + 70 - 40) / 1200)
    old_revenue, old_cost = 900 + 450 - 400, 560 + 270 - 250
    assert at["gross_margin_chg"] == pytest.approx((revenue - cost) / revenue - (old_revenue - old_cost) / old_revenue)
    depreciation = 40 + 22 - 18
    change = ((500 - 100) - (300 - 50)) - ((400 - 90) - (260 - 40))
    assert at["op_accruals"] == pytest.approx((change - depreciation) / 1200)
    common = (30 + 16 - 14) - (5 + 3 - 2)                       # total dividends less the preferred ones
    assert at["shareholder_payout_ttm"] == pytest.approx(common + (50 + 30 - 20))
    assert all(d <= filed for points in got.values() for d, _ in points)


def test_nothing_is_known_before_its_filing_date_and_later_filings_change_nothing_earlier():
    facts, filed = _company()
    everything = ef.feature_series(facts, sic=3571)
    only_earlier = ef.feature_series([f for f in facts if f.filed < filed], sic=3571)
    for name, points in only_earlier.items():
        assert repr([p for p in everything[name] if p[0] < filed]) == repr(points)      # repr: a "no longer supported" point is NaN
    restated = facts + [_f("NetIncomeLoss", date(2026, 1, 1), date(2026, 6, 30), 10.0, date(2026, 10, 1))]
    after = dict(ef.feature_series(restated, sic=3571)["roa_pit"])
    assert after[filed] == dict(everything["roa_pit"])[filed] and after[date(2026, 10, 1)] < after[filed]
    points = everything["roa_pit"]
    assert ej.known_before(points, filed) != dict(points)[filed]                  # on the filing day itself: not yet
    assert ej.known_before(points, filed + timedelta(days=1)) == dict(points)[filed]
    assert ej.known_before(points, filed + timedelta(days=260)) is None           # a missed quarter: stale is missing


@pytest.mark.parametrize("sic", [6000, 6021, 6798, 6999])
def test_financials_get_no_gross_profitability(sic):
    facts, _ = _company()
    got = ef.feature_series(facts, sic=sic)
    assert "gross_prof_ta" not in got and "gross_margin_chg" not in got and "roa_pit" in got


def test_the_live_model_is_not_given_the_new_tags():
    extra = set(ef.FEATURE_TAGS) - set(ALL_TAGS)
    assert "AssetsCurrent" in extra
    from services.agents import factor_engine as fe
    assert "f.concept = ANY($3::text[])" in fe._FACTS_SQL
    assert "list(fpit.ALL_TAGS)" in (ROOT / "services/agents/factor_engine.py").read_text(encoding="utf-8")


def test_shares_are_split_adjusted_and_dated_by_filing():
    rows = [{"ticker": "X", "concept": "EntityCommonStockSharesOutstanding", "period_start": None, "period_end": d, "value": v,
             "filed": d + timedelta(days=20), "accn": str(d)}
            for d, v in ((date(2025, 3, 31), 100.0), (date(2025, 6, 30), 400.0))]        # a four-for-one split
    dates = _sessions(150, date(2025, 4, 1))
    counts = facts_arrays(dates, ["X"], facts_points(rows))["shares_adj"][:, 0]
    first = dates.index(next(d for d in dates if d > date(2025, 4, 20)))
    assert np.isnan(counts[0]) and counts[first] == 400.0 and counts[-1] == 400.0      # the earlier count on the later share basis


def test_the_rule_10b5_1_flag_is_read_from_inline_xbrl():
    tag = '<ix:nonNumeric contextRef="c" name="ecd:Rule10b51ArrAdoptedFlag" format="ixt:{}" id="f">{}</ix:nonNumeric>'
    other = '<ix:nonNumeric name="ecd:NonRule10b51ArrAdoptedFlag" format="ixt:fixed-true">adopted</ix:nonNumeric>'
    assert ef.rule_10b5_1_adoption(other + tag.format("fixed-false", "") + tag.format("fixed-true", "entered")) is True
    assert ef.rule_10b5_1_adoption(other + tag.format("fixed-false", "none")) is False
    assert ef.rule_10b5_1_adoption('<ix:nonNumeric name="ecd:Rule10b51ArrAdoptedFlag" format="ixt-sec:boolballotbox">☒</ix:nonNumeric>') is True
    assert ef.rule_10b5_1_adoption(other) is None                                   # not tagged is not "no"
    assert ej.documents_to_read(["8-K", "10-Q", "4", "10-Q", "10-Q", "10-K", "10-Q"]) == [1, 3, 5]


# -- insiders, calendar, 13F, peers --------------------------------------------------------------------------------------------------

def test_winsorized_npr_counts_only_earlier_filings_and_clips_outliers():
    day = date(2026, 6, 5)
    quiet = [(f"N{k}", day - timedelta(days=10), "P", 100.0) for k in range(200)]
    trades = quiet + [("X", day - timedelta(days=5), "P", 1e9), ("X", day - timedelta(days=4), "S", 100.0),
                      ("X", day, "S", 1e6), ("OLD", day - timedelta(days=200), "S", 50.0)]
    got = {t: v for t, _, v in flows.winsorized_npr(trades, [day])}
    assert got["X"] == pytest.approx(0.0, abs=1e-6)          # the 1e9 buy is clipped to the 99th percentile; today's filing is unknown
    assert "OLD" not in got and got["N0"] == 1.0
    sf_value = flows.winsorized_npr(trades + [("X", day + timedelta(days=1), "P", 100.0)], [day])
    assert {t: v for t, _, v in sf_value} == got


def test_the_blackout_flag_uses_the_calendar_as_it_stood():
    moved = [(date(2026, 10, 10), "A", date(2027, 1, 20)), (date(2026, 11, 20), "A", date(2026, 12, 10))]
    assert flows.blackout_asof(date(2026, 11, 13), moved) == {"A": False}      # the new, nearer date was not known yet
    assert flows.blackout_asof(date(2026, 11, 27), moved) == {"A": True}
    assert flows.blackout_asof(date(2026, 10, 1), moved) == {}                 # no calendar yet is not an open window


def test_13f_counts_only_on_time_filings_and_replaces_restated_ones():
    period = date(2026, 6, 30)
    def sub(acc, cik, filed, kind="13F-HR"):
        return {"ACCESSION_NUMBER": acc, "CIK": cik, "FILING_DATE": filed, "SUBMISSIONTYPE": kind, "PERIODOFREPORT": "30-JUN-2026"}
    subs = [sub("a1", "A", "01-AUG-2026"), sub("a2", "A", "05-AUG-2026", "13F-HR/A"), sub("b1", "B", "10-AUG-2026"),
            sub("b2", "B", "12-AUG-2026", "13F-HR/A"), sub("late", "C", "30-AUG-2026"), sub("n", "D", "01-AUG-2026", "13F-NT")]
    covers = [{"ACCESSION_NUMBER": "a2", "AMENDMENTTYPE": "RESTATEMENT"}, {"ACCESSION_NUMBER": "b2", "AMENDMENTTYPE": "NEW HOLDINGS"}]
    filings = sh.f13_filings(subs, covers, period)
    assert filings == {"a2": "A", "b1": "B", "b2": "B"}

    def row(acc, cusip, shares, putcall="", kind="SH"):
        return {"ACCESSION_NUMBER": acc, "CUSIP": cusip, "SSHPRNAMT": str(shares), "PUTCALL": putcall, "SSHPRNAMTTYPE": kind}
    quarter = sh.aggregate_13f([row("a1", "C1", 999), row("a2", "C1", 10), row("b1", "C1", 5), row("b2", "C1", 1),
                                row("b1", "C1", 7, "Put"), row("b1", "C1", 7, kind="PRN"), row("late", "C1", 500),
                                row("a2", "ZZ", 3)], filings, {"C1": "AAA"})
    assert [s[:3] for s in quarter.stocks()] == [("AAA", 2, 16.0)] and len(quarter.filers) == 2
    assert sh.f13_period("x/01jun2026-31aug2026_form13f.zip") == period
    assert sh.f13_period("x/01dec2025-28feb2026_form13f.zip") == date(2025, 12, 31)
    assert sh.f13_period("x/2023q1_form13f.zip") == date(2022, 12, 31)          # the older quarterly names are read since 23 Dec 2026
    assert sh.f13_period("x/form13f.zip") is None
    assert sh.f13_public_day(period) == date(2026, 8, 19)
    # 14 Feb 2026 was a Saturday and 16 Feb a holiday: filings made on Tuesday 17 Feb were on time.
    q4 = [{"ACCESSION_NUMBER": "q", "CIK": "Q", "FILING_DATE": "17-FEB-2026", "SUBMISSIONTYPE": "13F-HR", "PERIODOFREPORT": "31-DEC-2025"}]
    assert sh.f13_filings(q4, [], date(2025, 12, 31)) == {"q": "Q"}


def test_ownership_changes_need_consecutive_quarters_and_one_share_basis():
    rows = [(date(2026, 3, 31), "A", 10, 40.0, 100, date(2026, 5, 18)), (date(2026, 6, 30), "A", 15, 50.0, 100, date(2026, 8, 17)),
            (date(2025, 12, 31), "B", 1, 10.0, 100, date(2026, 2, 17)), (date(2026, 6, 30), "B", 2, 20.0, 100, date(2026, 8, 17))]
    shares = {"A": [(date(2026, 5, 1), 100.0), (date(2026, 8, 1), 100.0), (date(2026, 9, 1), 400.0)]}
    got = flows.ownership_changes(rows, shares)
    assert got == [("A", date(2026, 8, 17), pytest.approx(0.10), pytest.approx(0.05))]


def test_peers_come_from_text_dated_before_the_day_and_are_neutralized_in_their_bucket():
    text = ("We sell chips. We compete primarily with Advanced Micro Devices, Inc., Intel Corporation and Qualcomm. Our semiconductor "
            "semiconductors use artificial intelligence and machine learning.")
    names = sp.competitor_names(text)
    assert any(n.startswith("Intel") for n in names) and any("Micro" in n for n in names) and "We" not in names
    assert sp.technologies(text) == ["artificial_intelligence", "semiconductors"]
    day = date(2026, 6, 1)
    peers = sp.peers_asof(day, [("S", date(2026, 1, 1), "C"), ("S", day, "LATER")], [("A", date(2026, 2, 1), "B")],
                          [(t, date(2026, 3, 1), tag) for t in ("A", "D") for tag in ("semiconductors", "data_centers")])
    assert peers["S"] == {"C"} and peers["C"] == {"S"} and peers["A"] == {"B", "D"} and "LATER" not in peers
    values = {f"N{k}": float(k) for k in range(5)} | {"LONE": 9.0}
    out = sp.neutralize(values, {**{f"N{k}": ("Tech", 0) for k in range(5)}, "LONE": ("Energy", 0)})
    assert out["N0"] == -2.0 and sum(out.values()) == pytest.approx(0.0) and "LONE" not in out


def test_trial_features_are_kept_away_from_everything_live():
    assert not set(sf.TRIAL_REGISTRY) & set(sf.REGISTRY)
    assert set(pf.PRICE_FEATURES) <= set(sf.TRIAL_REGISTRY) and sf.ttl("ixbrl_10b5_1_adoption") == 100
    assert (set(ef.FUNDAMENTAL_FEATURES) - {"shareholder_payout_ttm"}) | {"shareholder_yield"} <= set(sf.TRIAL_REGISTRY)
    from shared.utils import factor_model as fm
    assert not (set(fm.FEATURES) & set(sf.TRIAL_REGISTRY))
    for path in ("services/agents/case_file_job.py", "services/agents/researcher.py", "services/agents/auto_trader.py"):
        assert "TRIAL_REGISTRY" not in (ROOT / path).read_text(encoding="utf-8")


# -- the loader and jobs -----------------------------------------------------------------------------------------------------------

class _Db:
    def __init__(self, dates, small_until):
        self.dates, self.small_until, self.writes = dates, small_until, []

    async def query(self, sql, *args):
        if sql == pj._SESSIONS_SQL:
            return [{"day": d} for d in self.dates if args[0] <= d <= args[1]]
        if sql == pj._ISSUERS_SQL:
            return [{"ticker": "BIG"}]
        if sql == pj._SHARES_SQL:
            return [{"ticker": "BIG", "concept": "EntityCommonStockSharesOutstanding", "period_start": None, "period_end": d, "value": v,
                     "filed": d, "accn": str(d)} for d, v in ((self.dates[0] - timedelta(days=30), 1e6), (self.small_until, 5e7))
                    if "BIG" in args[0]]
        if sql == pj._BARS_SQL:
            return [{"ticker": t, "day": d, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1e6}
                    for t in args[0] for d in self.dates if args[1] <= d <= args[2] and t in ("BIG", "SPY")]
        return []

    async def execute_many(self, sql, rows):
        self.writes.extend(rows)


def test_a_company_is_large_only_from_the_day_its_filed_share_count_makes_it_so():
    dates = _sessions(120, date(2026, 1, 5))
    db = _Db(dates, small_until=dates[60])
    u = asyncio.run(pj.load_universe(db, dates[0], dates[100]))
    j = u.tickers.index("BIG")
    assert u.dates[-1] == dates[100] and not u.eligible[60, j] and u.eligible[62, j]
    assert u.grid == pj.weekly_sessions(u.dates, dates[0]) and u.grid[-1] == len(u.dates) - 1


def test_one_failing_family_is_reported_and_the_others_still_run(monkeypatch):
    job = pj.PriceFeaturesJob(SimpleNamespace(), None)

    async def universe(db, write_from, write_to=date.max):
        return SimpleNamespace(tickers=["A"], grid=[0])

    async def ok(u):
        return 3

    async def broken(u):
        raise RuntimeError("no table")

    monkeypatch.setattr(pj, "load_universe", universe)
    for name in ("_price", "_borrow", "_blackout", "_sessions", "_insider", "_schema_peers"):
        monkeypatch.setattr(job, name, ok)
    monkeypatch.setattr(job, "_thirteen_f", broken)
    out = asyncio.run(job.run_once(date(2026, 11, 1)))
    assert out["13f"] == -1 and out["price"] == 3 and out["schema_peers"] == 3


def test_the_kronos_trial_stops_without_its_optional_code_and_guards_the_trained_period(capsys):
    import importlib.util
    spec = importlib.util.spec_from_file_location("trial_kronos", ROOT / "scripts" / "trial_kronos_features.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.load_predictor = lambda: None
    assert asyncio.run(mod.run(mod.EARLIEST_UNSEEN, 10, 2)) == 2 and "not installed" in capsys.readouterr().out
    signal = np.arange(40, dtype=float)
    assert mod.rank_ic(signal, signal ** 3) == pytest.approx(1.0) and mod.rank_ic(signal[:10], signal[:10]) is None
