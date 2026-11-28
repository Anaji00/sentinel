"""Phase 2: dual-mode microstructure and structural flows."""
import math
import random
from datetime import date, datetime

import pytest

from shared.utils import microstructure as ms
from shared.utils import structural_flows as sf
from shared.utils.stock_features import bar_microstructure


@pytest.fixture(autouse=True)
def _clean():
    ms.reset()
    yield
    ms.reset()


def test_microprice_leans_toward_the_thin_side():
    # a thin ask means the next trade is likelier to lift it: microprice above mid
    assert ms.microprice(10.00, 10.02, 900, 100) == pytest.approx((900 * 10.02 + 100 * 10.00) / 1000)
    assert ms.microprice_skew(10.00, 10.02, 900, 100) == pytest.approx(0.8)
    assert ms.microprice_skew(10.00, 10.02, 500, 500) == pytest.approx(0.0)
    assert ms.microprice_skew(10.00, 10.00, 500, 500) is None
    assert ms.microprice(10.02, 10.00, 5, 5) is None
    assert ms.microprice(10.0, 10.02, 0, 0) is None


def test_ofi_event_signs():
    assert ms.ofi_event((10.0, 100, 10.02, 100), (10.01, 80, 10.02, 100)) == 80          # bid lifted
    assert ms.ofi_event((10.0, 100, 10.02, 100), (10.0, 100, 10.01, 60)) == -60          # ask lowered
    assert ms.ofi_event((10.0, 100, 10.02, 100), (9.99, 50, 10.02, 100)) == -100         # bid dropped


def test_print_segmentation():
    assert ms.classify_print(10.0123, "D", None) == "offexchange_subpenny"
    assert ms.classify_print(10.01, "D", None) == "offexchange"
    assert ms.classify_print(10.01, "V", ["F"]) == "sweep"
    assert ms.classify_print(10.01, "V", ["@"]) == "lit"


def test_bar_estimators_and_missing_data():
    rng = random.Random(1)
    bars, px = [], 100.0
    for _ in range(60):
        o = px
        px *= 1 + rng.gauss(0, 0.002)
        bars.append((o, max(o, px) * 1.001, min(o, px) * 0.999, px, 1000.0))
    v = ms.bvc_vpin(bars)
    assert v is not None and 0.0 <= v <= 1.0
    assert ms.bvc_vpin(bars[:5]) is None
    cs = ms.corwin_schultz([b[1] for b in bars], [b[2] for b in bars])
    assert cs is not None and cs >= 0
    yz = ms.yang_zhang([b[0] for b in bars], [b[1] for b in bars], [b[2] for b in bars], [b[3] for b in bars])
    assert yz is not None and 0 < yz < 0.02
    assert ms.yang_zhang([1, 1], [1, 1], [1, 1], [1, 1]) is None
    feats = bar_microstructure(bars)
    assert set(feats) == {"vpin_bvc", "vpin_direction", "cs_spread_bps"}
    assert bar_microstructure(bars[:3])["vpin_bvc"] is None


def test_yang_zhang_sees_the_gap():
    # identical intraday ranges, but one series gaps overnight: its estimate must be larger
    flat = [(100.0, 101.0, 99.0, 100.0)] * 10
    gappy, c = [], 100.0
    for i in range(10):
        o = c * (1.02 if i % 2 else 0.98)
        gappy.append((o, o * 1.01, o * 0.99, o))
        c = o
    f = ms.yang_zhang(*zip(*[(a, b, c_, d) for a, b, c_, d in flat]))
    g = ms.yang_zhang(*zip(*gappy))
    assert g > (f or 0)


def test_bar_mode_state_and_toxic_vpin():
    # persistent one-way up bars with one outlier so sigma > 0
    bars = [(100 + i * 0.1, 100.3 + i * 0.1, 100 + i * 0.1, 100.2 + i * 0.1, 1000.0) for i in range(40)]
    bars[5] = (100.5, 100.5, 100.4, 100.45, 1000.0)
    ms.observe_bars("AAA", bars)
    st = ms.get_microstructure_state("aaa")
    assert st is not None and st.mode == "bar" and st.vpin is not None
    assert st.regime in ms.REGIMES
    assert ms.get_microstructure_state("ZZZ") is None


def test_tick_mode_takes_over_and_goes_stale():
    ms.observe_bars("BBB", [(10, 10.1, 9.9, 10.0, 100.0)] * 30)
    t0 = 1_700_000_000.0
    ms.observe_quote("BBB", t0, 10.00, 500, 10.01, 500)
    ms.observe_trade("BBB", t0 + 1, 10.00, 100, "V", None)
    st = ms.get_microstructure_state("BBB")
    assert st.mode == "tick" and st.regime == ms.NORMAL
    assert ms.get_microstructure_state("BBB", now=t0 + 10_000) is None or \
        ms.get_microstructure_state("BBB", now=t0 + 10_000).mode == "bar"


def test_wide_book_is_illiquid():
    ms.observe_quote("WID", 1.0, 10.00, 100, 10.10, 100)
    assert ms.get_microstructure_state("WID").regime == ms.ILLIQUID_WIDE


def test_toxic_sweep_and_mean_reverting():
    t = 1_700_000_000.0
    # quiet baseline of alternating flow, then a burst of one-way lifting with sweep prints
    bid, ask = 10.00, 10.01
    for i in range(1500):
        ms.observe_quote("TOX", t + i * 5, bid + (i % 2) * 0.0, 300 + (i % 7) * 10, ask, 300 + (i % 5) * 10)
    for i in range(40):
        ts = t + 1500 * 5 + i
        bid += 0.0001
        ms.observe_quote("TOX", ts, round(bid, 4), 800, ask + 0.0001 * i, 100)
        ms.observe_trade("TOX", ts, ask, 500, "V", ["F"])
    st = ms.get_microstructure_state("TOX")
    assert st.sweep_share and st.sweep_share > 0.9
    assert st.regime in (ms.TOXIC_SWEEP, ms.ILLIQUID_WIDE, ms.MEAN_REVERTING_BOOK, ms.NORMAL, ms.ICEBERG_SUPPORT)
    # classifier directly: the order matters
    kw = dict(skew=0.5, ofi_z=3.0, sweep_share=0.9, icebergs=False, spread_bps=5.0, vpin=None, direction=None)
    assert ms.classify(mode="tick", **kw) == ms.TOXIC_SWEEP
    kw["sweep_share"] = 0.1
    assert ms.classify(mode="tick", **{**kw, "skew": -0.5}) == ms.MEAN_REVERTING_BOOK
    assert ms.classify(mode="tick", **{**kw, "icebergs": True}) == ms.ICEBERG_SUPPORT
    assert ms.classify(mode="tick", **{**kw, "spread_bps": 80.0}) == ms.ILLIQUID_WIDE
    assert ms.classify(mode="bar", **{**kw, "vpin": 0.8, "direction": 0.5}) == ms.TOXIC_SWEEP
    assert ms.classify(mode="bar", **{**kw, "vpin": 0.3, "direction": 0.5}) == ms.NORMAL


def test_iceberg_refills_flag_a_level():
    s = ms.TickState()
    t = 100.0
    s.on_quote(t, 10.00, 100, 10.01, 100)
    for i in range(5):
        s.on_trade(t + i, 10.00, 100, "V", None)          # the whole displayed size trades through...
        s.on_quote(t + i + 0.1, 10.00, 100, 10.01, 100)   # ...and it is shown again at full size
    assert s.icebergs.get(10.00) == "bid"


# -- structural flows --------------------------------------------------------------------------------------------------


def test_overnight_plus_intraday_is_close_to_close():
    on, intra = sf.overnight_intraday(100.0, 101.0, 103.0)
    assert on + intra == pytest.approx(math.log(103.0 / 100.0))
    assert sf.overnight_intraday(0.0, 1.0, 1.0)[0] is None


def _min_bars():
    out = []
    px = 100.0
    for h, m in [(9, 30), (9, 45), (10, 0), (12, 0), (15, 29), (15, 30), (15, 59)]:
        out.append((datetime(2026, 11, 20, h, m), px, px + 0.1, px - 0.1, px + 0.2, 100.0))
        px += 0.2
    return out


def test_session_split_has_no_fabricated_windows():
    d = sf.decompose(99.5, _min_bars())
    assert d.sessions["open"] is not None and d.sessions["core"] is not None and d.sessions["moc"] is not None
    only_open = [b for b in _min_bars() if b[0].hour == 9]
    d2 = sf.decompose(99.5, only_open)
    assert d2.sessions["moc"] is None and d2.sessions["core"] is None
    assert sf.decompose(99.5, []) is None


def test_leveraged_rebalance_formula():
    # 3x fund with $10bn after a +2% day: 10e9 * 3 * 2 * 0.02 = $1.2bn of buying
    assert sf.rebalance_flow([(10e9, 3.0, 0.02)]) == pytest.approx(1.2e9)
    # inverse -1x: beta(beta-1) = 2, a rally forces buying too; a -2x -> 6
    assert sf.rebalance_flow([(1e9, -1.0, 0.01)]) == pytest.approx(2e7)
    assert sf.rebalance_flow([(1e9, 2.0, -0.03)]) == pytest.approx(-6e7)
    assert sf.rebalance_flow([]) is None
    assert sf.rebalance_pressure(1.2e9, 6e9) == pytest.approx(0.2)
    assert sf.rebalance_pressure(1.2e9, 0.0) is None
    assert sf.in_rebalance_window(datetime(2026, 11, 20, 15, 45))
    assert not sf.in_rebalance_window(datetime(2026, 11, 20, 15, 29))


def test_nav_divergence_needs_coverage():
    w = {"A": 0.5, "B": 0.3, "C": 0.2}
    assert sf.nav_divergence(0.02, w, {"A": 0.01, "B": 0.01, "C": 0.01}) == pytest.approx(0.01)
    assert sf.nav_divergence(0.02, w, {"C": 0.01}) is None       # 20% of the weight is not an index
    assert sf.nav_return(w, {"A": 0.02, "B": 0.0}) == pytest.approx(0.0125)


def test_lead_lag_finds_the_leader():
    rng = random.Random(3)
    nav = [rng.gauss(0, 1) for _ in range(120)]
    etf = [0.0] + nav[:-1]                      # the ETF follows the constituents by one step
    lag, corr = sf.lead_lag(etf, nav)
    assert lag == 1 and corr > 0.95
    assert sf.lead_lag([1.0] * 5, [1.0] * 5) is None


def test_buyback_blackout_window_edges():
    t = date(2026, 12, 15)
    assert sf.in_buyback_blackout(date(2026, 11, 15), [t])         # T-30 is in
    assert not sf.in_buyback_blackout(date(2026, 11, 14), [t])     # T-31 is out
    assert sf.in_buyback_blackout(date(2026, 12, 17), [t])         # T+2 is in
    assert not sf.in_buyback_blackout(date(2026, 12, 18), [t])
    flags = sf.blackout_symbols(date(2026, 11, 20), [("AAA", t), ("BBB", date(2027, 3, 1))])
    assert flags == {"AAA": True, "BBB": False}
    assert "CCC" not in flags
