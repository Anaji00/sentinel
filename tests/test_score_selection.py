"""Pure-function tests for shared/utils/score_selection.py (S-SEL registration, 26 Nov 2026)."""
import math
import random
from datetime import date, timedelta

from shared.utils import score_selection as ss

DAYS = [date(2026, 11, d) for d in (2, 3, 4, 5, 6, 9, 10)]


def test_entry_index_never_looks_back():
    assert ss.entry_index(DAYS, date(2026, 11, 3), True) == 1            # session, before 15:45: that close
    assert ss.entry_index(DAYS, date(2026, 11, 3), False) == 2           # after 15:45: the next close
    assert ss.entry_index(DAYS, date(2026, 11, 7), True) == 5            # Saturday: Monday, whatever the hour
    assert ss.entry_index(DAYS, date(2026, 11, 7), False) == 5
    assert ss.entry_index(DAYS, date(2026, 11, 10), False) is None


def test_market_model_recovers_beta_and_residual():
    rng = random.Random(2)
    mkt = [rng.gauss(0, 0.01) for _ in range(150)]
    stk = [1.5 * m + rng.gauss(0, 0.005) for m in mkt]
    beta, sd = ss.market_model(stk, mkt)
    assert abs(beta - 1.5) < 0.1 and 0.004 < sd < 0.006
    assert ss.market_model(stk[:40], mkt[:40]) is None
    assert ss.market_model(stk, [0.0] * 150) is None
    assert ss.market_model([10 * m for m in mkt], mkt)[0] == ss.BETA_CLIP[1]
    gaps = [float("nan") if i % 2 else s for i, s in enumerate(stk)]
    assert ss.market_model(gaps, mkt) is not None


def test_newey_west_widens_with_positive_autocorrelation():
    rng = random.Random(4)
    base = [rng.gauss(0.3, 1.0) for _ in range(60)]
    overlapped = [sum(base[max(0, i - 4):i + 1]) / 5 for i in range(60)]
    plain, adjusted = ss.newey_west_t(overlapped, 0), ss.newey_west_t(overlapped, 4)
    assert abs(adjusted[1]) < abs(plain[1]) and adjusted[0] == plain[0]
    assert ss.newey_west_t([1.0] * 10, 0) is None and ss.newey_west_t([1.0, 2.0], 0) is None


def test_thirds_ties_and_buckets():
    pct = ss.midrank_percentiles([0.5] * 8 + [0.9, 0.1])
    assert ss.third(pct[-1]) == 0 and ss.third(pct[-2]) == 2 and ss.third(pct[0]) == 1
    assert ss.bucket_of(0.0) == "<0.3" and ss.bucket_of(0.3) == "0.3-0.5" and ss.bucket_of(0.8) == ">=0.8" and ss.bucket_of(1.0) == ">=0.8"


def test_daily_spread_needs_both_sides_and_halves():
    d0 = date(2026, 9, 1)
    top = [(d0 + timedelta(days=i), 1.0) for i in range(10)]
    bot = [(d0 + timedelta(days=i), 0.2) for i in range(8)]
    sp = ss.daily_spread(top, bot)
    assert len(sp) == 8 and all(math.isclose(v, 0.8) for v in sp.values())
    flip = {d0 + timedelta(days=i): (1.0 if i < 5 else -1.0) for i in range(10)}
    assert not ss.halves_agree(flip) and ss.halves_agree(sp)
    res = ss.series_test({d0 + timedelta(days=i): 0.5 + 0.1 * (i % 3) for i in range(20)}, 5)
    assert res["days"] == 20 and res["t"] > 3 and res["halves"]


