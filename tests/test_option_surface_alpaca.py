"""The free option data adapter: volatilities solved from midpoints must give back the surface they were priced from."""
from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone

import pytest

from shared.utils import option_chain as oc
from shared.utils import option_iv as oiv
from shared.utils.option_surface_alpaca import atm_iv30, build_chain, quote_mid

NOW = datetime(2026, 11, 28, 4, 0, tzinfo=timezone.utc)
TODAY = date(2026, 11, 27)
SPOT = 100.0


def _price(right, k, t, sigma, r=oiv.RISK_FREE):
    d1 = (math.log(SPOT / k) + (r + 0.5 * sigma * sigma) * t) / (sigma * math.sqrt(t))
    d2 = d1 - sigma * math.sqrt(t)
    n = lambda x: 0.5 * math.erfc(-x / math.sqrt(2))
    return SPOT * n(d1) - k * math.exp(-r * t) * n(d2) if right == "C" else k * math.exp(-r * t) * n(-d2) - SPOT * n(-d1)


def _chain(skew=0.05):
    contracts, snaps = [], {}
    for days in (21, 42):
        expiry = TODAY + timedelta(days=days)
        for k in range(80, 121, 2):
            for right in "CP":
                sym = f"ABC{expiry:%y%m%d}{right}{k * 1000:08d}"
                sigma = 0.30 + (skew if k < 100 else 0.0) * (100 - k) / 10
                mid = _price(right, k, days / 365, sigma)
                contracts.append({"symbol": sym, "open_interest": "500"})
                snaps[sym] = {"latestQuote": {"bp": mid * 0.99, "ap": mid * 1.01, "t": "2026-11-27T20:59:00Z"}, "dailyBar": {"v": 10}}
    return contracts, snaps


def test_the_solved_surface_matches_the_one_it_was_priced_from_and_feeds_the_summary():
    contracts, snaps = _chain()
    chain, counts = build_chain(contracts, snaps, SPOT, TODAY, now=NOW)
    assert counts["contracts"] == counts["with_open_interest"] == len(contracts) and counts["with_iv"] > 0.8 * len(contracts)
    assert chain["data"]["iv30"] == pytest.approx(30.0, abs=0.6)
    summary = oc.summarize(chain, TODAY, rv20=0.25)
    assert summary["net_gex"] is not None and summary["skew_25d"] > 0 and summary["risk_reversal_25d"] < 0
    assert summary["vrp"] == pytest.approx(0.30 ** 2 - 0.25 ** 2, abs=0.006) and summary["net_charm"] is not None


def test_unusable_quotes_leave_greeks_missing_but_keep_open_interest():
    good = {"bp": 1.0, "ap": 1.1, "t": "2026-11-27T20:59:00Z"}
    assert quote_mid(good, NOW) == pytest.approx(1.05)
    for bad in (None, {**good, "bp": 0}, {**good, "ap": 0.9}, {**good, "ap": 3.0}, {**good, "t": "2026-11-20T20:59:00Z"},
                {**good, "t": "not a time"}, {**good, "t": "2026-11-27T20:59:00"}):
        assert quote_mid(bad, NOW) is None, bad
    contracts, _ = _chain()
    chain, counts = build_chain(contracts, {}, SPOT, TODAY, now=NOW)
    row = chain["data"]["options"][0]
    assert row["open_interest"] == 500 and row["iv"] is None and row["gamma"] is None and counts["with_iv"] == 0
    assert chain["data"]["iv30"] is None
    assert build_chain(contracts, {}, 0.0, TODAY, now=NOW)[0] is None


def test_thirty_day_volatility_needs_both_sides_and_interpolates_in_variance():
    points = {21: [(0.5, 0.2), (-0.5, 0.2)], 42: [(0.5, 0.4), (-0.5, 0.4)]}
    w = 9 / 21
    assert atm_iv30(points) == pytest.approx(math.sqrt(((1 - w) * 0.04 * 21 + w * 0.16 * 42) / 30))
    assert atm_iv30({21: points[21]}) is None and atm_iv30({30: points[21]}) == pytest.approx(0.2)
