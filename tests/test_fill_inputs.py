import math
from datetime import date, datetime, timedelta, timezone

from shared.utils import fill_inputs as fi

DAY = date(2026, 11, 23)


def bars(n=40, end=DAY - timedelta(days=1), px=100.0, vol=1_000_000.0):
    """(day, open, high, low, close, volume), oldest first, ending on `end`."""
    out = []
    for i in range(n):
        c = px * (1.01 if i % 2 else 0.99)
        out.append((end - timedelta(days=n - 1 - i), px, max(px, c) * 1.005, min(px, c) * 0.995, c, vol * (1 + (i % 3) * 0.1)))
    return out


def fill(**kw):
    return {"day": DAY, "symbol": "AAA", "side": "buy", "filled_qty": 1000, "fill_price": 101.0, "ref_price": 100.0,
            "submitted_at": datetime(2026, 11, 23, 14, 40, tzinfo=timezone.utc), **kw}


def test_row_matches_hand_computed_values():
    b = bars()
    r = fi.fill_row(fill(), b, quote_bps=8.0)
    assert r["arrival_bps"] == 100.0 and r["notional_usd"] == 101_000.0
    adv = sum(x[4] * x[5] for x in b[-20:]) / 20
    assert math.isclose(r["adv20_usd"], adv) and r["spread_bps"] == 8.0 and r["spread_source"] == "iex_quote"
    assert math.isclose(r["x_impact_bps"], r["sigma_yz"] * math.sqrt(101_000.0 / adv) * 1e4)
    assert math.isclose(r["y_bps"], 100.0 - 4.0)                                  # realised shortfall less half the spread
    assert r["x_vpin_bps"] == max(0.0, r["vpin"] - 0.5) * r["sigma_yz"] * 1e4 and r["complete"] is True
    assert fi.fill_row(fill(side="sell", fill_price=99.0), b, quote_bps=8.0)["arrival_bps"] == 100.0   # selling below is a cost


def test_missing_inputs_stay_missing_and_the_row_is_not_complete():
    b = bars()
    no_ref = fi.fill_row(fill(ref_price=None), b, quote_bps=8.0)
    assert no_ref["arrival_bps"] is None and no_ref["y_bps"] is None and no_ref["complete"] is False
    short = fi.fill_row(fill(), bars(n=10), quote_bps=None)
    assert short["adv20_usd"] is None and short["sigma_yz"] is None and short["complete"] is False
    bar_spread = fi.fill_row(fill(), b, quote_bps=None)
    assert bar_spread["spread_source"] == "bars_unscaled" and bar_spread["spread_bps"] is not None
    stale = fi.fill_row(fill(), bars(end=DAY - timedelta(days=20)), quote_bps=8.0)
    assert stale["adv20_usd"] is None and stale["complete"] is False                # bars that stopped weeks ago are not used


def test_only_bars_before_the_fill_day_are_read():
    b = bars() + [(DAY, 100.0, 300.0, 50.0, 250.0, 9e9)]                           # the fill day's own bar is not known at submit
    assert fi.fill_row(fill(), b, 8.0) == fi.fill_row(fill(), bars(), 8.0)


def test_sample_summary_counts_the_registered_c1_requirement():
    rows = [{"complete": True, "symbol": f"S{i % 70}", "day": DAY - timedelta(days=i % 21), "spread_source": "iex_quote", "vpin": 0.6} for i in range(320)]
    rows.append({"complete": False, "symbol": "ZZZ", "day": DAY, "spread_source": "none", "vpin": None})
    s = fi.sample_summary(rows)
    assert s["fills"] == 321 and s["complete"] == 320 and s["names"] == 70 and s["sessions"] == 21 and s["c1_ready"] is True
    assert s["vpin_above_half"] == 320 and s["c2_ready"] is True and s["spread_sources"]["iex_quote"] == 320
    assert fi.sample_summary(rows[:100])["c1_ready"] is False
