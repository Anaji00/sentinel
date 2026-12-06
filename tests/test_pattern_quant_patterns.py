"""The five quant patterns: each fires on its own case and stays quiet beside it."""
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from shared.patterns import quant_beta_drift as drift
from shared.patterns import quant_borrow as borrow
from shared.patterns import quant_dispersion as disp
from shared.patterns import quant_held_event as held
from shared.patterns import quant_quiet as quiet
from shared.patterns.base import Check, Inputs
from shared.utils import quant_patterns as qp
from shared.utils import yardstick as ys

NOW = datetime(2027, 6, 1, tzinfo=timezone.utc)
DAYS = [date(2026, 1, 1) + timedelta(days=i) for i in range(420)]


def _inputs(closes=None, **rows):
    return Inputs(now=NOW, closes=closes or {}, rows=rows)


def _rows(**rows):
    return Inputs(now=NOW, closes={}, rows=rows)              # a query named "closes" would otherwise land in Inputs.closes


def _walk(rng, sd, n=len(DAYS), calm_from=None):
    r = rng.normal(0, sd, n)
    if calm_from is not None:
        r[calm_from:] *= 0.25
    return dict(zip(DAYS[:n], 100 * np.cumprod(1 + r)))


def _market(extra=None, n=280, seed=1):
    rng = np.random.default_rng(seed)
    closes = {"SPY": _walk(rng, 0.008, n)}
    closes.update({f"N{i}": _walk(rng, 0.02, n) for i in range(120)})
    closes.update(extra or {})
    return closes


def test_quiet_fires_on_a_stock_gone_calm_and_not_on_a_normal_or_thin_one():
    closes = _market({"CALM": _walk(np.random.default_rng(9), 0.03, 280, calm_from=268)})
    vol = [{"ticker": "CALM", "recent": 120.0, "usual": 100.0}, {"ticker": "N1", "recent": 120.0, "usual": 100.0}]
    found = quiet.detect(_inputs(closes, volume=vol))
    assert [f.subject for f in found] == ["CALM"] and found[0].checks[0].sessions == 5
    assert quiet.detect(_inputs(closes, volume=[{"ticker": "CALM", "recent": 80.0, "usual": 100.0}])) == []      # thin volume
    pinned = _market({"DEAL": {d: 50.0 for d in DAYS[:280]}})
    assert quiet.detect(_inputs(pinned, volume=[{"ticker": "DEAL", "recent": 1.0, "usual": 1.0}])) == []         # pinned price


def test_the_quiet_volume_query_looks_names_up_by_array_and_stays_bounded():
    sql = quiet.PATTERN.queries[0].sql
    assert "ticker = ANY(ARRAY(" in sql and "ticker IN (" not in sql and "($1::timestamptz)::date" in sql      # the IN form timed out on 5 Dec


def test_quiet_is_judged_against_the_typical_stock_on_a_year_baseline():
    closes = _market({"CALM": _walk(np.random.default_rng(9), 0.03, 280)})
    days = sorted(closes["SPY"])
    closes["CALM"][days[275]] = closes["CALM"][days[270]] * 1.6
    f = quiet.Finding(subject="CALM", session=days[270], headline="x")
    got = quiet.judge(Check(5, "w"), f, _inputs(closes))
    assert got.held is True
    assert quiet.judge(Check(5, "w"), quiet.Finding(subject="CALM", session=days[-1], headline="x"), _inputs(closes)) is None


def _borrow_rows(last_fee, last_available=1000.0, ticker="SQ"):
    rows = [{"ticker": ticker, "day": DAYS[i], "fee_rate": 2.0, "available": 1000.0} for i in range(15)]
    rows.append({"ticker": ticker, "day": DAYS[15], "fee_rate": last_fee, "available": last_available})
    return rows


def test_borrow_fires_when_it_starts_and_stays_quiet_otherwise():
    found = borrow.detect(_inputs(borrow=_borrow_rows(12.0)))
    assert len(found) == 1 and "dearer" in found[0].headline and [c.sessions for c in found[0].checks] == [5, 21]
    assert "scarcer" in borrow.detect(_inputs(borrow=_borrow_rows(2.0, 100.0)))[0].headline
    assert borrow.detect(_inputs(borrow=_borrow_rows(4.5))) == []                           # doubled but under 5% a year
    again = _borrow_rows(12.0) + [{"ticker": "SQ", "day": DAYS[16], "fee_rate": 12.0, "available": 1000.0}]
    assert borrow.detect(_inputs(borrow=again)) == []                                       # already said
    later = borrow.judge(Check(5, "w"), found[0], _inputs(borrow=again))
    assert later.held is True
    assert borrow.judge(Check(5, "w"), found[0], _inputs(borrow=_borrow_rows(12.0, ticker="OTHER"))).held is None


def _account(beta_actual):
    days = [ys.SINCE - timedelta(days=1) + timedelta(days=i) for i in range(22)]        # the first full 21-interval window
    rng = np.random.default_rng(4)
    history = [days[0] - timedelta(days=200 - i) for i in range(200)] + days
    m = rng.normal(0, 0.01, len(history))
    spy = dict(zip(history, 100 * np.cumprod(1 + m)))
    stock = dict(zip(history, 50 * np.cumprod(1 + m)))                                      # beta 1
    equity, level = [], 100_000.0
    for i, d in enumerate(days):
        if i:
            level *= 1 + beta_actual * (spy[d] / spy[days[i - 1]] - 1)
        equity.append({"day": d, "equity": level, "spy_close": spy[d], "spy_at_equity": spy[d]})
    fills = [{"day": days[0] - timedelta(days=3), "symbol": "AAA", "side": "buy", "filled_qty": 60_000.0 / stock[days[0]]}]
    closes = [{"ticker": t, "day": d, "close": c[d]} for t, c in (("SPY", spy), ("AAA", stock)) for d in history]
    return {"equity": equity, "fills": fills, "closes": closes}


def test_beta_drift_fires_when_the_account_leaves_its_sizing():
    found = drift.detect(_rows(**_account(1.6)))
    assert len(found) == 1 and found[0].subject == "account" and found[0].numbers["gap"] > 0.3 and "AAA" in found[0].cause[0]
    assert drift.detect(_rows(**_account(0.6))) == []
    short = _account(1.6)
    short["equity"] = short["equity"][:15]
    assert drift.detect(_rows(**short)) == []                                             # under 21 intervals


def _event(item="3.02", ticker="AAA", kind="filing", tags=()):
    return {"event_id": "e1", "type": kind, "source": "sec_edgar", "headline": f"8-K {ticker}", "tags": list(tags), "primary_entity_id": ticker,
            "summary": f"Material 8-K Event for {ticker}: {item}: Unregistered Sales of Equity Securities.", "financial_data": None,
            "occurred_at": datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc), "created_at": datetime(2026, 12, 7, 21, 5, tzinfo=timezone.utc)}


def test_a_studied_event_on_a_held_name_carries_its_past_record_and_others_do_not():
    fills = [{"symbol": "AAA", "side": "buy", "filled_qty": 10.0}]
    found = held.detect(_inputs(events=[_event()], fills=fills))
    assert len(found) == 1 and "long" in found[0].headline and "against this position" in found[0].cause[1]
    assert found[0].numbers["family"] == "8k_dilution" and [c.sessions for c in found[0].checks] == [5, 21]
    assert held.detect(_inputs(events=[_event("5.02")], fills=fills)) == []                 # not a studied kind
    assert held.detect(_inputs(events=[_event(ticker="ZZZ")], fills=fills)) == []           # not held
    short = held.detect(_inputs(events=[_event()], fills=[{"symbol": "AAA", "side": "sell", "filled_qty": 10.0}]))
    assert "with this position" in short[0].cause[1]
    assert (held.PATTERN.claim, held.PATTERN.registration) == ("direction", held.REGISTRATION)


def _spread(last_sd):
    rng = np.random.default_rng(2)
    n = 320
    closes = {"SPY": {d: 100.0 for d in DAYS[:n]}}
    for i in range(320):
        r = rng.normal(0, 0.01, n)
        r[n - 1] = rng.normal(0, last_sd)
        closes[f"N{i}"] = dict(zip(DAYS[:n], 100 * np.cumprod(1 + r)))
    return closes


def test_dispersion_fires_at_an_extreme_only_and_needs_a_year():
    found = disp.detect(_inputs(_spread(0.4)))
    assert len(found) == 1 and found[0].numbers["state"] == "high" and "further apart" in found[0].headline
    series = qp.dispersion_series(_spread(0.01))
    assert qp.dispersion_rank(series, 10) is None
    assert disp.detect(_inputs({"SPY": {d: 1.0 for d in DAYS[:50]}})) == []


def test_the_pure_helpers():
    assert qp.held_positions([{"symbol": "A", "side": "buy", "filled_qty": 5}, {"symbol": "A", "side": "sell", "filled_qty": 5}]) == {}
    assert qp.realised_beta([0.01] * 5, [0.01] * 5) is None
    m = list(np.random.default_rng(0).normal(0, 0.01, 21))
    assert qp.realised_beta([2 * x for x in m], m) == pytest.approx(2.0)
