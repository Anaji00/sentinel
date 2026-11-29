"""Trading fixes, 29 Nov 2026 (owner's yes): the drawdown peak, the per-name cap after whole shares, a safety record that cannot be read,
an unusable account value, and value-at-risk on a series with a missing number."""
import asyncio
import math
from datetime import date
from types import SimpleNamespace

import pytest

from services.agents import auto_trader as tr
from shared.utils import auto_trade as at
from shared.utils import quant_calc


class _Db:
    """The equity record, newest first, honouring a LIMIT and a since-date the way the table would."""

    def __init__(self, rows=(), fail_read=False, fail_write=False):
        self.rows, self.fail_read, self.fail_write, self.written = list(rows), fail_read, fail_write, []

    async def query(self, sql, *args):
        if self.fail_read:
            raise ConnectionError("database unreachable")
        rows = sorted(self.rows, key=lambda r: r["day"], reverse=True)
        if "LIMIT 60" in sql:
            rows = rows[:60]
        return rows

    async def query_one(self, sql, *args):
        return {"close": 500.0}

    async def execute(self, sql, *args):
        if self.fail_write:
            raise ConnectionError("database unreachable")
        self.written.append(args)


def _trader(db):
    return tr.AutoTrader(db, None, broker=SimpleNamespace(paper=True))


def _history(n, equity, first=None):
    rows = [{"day": date.fromordinal(date(2026, 1, 1).toordinal() + i), "equity": equity, "spy_close": 500.0} for i in range(n)]
    if first is not None:
        rows[0]["equity"] = first
    return rows


def test_a_peak_older_than_sixty_sessions_still_counts(monkeypatch):
    monkeypatch.delenv("AUTO_TRADE_DRAWDOWN_SINCE", raising=False)
    reasons = asyncio.run(_trader(_Db(_history(90, 80.0, first=100.0)))._check_and_record(date(2026, 6, 1), 80.0, beta=0.0))
    assert any(r.startswith("drawdown") for r in reasons), reasons


def test_the_owner_can_set_where_the_peak_is_measured_from(monkeypatch):
    monkeypatch.setenv("AUTO_TRADE_DRAWDOWN_SINCE", "2026-01-02")
    assert asyncio.run(_trader(_Db(_history(90, 80.0, first=100.0)))._check_and_record(date(2026, 6, 1), 80.0, beta=0.0)) == []


def test_an_unreadable_since_date_measures_from_the_whole_record(monkeypatch):
    monkeypatch.setenv("AUTO_TRADE_DRAWDOWN_SINCE", "last spring")
    assert asyncio.run(_trader(_Db(_history(90, 80.0, first=100.0)))._check_and_record(date(2026, 6, 1), 80.0, beta=0.0))


def test_a_record_that_cannot_be_read_is_not_a_pass():
    assert asyncio.run(_trader(_Db(fail_read=True))._check_and_record(date(2026, 6, 1), 100.0)) is None


def test_a_failed_write_keeps_the_verdict_of_a_successful_read():
    db = _Db(_history(5, 100.0), fail_write=True)
    reasons = asyncio.run(_trader(db)._check_and_record(date(2026, 6, 1), 70.0, beta=0.0))
    assert reasons and any(r.startswith("day loss") for r in reasons)


def test_whole_share_rounding_stays_under_the_per_name_cap():
    equity, cap = 10_000.0, 0.03
    prices = {f"S{i}": 199.0 for i in range(6)}
    weights = {t: -cap for t in prices}
    shares = at.target_shares(weights, equity, prices, max_name=cap)
    assert shares and all(-q * prices[t] <= cap * equity + 1e-6 for t, q in shares.items()), shares


def test_rounding_up_is_still_used_where_there_is_room_under_the_cap():
    prices = {"A": 40.0, "B": 40.0, "C": 40.0}
    shares = at.target_shares({t: -0.01 for t in prices}, 10_000.0, prices, max_name=0.03)      # 100 dollars each: 2.5 shares
    assert sum(-q for q in shares.values()) > 6 and all(-q * 40.0 <= 300.0 for q in shares.values())


@pytest.mark.parametrize("seed", range(200))
def test_no_short_breaches_the_cap_for_any_prices(seed):
    import random
    rng = random.Random(seed)
    prices = {f"S{i}": round(rng.uniform(3, 900), 2) for i in range(rng.randint(2, 40))}
    equity = rng.uniform(5_000, 200_000)
    weights = at.cap_weights({t: -rng.uniform(0.001, 0.08) for t in prices}, 0.03)
    shares = at.target_shares(weights, equity, prices, max_name=0.03)
    assert all(-q * prices[t] <= 0.03 * equity + 1e-6 for t, q in shares.items())


@pytest.mark.parametrize("value", [float("nan"), float("inf"), 0.0, -5.0])
def test_an_unusable_account_value_is_recognised(value):
    assert not at.usable_account_value(value)
    assert at.usable_account_value(100_000.0)


@pytest.mark.parametrize("measure", [quant_calc.var_historical, quant_calc.var_parametric, quant_calc.cvar_historical])
def test_one_missing_return_does_not_read_as_no_risk(measure):
    returns = [-0.05, 0.01, -0.02, 0.02, -0.04, 0.01, -0.03, 0.02, -0.01, 0.01, -0.05, 0.02]
    clean = measure(returns, position_value=1000.0)
    assert clean > 0 and math.isclose(measure(returns + [float("nan"), float("inf")], position_value=1000.0), clean)
