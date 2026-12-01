"""The pieces connected on 29 Nov 2026: the guard on unfilled opening orders, the venue-algorithm hook, the record-only exit rules and the
cost alarm's window."""
import asyncio
import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from services.agents import auto_trader as tr
from shared.broker.base import OrderSide
from shared.utils import auto_trade as at
from shared.utils import execution_policy as ex
from shared.utils import position_lifecycle as pl

NOW = datetime(2026, 12, 1, 10, 30, tzinfo=tr.NY)


def _quotes(falling: bool, age: float = 5.0):
    """70 minutes of quotes: quiet two-way size changes, then in the last five minutes the price steps against a buyer (or for one)."""
    end = NOW.timestamp() - age
    rows = [(end - 4200 + i * 10, 100.0, 500 + (40 if (i // 30) % 2 else 0) + i % 3, 100.02, 500) for i in range(390)]
    price = 100.0
    for k in range(30):
        price += -0.01 if falling else 0.01
        bid_size, ask_size = (50, 900) if falling else (900, 50)
        rows.append((end - 290 + k * 10, round(price, 2), bid_size, round(price + 0.02, 2), ask_size))
    return rows


def test_the_guard_reads_stored_quotes_and_does_nothing_without_fresh_ones():
    assert ex.quote_guard("buy", _quotes(falling=True), [], NOW.timestamp()) is True
    assert ex.quote_guard("sell", _quotes(falling=True), [], NOW.timestamp()) is False
    assert ex.quote_guard("sell", _quotes(falling=False), [], NOW.timestamp()) is True
    assert ex.quote_guard("buy", _quotes(falling=True, age=120), [], NOW.timestamp()) is None
    assert ex.quote_guard("buy", [], [], NOW.timestamp()) is None


class _Redis:
    def __init__(self, data=None):
        self.data, self.hashes = dict(data or {}), {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    async def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value

    async def expire(self, key, ttl):
        return True


class _GuardDb:
    def __init__(self, resting, quotes):
        self.resting, self.quotes = resting, quotes

    async def query(self, sql, *args):
        if sql == tr._RESTING_SQL:
            return self.resting
        if sql == tr._GUARD_QUOTES_SQL:
            return [dict(zip(("ts", "bid", "bid_size", "ask", "ask_size"), q)) for q in self.quotes.get(args[0], [])]
        return []


class _Broker:
    paper = True

    def __init__(self, working, cancels=True):
        self.working, self.cancels, self.cancelled = working, cancels, []

    async def list_open_orders(self):
        return [{"order_id": i, "client_order_id": c, "symbol": s} for i, c, s in self.working]

    async def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        return self.cancels


def _guarded(working, resting, quotes, redis=None, cancels=True):
    broker = _Broker(working, cancels)
    t = tr.AutoTrader(_GuardDb(resting, quotes), redis or _Redis(), broker=broker)
    return t, broker


def test_only_its_own_working_opening_orders_with_adverse_quotes_are_cancelled(monkeypatch):
    monkeypatch.setattr(tr, "ORDER_GAP_SEC", 0)
    mine = f"{tr.PORTFOLIO}-x"
    working = [("1", mine, "BAD"), ("2", mine, "FINE"), ("3", mine, "NOQUOTE"), ("4", "someone-else", "THEIRS"), ("5", mine, "EXIT")]
    # EXIT is working but not among the opening rows the database returns: an order that reduces a position is never read.
    resting = [{"order_id": i, "symbol": s, "side": "buy"} for i, s in (("1", "BAD"), ("2", "FINE"), ("3", "NOQUOTE"), ("4", "THEIRS"), ("9", "FILLED"))]
    quotes = {s: _quotes(falling=s != "FINE") for s in ("BAD", "FINE", "THEIRS", "FILLED", "EXIT")}
    redis = _Redis()
    t, broker = _guarded(working, resting, quotes, redis)
    assert asyncio.run(t.watch_resting_orders(NOW)) == 1 and broker.cancelled == ["1"]
    assert list(redis.hashes[tr.QUOTE_GUARD_KEY.format(portfolio=tr.PORTFOLIO, day="2026-12-01")]) == ["BAD"]
    assert "'open', 'add', 'flip-open'" in tr._RESTING_SQL


@pytest.mark.parametrize("when,env,halt", [(datetime(2026, 12, 1, 9, 30, tzinfo=tr.NY), {}, None),
                                           (datetime(2026, 12, 1, 15, 58, tzinfo=tr.NY), {}, None),
                                           (datetime(2026, 12, 5, 10, 30, tzinfo=tr.NY), {}, None),
                                           (NOW, {"AUTO_TRADE_QUOTE_GUARD": "0"}, None), (NOW, {}, "stopped by hand")])
def test_the_guard_changes_nothing_out_of_hours_switched_off_or_halted(monkeypatch, when, env, halt):
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    redis = _Redis({tr.HALT_KEY.format(portfolio=tr.PORTFOLIO): halt} if halt else {})
    t, broker = _guarded([("1", f"{tr.PORTFOLIO}-x", "BAD")], [{"order_id": "1", "symbol": "BAD", "side": "buy"}],
                         {"BAD": _quotes(falling=True)}, redis)
    assert asyncio.run(t.watch_resting_orders(when)) == 0 and broker.cancelled == []


def test_a_cancel_the_venue_does_not_confirm_is_not_counted(monkeypatch):
    monkeypatch.setattr(tr, "ORDER_GAP_SEC", 0)
    redis = _Redis()
    t, broker = _guarded([("1", f"{tr.PORTFOLIO}-x", "BAD")], [{"order_id": "1", "symbol": "BAD", "side": "buy"}],
                         {"BAD": _quotes(falling=True)}, redis, cancels=False)
    assert asyncio.run(t.watch_resting_orders(NOW)) == 0 and broker.cancelled == ["1"] and not redis.hashes


def test_the_three_exit_rules_say_what_they_would_close_and_what_they_could_not_judge():
    holdings = [("DOWN", 10, 100.0, 84.0), ("SHORTDOWN", -10, 100.0, 116.0), ("UP", 10, 100.0, 131.0), ("FADED", 10, 100.0, 101.0),
                ("SHORTFADED", -10, 100.0, 99.0), ("HOLD", 10, 100.0, 90.0), ("NOENTRY", 10, 0.0, 90.0), ("FLAT", 0, 100.0, 50.0)]
    ranks = {"DOWN": 0.9, "SHORTDOWN": 0.1, "UP": 0.95, "FADED": 0.4, "SHORTFADED": 0.6, "HOLD": 0.5}
    out = pl.shadow_exits(holdings, ranks)
    assert sorted((r["symbol"], r["rule"]) for r in out["rows"]) == [
        ("DOWN", "STOP_LOSS"), ("FADED", "HALF_LIFE_DECAY"), ("SHORTDOWN", "STOP_LOSS"), ("SHORTFADED", "HALF_LIFE_DECAY"), ("UP", "TAKE_PROFIT")]
    assert out["held"] == 7 and out["without_price"] == 1 and out["without_rank"] == 1
    unranked = pl.shadow_exits(holdings, None)
    assert unranked["without_rank"] == 7 and unranked["counts"]["HALF_LIFE_DECAY"] == 0


def test_the_exit_record_keeps_the_days_first_reading_covers_only_its_own_names_and_sends_nothing():
    from shared.utils.signal_store import factor_scores_key
    redis = _Redis({factor_scores_key(tr.mp.HORIZON): json.dumps({"AAA": {"percentile": 0.2}})})
    t = tr.AutoTrader(SimpleNamespace(), redis, broker=SimpleNamespace(paper=True))
    held = [SimpleNamespace(symbol=s, qty=5, avg_entry_price=100.0, current_price=p) for s, p in (("AAA", 80.0), ("THEIRS", 10.0))]
    asyncio.run(t._record_exit_rules(date(2026, 12, 1), held, {"AAA"}))
    key = tr.EXIT_SHADOW_KEY.format(portfolio=tr.PORTFOLIO, day="2026-12-01")
    first = json.loads(redis.data[key])
    assert first["held"] == 1 and first["counts"] == {"STOP_LOSS": 1, "TAKE_PROFIT": 0, "HALF_LIFE_DECAY": 1}
    held[0].current_price = 100.0
    asyncio.run(t._record_exit_rules(date(2026, 12, 1), held, {"AAA"}))
    assert json.loads(redis.data[key]) == first


@pytest.mark.parametrize("raw,name", [("", None), ("vwap", "VWAP"), (" TWAP ", "TWAP"), ("iceberg", None), (None, None)])
def test_only_the_two_algorithms_can_be_named(raw, name):
    assert ex.venue_algorithm(raw) == name


def test_the_algorithm_hook_is_connected_by_its_setting_and_declines_on_paper(monkeypatch):
    broker = SimpleNamespace(paper=True, submit_algo_order=None)
    assert tr.AutoTrader(SimpleNamespace(), None, broker=broker).algo_adapter is None
    monkeypatch.setenv("AUTO_TRADE_ALGO", "VWAP")
    t = tr.AutoTrader(SimpleNamespace(), None, broker=broker)
    assert t.algo_adapter is not None
    assert asyncio.run(t.algo_adapter(at.Plan("AAA", 5, "buy", "open"), OrderSide.BUY, "c", 10.0)) is None


@pytest.mark.parametrize("error,falls_back", [("403: account not allowed to use advanced_instructions", True), ("timed out", False)])
def test_off_paper_only_the_venues_refusal_of_the_algorithm_falls_back(monkeypatch, error, falls_back):
    async def submit(*args):
        raise RuntimeError(error)

    monkeypatch.setenv("AUTO_TRADE_ALGO", "TWAP")
    t = tr.AutoTrader(SimpleNamespace(), None, broker=SimpleNamespace(paper=False, submit_algo_order=submit))
    call = t.algo_adapter(at.Plan("AAA", 5, "buy", "open"), OrderSide.BUY, "c", 10.0)
    if falls_back:
        assert asyncio.run(call) is None
    else:
        with pytest.raises(RuntimeError):
            asyncio.run(call)


def test_the_cost_alarm_reads_whole_days_so_it_can_reach_five_of_them():
    assert "ORDER BY day DESC LIMIT 10" in tr._ROLLING_COST_SQL and "LIMIT 100" not in tr._ROLLING_COST_SQL
    rows = [{"day": f"2026-12-0{d}", "realized_bps": 30.0, "predicted_cost_bps": 10.0, "usd": 100.0} for d in range(1, 6) for _ in range(100)]
    assert at.shortfall_ratio(rows) == pytest.approx(3.0)
    assert at.shortfall_ratio(rows[-100:]) is None          # what the old last-100-orders window gave: one day, never five
