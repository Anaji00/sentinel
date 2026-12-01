"""Phase 2 wiring (29 Nov 2026): the two order windows, slicing, the limit's distance and close type on each order, the after-cost series and the
dividend feed's date filter."""
import asyncio
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.agents import auto_trader as tr
from shared.broker import alpaca
from shared.broker.base import OrderStatus, OrderType
from shared.utils import auto_trade as at
from shared.utils import net_of_reality as nr


class _Redis:
    def __init__(self):
        self.kv = {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, **kw):
        self.kv[k] = v
        return True


class _Db:
    def __init__(self, rows=None):
        self.writes, self.rows = [], rows or {}

    async def execute(self, sql, *args):
        self.writes.append((sql, args))

    async def query(self, sql, *args):
        return self.rows.get(sql, [])


class _Broker:
    paper = True

    def __init__(self):
        self.sent = []

    async def submit_order(self, symbol, qty, side, order_type=OrderType.MARKET, limit_price=None, client_order_id=None, **kw):
        self.sent.append(SimpleNamespace(symbol=symbol, qty=qty, limit=limit_price, cid=client_order_id, type=order_type))
        return SimpleNamespace(order_id=f"o{len(self.sent)}", status=OrderStatus.PENDING)


def _trader(db=None, redis=None, broker=None):
    return tr.AutoTrader(db or _Db(), redis, broker=broker or _Broker())


# -- the limit and the note on each order ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("spread,bps", [(None, 50.0), (2.0, 10.0), (20.0, 30.0), (400.0, 50.0)])
def test_the_limit_tightens_with_a_narrow_quoted_spread_and_is_never_wider_than_before(monkeypatch, spread, bps):
    monkeypatch.delenv("AUTO_TRADE_LIMIT_OFFSET", raising=False)
    monkeypatch.delenv("AUTO_TRADE_ADAPTIVE_OFFSET", raising=False)
    db, broker = _Db(), _Broker()
    t = _trader(db, broker=broker)
    if spread is not None:
        t._spreads = {"AAA": spread}
    assert asyncio.run(t._send(date(2026, 12, 1), at.Plan("AAA", 5, "buy", "open"), 100.0))
    assert broker.sent[0].limit == at.limit_price("buy", 100.0, bps / 1e4)
    note = next(a for s, a in db.writes if s == tr._ORDER_NOTE_SQL)
    assert note[0] == broker.sent[0].cid and note[1] is None and note[2] == pytest.approx(bps)


def test_adapting_can_be_switched_off_and_a_market_order_records_no_offset(monkeypatch):
    monkeypatch.setenv("AUTO_TRADE_ADAPTIVE_OFFSET", "0")
    db, broker = _Db(), _Broker()
    t = _trader(db, broker=broker)
    t._spreads, t._exits = {"AAA": 2.0}, {("AAA", "close"): "VETO_8K", ("AAA", "flip-close"): "THESIS_FLIP"}
    asyncio.run(t._send(date(2026, 12, 1), at.Plan("AAA", 5, "sell", "close"), 100.0))
    assert broker.sent[-1].limit == at.limit_price("sell", 100.0, 0.005)
    t._await_fill = _true
    asyncio.run(t._send(date(2026, 12, 1), at.Plan("AAA", 5, "sell", "flip-close"), 100.0))
    notes = [a for s, a in db.writes if s == tr._ORDER_NOTE_SQL]
    assert notes[0][1] == "VETO_8K" and notes[1][1] == "THESIS_FLIP" and notes[1][2] is None and broker.sent[-1].limit is None


async def _true(*a, **k):
    return True


def test_a_venue_algorithm_is_used_when_given_and_falls_back_to_the_limit_when_it_declines():
    broker = _Broker()
    t = _trader(broker=broker)
    asked = []

    async def algo(plan, side, cid, limit):          # 29 Nov: the hook now gets the limit that bounds the price
        asked.append(cid)
        return SimpleNamespace(order_id="algo", status=OrderStatus.PENDING) if plan.symbol == "ALG" else None

    t.algo_adapter = algo
    asyncio.run(t._send(date(2026, 12, 1), at.Plan("ALG", 5, "buy", "open"), 10.0))
    asyncio.run(t._send(date(2026, 12, 1), at.Plan("AAA", 5, "buy", "open"), 10.0))
    assert len(asked) == 2 and [o.symbol for o in broker.sent] == ["AAA"] and broker.sent[0].type == OrderType.LIMIT


# -- slicing -----------------------------------------------------------------------------------------------------------------------

def _sliced(monkeypatch, plan, ref, five_min, urgent=False, fail_at=None):
    calls, naps = [], []

    async def send(today, p, r=None, part=""):
        calls.append((p.qty, part, r))
        return len(calls) != fail_at

    async def sleep(s):
        naps.append(s)

    async def prices(symbols):
        return {plan.symbol: 101.0}

    t = _trader()
    t.rng = random.Random(3)
    monkeypatch.setattr(t, "_send", send)
    monkeypatch.setattr(t, "_live_prices", prices)
    monkeypatch.setattr(tr.asyncio, "sleep", sleep)
    ok = asyncio.run(t._send_sliced(date(2026, 12, 1), plan, ref, five_min, urgent))
    return ok, calls, naps


def test_a_large_routine_order_goes_in_lots_that_add_up(monkeypatch):
    ok, calls, naps = _sliced(monkeypatch, at.Plan("AAA", 30.0, "sell", "open"), 100.0, 50_000.0)
    assert ok and len(calls) == 4 and sum(q for q, _, _ in calls) == 30.0 and all(q == int(q) for q, _, _ in calls)
    assert [p for _, p, _ in calls] == ["-s1", "-s2", "-s3", "-s4"] and len(naps) == 3 and calls[1][2] == 101.0


def test_small_or_urgent_orders_are_not_split_and_a_failed_lot_stops_the_rest(monkeypatch):
    assert len(_sliced(monkeypatch, at.Plan("AAA", 2.0, "buy", "open"), 100.0, 50_000.0)[1]) == 1
    assert len(_sliced(monkeypatch, at.Plan("AAA", 30.0, "sell", "close"), 100.0, 50_000.0, urgent=True)[1]) == 1
    ok, calls, _ = _sliced(monkeypatch, at.Plan("AAA", 30.0, "buy", "open"), 100.0, 50_000.0, fail_at=2)
    assert not ok and len(calls) == 2


# -- the two windows ---------------------------------------------------------------------------------------------------------------

def test_a_day_run_in_two_windows_sends_the_cuts_first_and_everything_else_after_1015(monkeypatch):
    from tests import test_order_replay as rp
    monkeypatch.setenv("AUTO_TRADE_VETO_SCALE", "0")
    monkeypatch.delenv("AUTO_TRADE_REBALANCE_AFTER", raising=False)
    seen_urgent = 0
    for seed in range(40):
        case = rp._case(seed)
        whole = rp._live_plans(case, monkeypatch)                                   # 10:30: one pass sends everything
        redis, out = _Redis(), {}
        early = rp._live_plans(case, monkeypatch, when=datetime(2026, 11, 30, 9, 57, tzinfo=tr.NY), raw=redis, result=out)
        expected = [p for p in whole if p.reason == "flip-close" or (p.symbol in case["vetoes"] and p.reason in ("close", "trim"))]
        assert early == expected, seed
        assert out["window"] == "urgent" and out["orders"] == len(early) and "wait until 10:15" in out["skipped"]
        assert redis.kv[tr.DONE_URGENT_KEY.format(portfolio=tr.PORTFOLIO, day="2026-11-30")] == str(len(early))
        later = {}
        rp._live_plans(case, monkeypatch, raw=redis, result=later)
        assert later["orders"] == len(whole) + len(early) and "window" not in later        # the count carries over
        seen_urgent += len(early)
    assert seen_urgent > 0                                                           # the cases did exercise the early window


def test_the_early_window_does_not_mark_the_day_done_and_is_not_repeated():
    redis = _Redis()
    t = _trader(redis=None)
    t.raw = redis
    assert asyncio.run(t._urgent_record(date(2026, 12, 1))) is None
    redis.kv[tr.DONE_URGENT_KEY.format(portfolio=tr.PORTFOLIO, day="2026-12-01")] = b"2"
    assert asyncio.run(t._urgent_record(date(2026, 12, 1))) == 2
    assert asyncio.run(t.run_once(datetime(2026, 12, 1, 9, 50, tzinfo=tr.NY))) == {}       # waits for 10:15 without touching the venue


def test_the_shadow_record_keeps_the_early_windows_rows():
    body = __import__("inspect").getsource(tr.AutoTrader._record_shortfall_shadow)
    assert "kept_rows" in body and "rows = rows + kept_rows" in body


# -- the after-cost series ---------------------------------------------------------------------------------------------------------

D = [date(2026, 11, 16) + timedelta(days=k) for k in range(0, 12)]


def _bars(close):
    return [(date(2026, 10, 1) + timedelta(days=k), close, close * 1.01, close * 0.99, close, 1_000_000.0) for k in range(60)]


def test_a_rows_costs_are_those_that_accrued_since_the_row_before_it():
    orders = [{"day": D[0], "symbol": "SHT", "side": "sell", "qty": 100.0, "price": 50.0},
              {"day": D[0], "symbol": "LNG", "side": "buy", "qty": 10.0, "price": 20.0}]
    rows = nr.build_days([(D[0], 1000.0), (D[3], 1001.0), (D[4], 1002.0)], orders, {"SHT": _bars(50.0), "LNG": _bars(20.0)},
                         {"SHT": [(date(2026, 11, 1), 3.6)]}, [("LNG", D[1], 0.5), ("SHT", D[4], 0.2), ("SHT", D[0], 9.0)])
    assert rows[0]["borrow"] == rows[0]["impact"] == rows[0]["fees"] == rows[0]["dividends"] == 0.0
    assert rows[1]["borrow"] == pytest.approx(5000 * 0.036 / 360 * 3)
    assert rows[1]["fees"] == pytest.approx(nr.regulatory_fees([(100.0, 50.0)])) and rows[1]["impact"] > 0
    assert rows[1]["dividends"] == pytest.approx(5.0)                        # long on the ex-date; the ex-date on the first day paid nothing
    assert rows[2]["dividends"] == pytest.approx(-20.0) and rows[2]["fees"] == 0.0


def test_an_unread_dividend_feed_and_a_missing_fee_mark_the_series_incomplete():
    orders = [{"day": D[0], "symbol": "SHT", "side": "sell", "qty": 1.0, "price": 50.0}]
    series = nr.net_series(nr.build_days([(D[0], 100.0), (D[1], 100.0)], orders, {"SHT": _bars(50.0)}, {}, None))
    assert not series[-1]["complete"] and {"dividends", "borrow_partial"} <= set(series[-1]["unmeasured"])


def test_the_trader_writes_the_series_once_and_retries_when_dividends_cannot_be_read(monkeypatch):
    rows = {tr._NET_EQUITY_HISTORY_SQL: [{"day": D[0], "equity": 100.0}, {"day": D[1], "equity": 101.0}]}
    after_close = datetime(2026, 11, 20, 16, 30, tzinfo=tr.NY)

    class Broker(_Broker):
        fail = True

        async def cash_dividends(self, symbols, start, end):
            if self.fail:
                raise RuntimeError("down")
            return []

    db, redis, broker = _Db(rows), _Redis(), Broker()
    t = _trader(db, broker=broker)
    t.raw = redis
    assert asyncio.run(t.record_net_equity(datetime(2026, 11, 20, 10, 0, tzinfo=tr.NY))) == 0
    assert asyncio.run(t.record_net_equity(after_close)) == 2 and not redis.kv
    assert db.writes[-1][1][10] is False
    broker.fail = False
    assert asyncio.run(t.record_net_equity(after_close)) == 2 and redis.kv
    assert db.writes[-1][1][10] is True and asyncio.run(t.record_net_equity(after_close)) == 0


# -- dividends from the venue ------------------------------------------------------------------------------------------------------

def test_dividends_are_asked_past_the_window_and_filtered_by_ex_date(monkeypatch):
    asked = []
    pages = [{"corporate_actions": {"cash_dividends": [{"symbol": "XOM", "ex_date": "2026-11-16", "rate": 1.07},
                                                       {"symbol": "KO", "ex_date": "2026-12-01", "rate": 0.53}]}, "next_page_token": "n"},
             {"corporate_actions": {"cash_dividends": [{"symbol": "JNJ", "ex_date": "2026-11-24", "rate": 1.34}]}, "next_page_token": None}]

    class Resp:
        def __init__(self, body):
            self.status, self.body = 200, body

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self):
            return self.body

    class Session:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        def get(self, url, params=None, timeout=None):
            asked.append(dict(params))
            return Resp(pages[len(asked) - 1])

    monkeypatch.setattr(alpaca.aiohttp, "ClientSession", Session)
    broker = alpaca.AlpacaBroker(paper=True)
    broker.api_key, broker.secret_key = "test-key", "test-secret"
    got = asyncio.run(broker.cash_dividends(["XOM", "KO", "JNJ"], date(2026, 11, 1), date(2026, 11, 27)))
    assert got == [("XOM", date(2026, 11, 16), 1.07), ("JNJ", date(2026, 11, 24), 1.34)]
    assert asked[0]["end"] == "2027-02-25" and asked[1]["page_token"] == "n"


def test_the_migration_and_the_route_exist():
    assert "0112_auto_trade_lifecycle_and_net_equity" in Path("shared/db/migrate.py").read_text(encoding="utf-8")
    api = Path("services/api_gateway/routes/predictions.py").read_text(encoding="utf-8")
    assert '@router.get("/trade-record")' in api and '"close_types": None, "net_equity": None' in api
