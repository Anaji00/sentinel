"""4 Dec 2026: a close the venue had rejected read as sent; and the account value was compared with the previous session's SPY."""

import asyncio
import pathlib
import sys
from datetime import date
from types import SimpleNamespace

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.agents import auto_trader as tr  # noqa: E402
from shared.broker.base import OrderStatus  # noqa: E402
from shared.utils import auto_trade as at  # noqa: E402

DAY = date(2026, 12, 3)
CLOSE = at.Plan("AAA", 5.5, "sell", "close")
DUPLICATE = RuntimeError("Alpaca submit_order failed (422): client_order_id must be unique")


class _DB:
    def __init__(self, rows=(), close=500.0):
        self.logged, self.saved, self.rows, self.close = [], [], list(rows), close

    async def execute(self, sql, *args):
        if sql == tr._LOG_SQL:
            self.logged.append(args)
        if sql == tr._EQUITY_UPSERT_SQL:
            self.saved.append(args)

    async def query(self, sql, *args):
        return list(reversed(self.rows)) if sql == tr._EQUITY_HISTORY_SQL else []

    async def query_one(self, sql, *args):
        return {"close": self.close}


class _Broker:
    """Holds the first `held` client ids on an order in one state; takes any later one."""
    paper = True

    def __init__(self, held=1, state=OrderStatus.REJECTED, filled=0.0, spy=None):
        self.held, self.state, self.filled, self.spy, self.ids = held, state, filled, spy, []

    async def submit_order(self, *a, client_order_id=None, **k):
        self.ids.append(client_order_id)
        if len(self.ids) <= self.held:
            raise DUPLICATE
        return SimpleNamespace(order_id="new")

    async def get_order_by_client_id(self, cid):
        return SimpleNamespace(order_id="old", status=self.state, filled_qty=self.filled)

    async def latest_prices(self, symbols):
        return {"SPY": self.spy} if self.spy else {}


def _send(broker):
    db = _DB()
    ok = asyncio.run(tr.AutoTrader(db, None, broker=broker)._send(DAY, CLOSE, None))
    return ok, db.logged


def test_a_rejected_earlier_order_is_sent_again_under_the_next_id() -> None:
    broker = _Broker()
    ok, logged = _send(broker)
    assert ok and broker.ids[1] == broker.ids[0] + "-r2" and [r[7] for r in logged] == ["submitted"]


def test_every_id_rejected_is_a_failure() -> None:
    broker = _Broker(held=len(tr.RESEND_SUFFIXES))
    ok, logged = _send(broker)
    assert not ok and len(broker.ids) == len(tr.RESEND_SUFFIXES) and logged == []


def test_an_order_that_filled_or_still_works_is_not_sent_again() -> None:
    # Updated deliberately (owner-approved Section 21 Option D2a): duplicate client_order_id
    # is neither re-sent nor inserted as a duplicate row in auto_trade_orders.
    for state, filled in ((OrderStatus.FILLED, 5.5), (OrderStatus.PENDING, 0.0), (OrderStatus.REJECTED, 1.0)):
        broker = _Broker(state=state, filled=filled)
        ok, logged = _send(broker)
        assert ok and len(broker.ids) == 1 and logged == []


def _rows(n=21, timed=True):
    return [{"day": date(2026, 11, 1), "equity": 100.0, "spy_close": 500.0, "spy_at_equity": 510.0 if timed else None}
            for _ in range(n)]


def test_the_two_kinds_of_benchmark_are_never_mixed() -> None:
    hist, spy = at.benchmark_series(_rows(), 520.0, 530.0)
    assert hist[-21][1] == 510.0 and spy == 530.0
    for rows, now in ((_rows(timed=False), 530.0), (_rows(), None), (_rows(20), 530.0)):
        hist, spy = at.benchmark_series(rows, 520.0, now)
        assert hist[0][1] == 500.0 and spy == 520.0


def test_the_run_records_both_the_close_and_spy_at_its_own_time() -> None:
    for quote in (530.0, None):
        db = _DB(close=520.0)
        asyncio.run(tr.AutoTrader(db, None, broker=_Broker(spy=quote))._check_and_record(DAY, 100.0))
        assert db.saved[-1][3:] == (520.0, quote)
