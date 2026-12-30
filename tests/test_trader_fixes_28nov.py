"""Owner's list, 28 Nov 2026: legs balanced after the filters, alert weights that expire, own stale orders cleared, cancelled ids resent, prices
fetched in batches, and realised cost beside the shadow's prediction."""
import asyncio
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from services.agents import auto_trader as tr
from shared.broker.base import OrderStatus
from shared.utils import auto_trade as at

PX = {t: 100.0 for t in ("L1", "L2", "S1", "S2", "K")}


def _usd(target, sign, extra=0.0):
    return sum(abs(q) * PX[t] for t, q in target.items() if q * sign > 0) + extra


def _balance(target, held=None, kept=(), unshortable=(), adv=None, part=0.01, **kw):
    return at.balance_legs(target, held or {}, set(kept), PX, set(unshortable), adv or {}, part, **kw)


# ── legs ──

def test_a_balanced_book_with_nothing_filtered_is_unchanged():
    target = {"L1": 50.0, "L2": 50.0, "S1": -50.0, "S2": -50.0}
    got, report = _balance(target)
    assert got == target and report["cut_fraction"] == 0.0 and report["net_usd_after"] == 0.0


def test_a_blocked_short_cuts_the_long_leg_and_never_raises_the_short():
    got, report = _balance({"L1": 50.0, "L2": 50.0, "S1": -80.0, "S2": -20.0}, unshortable={"S2"})
    assert "S2" not in got and got["S1"] == -80.0 and report["blocked_unshortable"] == ["S2"]
    assert got["L1"] == got["L2"] == 40.0 and _usd(got, 1) == _usd(got, -1)


def test_an_unshortable_name_keeps_the_short_it_already_has():
    got, report = _balance({"L1": 30.0, "S1": -30.0}, held={"S1": -10.0}, unshortable={"S1"}, max_cut=1.0)
    assert got == {"L1": 10.0, "S1": -10.0}


def test_a_blocked_flip_to_short_closes_the_long():
    got, _ = _balance({"S1": -30.0, "L1": 30.0}, held={"S1": 5.0}, unshortable={"S1"}, max_cut=1.0)
    assert "S1" not in got


def test_the_volume_cap_counts_before_the_legs_are_matched():
    got, _ = _balance({"L1": 50.0, "S1": -50.0}, adv={"S1": 300_000.0}, part=0.01, max_cut=1.0)      # room: 30 shares
    assert got == {"L1": 30.0, "S1": -30.0}


def test_a_cut_longer_short_leg_stays_whole_shares_and_within_what_was_reachable():
    got, _ = _balance({"L1": 45.0, "S1": -30.0, "S2": -30.0})
    assert all(q == int(q) for t, q in got.items() if q < 0) and all(got[t] >= -30.0 for t in ("S1", "S2") if t in got)
    assert abs(_usd(got, 1) - _usd(got, -1)) <= 100.0


def test_kept_names_count_in_their_leg_and_are_never_scaled():
    got, report = _balance({"L1": 40.0, "S1": -50.0}, held={"K": 20.0}, kept={"K"})
    assert got == {"L1": 30.0, "S1": -50.0} and report["net_usd_after"] == 0.0 and "K" not in got


def test_one_run_cuts_at_most_a_quarter_of_a_leg_and_says_so():
    got, report = _balance({"L1": 100.0, "S1": -100.0}, unshortable={"S1"})
    assert got == {"L1": 75.0} and report["capped"] and report["net_usd_after"] == 7500.0


# ── alert weights ──

def test_alert_weights_apply_for_five_sessions_then_end():
    book = {"risk_weights": {"A": 0.5}, "risk_weights_set_on": "2026-11-30"}      # a Monday
    for day in (30,):
        assert at.active_risk_weights(book, date(2026, 11, day)) == {"A": 0.5}
    for day in (1, 2, 3, 4):                                                      # Tue to Fri: sessions 2 to 5
        assert at.active_risk_weights(book, date(2026, 12, day)) == {"A": 0.5}, day
    assert at.active_risk_weights(book, date(2026, 12, 7)) == {}                  # the sixth session


def test_a_stored_book_without_a_set_date_uses_its_rebuild_date():
    assert at.active_risk_weights({"risk_weights": {"A": 0.5}, "rebalanced_on": "2026-10-24"}, date(2026, 11, 30)) == {}
    assert at.active_risk_weights({"risk_weights": {"A": 0.5}}, date(2026, 11, 30)) == {"A": 0.5}


# ── realised against predicted ──

def _rows(n, realized, predicted, days=5):
    return [{"realized_bps": realized, "predicted_cost_bps": predicted, "usd": 1000.0, "day": f"2026-12-0{1 + i % days}"} for i in range(n)]


def test_the_ratio_needs_enough_orders_and_days():
    assert at.shortfall_ratio(_rows(49, 30, 10)) is None and at.shortfall_ratio(_rows(60, 30, 10, days=4)) is None
    assert at.shortfall_ratio(_rows(60, 30, 10)) == pytest.approx(3.0)
    assert at.shortfall_ratio(_rows(60, 30, 0)) is None


class _Redis:
    def __init__(self, data=None):
        self.data = dict(data or {})

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True


class _CostDb:
    def __init__(self, rolling):
        self.rolling, self.writes = rolling, []

    async def query(self, sql, *args):
        if sql == tr._UNMEASURED_SQL:
            return [{"id": 7, "day": "2026-12-01", "symbol": "AAA", "side": "buy", "reason": "open", "ref_price": 100.0, "fill_price": 100.2}]
        return self.rolling if sql == tr._ROLLING_COST_SQL else []

    async def execute(self, sql, *args):
        self.writes.append((sql, args))


# 29 Nov 2026, owner: "connect" the twice-cost alarm. It halts unless AUTO_TRADE_SHORTFALL_HALT=0; before, only with =1.
@pytest.mark.parametrize("halt_flag,halts", [("", True), ("1", True), ("0", False)])
def test_a_cost_far_over_prediction_warns_once_and_halts_unless_turned_off(monkeypatch, halt_flag, halts):
    monkeypatch.setenv("AUTO_TRADE_SHORTFALL_HALT", halt_flag)
    shadow = tr.SHORTFALL_SHADOW_KEY.format(portfolio=tr.PORTFOLIO, day="2026-12-01")
    redis = _Redis({shadow: '{"rows": [{"symbol": "AAA", "plan_reason": "open", "cost_bps": 8.5}]}'})
    db = _CostDb(_rows(60, 30, 10))
    t = tr.AutoTrader(db, redis, broker=SimpleNamespace(paper=True))
    now = datetime(2026, 12, 2, 10, 0, tzinfo=tr.NY)
    assert asyncio.run(t.record_realized_shortfall(now)) == pytest.approx(3.0)
    realized = next(a for s, a in db.writes if s == tr._REALIZED_SQL)
    assert realized[0] == 7 and realized[1] == pytest.approx(20.0) and realized[2] == 8.5
    assert any(s == tr._MARKOUT_SQL for s, _ in db.writes)
    assert (tr.HALT_KEY.format(portfolio=tr.PORTFOLIO) in redis.data) == halts
    redis.data.pop(tr.HALT_KEY.format(portfolio=tr.PORTFOLIO), None)
    asyncio.run(t.record_realized_shortfall(now))                                  # already warned today
    assert tr.HALT_KEY.format(portfolio=tr.PORTFOLIO) not in redis.data


# ── stale orders and cancelled ids ──

class _OpenBroker:
    paper = True

    def __init__(self, orders, stick=False):
        self.orders, self.stick, self.cancelled = list(orders), stick, []

    async def list_open_orders(self):
        return list(self.orders)

    async def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        if not self.stick:
            self.orders = [o for o in self.orders if o["order_id"] != order_id]
        return True


def _order(oid, cid):
    return {"order_id": oid, "client_order_id": cid, "symbol": "AAA"}


def _trader(broker, monkeypatch):
    monkeypatch.setattr(tr, "ORDER_GAP_SEC", 0)
    monkeypatch.setattr(tr, "FLIP_WAIT_SEC", 2)

    async def no_wait(*a):
        return None

    monkeypatch.setattr(tr.asyncio, "sleep", no_wait)
    return tr.AutoTrader(object(), None, broker=broker)


def test_only_this_books_open_orders_are_cancelled(monkeypatch):
    broker = _OpenBroker([_order("1", f"{tr.PORTFOLIO}-2026-12-01-AAA-buy-open"), _order("2", "manual-order"), _order("3", "")])
    assert asyncio.run(_trader(broker, monkeypatch)._clear_open_orders()) is None
    assert broker.cancelled == ["1"] and [o["order_id"] for o in broker.orders] == ["2", "3"]


def test_orders_that_stay_open_or_cannot_be_listed_make_planning_wait(monkeypatch):
    stuck = _OpenBroker([_order("1", f"{tr.PORTFOLIO}-x")], stick=True)
    assert "still open" in asyncio.run(_trader(stuck, monkeypatch)._clear_open_orders())

    async def unreadable():
        raise RuntimeError("HTTP 500")

    stuck.list_open_orders = unreadable
    assert "could not be read" in asyncio.run(_trader(stuck, monkeypatch)._clear_open_orders())


class _ResendBroker:
    paper = True

    def __init__(self):
        self.sent = []

    async def submit_order(self, symbol, qty, side, **kw):
        cid = kw["client_order_id"]
        if cid.endswith("-open"):
            raise RuntimeError('Alpaca submit_order failed (422): {"message":"client_order_id must be unique"}')
        self.sent.append(cid)
        return SimpleNamespace(order_id="new")

    async def get_order_by_client_id(self, cid):
        return SimpleNamespace(order_id="old", status=self.earlier)


class _LogDb:
    def __init__(self):
        self.rows = []

    async def execute(self, sql, *args):
        if sql == tr._LOG_SQL:          # 29 Nov 2026 (Phase 2): a send also notes its limit offset and close type; this counts order rows
            self.rows.append(args)


@pytest.mark.parametrize("earlier,resent", [(OrderStatus.CANCELLED, True), (OrderStatus.PENDING, False), (OrderStatus.FILLED, False)])
def test_a_cancelled_orders_id_is_replaced_and_a_live_or_filled_one_is_not(earlier, resent):
    broker = _ResendBroker()
    broker.earlier = earlier
    db = _LogDb()
    t = tr.AutoTrader(db, None, broker=broker)
    assert asyncio.run(t._send(date(2026, 12, 1), at.Plan("AAA", 5, "buy", "open"), 10.0)) is True
    assert bool(broker.sent) == resent and (not resent or broker.sent[0].endswith("-open-r2"))
    # Updated deliberately (owner-approved Section 21 Option D2a): duplicate client_order_id
    # inserts no duplicate DB row; only a resent -r2 order writes a new submitted row.
    assert len(db.rows) == (1 if resent else 0)
