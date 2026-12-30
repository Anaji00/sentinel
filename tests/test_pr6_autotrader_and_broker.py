"""Unit tests for PR-6 auto-trader, net-of-reality, shadow, and broker hardening."""

from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from services.agents import auto_trader as tr
from services.agents.book_shadow import BookShadow
from services.agents.phase4_shadow import Phase4Shadow
from shared.broker.alpaca import AlpacaBroker
from shared.broker.base import OrderSide, OrderStatus, OrderType, Position
from shared.broker.paper import PaperBroker
from shared.utils import auto_trade as at
from shared.utils import market_cap as mc
from shared.utils import model_portfolio as mp
from shared.utils import net_of_reality as nr
from shared.utils.asset_universe import ASSET_META_KEY
from shared.utils.signal_store import FACTOR_REPORT_KEY, factor_scores_key


class _FakeRaw:
    def __init__(self, kv: dict | None = None, hashes: dict | None = None) -> None:
        self.kv = dict(kv or {})
        self.hashes = dict(hashes or {})

    async def get(self, key: str):
        return self.kv.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.kv[key] = value

    async def hgetall(self, key: str):
        return dict(self.hashes.get(key) or {})

    async def hmget(self, key: str, *fields):
        h = self.hashes.get(key) or {}
        if len(fields) == 1 and isinstance(fields[0], (list, tuple, set)):
            fields = tuple(fields[0])
        return [h.get(f) for f in fields]


class _FakeDb:
    def __init__(self, rows_by_sql=None) -> None:
        self.rows_by_sql = rows_by_sql or []
        self.executed: list[tuple] = []

    async def query(self, sql: str, *args):
        for needle, value in self.rows_by_sql:
            if needle in sql:
                if callable(value):
                    return value(*args)
                return value
        return []

    async def query_one(self, sql: str, *args):
        rows = await self.query(sql, *args)
        return rows[0] if rows else None

    async def execute(self, sql: str, *args):
        self.executed.append((sql, args))


def _enough_scores(n: int = 850) -> dict:
    return {f"T{i:03d}": {"percentile": i / (n - 1)} for i in range(n)}


def _enough_meta(n: int = 850) -> dict:
    return {f"T{i:03d}": ["stock", True, True] for i in range(n)}


def test_balance_legs_handles_zero_ratio() -> None:
    reach, report = at.balance_legs(
        {"AAA": 10.0, "BBB": -5.0},
        {},
        set(),
        {"AAA": 100.0, "BBB": 50.0},
        set(),
        {},
        1.0,
        short_per_long=0.0,
    )
    assert reach == {"AAA": 10.0, "BBB": -5.0}
    assert report["net_usd_after"] == pytest.approx(750.0)


def test_net_of_reality_held_and_build_days_apply_splits() -> None:
    d1, d2, d3 = date(2026, 10, 1), date(2026, 10, 5), date(2026, 10, 6)
    orders = [
        {"day": d1, "symbol": "AAPL", "side": "buy", "qty": 10.0, "price": 200.0},
        {"day": d2, "symbol": "AAPL", "side": "sell", "qty": 20.0, "price": 100.0},
    ]
    splits = {"AAPL": [(d2, 2.0)]}
    assert nr._held(orders, d1, splits=splits) == {"AAPL": 10.0}
    assert nr._held(orders, d2, splits=splits) == {}
    days = nr.build_days(
        equity_rows=[(d1, 10_000.0), (d3, 10_000.0)],
        orders=orders,
        bars={"AAPL": [(d1, 200.0, 202.0, 198.0, 200.0, 1e6)]},
        borrow={},
        dividends=[("AAPL", d2, 1.0)],
        splits=splits,
    )
    # 10 shares bought on d1 split 2:1 on d2 -> 20 post-split shares on ex-date d2 * $1.00.
    assert days[1]["dividends"] == pytest.approx(20.0)


def test_open_from_fills_split_flat_and_open() -> None:
    d1, d2 = date(2026, 10, 1), date(2026, 10, 5)
    rows = [
        {"symbol": "SPLT", "day": d1, "side": "buy", "filled_qty": 10.0},
        {"symbol": "SPLT", "day": d2, "side": "sell", "filled_qty": 20.0},
        {"symbol": "OPEN", "day": d1, "side": "buy", "filled_qty": 5.0},
        {"symbol": "FLAT", "day": d1, "side": "buy", "filled_qty": 3.0},
        {"symbol": "FLAT", "day": d2, "side": "sell", "filled_qty": 3.0},
    ]
    assert tr._open_from_fills(rows, splits={"SPLT": [(d2, 2.0)]}) == ["OPEN"]
    assert tr._open_from_fills([{"symbol": "legacy"}]) == ["LEGACY"]


@pytest.mark.asyncio
async def test_book_fails_closed_on_missing_support_meta_or_stale_borrow() -> None:
    today = date(2026, 11, 20)
    stored = {"rebalanced_on": "2026-10-01", "long": ["AAA"], "short": ["BBB"]}
    scores = json.dumps(_enough_scores())
    meta = json.dumps(_enough_meta())

    def _make_trader(report_obj, meta_json, fee_rows):
        kv = {
            tr.BOOK_KEY: json.dumps(stored),
            FACTOR_REPORT_KEY: json.dumps(report_obj),
            factor_scores_key(mp.HORIZON): scores,
        }
        if meta_json is not None:
            kv[ASSET_META_KEY] = meta_json
        db = _FakeDb([
            ("FROM daily_bars WHERE ticker = 'SPY'", [{"n": 30}]),
            ("FROM borrow_rates", fee_rows),
        ])
        trader = tr.AutoTrader(broker=MagicMock(), db=db, redis=_FakeRaw(kv))
        trader._halted = AsyncMock(return_value=None)
        trader._engine_stale = AsyncMock(return_value=None)
        trader._scores_sessions_behind = AsyncMock(return_value=0)
        return trader

    # 1. Monthly horizon unsupported
    t1 = _make_trader({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": False}}}, meta, [{"ticker": "T001", "fee_rate": 1.0, "day": today}])
    assert await t1._book(today) == stored

    # 2. Empty asset metadata
    t2 = _make_trader({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}, None, [{"ticker": "T001", "fee_rate": 1.0, "day": today}])
    assert await t2._book(today) == stored

    # 3. Empty borrow_rates
    t3 = _make_trader({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}, meta, [])
    assert await t3._book(today) == stored

    # 4. Stale borrow_rates (>7 days old)
    stale_day = today - timedelta(days=8)
    t4 = _make_trader({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}, meta, [{"ticker": "T001", "fee_rate": 1.0, "day": stale_day}])
    assert await t4._book(today) == stored

    # 5. Supported + meta + fresh borrow_rates succeeds
    t5 = _make_trader({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}, meta, [{"ticker": "T001", "fee_rate": 1.0, "day": today - timedelta(days=2)}])
    rebuilt = await t5._book(today)
    assert rebuilt is not None and rebuilt != stored
    assert rebuilt["rebalanced_on"] == today.isoformat()


@pytest.mark.asyncio
async def test_unshortable_includes_non_shortable_non_etb_and_high_fee() -> None:
    meta = {
        "OK": ["stock", True, True],
        "NOSHORT": ["stock", False, True],
        "NOETB": ["stock", True, False],
    }
    raw = _FakeRaw({ASSET_META_KEY: json.dumps(meta)})
    db = _FakeDb([
        ("FROM borrow_rates", [{"ticker": "HIGHFEE", "fee_rate": 12.5}, {"ticker": "CHEAP", "fee_rate": 0.5}]),
    ])
    trader = tr.AutoTrader(broker=MagicMock(), db=db, redis=raw)
    assert await trader._unshortable() == {"NOSHORT", "NOETB", "HIGHFEE"}


@pytest.mark.asyncio
async def test_submit_duplicate_persists_earlier_order_id() -> None:
    # Updated deliberately (owner-approved Section 21 Option D2a + review crash-heal):
    # duplicate client_order_id uses idempotent _HEAL_DUPLICATE_SQL (ON CONFLICT DO NOTHING) so an
    # existing row is never double-counted (migration 0169 partial unique indexes) while a crash
    # between Alpaca HTTP 200 and DB insert still heals the missing order_id record.
    broker = MagicMock()
    broker.submit_order = AsyncMock(
        side_effect=RuntimeError("Alpaca submit_order failed (422): client_order_id must be unique")
    )
    earlier = SimpleNamespace(order_id="ord-123", status=OrderStatus.FILLED, filled_qty=5.0)
    broker.get_order_by_client_id = AsyncMock(return_value=earlier)
    db = _FakeDb()
    trader = tr.AutoTrader(broker=broker, db=db, redis=_FakeRaw())
    plan = at.Plan("AAPL", 5, "buy", "open")
    ok = await trader._submit(date(2026, 11, 20), plan, OrderSide.BUY, "cid-1", ref=200.0)
    assert ok is True
    assert len(db.executed) == 2
    assert db.executed[0] == (tr._UPGRADE_UNKNOWN_DUPLICATE_SQL, ("cid-1", "ord-123"))
    sql, args = db.executed[1]
    assert sql == tr._HEAL_DUPLICATE_SQL
    assert "ON CONFLICT DO NOTHING" in sql
    assert args[6] == "ord-123"
    assert args[8] == "cid-1"
    broker.get_order_by_client_id.assert_awaited_once_with("cid-1")


@pytest.mark.asyncio
async def test_record_shortfall_shadow_keeps_over_300_rows() -> None:
    raw = _FakeRaw()
    db = _FakeDb()
    trader = tr.AutoTrader(broker=MagicMock(), db=db, redis=raw)
    plans = [at.Plan(f"S{i:03d}", 10, "buy", "open") for i in range(350)]
    prices = {p.symbol: 100.0 for p in plans}
    adv = {p.symbol: 10_000_000.0 for p in plans}
    await trader._record_shortfall_shadow(date(2026, 11, 20), plans, prices, adv)
    key = tr.SHORTFALL_SHADOW_KEY.format(portfolio=trader.portfolio, day="2026-11-20")
    stored = json.loads(raw.kv[key])
    assert len(stored["rows"]) == 350


@pytest.mark.asyncio
async def test_run_once_keeps_unpriced_held_position_instead_of_closing() -> None:
    today = date(2026, 11, 20)
    stored = {"rebalanced_on": today.isoformat(), "long": ["AAA", "UNPR"], "short": ["BBB"], "risk_weights": {}, "vetoes": {}}
    raw = _FakeRaw(
        kv={
            tr.BOOK_KEY: json.dumps(stored),
            ASSET_META_KEY: json.dumps({"AAA": ["stock", True, True], "BBB": ["stock", True, True], "UNPR": ["stock", True, True]}),
            FACTOR_REPORT_KEY: json.dumps({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}),
        },
        hashes={
            mc.CAPS_KEY: {"AAA": str(5e9), "BBB": str(5e9), "UNPR": str(5e9)},
        },
    )
    db = _FakeDb([
        ("SELECT DISTINCT symbol FROM auto_trade_orders", [{"symbol": "UNPR"}]),
        ("FROM borrow_rates", [{"ticker": "BBB", "fee_rate": 0.5, "day": today}]),     # 30 Dec 2026: without rates nothing is opened
        ("avg(close * volume)", [{"ticker": "AAA", "adv": 5e7}, {"ticker": "BBB", "adv": 5e7}]),
        ("SELECT DISTINCT ON (ticker) ticker, close", [{"ticker": "AAA", "close": 100.0}, {"ticker": "BBB", "close": 100.0}]),
        ("FROM auto_trade_equity", []),
        ("ticker = 'SPY'", [{"close": 500.0}]),
    ])
    broker = MagicMock()
    broker.paper = True
    broker.is_market_open = AsyncMock(return_value=True)
    broker.get_account = AsyncMock(return_value=SimpleNamespace(portfolio_value=100_000.0))
    broker.get_positions = AsyncMock(return_value=[
        Position(symbol="UNPR", qty=10.0, avg_entry_price=50.0, current_price=0.0, market_value=0.0, unrealized_pl=0.0, unrealized_pl_pct=0.0)
    ])
    broker.get_open_orders = AsyncMock(return_value=[])
    broker.submit_order = AsyncMock(side_effect=lambda sym, qty, side, **kw: SimpleNamespace(order_id=f"id-{sym}"))

    trader = tr.AutoTrader(broker=broker, db=db, redis=raw)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value=None)
    trader._scores_sessions_behind = AsyncMock(return_value=0)
    trader._live_prices = AsyncMock(return_value={"AAA": 100.0, "BBB": 100.0, "SPY": 500.0})
    trader._clear_open_orders = AsyncMock(return_value=None)
    trader._record_exit_rules = AsyncMock(return_value=None)
    trader._quoted_spreads = AsyncMock(return_value={})
    trader._mark_done = AsyncMock(return_value=None)
    trader._record_shortfall_shadow = AsyncMock(return_value=None)
    trader._waiting_for_open_scan = AsyncMock(return_value=False)

    with patch.object(tr, "side_fractions", return_value=(0.5, 0.5)), patch("services.agents.auto_trader.asyncio.sleep", new=AsyncMock()):
        res = await trader.run_once(now=datetime(2026, 11, 20, 10, 30, tzinfo=tr.NY))

    submitted_symbols = [call.args[0] for call in broker.submit_order.call_args_list]
    assert res.get("orders", 0) > 0
    assert "UNPR" not in submitted_symbols


@pytest.mark.asyncio
async def test_paper_broker_concurrency_idempotency_and_buying_power() -> None:
    broker = PaperBroker(initial_cash=10_000.0, slippage_bps=0.0)

    # Idempotency on client_order_id
    o1 = await broker.submit_order("AAPL", 10, OrderSide.BUY, estimated_market_price=100.0, client_order_id="dup-1")
    o2 = await broker.submit_order("AAPL", 10, OrderSide.BUY, estimated_market_price=100.0, client_order_id="dup-1")
    assert o1.order_id == o2.order_id
    assert broker.cash == pytest.approx(9_000.0)

    # 2x buying power cap enforced (cash=9000 -> max buy 18000)
    with pytest.raises(ValueError, match="Insufficient buying power"):
        await broker.submit_order("MSFT", 200, OrderSide.BUY, estimated_market_price=100.0)

    # Concurrent get_order_status fills resting limit order exactly once
    resting = await broker.submit_order(
        "NVDA", 10, OrderSide.BUY, order_type=OrderType.LIMIT, limit_price=100.0, estimated_market_price=110.0
    )
    assert resting.status == OrderStatus.PENDING
    cash_before = broker.cash
    broker._live_price = AsyncMock(return_value=95.0)
    r1, r2 = await asyncio.gather(broker.get_order_status(resting.order_id), broker.get_order_status(resting.order_id))
    assert r1 is not None and r2 is not None
    assert r1.status == OrderStatus.FILLED and r2.status == OrderStatus.FILLED
    assert broker.cash == pytest.approx(cash_before - 1_000.0)

    # Dict snapshot under mark_to_market doesn't fail on mutation
    await broker.get_positions()


class _FakeResp:
    def __init__(self, status: int, data=None, text: str = "") -> None:
        self.status = status
        self._data = data
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        return self._data

    async def text(self):
        return self._text


@pytest.mark.asyncio
async def test_alpaca_broker_none_fields_close_and_network_errors() -> None:
    broker = AlpacaBroker(api_key="k", secret_key="s", paper=True, reuse_connection=True)
    order_payload = {
        "id": "alp-1",
        "client_order_id": "cid-1",
        "symbol": "AAPL",
        "side": "buy",
        "qty": None,
        "type": "market",
        "status": "new",
        "filled_qty": None,
        "filled_avg_price": None,
    }
    session = MagicMock()
    session.closed = False
    session.close = AsyncMock()
    session.get = MagicMock(return_value=_FakeResp(200, order_payload))
    broker._session = session
    broker._session_loop = asyncio.get_running_loop()

    order = await broker.get_order_status("alp-1")
    assert order is not None and order.qty == 0.0 and order.filled_qty == 0.0

    await broker.close()
    assert broker._session is None and broker._session_loop is None
    session.close.assert_awaited_once()

    err_session = MagicMock()
    err_session.closed = False
    err_session.get = MagicMock(side_effect=aiohttp.ClientConnectionError("boom"))
    broker._session = err_session
    broker._session_loop = asyncio.get_running_loop()
    with pytest.raises(RuntimeError, match="network error"):
        await broker.get_account()


@pytest.mark.asyncio
async def test_phase4_shadow_guards_turnover_and_regime_by_report_day() -> None:
    day = date(2026, 11, 20)
    raw = _FakeRaw({FACTOR_REPORT_KEY: json.dumps({"as_of": "2026-11-19"})})
    shadow = Phase4Shadow(db=_FakeDb(), redis=raw)
    assert await shadow._turnover(day, {}, ["AAA"], ["BBB"], {"AAA": 0.9, "BBB": 0.1}, {"BBB"}, {"AAA", "BBB"}) is None
    assert await shadow._regime(day, {}, ["AAA"], ["BBB"], {"AAA": 0.9, "BBB": 0.1}, {"BBB"}, {"AAA", "BBB"}) is None


@pytest.mark.asyncio
async def test_book_shadow_filters_etfs_and_small_caps() -> None:
    day = date(2026, 11, 20)
    raw = _FakeRaw(
        kv={
            tr.BOOK_KEY: json.dumps({"rebalanced_on": day.isoformat(), "scores_as_of": day.isoformat(), "long": ["AAPL", "SPY", "SMAL"], "short": ["MSFT", "QQQ"]}),
            FACTOR_REPORT_KEY: json.dumps({"as_of": day.isoformat()}),
            factor_scores_key(mp.HORIZON): json.dumps({"AAPL": {"percentile": 0.95}, "SPY": {"percentile": 0.98}, "SMAL": {"percentile": 0.97}, "MSFT": {"percentile": 0.05}, "QQQ": {"percentile": 0.02}}),
            ASSET_META_KEY: json.dumps({"AAPL": ["stock", True, True], "MSFT": ["stock", True, True], "SMAL": ["stock", True, True], "SPY": ["etf", True, True], "QQQ": ["etf", True, True]}),
        },
        hashes={
            mc.CAPS_KEY: {"AAPL": str(3e12), "MSFT": str(3e12), "SMAL": str(2e8)},
        },
    )
    db = _FakeDb([("book_shadow_books", [{"n": 0}])])
    shadow = BookShadow(db=db, redis=raw)
    res = await shadow.run_once()
    assert res["recorded"] > 0
    assert db.executed
    _, args = db.executed[0]
    for blob in args[2]:
        weights = json.loads(blob)
        assert set(weights).issubset({"AAPL", "MSFT"})
