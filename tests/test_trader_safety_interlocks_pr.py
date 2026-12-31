"""Comprehensive tests for Section 21 Trader-Safety PR (Decisions D1a-D11a)."""
from __future__ import annotations

import asyncio
import json
import math
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from services.agents import auto_trader as tr
from shared.broker import LIVE_TRADING_CONFIRMATION, LiveTradingNotArmed, get_broker
from shared.broker.alpaca import AlpacaBroker
from shared.broker.base import OrderSide, OrderStatus, OrderType, Position
from shared.db import migrate
from shared.utils import auto_trade as at
from shared.utils import correlation_switches as cs
from shared.utils import market_cap as mc
from shared.utils import model_portfolio as mp
from shared.utils import yardstick as yd
from shared.utils.asset_universe import ASSET_META_KEY
from shared.utils.signal_store import FACTOR_REPORT_KEY

ROOT = Path(__file__).resolve().parents[1]


class _FakeRaw:
    def __init__(self, kv=None, hashes=None, fail_get=False, fail_set=False):
        self.kv = dict(kv or {})
        self.hashes = {k: dict(v) for k, v in (hashes or {}).items()}
        self.fail_get = fail_get
        self.fail_set = fail_set

    async def get(self, key):
        if self.fail_get:
            raise ConnectionError("redis down")
        return self.kv.get(key)

    async def set(self, key, val, nx=False, ex=None):
        if self.fail_set:
            raise ConnectionError("redis down")
        if nx and key in self.kv:
            return False
        self.kv[key] = val
        return True

    async def hgetall(self, key):
        if self.fail_get:
            raise ConnectionError("redis down")
        return dict(self.hashes.get(key, {}))

    async def hset(self, key, field=None, value=None, mapping=None):
        if self.fail_set:
            raise ConnectionError("redis down")
        bucket = self.hashes.setdefault(key, {})
        if mapping:
            bucket.update(mapping)
        elif field is not None:
            bucket[field] = value

    async def hdel(self, key, *fields):
        bucket = self.hashes.get(key, {})
        for f in fields:
            bucket.pop(f, None)

    async def hmget(self, key, fields):
        bucket = self.hashes.get(key, {})
        return [bucket.get(f) for f in fields]

    async def expire(self, key, ttl):
        return True

    async def exists(self, key):
        return key in self.kv or key in self.hashes


class _FakeDb:
    def __init__(self, routes=None):
        self.routes = list(routes or [])
        self.executed = []

    async def query(self, sql, *args):
        for needle, res in self.routes:
            if needle in sql:
                return res(args) if callable(res) else res
        return []

    async def query_one(self, sql, *args):
        rows = await self.query(sql, *args)
        return rows[0] if rows else None

    async def execute(self, sql, *args):
        self.executed.append((sql, args))


class _FakeResponse:
    def __init__(self, status: int, body, headers=None):
        self.status = status
        self._body = body
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self):
        return self._body

    async def text(self):
        return json.dumps(self._body) if not isinstance(self._body, str) else self._body


class _FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []
        self.closed = False

    def request(self, method, url, **kwargs):
        self.requests.append((method, url, kwargs))
        return self.responses.pop(0)

    def get(self, url, **kwargs):
        self.requests.append(("GET", url, kwargs))
        return self.responses.pop(0)

    def post(self, url, **kwargs):
        self.requests.append(("POST", url, kwargs))
        return self.responses.pop(0)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


# ── D1a & D2a: Migration 0169, duplicate exclusions, no duplicate insert ──────


def test_migration_0169_and_duplicate_exclusions_present() -> None:
    by_version = {m["version"]: m["sql"] for m in migrate.MIGRATIONS}
    assert "0169_auto_trade_orders_dedupe_and_uniques" in by_version
    sql = by_version["0169_auto_trade_orders_dedupe_and_uniques"]
    assert "auto_trade_orders_order_id_uidx" in sql
    assert "auto_trade_orders_client_order_id_uidx" in sql
    assert "request_id TEXT" in sql
    # Pre-dedupe step must run before CREATE UNIQUE INDEX so existing databases migrate cleanly
    assert "ROW_NUMBER() OVER" in sql
    assert sql.index("SET status = 'duplicate'") < sql.index("CREATE UNIQUE INDEX")
    assert "ON CONFLICT (client_order_id)" in tr._LOG_SQL
    assert "ON CONFLICT DO NOTHING" in tr._HEAL_DUPLICATE_SQL
    assert "portfolio = $1" in yd.FILLS_SQL
    assert "status <> 'duplicate'" in yd.FILLS_SQL
    assert "AND status = 'unknown'" in tr._RESOLVE_UNKNOWN_SQL
    for sql_name in ("_NET_FILLED_SQL", "_UNCHECKED_FILLS_SQL", "_UNMEASURED_SQL", "_NET_ORDERS_SQL", "_RESTING_SQL"):
        assert "status <> 'duplicate'" in getattr(tr, sql_name), sql_name
    for rel in (
        "shared/patterns/quant_beta_drift.py",
        "shared/patterns/quant_held_event.py",
        "shared/patterns/quant_borrow.py",
    ):
        txt = (ROOT / rel).read_text(encoding="utf-8")
        assert "status <> 'duplicate'" in txt, rel
        assert "portfolio = 'b1_extremes'" in txt, rel
    assert "status <> 'duplicate'" in (ROOT / "services/api_gateway/routes/predictions.py").read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_duplicate_flip_close_still_awaits_earlier_fill_and_heals_idempotently() -> None:
    broker = MagicMock()
    broker.submit_order = AsyncMock(
        side_effect=RuntimeError("Alpaca submit_order failed (422): client_order_id must be unique")
    )
    earlier = SimpleNamespace(order_id="ord-flip-1", status=OrderStatus.PENDING, filled_qty=0.0)
    broker.get_order_by_client_id = AsyncMock(return_value=earlier)
    broker.get_order_status = AsyncMock(return_value=SimpleNamespace(order_id="ord-flip-1", status=OrderStatus.FILLED))
    db = _FakeDb()
    trader = tr.AutoTrader(broker=broker, db=db, redis=_FakeRaw())
    trader._unfilled_closes = set()
    plan = at.Plan("AAPL", 10, "sell", "flip-close")

    ok = await trader._submit(date(2026, 12, 1), plan, OrderSide.SELL, "cid-flip", ref=200.0)
    assert ok is True
    assert len(db.executed) == 2
    assert db.executed[0] == (tr._UPGRADE_UNKNOWN_DUPLICATE_SQL, ("cid-flip", "ord-flip-1"))
    assert db.executed[1][0] == tr._HEAL_DUPLICATE_SQL
    assert db.executed[1][1][6] == "ord-flip-1"
    assert "AAPL" not in trader._unfilled_closes

    # When earlier is None (venue lookup failed), no DB insert is attempted
    broker.get_order_by_client_id = AsyncMock(return_value=None)
    db2 = _FakeDb()
    trader2 = tr.AutoTrader(broker=broker, db=db2, redis=_FakeRaw())
    trader2._unfilled_closes = set()
    ok2 = await trader2._submit(date(2026, 12, 1), plan, OrderSide.SELL, "cid-flip", ref=200.0)
    assert ok2 is True
    assert db2.executed == []
    assert "AAPL" in trader2._unfilled_closes


# ── D3a: Corporate-action splits (AlpacaBroker.stock_splits + yardstick + fills) ──


@pytest.mark.asyncio
async def test_alpaca_stock_splits_parses_forward_reverse_dedupes_and_raises_on_error() -> None:
    broker = AlpacaBroker(api_key="k", secret_key="s", paper=True)
    session = _FakeSession([
        _FakeResponse(
            200,
            {
                "corporate_actions": {
                    "forward_splits": [
                        {"symbol": "NVDA", "ex_date": "2026-06-10", "old_rate": "1", "new_rate": "10"},
                        {"symbol": "NVDA", "ex_date": "2026-06-10", "old_rate": "1", "new_rate": "10"},
                    ],
                    "reverse_splits": [
                        {"symbol": "RVS", "ex_date": "2026-07-01", "old_rate": "10", "new_rate": "1"},
                    ],
                    "unit_splits": [
                        {"symbol": "UNT", "ex_date": "2026-07-05", "old_rate": "2", "new_rate": "3"},
                    ],
                },
                "next_page_token": None,
            },
        ),
    ])
    broker._http = lambda: session  # type: ignore[method-assign]
    splits = await broker.stock_splits(["NVDA", "RVS", "UNT"], date(2026, 6, 1), date(2026, 7, 10))
    assert splits == {
        "NVDA": [(date(2026, 6, 10), 10.0)],
        "RVS": [(date(2026, 7, 1), 0.1)],
        "UNT": [(date(2026, 7, 5), 1.5)],
    }
    # Verify end+90d padding on query params
    _, _, kwargs = session.requests[0]
    assert kwargs["params"]["end"] == (date(2026, 7, 10) + timedelta(days=90)).isoformat()

    # Non-200 raises so callers know splits were unreadable (never silent {})
    bad_session = _FakeSession([_FakeResponse(503, "upstream down")])
    broker._http = lambda: bad_session  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="corporate actions splits failed"):
        await broker.stock_splits(["NVDA"], date(2026, 6, 1), date(2026, 7, 10))


def test_yardstick_positions_after_and_open_from_fills_adjust_for_splits() -> None:
    fills = [
        (date(2026, 6, 1), "NVDA", "buy", 10.0),
        (date(2026, 6, 12), "NVDA", "sell", 100.0),
    ]
    splits = {"NVDA": [(date(2026, 6, 10), 10.0)]}
    # Without splits: 10 - 100 = -90 open; with 10:1 split on June 10: 10*10 - 100 = 0 (closed!)
    assert yd.positions_after(fills, date(2026, 6, 15), splits=splits) == {}
    assert yd.positions_after(fills, date(2026, 6, 11), splits=splits) == {"NVDA": 100.0}

    rows = [
        {"day": date(2026, 6, 1), "symbol": "NVDA", "side": "buy", "filled_qty": 10.0},
        {"day": date(2026, 6, 12), "symbol": "NVDA", "side": "sell", "filled_qty": 100.0},
    ]
    assert tr._open_from_fills(rows, splits=splits, through=date(2026, 6, 15)) == []


# ── D4a: get_account guard, zero equity after foreign, deferred _clear_open_orders ──


def _base_trader_for_run_once(today: date, broker, db=None, raw=None):
    stored = {"rebalanced_on": today.isoformat(), "long": ["AAA"], "short": ["BBB"], "risk_weights": {}, "vetoes": {}}
    raw = raw or _FakeRaw(
        kv={
            tr.BOOK_KEY: json.dumps(stored),
            ASSET_META_KEY: json.dumps({"AAA": ["stock", True, True], "BBB": ["stock", True, True]}),
            FACTOR_REPORT_KEY: json.dumps({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}),
        },
        hashes={mc.CAPS_KEY: {"AAA": str(5e9), "BBB": str(5e9)}},
    )
    db = db or _FakeDb([
        ("SELECT DISTINCT symbol FROM auto_trade_orders", [{"symbol": "AAA"}]),
        ("FROM borrow_rates", [{"ticker": "BBB", "fee_rate": 0.5, "day": today}]),
        ("avg(close * volume)", [{"ticker": "AAA", "adv": 5e7}, {"ticker": "BBB", "adv": 5e7}]),
        ("SELECT DISTINCT ON (ticker) ticker, close", [{"ticker": "AAA", "close": 100.0}, {"ticker": "BBB", "close": 100.0}]),
        ("FROM auto_trade_equity", []),
        ("ticker = 'SPY'", [{"close": 500.0}]),
    ])
    trader = tr.AutoTrader(broker=broker, db=db, redis=raw)
    trader._scores_sessions_behind = AsyncMock(return_value=0)
    trader._live_prices = AsyncMock(return_value={"AAA": 100.0, "BBB": 100.0, "SPY": 500.0})
    trader._record_exit_rules = AsyncMock(return_value=None)
    trader._quoted_spreads = AsyncMock(return_value={})
    trader._mark_done = AsyncMock(return_value=None)
    trader._record_shortfall_shadow = AsyncMock(return_value=None)
    trader._waiting_for_open_scan = AsyncMock(return_value=False)
    return trader, raw


@pytest.mark.asyncio
async def test_run_once_handles_get_account_exception_and_zero_equity_after_foreign() -> None:
    today = date(2026, 12, 1)
    now = datetime(2026, 12, 1, 10, 30, tzinfo=tr.NY)

    # 1. get_account raises -> transient halt, never crashes run_once
    broker1 = MagicMock(paper=True)
    broker1.is_market_open = AsyncMock(return_value=True)
    broker1.get_account = AsyncMock(side_effect=RuntimeError("alpaca 503"))
    broker1.stock_splits = AsyncMock(return_value={})
    t1, _ = _base_trader_for_run_once(today, broker1)
    out1 = await t1.run_once(now=now)
    assert out1 == {"day": "2026-12-01", "halted": "account unavailable"}

    # 2. foreign positions >= portfolio_value -> equity <= 0 -> halted without sizing
    broker2 = MagicMock(paper=True)
    broker2.is_market_open = AsyncMock(return_value=True)
    broker2.get_account = AsyncMock(return_value=SimpleNamespace(portfolio_value=50_000.0))
    broker2.get_positions = AsyncMock(return_value=[
        Position(symbol="FOREIGN", qty=100.0, avg_entry_price=600.0, current_price=600.0, market_value=60_000.0, unrealized_pl=0.0, unrealized_pl_pct=0.0),
    ])
    broker2.stock_splits = AsyncMock(return_value={})
    t2, _ = _base_trader_for_run_once(today, broker2)
    t2._clear_open_orders = AsyncMock(return_value=None)
    with patch.dict("os.environ", {"AUTO_TRADE_ALLOW_EMPTY": "1"}):
        out2 = await t2.run_once(now=now)
    assert "usable book equity is zero" in out2.get("halted", "")
    t2._clear_open_orders.assert_not_awaited()


@pytest.mark.asyncio
async def test_clear_open_orders_not_called_when_engine_stale_or_halted() -> None:
    today = date(2026, 12, 1)
    now = datetime(2026, 12, 1, 10, 30, tzinfo=tr.NY)
    broker = MagicMock(paper=True)
    broker.is_market_open = AsyncMock(return_value=True)
    broker.get_account = AsyncMock(return_value=SimpleNamespace(portfolio_value=100_000.0))
    broker.get_positions = AsyncMock(return_value=[
        Position(symbol="AAA", qty=10.0, avg_entry_price=100.0, current_price=100.0, market_value=1_000.0, unrealized_pl=0.0, unrealized_pl_pct=0.0),
    ])
    broker.stock_splits = AsyncMock(return_value={})
    trader, _ = _base_trader_for_run_once(today, broker)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value="silent for 500s")
    trader._clear_open_orders = AsyncMock(return_value=None)

    out = await trader.run_once(now=now)
    assert "factor engine: silent for 500s" in out.get("halted", "")
    trader._clear_open_orders.assert_not_awaited()


# ── D5a: Durable local halt latch + fail-closed _engine_stale / _halted / _done ──


@pytest.mark.asyncio
async def test_durable_local_halt_latch_survives_redis_restart_and_engine_stale_fails_closed(tmp_path, monkeypatch) -> None:
    latch = tmp_path / "halt_latch.json"
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", str(latch))
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)

    # First instance trips halt while Redis write fails -> local latch still written!
    t1 = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(fail_set=True), broker=MagicMock(paper=True))
    await t1._halt("day loss -6.2%")
    assert latch.exists()

    # Simulated process + Redis restart (empty Redis): new instance MUST remain halted!
    t2 = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(), broker=MagicMock(paper=True))
    assert await t2._halted() == "day loss -6.2%"

    # Corrupt latch file fails closed
    latch.write_text("{corrupt", encoding="utf-8")
    t3 = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(), broker=MagicMock(paper=True))
    assert "unreadable" in (await t3._halted() or "")

    # Fail-closed on Redis outage in _engine_stale, _halted, and _done
    latch.unlink()
    down = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(fail_get=True), broker=MagicMock(paper=True))
    assert "unreadable" in (await down._engine_stale() or "")
    assert await down._halted() is not None
    assert await down._done(date(2026, 12, 1)) is True


# ── D6a & D7a: Unconditional paper-only policy ────────────────────────────────


def test_unconditional_paper_only_everywhere(monkeypatch) -> None:
    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", LIVE_TRADING_CONFIRMATION)
    monkeypatch.setenv("BROKER_TYPE", "alpaca_live")
    with pytest.raises(LiveTradingNotArmed):
        get_broker()
    with pytest.raises(LiveTradingNotArmed):
        get_broker(broker_type="live")
    with pytest.raises(LiveTradingNotArmed):
        AlpacaBroker(api_key="k", secret_key="s", paper=False)


# ── D8a: Stale borrow rates block NEW shorts only, keep existing shorts open ──


@pytest.mark.asyncio
async def test_stale_borrow_blocks_new_shorts_but_preserves_existing_shorts() -> None:
    today = date(2026, 12, 10)
    stale_day = date(2026, 11, 20)
    now = datetime(2026, 12, 10, 10, 30, tzinfo=tr.NY)
    stored = {"rebalanced_on": today.isoformat(), "long": ["AAA"], "short": ["HELD_S", "NEW_S"], "risk_weights": {}, "vetoes": {}}
    raw = _FakeRaw(
        kv={
            tr.BOOK_KEY: json.dumps(stored),
            ASSET_META_KEY: json.dumps({
                "AAA": ["stock", True, True],
                "HELD_S": ["stock", True, True],
                "NEW_S": ["stock", True, True],
            }),
            FACTOR_REPORT_KEY: json.dumps({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}),
        },
        hashes={mc.CAPS_KEY: {"AAA": str(5e9), "HELD_S": str(5e9), "NEW_S": str(5e9)}},
    )
    db = _FakeDb([
        ("SELECT DISTINCT symbol FROM auto_trade_orders", [{"symbol": "HELD_S"}]),
        ("FROM borrow_rates", [{"ticker": "HELD_S", "fee_rate": 0.5, "day": stale_day}]),
        ("avg(close * volume)", [
            {"ticker": "AAA", "adv": 5e7},
            {"ticker": "HELD_S", "adv": 5e7},
            {"ticker": "NEW_S", "adv": 5e7},
        ]),
        ("SELECT DISTINCT ON (ticker) ticker, close", [
            {"ticker": "AAA", "close": 100.0},
            {"ticker": "HELD_S", "close": 100.0},
            {"ticker": "NEW_S", "close": 100.0},
        ]),
        ("FROM auto_trade_equity", []),
        ("ticker = 'SPY'", [{"close": 500.0}]),
    ])
    broker = MagicMock(paper=True)
    broker.is_market_open = AsyncMock(return_value=True)
    broker.get_account = AsyncMock(return_value=SimpleNamespace(portfolio_value=100_000.0))
    broker.get_positions = AsyncMock(return_value=[
        Position(symbol="HELD_S", qty=-20.0, avg_entry_price=100.0, current_price=100.0, market_value=-2_000.0, unrealized_pl=0.0, unrealized_pl_pct=0.0),
    ])
    broker.stock_splits = AsyncMock(return_value={})
    broker.submit_order = AsyncMock(side_effect=lambda sym, qty, side, **kw: SimpleNamespace(order_id=f"id-{sym}", request_id=f"req-{sym}"))

    trader, _ = _base_trader_for_run_once(today, broker, db=db, raw=raw)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value=None)
    trader._clear_open_orders = AsyncMock(return_value=None)
    trader._live_prices = AsyncMock(return_value={"AAA": 100.0, "HELD_S": 100.0, "NEW_S": 100.0, "SPY": 500.0})

    with patch.object(tr, "side_fractions", return_value=(0.5, 0.5)), patch("services.agents.auto_trader.asyncio.sleep", new=AsyncMock()):
        out = await trader.run_once(now=now)

    assert "halted" not in out and "skipped" not in out
    assert trader._borrow_stale is True
    submitted = [(c.args[0], c.args[2]) for c in broker.submit_order.call_args_list]
    # 30 Dec 2026: no long is opened either. Buying one leg while the other may not grow, or selling it down to match, both let a late
    # feed change the book (tests/test_trader_four_fixes_30dec.py).
    assert all(sym != "AAA" for sym, _ in submitted)
    # NEW_S must NOT be shorted while borrow rates are stale; HELD_S must NOT be panic-covered (buy-to-close)
    assert all(sym != "NEW_S" for sym, _ in submitted)
    assert all(not (sym == "HELD_S" and side == OrderSide.BUY) for sym, side in submitted)


# ── D9a: expected_beta shadow key recorded beside net_beta ────────────────────


@pytest.mark.asyncio
async def test_expected_beta_shadow_recorded_beside_net_beta() -> None:
    today = date(2026, 12, 10)
    raw = _FakeRaw()
    # Provide 75 days of varying closes (>= book_exposure.MIN_RETURNS = 60)
    closes = []
    spy_px, aaa_px = 500.0, 100.0
    for i in range(75):
        d = today - timedelta(days=80 - i)
        r = 0.012 if i % 3 == 0 else (-0.008 if i % 3 == 1 else 0.005)
        spy_px *= 1.0 + r
        aaa_px *= 1.0 + 1.4 * r
        closes.append({"ticker": "SPY", "day": d, "close": spy_px})
        closes.append({"ticker": "AAA", "day": d, "close": aaa_px})
    db = _FakeDb([("FROM daily_bars", closes)])
    trader = tr.AutoTrader(db=db, redis=raw, broker=MagicMock(paper=True))
    positions = [
        Position(symbol="AAA", qty=100.0, avg_entry_price=100.0, current_price=105.0, market_value=10_500.0, unrealized_pl=500.0, unrealized_pl_pct=0.05),
    ]
    await trader._shadow_expected_beta(today, positions, {"AAA"}, 100_000.0, 0.105)
    key = tr.EXPECTED_BETA_SHADOW_KEY.format(portfolio=trader.portfolio, day=today.isoformat())
    saved = json.loads(raw.kv[key])
    assert saved["day"] == "2026-12-10"
    assert saved["net_beta"] == pytest.approx(0.105)
    assert saved["names"] == 1 and saved["measured"] == 1
    assert isinstance(saved["expected_beta"], float) and saved["expected_beta"] > 0


# ── D10a: Operational correlation switches continue a rule's daily counts ──
# Changed 30 Dec 2026: this asserted that settings_now() leaves the two switches out. CORRELATION_RELEASE_UNSENT was reported on at the live
# host, so stored rows carry it, and leaving it out would itself have started the new series it was meant to avoid. The label keeps every
# switch, and its readers treat labels that differ only by these two as one series.

_LABELS = ("none", cs.CASCADE_EVENT_TIME, cs.RELEASE_UNSENT, f"{cs.CASCADE_EVENT_TIME},{cs.RELEASE_UNSENT}")


def _switch(monkeypatch, label: str) -> None:
    for name in cs.ALL:
        monkeypatch.setenv(name, "1" if name in label.split(",") else "0")


@pytest.mark.parametrize("base", ["", cs.LATE_FEEDS, cs.PUBLISH_GRANGER, f"{cs.LATE_FEEDS},{cs.SHORT_VOLUME_NOT_A_MOVE}"])
def test_operational_switches_stay_in_the_label_and_in_the_series(monkeypatch, base: str) -> None:
    written = []
    for extra in _LABELS:
        _switch(monkeypatch, f"{base},{extra}")
        written.append(cs.settings_now())
        assert all((n in written[-1].split(",")) is (n in extra.split(",")) for n in cs.OPERATIONAL)
    assert {cs.series_of(w) for w in written} == {base or "none"}
    assert all(set(cs.same_series(w)) == set(written) for w in written)
    _switch(monkeypatch, f"{base},{cs.DATED_RELEASES}")
    assert cs.settings_now() not in cs.same_series(written[0]) and cs.series_of(cs.settings_now()) != cs.series_of(written[0])


def test_the_readers_of_the_label_continue_the_counts_and_still_part_on_a_real_switch(monkeypatch) -> None:
    from services.correlation import rarity_job
    from shared.utils import alert_record

    rows = [{"day": date(2026, 12, 25 + i), "rule_id": "R1", "rule_name": "R1", "triggers": 60, "matched": 30, "matched_placebo": 10,
             "matched_both": 5, "unread": 0, "settings": s} for i, s in enumerate((cs.LATE_FEEDS, cs.RELEASE_UNSENT, "none", _LABELS[3]))]
    assert [r["settings"] for r in alert_record.one_series(rows)] == [cs.RELEASE_UNSENT, "none", _LABELS[3]]

    class _Counts:
        async def query(self, sql: str, _days: int, _since: date, labels: list) -> list:
            assert "settings = ANY($3::text[])" in sql
            return [r for r in rows if r["settings"] in labels]

    _switch(monkeypatch, "none")
    job = rarity_job.RarityJob(_Counts(), None, lambda: [])
    asyncio.run(job.read_checks())
    assert job.vs_earlier("R1")["days"] == 3

# ── D11a: AlpacaBroker input validation, venue status/filled parsing, 429 retry, X-Request-ID ──


@pytest.mark.asyncio
async def test_alpaca_submit_validation_status_mapping_request_id_and_429_retry() -> None:
    broker = AlpacaBroker(api_key="k", secret_key="s", paper=True)
    for bad_qty in (0, -5, math.nan, math.inf, True, False):
        with pytest.raises(ValueError):
            await broker.submit_order("AAPL", bad_qty, OrderSide.BUY)
    with pytest.raises(ValueError):
        await broker.submit_order("AAPL", 1, OrderSide.BUY, order_type=OrderType.LIMIT, limit_price=0.0)
    with pytest.raises(ValueError):
        await broker.submit_order("AAPL", 1, OrderSide.BUY, order_type=OrderType.LIMIT, limit_price=math.nan)

    # 429 retry when client_order_id is set + real status/filled_qty + X-Request-ID capture
    session = _FakeSession([
        _FakeResponse(429, {"message": "rate limited"}, headers={"Retry-After": "0"}),
        _FakeResponse(
            200,
            {
                "id": "alp-ord-9",
                "symbol": "AAPL",
                "qty": "5",
                "side": "buy",
                "type": "limit",
                "limit_price": "200.5",
                "status": "partially_filled",
                "filled_qty": "2",
                "filled_avg_price": "200.25",
            },
            headers={"X-Request-ID": "req-abc-123"},
        ),
    ])
    broker._http = lambda: session  # type: ignore[method-assign]
    with patch("shared.broker.alpaca.asyncio.sleep", new=AsyncMock()):
        order = await broker.submit_order(
            "AAPL", 5, OrderSide.BUY, order_type=OrderType.LIMIT, limit_price=200.5, client_order_id="cid-99"
        )
    assert len(session.requests) == 2
    assert order.order_id == "alp-ord-9"
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert order.filled_qty == pytest.approx(2.0)
    assert order.filled_avg_price == pytest.approx(200.25)
    assert order.request_id == "req-abc-123"


# ── Review fixes: clearable latch, Redis safety, add-to-short block, Alpaca guards ──


@pytest.mark.asyncio
async def test_local_halt_latch_clearable_on_disk_and_redis_errors_swallowed(tmp_path, monkeypatch) -> None:
    latch = tmp_path / "halt_latch.json"
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", str(latch))
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)

    # Same running instance halts -> writes latch file -> operator deletes file -> resumes without restart
    trader = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(), broker=MagicMock(paper=True))
    await trader._halt("drawdown -16%")
    assert latch.exists()
    assert await trader._halted() == "drawdown -16%"

    # Operator clears both Redis halt key and local latch file
    trader.raw.kv.clear()
    latch.unlink()
    assert await trader._halted() is None

    # Transient Redis errors in _urgent_record and _mark_done do not crash
    flaky = tr.AutoTrader(db=_FakeDb(), redis=_FakeRaw(fail_get=True, fail_set=True), broker=MagicMock(paper=True))
    assert await flaky._urgent_record(date(2026, 12, 10)) == 0
    await flaky._mark_done(date(2026, 12, 10))  # must not raise


@pytest.mark.asyncio
async def test_stale_borrow_blocks_adds_to_existing_short_and_uses_passed_today() -> None:
    # Historical run date far in the past: 2-day-old borrow rate must be FRESH relative to today,
    # while 10-day-old borrow rate must be STALE and block BOTH new shorts and adds-to-short.
    today = date(2024, 3, 15)
    fresh_db = _FakeDb([("FROM borrow_rates", [{"ticker": "HELD_S", "fee_rate": 0.5, "day": date(2024, 3, 13)}])])
    t_fresh = tr.AutoTrader(db=fresh_db, redis=_FakeRaw(), broker=MagicMock(paper=True))
    await t_fresh._unshortable(today=today)
    assert t_fresh._borrow_stale is False

    # Now with stale borrow rate (15 days older than today) and held=-10 while target wants -30:
    stale_day = date(2024, 2, 28)
    now = datetime(2024, 3, 15, 10, 30, tzinfo=tr.NY)
    stored = {"rebalanced_on": today.isoformat(), "long": ["AAA"], "short": ["HELD_S"], "risk_weights": {}, "vetoes": {}}
    raw = _FakeRaw(
        kv={
            tr.BOOK_KEY: json.dumps(stored),
            ASSET_META_KEY: json.dumps({"AAA": ["stock", True, True], "HELD_S": ["stock", True, True]}),
            FACTOR_REPORT_KEY: json.dumps({"as_of": today.isoformat(), "horizons": {mp.HORIZON: {"support": True}}}),
        },
        hashes={mc.CAPS_KEY: {"AAA": str(5e9), "HELD_S": str(5e9)}},
    )
    db = _FakeDb([
        ("SELECT DISTINCT symbol FROM auto_trade_orders", [{"symbol": "HELD_S"}]),
        ("FROM borrow_rates", [{"ticker": "HELD_S", "fee_rate": 0.5, "day": stale_day}]),
        ("avg(close * volume)", [{"ticker": "AAA", "adv": 5e7}, {"ticker": "HELD_S", "adv": 5e7}]),
        ("SELECT DISTINCT ON (ticker) ticker, close", [{"ticker": "AAA", "close": 100.0}, {"ticker": "HELD_S", "close": 100.0}]),
        ("FROM auto_trade_equity", []),
        ("ticker = 'SPY'", [{"close": 500.0}]),
    ])
    broker = MagicMock(paper=True)
    broker.is_market_open = AsyncMock(return_value=True)
    broker.get_account = AsyncMock(return_value=SimpleNamespace(portfolio_value=100_000.0))
    # Held -10 shares ($1k), 3% weight cap would target -30 shares ($3k) -> add-to-short MUST be blocked!
    broker.get_positions = AsyncMock(return_value=[
        Position(symbol="HELD_S", qty=-10.0, avg_entry_price=100.0, current_price=100.0, market_value=-1_000.0, unrealized_pl=0.0, unrealized_pl_pct=0.0),
    ])
    broker.stock_splits = AsyncMock(return_value={})
    broker.submit_order = AsyncMock(side_effect=lambda sym, qty, side, **kw: SimpleNamespace(order_id=f"id-{sym}", request_id=f"req-{sym}"))

    trader, _ = _base_trader_for_run_once(today, broker, db=db, raw=raw)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value=None)
    trader._clear_open_orders = AsyncMock(return_value=None)
    trader._live_prices = AsyncMock(return_value={"AAA": 100.0, "HELD_S": 100.0, "SPY": 500.0})

    with patch.object(tr, "side_fractions", return_value=(0.5, 0.5)), patch("services.agents.auto_trader.asyncio.sleep", new=AsyncMock()):
        out = await trader.run_once(now=now)

    assert "halted" not in out and "skipped" not in out
    assert trader._borrow_stale is True
    submitted = [(c.args[0], c.args[2]) for c in broker.submit_order.call_args_list]
    # 30 Dec 2026: longs wait too, see tests/test_trader_four_fixes_30dec.py.
    assert all(sym != "AAA" for sym, _ in submitted)
    # HELD_S must neither be shorted deeper (SELL) nor panic-covered (BUY)
    assert all(sym != "HELD_S" for sym, _ in submitted)


@pytest.mark.asyncio
async def test_alpaca_price_validation_malformed_split_date_and_retry_after_clamp() -> None:
    broker = AlpacaBroker(api_key="k", secret_key="s", paper=True)
    # Sub-1e-9 qty must be rejected cleanly (previously bypassed the abs(fqty - round(fqty)) > 1e-9 check)
    with pytest.raises(ValueError, match="rounds to 0"):
        await broker.submit_order("AAPL", 1e-10, OrderSide.BUY)
    for bad in (True, False, 0, -1.0, math.nan, math.inf, "10"):
        with pytest.raises(ValueError):
            await broker.submit_order("AAPL", 1, OrderSide.BUY, order_type=OrderType.LIMIT, limit_price=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await broker.submit_order("AAPL", 1, OrderSide.BUY, stop_price=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await broker.submit_order("AAPL", 1, OrderSide.BUY, stop_price=90.0, take_profit_price=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await broker.submit_algo_order("AAPL", 1, OrderSide.BUY, "vwap", bad, "cid-algo")  # type: ignore[arg-type]

    # Small fractional qty serializes as fixed decimal (never '1e-05')
    frac_session = _FakeSession([
        _FakeResponse(200, {"id": "ord-f", "symbol": "AAPL", "qty": "0.00001", "side": "buy", "status": "accepted"}),
    ])
    broker._http = lambda: frac_session  # type: ignore[method-assign]
    await broker.submit_order("AAPL", 1e-5, OrderSide.BUY, client_order_id="cid-f")
    assert frac_session.requests[0][2]["json"]["qty"] == "0.00001"

    # Malformed ex_date in stock_splits is skipped cleanly without crashing the whole batch
    split_session = _FakeSession([
        _FakeResponse(
            200,
            {
                "corporate_actions": {
                    "forward_splits": [
                        {"symbol": "BAD", "ex_date": "not-a-date", "old_rate": "1", "new_rate": "2"},
                        {"symbol": "NVDA", "ex_date": "2026-06-10", "old_rate": "1", "new_rate": "4"},
                    ],
                },
                "next_page_token": None,
            },
        ),
    ])
    broker._http = lambda: split_session  # type: ignore[method-assign]
    splits = await broker.stock_splits(["BAD", "NVDA"], date(2026, 6, 1), date(2026, 6, 30))
    assert splits == {"NVDA": [(date(2026, 6, 10), 4.0)]}

    # Retry-After header is honored and clamped to [0.1, 10.0] when client_order_id is set
    retry_session = _FakeSession([
        _FakeResponse(429, "slow down", headers={"Retry-After": "999"}),
        _FakeResponse(200, {"id": "ord-ra", "symbol": "AAPL", "qty": "1", "side": "buy", "status": "accepted"}),
    ])
    broker._http = lambda: retry_session  # type: ignore[method-assign]
    sleep_mock = AsyncMock()
    with patch("shared.broker.alpaca.asyncio.sleep", new=sleep_mock):
        await broker.submit_order("AAPL", 1, OrderSide.BUY, client_order_id="cid-ra")
    sleep_mock.assert_awaited_once_with(10.0)

    # Non-idempotent order (client_order_id=None) MUST NOT retry on 429 (prevents double-fills)
    no_retry_session = _FakeSession([_FakeResponse(429, "slow down")])
    broker._http = lambda: no_retry_session  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="429"):
        await broker.submit_order("AAPL", 1, OrderSide.BUY, client_order_id=None)
    assert len(no_retry_session.requests) == 1

    # list_open_orders returns complete fields for portfolio/orders UI rendering
    open_session = _FakeSession([
        _FakeResponse(200, [{
            "id": "ord-open-1",
            "client_order_id": "b1-cid",
            "symbol": "NVDA",
            "side": "buy",
            "qty": "5",
            "type": "limit",
            "limit_price": "120.5",
            "status": "accepted",
            "submitted_at": "2026-12-29T14:30:00Z",
        }]),
    ])
    broker._http = lambda: open_session  # type: ignore[method-assign]
    open_orders = await broker.list_open_orders()
    assert open_orders == [{
        "order_id": "ord-open-1",
        "client_order_id": "b1-cid",
        "symbol": "NVDA",
        "side": "BUY",
        "qty": 5.0,
        "order_type": "LIMIT",
        "limit_price": 120.5,
        "status": "PENDING",
        "submitted_at": "2026-12-29T14:30:00Z",
    }]


