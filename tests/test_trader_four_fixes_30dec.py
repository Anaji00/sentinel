"""Faults found when the trader-safety branch was reviewed (30 Dec 2026)."""
from __future__ import annotations

import asyncio
import json
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from services.agents import auto_trader as tr
from services.agents import clear_halt
from shared.broker.alpaca import AlpacaBroker
from shared.broker.base import OrderSide, Position
from shared.utils import auto_trade as at
from shared.utils.feature_flags import MASTER_KILL_KEY
from tests.test_trader_safety_interlocks_pr import _FakeDb, _FakeRaw, _base_trader_for_run_once

TODAY = date(2026, 12, 1)
ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 1, 10, 30, tzinfo=tr.NY)


def _position(symbol: str, qty: float) -> Position:
    return Position(symbol=symbol, qty=qty, avg_entry_price=100.0, current_price=100.0, market_value=qty * 100.0, unrealized_pl=0.0, unrealized_pl_pct=0.0)


class _Venue:
    """AAA is held at 10 shares with an earlier buy still working; 8 of it fill while the cancel is on its way."""
    paper = True

    def __init__(self, reopens: bool = False) -> None:
        self.qty = {"AAA": 10.0, "BBB": -10.0}
        self.reopens = reopens
        self.open = [self._order()]
        self.sent: list = []

    @staticmethod
    def _order() -> dict:
        return {"order_id": "early", "client_order_id": f"{tr.PORTFOLIO}-2026-12-01-AAA-buy-add", "symbol": "AAA"}

    async def is_market_open(self) -> bool:
        return True

    async def get_account(self) -> SimpleNamespace:
        if self.reopens:
            self.open = [self._order()]
        return SimpleNamespace(portfolio_value=100_000.0)

    async def get_positions(self) -> list:
        return [_position(s, q) for s, q in self.qty.items()]

    async def list_open_orders(self) -> list:
        return list(self.open)

    async def stock_splits(self, *_: object) -> dict:
        return {}

    async def cancel_order(self, _order_id: str) -> bool:
        self.qty["AAA"] += 8.0
        self.open = []
        return True

    async def submit_order(self, symbol: str, qty: float, side: OrderSide, **_: object) -> SimpleNamespace:
        self.sent.append(symbol)
        self.qty[symbol] += qty if side == OrderSide.BUY else -qty
        return SimpleNamespace(order_id=f"id-{symbol}", request_id=None)


async def _run(venue: _Venue) -> dict:
    trader, _ = _base_trader_for_run_once(TODAY, venue)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value=None)
    with patch.object(tr, "side_fractions", return_value=(0.03, 0.03)), patch("services.agents.auto_trader.asyncio.sleep", new=AsyncMock()):
        return await trader.run_once(now=NOW)


@pytest.mark.asyncio
async def test_a_fill_during_the_cancel_is_not_bought_again() -> None:
    venue = _Venue()
    out = await _run(venue)
    assert "halted" not in out and "AAA" in venue.sent
    assert venue.qty["AAA"] == pytest.approx(30.0)          # 3% of $100,000 at $100; planned from the old read it ended at 38


@pytest.mark.asyncio
async def test_orders_that_keep_reappearing_stop_the_run_instead_of_looping() -> None:
    venue = _Venue(reopens=True)
    out = await _run(venue)
    assert "working again" in out["halted"] and venue.sent == []


# ── An order the venue took is never recorded as refused ──


class _Answer:
    status, headers = 200, {"X-Request-ID": "r1"}

    def __init__(self, body: str) -> None:
        self.body = body

    async def __aenter__(self) -> "_Answer":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def json(self) -> object:
        return json.loads(self.body)

    async def text(self) -> str:
        return self.body


async def _submit_error(body: str, qty: float = 1.0) -> Exception:
    broker = AlpacaBroker(api_key="k", secret_key="s")
    session = MagicMock()
    session.post = MagicMock(return_value=_Answer(body))
    http = MagicMock()
    http.__aenter__, http.__aexit__ = AsyncMock(return_value=session), AsyncMock(return_value=None)
    broker._http = MagicMock(return_value=http)
    with pytest.raises(Exception) as caught:
        await broker.submit_order("AAA", qty, OrderSide.BUY, client_order_id="c1")
    assert session.post.called is (qty == 1.0)
    return caught.value


@pytest.mark.asyncio
@pytest.mark.parametrize("body", ["<html>gateway</html>", "", '{"id": {"not": "text"}, "symbol": "AAA"}'])
async def test_a_200_that_cannot_be_read_is_unknown_so_the_order_is_looked_up(body: str) -> None:
    assert at.order_failure_status(await _submit_error(body)) == "unknown"


@pytest.mark.asyncio
async def test_only_a_check_made_before_sending_counts_as_refused() -> None:
    assert at.order_failure_status(await _submit_error("{}", qty=float("nan"))) == "rejected"
    assert at.order_failure_status(await _submit_error("{}", qty=-1.0)) == "rejected"
    assert at.order_failure_status(ValueError("anything else")) == "unknown"


# ── The trader's own halt: one way to end it, wherever it is kept ──


class _Raw(_FakeRaw):
    async def delete(self, *keys: str) -> int:
        return sum(self.kv.pop(k, None) is not None for k in keys)


def _halt_trader(raw: _Raw) -> tr.AutoTrader:
    return tr.AutoTrader(db=MagicMock(), redis=raw, broker=MagicMock(paper=True))


KEY = tr.HALT_KEY.format(portfolio=tr.PORTFOLIO)


@pytest.mark.asyncio
@pytest.mark.parametrize("place", ["file", "folder that cannot be written", "no file set"])
async def test_the_clear_command_ends_a_halt_without_a_restart(place: str, tmp_path, monkeypatch) -> None:
    blocked = tmp_path / "a file, not a folder"
    blocked.write_text("")
    path = {"file": tmp_path / "latch.json", "folder that cannot be written": blocked / "latch.json", "no file set": ""}[place]
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", str(path))
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)
    raw = _Raw()
    trader = _halt_trader(raw)
    await trader._halt("day loss -6%")
    assert await clear_halt.stops(raw)
    await clear_halt.clear(raw)
    assert await trader._halted() is None and await clear_halt.stops(raw) == []
    assert place != "file" or not path.exists()
    await trader._halt("day loss -7%")                      # a later halt is a new one
    assert await trader._halted() == "day loss -7%"
    assert await _halt_trader(raw)._halted() == "day loss -7%"


@pytest.mark.asyncio
async def test_a_redis_that_lost_its_data_does_not_end_the_halt_and_the_key_comes_back(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", str(tmp_path / "latch.json"))
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)
    raw = _Raw()
    await _halt_trader(raw)._halt("drawdown -16%")
    raw.kv.clear()
    assert await _halt_trader(raw)._halted() == "drawdown -16%"
    assert raw.kv[KEY] == "drawdown -16%"                    # so check_account.py shows it


@pytest.mark.asyncio
async def test_an_unreadable_halt_file_halts_until_it_is_cleared(tmp_path, monkeypatch) -> None:
    latch = tmp_path / "latch.json"
    latch.write_text("{corrupt", encoding="utf-8")
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", str(latch))
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)
    raw = _Raw()
    assert "unreadable" in (await _halt_trader(raw)._halted() or "")
    await clear_halt.clear(raw)
    assert await _halt_trader(raw)._halted() is None


@pytest.mark.asyncio
async def test_the_clear_command_leaves_the_master_switch_alone(monkeypatch) -> None:
    monkeypatch.setenv("AUTO_TRADE_HALT_LATCH_PATH", "")
    monkeypatch.delenv("AUTO_TRADE_HALT", raising=False)
    raw = _Raw(kv={MASTER_KILL_KEY: json.dumps({"active": True, "reason": "test"})})
    await clear_halt.clear(raw)
    assert "master kill switch is on" in (await _halt_trader(raw)._halted() or "")
    assert "master kill switch is on" in " ".join(await clear_halt.stops(raw))


def test_the_command_in_the_log_is_one_that_runs(monkeypatch) -> None:
    module, args = tr.CLEAR_COMMAND.split(" -m ")[1].split(" ", 1)
    assert module == "services.agents.trader_service"
    ran = AsyncMock(return_value=0)
    monkeypatch.setattr(clear_halt, "main", ran)
    assert clear_halt.command(args.split()) == 0
    ran.assert_awaited_once_with(True)
    with pytest.raises(SystemExit):
        clear_halt.command(["trade"])


def test_the_traders_image_owns_the_halt_folder() -> None:
    compose, image = ((ROOT / n).read_text(encoding="utf-8") for n in ("docker-compose.yml", "ml.Dockerfile"))
    folder = "/var/lib/sentinel-trader"
    assert f"AUTO_TRADE_HALT_LATCH_PATH={folder}/" in compose and f"auto_trader_state:{folder}" in compose
    assert image.index(f"mkdir -p {folder} && chown sentinel:sentinel {folder}") < image.index("USER sentinel")


# ── Borrow rates that are out of date change nothing that is held ──


def test_without_growth_keeps_closes_and_trims_only() -> None:
    held = {"UP": 10.0, "TRIM": 10.0, "SHORT_UP": -10.0, "SHORT_TRIM": -10.0, "FLIP": 5.0, "GONE": 4.0}
    target = {"UP": 12.0, "TRIM": 7.0, "SHORT_UP": -12.0, "SHORT_TRIM": -7.0, "FLIP": -5.0, "NEW": 3.0, "NEW_SHORT": -3.0}
    got, back = at.without_growth(target, held)
    assert got == {"UP": 10.0, "TRIM": 7.0, "SHORT_UP": -10.0, "SHORT_TRIM": -7.0}      # FLIP and GONE have no target: closed
    assert back == ["FLIP", "NEW", "NEW_SHORT", "SHORT_UP", "UP"]


async def _stale_borrow_run(rates_day: date) -> _Venue:
    """40 shares of AAA held at a target of 40; BBB is short 10 of a target of 40."""
    venue = _Venue()
    venue.open, venue.qty = [], {"AAA": 40.0, "BBB": -10.0}
    db = _FakeDb([
        ("SELECT DISTINCT symbol FROM auto_trade_orders", [{"symbol": "AAA"}, {"symbol": "BBB"}]),
        ("FROM borrow_rates", [{"ticker": "BBB", "fee_rate": 0.5, "day": rates_day}]),
        ("avg(close * volume)", [{"ticker": "AAA", "adv": 5e7}, {"ticker": "BBB", "adv": 5e7}]),
        ("SELECT DISTINCT ON (ticker) ticker, close", [{"ticker": "AAA", "close": 100.0}, {"ticker": "BBB", "close": 100.0}]),
        ("FROM auto_trade_equity", []), ("ticker = 'SPY'", [{"close": 500.0}]),
    ])
    trader, _ = _base_trader_for_run_once(TODAY, venue, db=db)
    trader._halted = AsyncMock(return_value=None)
    trader._engine_stale = AsyncMock(return_value=None)
    with patch.object(tr, "side_fractions", return_value=(0.04, 0.04)), patch("services.agents.auto_trader.asyncio.sleep", new=AsyncMock()), \
            patch.dict("os.environ", {"AUTO_TRADE_MAX_NAME_WEIGHT": "0.1"}):
        out = await trader.run_once(now=NOW)
    assert "halted" not in out
    return venue


@pytest.mark.asyncio
async def test_a_late_borrow_feed_sells_no_longs_and_adds_no_shorts() -> None:
    assert (await _stale_borrow_run(TODAY)).qty == {"AAA": 40.0, "BBB": -40.0}
    assert (await _stale_borrow_run(date(2026, 11, 20))).qty == {"AAA": 40.0, "BBB": -10.0}      # it sold 10 AAA to match the short leg


# ── A halt cancels the orders that add exposure and keeps the exits (found in the same review; Option D4a) ──


class _Resting:
    """Own orders of every purpose, working at the venue beside a stranger's."""
    paper = True

    def __init__(self, refuses: str = "") -> None:
        ids = [f"{tr.PORTFOLIO}-2026-12-01-{s}" for s in ("A-buy-open", "B-sell-add-s2-r3", "BRK.B-buy-flip-open-r2", "C-sell-close", "D-buy-trim-s1",
                                                           "E-sell-flip-close", "F-unreadable")] + ["by-hand-2026-12-01-G-buy-open"]
        self.open = {i.removeprefix(f"{tr.PORTFOLIO}-2026-12-01-"): i for i in ids}
        self.refuses = refuses

    async def list_open_orders(self) -> list:
        return [{"order_id": k, "client_order_id": v, "symbol": "X"} for k, v in self.open.items()]

    async def cancel_order(self, order_id: str) -> bool:
        if order_id == self.refuses:
            raise RuntimeError("HTTP 500")
        del self.open[order_id]
        return True


_STAY = {"C-sell-close", "D-buy-trim-s1", "E-sell-flip-close", "F-unreadable", "by-hand-2026-12-01-G-buy-open"}


async def _one_cycle(venue: object, out: object, halted: object) -> None:
    """One pass of the trader's own loop, ended at the sleep between cycles."""
    trader = tr.AutoTrader(db=_FakeDb(), redis=None, broker=venue)
    trader._halted = AsyncMock(return_value=halted)
    trader._run_once_recorded = AsyncMock(side_effect=[out])
    for name in ("watch_resting_orders", "record_fills", "record_realized_shortfall", "record_net_equity"):
        setattr(trader, name, AsyncMock())

    async def nap(seconds: float) -> None:
        if seconds == tr.INTERVAL_SEC:
            raise KeyboardInterrupt

    with patch.object(tr, "enabled", return_value=True), patch("services.agents.auto_trader.asyncio.sleep", new=nap):
        with pytest.raises(KeyboardInterrupt):
            await trader.run()
    trader.record_fills.assert_awaited_once()


@pytest.mark.parametrize("out,halted", [
    ({"halted": "drawdown 16% is past the limit"}, None),          # the run that trips a check
    ({"halted": "factor engine: no beat for 3 hours"}, None),      # stopped for the day, no halt on record
    ({}, "AUTO_TRADE_HALT is set"),                                # set after the day's orders went out: the run itself does nothing
    ({"orders": 5}, "execution: 2 of 5 orders failed"),            # the halt a finished run writes
    (RuntimeError("the run crashed"), "stopped by hand"),
])
def test_a_stop_cancels_what_adds_exposure_and_keeps_the_exits(out: object, halted: object) -> None:
    venue = _Resting()
    try:
        asyncio.run(_one_cycle(venue, out, halted))
    finally:
        assert set(venue.open) == _STAY


def test_without_a_stop_nothing_is_cancelled() -> None:
    venue = _Resting()
    asyncio.run(_one_cycle(venue, {"orders": 5}, None))
    assert len(venue.open) == 8


def test_one_failed_cancel_does_not_leave_the_others_working() -> None:
    venue = _Resting(refuses="A-buy-open")
    asyncio.run(_one_cycle(venue, {}, "stopped by hand"))
    assert set(venue.open) == _STAY | {"A-buy-open"}


@pytest.mark.parametrize("reason", ["open", "add", "trim", "close", "flip-close", "flip-open"])
@pytest.mark.parametrize("marks", ["", "-s2", "-r4", "-s12-r3"])
def test_the_purpose_of_an_order_is_read_back_from_its_id(reason: str, marks: str) -> None:
    assert at.order_reason(at.client_order_id(tr.PORTFOLIO, TODAY, "ADD-CLOSE", "sell", reason) + marks) == reason


# ── Second pass over the final version (30 Dec 2026) ──


class _Session:
    def __init__(self, body: object) -> None:
        self.body = body

    def get(self, *_: object, **__: object) -> _Answer:
        return _Answer(json.dumps(self.body))


@pytest.mark.asyncio
@pytest.mark.parametrize("qty", [None, "", "ten", "nan"])
async def test_a_position_without_a_readable_quantity_is_not_read_as_none_held(qty: object) -> None:
    broker = AlpacaBroker(api_key="k", secret_key="s")
    http = MagicMock()
    http.__aenter__, http.__aexit__ = AsyncMock(return_value=_Session([{"symbol": "AAA", "qty": qty}])), AsyncMock(return_value=None)
    broker._http = MagicMock(return_value=http)
    with pytest.raises(RuntimeError, match="no readable quantity"):
        await broker.get_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize("feed_up", [True, False])
async def test_the_yardstick_page_puts_shares_on_the_scale_of_the_closes(feed_up: bool) -> None:
    from services.api_gateway.routes import portfolio
    from shared.utils import yardstick as ys

    class _Db:
        async def query(self, sql: str, *_: object) -> list:
            if sql == ys.EQUITY_SQL:
                return [{"day": d, "equity": 1000.0, "spy_close": 500.0, "spy_at_equity": 500.0} for d in (date(2026, 12, 2), date(2026, 12, 3))]
            return [{"day": date(2026, 12, 1), "symbol": "AAA", "side": "buy", "filled_qty": 2.0}] if sql == ys.FILLS_SQL else []

    splits = {"AAA": [(date(2026, 12, 20), 4.0)]}
    broker = SimpleNamespace(stock_splits=AsyncMock(return_value=splits) if feed_up else AsyncMock(side_effect=RuntimeError("HTTP 500")))
    seen: dict = {}

    def betas(_rows: object, _fills: object, _closes: object, _since: object, splits: object = None) -> dict:
        seen["splits"] = splits
        return {}

    async def uncached(_raw: object, _key: str, compute: object, **_: object) -> object:
        return await compute()  # type: ignore[operator]

    with patch.object(portfolio, "get_broker", return_value=broker), patch.object(ys, "interval_betas", side_effect=betas), \
            patch("shared.utils.response_cache.cached_json", new=uncached):
        out = await portfolio.get_yardstick(db=_Db(), redis=None)
    assert out["account"] is not None or "sessions" in out          # the other benchmarks stand either way
    assert seen == ({"splits": splits} if feed_up else {})
