"""Four faults found when the trader-safety branch was reviewed (30 Dec 2026). Each test fails on 16b8922."""
from __future__ import annotations

import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from services.agents import auto_trader as tr
from shared.broker.alpaca import AlpacaBroker
from shared.broker.base import OrderSide, Position
from shared.utils import auto_trade as at
from tests.test_trader_safety_interlocks_pr import _base_trader_for_run_once

TODAY = date(2026, 12, 1)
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
