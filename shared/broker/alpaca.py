"""
shared/broker/alpaca.py

Alpaca Markets Brokerage Adapter (Paper & Live API v2).
"""

import asyncio
import os
from contextlib import asynccontextmanager
import re
import aiohttp
import logging
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple
from datetime import date, datetime, timedelta, timezone

from shared.broker.base import (
    BrokerInterface,
    AccountSummary,
    Position,
    Order,
    OrderSide,
    OrderType,
    OrderStatus,
    LIVE_TRADING_CONFIRMATION,
    LiveTradingNotArmed,
)

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("broker.alpaca")


DATA_URL = "https://data.alpaca.markets"     # market data; the same keys, paper or live
_SYMBOL = re.compile(r"^[A-Z][A-Z.]{0,6}$")


MAX_TRADE_AGE_SEC = 30 * 60

# The venue's order states that say more than "still working". An expired, replaced or done-for-day order will fill no more (this adapter
# sends day orders only); until 29 Nov 2026 they, and a part fill, all read as still pending.
_ORDER_STATES = {
    "FILLED": OrderStatus.FILLED,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "CANCELED": OrderStatus.CANCELLED,
    "CANCELLED": OrderStatus.CANCELLED,
    "EXPIRED": OrderStatus.CANCELLED,
    "DONE_FOR_DAY": OrderStatus.CANCELLED,
    "REPLACED": OrderStatus.CANCELLED,
    "REJECTED": OrderStatus.REJECTED,
}


def trade_is_fresh(stamp: object, max_age_sec: float, now: Optional[datetime] = None) -> bool:
    """True when a trade's ISO time is within `max_age_sec` of now; an unreadable or missing time is not fresh."""
    if not stamp:
        return False
    try:
        t = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except ValueError:
        return False
    t = t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    return 0.0 <= ((now or datetime.now(timezone.utc)) - t).total_seconds() <= max_age_sec + 5.0


class AlpacaBroker(BrokerInterface):
    """
    Alpaca Markets REST API v2 brokerage adapter.
    """

    # Defaults on the class too: a broker built without __init__ (tests do) takes a new session per call.
    reuse_connection: bool = False
    _session: Optional[aiohttp.ClientSession] = None
    _session_loop: Optional[asyncio.AbstractEventLoop] = None

    def __init__(
        self,
        api_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        paper: bool = True,
        reuse_connection: bool = False,
    ):
        # Enforce the two-signal live-trading interlock inside the constructor so
        # no caller can bypass get_broker() to target real capital.
        if not paper:
            confirmation = (os.getenv("ALPACA_LIVE_CONFIRM") or "").strip()
            if confirmation != LIVE_TRADING_CONFIRMATION:
                raise LiveTradingNotArmed(
                    "Refusing to construct live AlpacaBroker (paper=False) without "
                    "ALPACA_LIVE_CONFIRM set to LIVE_TRADING_CONFIRMATION."
                )
        # One session for the life of this object, for a caller that lives long and closes it (the auto-trader). Off by default:
        # the gateway builds a broker per request, and a session held by each would never be closed.
        self.reuse_connection = reuse_connection
        self._session: Optional[aiohttp.ClientSession] = None
        self._session_loop: Optional[asyncio.AbstractEventLoop] = None
        self._session_lock = asyncio.Lock()
        self.api_key = api_key or os.getenv("ALPACA_API_KEY")
        self.secret_key = secret_key or os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET")
        self.paper = paper
        self.base_url = (
            "https://paper-api.alpaca.markets/v2"
            if paper
            else "https://api.alpaca.markets/v2"
        )
        self.headers = {
            "APCA-API-KEY-ID": self.api_key or "",
            "APCA-API-SECRET-KEY": self.secret_key or "",
            "Accept": "application/json",
        }

    @staticmethod
    def _f(val: Any, default: float = 0.0) -> float:
        return float(val) if val is not None and val != "" else default

    @staticmethod
    def _i(val: Any, default: int = 0) -> int:
        return int(val) if val is not None and val != "" else default

    @asynccontextmanager
    async def _http(self) -> AsyncIterator[aiohttp.ClientSession]:
        """A session for one request: a new one each time, or the kept one when this broker reuses its connection."""
        if not self.reuse_connection:
            async with aiohttp.ClientSession(headers=self.headers) as session:
                yield session
            return
        loop = asyncio.get_running_loop()
        async with self._session_lock:
            if self._session is None or self._session.closed or self._session_loop is not loop:
                stale = self._session
                if stale is not None and not stale.closed:
                    try:
                        await stale.close()
                    except Exception as _exc:
                        # The session is being replaced either way, but a close that
                        # keeps failing is a socket leak and has to be visible.
                        swallowed("broker.alpaca.stale_session_close", _exc, logger)
                self._session, self._session_loop = aiohttp.ClientSession(headers=self.headers), loop
            session = self._session
        yield session

    async def close(self) -> None:
        """Closes the kept session, if there is one."""
        async with self._session_lock:
            if self._session is not None and not self._session.closed:
                await self._session.close()
            self._session = None
            self._session_loop = None

    async def get_account(self) -> AccountSummary:
        if not self.api_key or not self.secret_key:
            return AccountSummary(
                broker_name="Alpaca (Unconfigured)",
                account_id="N/A",
                cash=0.0,
                portfolio_value=0.0,
                buying_power=0.0,
                currency="USD",
                positions_count=0,
                is_live=not self.paper,
            )

        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/account", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        return AccountSummary(
                            broker_name="Alpaca",
                            account_id=data.get("id", "alpaca-acct"),
                            cash=self._f(data.get("cash")),
                            portfolio_value=self._f(data.get("portfolio_value")),
                            buying_power=self._f(data.get("buying_power")),
                            currency=data.get("currency", "USD"),
                            positions_count=self._i(data.get("positions_count")),
                            day_trades_count=self._i(data.get("daytrade_count")),
                            is_live=not self.paper,
                        )
                    else:
                        text = await resp.text()
                        raise RuntimeError(f"Alpaca get_account failed ({resp.status}): {text}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca get_account network error: {exc}") from exc

    async def is_market_open(self) -> bool:
        """The venue's own clock: True only while the regular session trades."""
        if not self.api_key or not self.secret_key:
            return False
        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/clock", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        # A failed call is not a closed market: returning False recorded a venue error as "market closed" and counted nothing.
                        raise RuntimeError(f"Alpaca clock request failed: HTTP {resp.status}")
                    data = await resp.json()
                    return bool(data.get("is_open"))
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca clock network error: {exc}") from exc

    async def get_positions(self) -> List[Position]:
        if not self.api_key or not self.secret_key:
            return []

        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/positions", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        positions = []
                        for item in data:
                            positions.append(
                                Position(
                                    symbol=item.get("symbol"),
                                    qty=self._f(item.get("qty")),
                                    avg_entry_price=self._f(item.get("avg_entry_price")),
                                    current_price=self._f(item.get("current_price")),
                                    market_value=self._f(item.get("market_value")),
                                    unrealized_pl=self._f(item.get("unrealized_pl")),
                                    unrealized_pl_pct=self._f(item.get("unrealized_plpc")) * 100.0,
                                    asset_class=item.get("asset_class", "us_equity").upper(),
                                )
                            )
                        return positions
                    # A failed call is not an empty account: returning [] made the trader believe it held nothing and re-open the whole book
                    # (senior review F1, 18 Nov 2026). The trader refuses to trade on this; the dashboard routes already catch it.
                    raise RuntimeError(f"Alpaca positions request failed: HTTP {resp.status}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca positions network error: {exc}") from exc

    async def latest_prices(self, symbols: List[str], feed: str = "iex", max_age_sec: float = MAX_TRADE_AGE_SEC) -> Dict[str, float]:
        """The latest trade per symbol from the market-data API ({} on failure).

        IEX by default: the free plan serves it in real time, and SIP only once
        it is 15 minutes old. A reference for a limit price, not a mark. A trade older than `max_age_sec` (or with no readable time) is left
        out: a thin name's last IEX print can be days old, and a limit built on it after a gap never fills (review F11). The caller then
        uses the venue's own mark or sends at market, bounded by the liquidity cap."""
        if not self.api_key or not self.secret_key or not symbols:
            return {}
        out: Dict[str, float] = {}
        syms = sorted({s.upper() for s in symbols if _SYMBOL.match(s.upper())})

        async def fetch(session: aiohttp.ClientSession, batch: List[str]) -> bool:
            params = {"symbols": ",".join(batch), "feed": feed}
            try:
                async with session.get(f"{DATA_URL}/v2/stocks/trades/latest", params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        return False
                    for s, t in ((await resp.json()).get("trades") or {}).items():
                        p = self._f((t or {}).get("p"))
                        if p > 0 and trade_is_fresh((t or {}).get("t"), max_age_sec):
                            out[s.upper()] = p
                    return True
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                swallowed("broker.alpaca.latest_prices", exc, logger)
                return False

        async with self._http() as session:
            for k in range(0, len(syms), 100):
                batch = syms[k:k + 100]
                # One symbol the venue rejects fails its whole batch, so a
                # rejected batch is retried a symbol at a time.
                if not await fetch(session, batch) and len(batch) > 1:
                    for s in batch:
                        await fetch(session, [s])
        return out

    async def cash_dividends(self, symbols: List[str], start: date, end: date) -> List[Tuple[str, date, float]]:
        """(symbol, ex-date, dollars per share) for ex-dates from `start` to `end`. Raises on any failed read: an unread feed is not "none".

        The endpoint filters by process (payment) date, which trails the ex-date by weeks: a window ending today returned none of November's
        ex-dates on 29 Nov 2026. So it is asked 90 days past `end` and filtered by ex-date here."""
        if not self.api_key or not self.secret_key:
            raise RuntimeError("Alpaca API credentials missing")
        wanted = sorted({s.upper() for s in symbols if _SYMBOL.match(s.upper())})
        out: List[Tuple[str, date, float]] = []
        try:
            async with self._http() as session:
                for k in range(0, len(wanted), 100):
                    params = {"symbols": ",".join(wanted[k:k + 100]), "types": "cash_dividend", "start": start.isoformat(),
                              "end": (end + timedelta(days=90)).isoformat(), "limit": "1000"}
                    while True:
                        async with session.get(f"{DATA_URL}/v1/corporate-actions", params=params, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                            if resp.status != 200:
                                raise RuntimeError(f"Alpaca corporate actions failed ({resp.status})")
                            body = await resp.json()
                        for row in ((body.get("corporate_actions") or {}).get("cash_dividends") or []):
                            ex_date, rate = date.fromisoformat(str(row["ex_date"])[:10]), self._f(row.get("rate"))
                            if start <= ex_date <= end and rate > 0:
                                out.append((str(row["symbol"]).upper(), ex_date, rate))
                        token = body.get("next_page_token")
                        if not token:
                            break
                        params = {**params, "page_token": token}
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca corporate actions network error: {exc}") from exc
        return out

    async def get_position(self, symbol: str) -> Optional[Position]:
        positions = await self.get_positions()
        for p in positions:
            if p.symbol.upper() == symbol.upper():
                return p
        return None

    async def submit_order(
        self,
        symbol: str,
        qty: float,
        side: OrderSide,
        order_type: OrderType = OrderType.MARKET,
        limit_price: Optional[float] = None,
        stop_price: Optional[float] = None,
        client_order_id: Optional[str] = None,
        estimated_market_price: Optional[float] = None,
        take_profit_price: Optional[float] = None,
    ) -> Order:
        if not self.api_key or not self.secret_key:
            raise RuntimeError("Alpaca API credentials missing")

        # estimated_market_price is accepted for interface parity with
        # PaperBroker, which needs a reference price to simulate a fill. A live
        # venue determines its own fill price, so it is deliberately not sent:
        # promoting it to limit_price would turn a market order into a limit
        # order and could leave the position unfilled.

        # A protective stop and a profit target are legs of a bracket, not fields
        # on a plain order. Sending limit_price together with stop_price is
        # rejected outright -- 422 "limit orders require no stop price" -- so
        # every protected order failed, and take_profit_price was never
        # transmitted at all even though the API reported it back to the caller.
        is_bracket = take_profit_price is not None and stop_price is not None

        payload = {
            "symbol": symbol.upper(),
            "qty": str(qty),
            "side": side.value.lower(),
            "type": order_type.value.lower(),
            "time_in_force": "day",
        }
        if limit_price is not None:
            payload["limit_price"] = str(limit_price)
        if client_order_id:
            payload["client_order_id"] = client_order_id

        if is_bracket:
            # Alpaca rejects bracket and OCO orders on fractional quantities.
            whole_qty = int(qty)
            if whole_qty < 1:
                raise ValueError(
                    f"Bracket order for {symbol} requires at least 1 whole share "
                    f"(qty={qty}); fractional brackets are rejected by the venue."
                )
            payload["qty"] = str(whole_qty)
            payload["order_class"] = "bracket"
            payload["take_profit"] = {"limit_price": str(take_profit_price)}
            payload["stop_loss"] = {"stop_price": str(stop_price)}
        elif stop_price is not None:
            payload["stop_price"] = str(stop_price)

        try:
            async with self._http() as session:
                async with session.post(f"{self.base_url}/orders", json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status in (200, 201):
                        data = await resp.json()
                        return Order(
                            order_id=data.get("id"),
                            client_order_id=data.get("client_order_id"),
                            symbol=data.get("symbol"),
                            side=side,
                            qty=self._f(data.get("qty"), qty),
                            order_type=order_type,
                            limit_price=limit_price,
                            stop_price=stop_price,
                            take_profit_price=take_profit_price if is_bracket else None,
                            is_bracket=is_bracket,
                            status=OrderStatus.PENDING,
                            submitted_at=datetime.now(timezone.utc),
                        )
                    else:
                        text = await resp.text()
                        raise RuntimeError(f"Alpaca submit_order failed ({resp.status}): {text}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca submit_order network error: {exc}") from exc

    async def submit_algo_order(self, symbol: str, qty: float, side: OrderSide, algorithm: str, limit_price: float,
                                client_order_id: str) -> Order:
        """A limit order the venue works with its VWAP or TWAP algorithm (Alpaca Elite router). The limit still bounds the price. Alpaca's paper
        account accepts the request without simulating it, so the auto-trader does not call this on paper."""
        if not self.api_key or not self.secret_key:
            raise RuntimeError("Alpaca API credentials missing")
        payload = {"symbol": symbol.upper(), "qty": str(qty), "side": side.value.lower(), "type": "limit", "time_in_force": "day",
                   "limit_price": str(limit_price), "client_order_id": client_order_id, "advanced_instructions": {"algorithm": algorithm}}
        try:
            async with self._http() as session:
                async with session.post(f"{self.base_url}/orders", json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status not in (200, 201):
                        raise RuntimeError(f"Alpaca submit_order failed ({resp.status}): {await resp.text()}")
                    data = await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca submit_algo_order network error: {exc}") from exc
        return Order(order_id=data.get("id"), client_order_id=data.get("client_order_id"), symbol=data.get("symbol"), side=side,
                     qty=self._f(data.get("qty"), qty), order_type=OrderType.LIMIT, limit_price=limit_price, status=OrderStatus.PENDING,
                     submitted_at=datetime.now(timezone.utc))

    async def list_open_orders(self) -> List[Dict[str, Any]]:
        """[{order_id, client_order_id, symbol}] for every order still working. Raises when the list cannot be read: that is not "none open"."""
        if not self.api_key or not self.secret_key:
            return []
        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/orders", params={"status": "open", "limit": "500"}, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"Alpaca open orders request failed: HTTP {resp.status}")
                    return [{"order_id": o.get("id"), "client_order_id": str(o.get("client_order_id") or ""), "symbol": o.get("symbol")}
                            for o in await resp.json()]
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca open orders network error: {exc}") from exc

    async def cancel_order(self, order_id: str) -> bool:
        if not self.api_key or not self.secret_key:
            return False

        try:
            async with self._http() as session:
                async with session.delete(f"{self.base_url}/orders/{order_id}", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    return resp.status in (200, 204)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca cancel_order network error: {exc}") from exc

    async def get_order_by_client_id(self, client_order_id: str) -> Optional[Order]:
        """The order sent under this id, or None when the venue has none."""
        if not self.api_key or not self.secret_key:
            return None

        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/orders:by_client_order_id",
                                       params={"client_order_id": client_order_id}, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 404:
                        return None
                    if resp.status != 200:
                        raise RuntimeError(f"Alpaca order lookup failed: HTTP {resp.status}")
                    order_id = (await resp.json()).get("id")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca order lookup network error: {exc}") from exc
        return await self.get_order_status(order_id) if order_id else None

    async def get_order_status(self, order_id: str) -> Optional[Order]:
        if not self.api_key or not self.secret_key:
            return None

        try:
            async with self._http() as session:
                async with session.get(f"{self.base_url}/orders/{order_id}", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        status_raw = str(data.get("status") or "pending").upper()
                        status = _ORDER_STATES.get(status_raw, OrderStatus.PENDING)

                        return Order(
                            order_id=data.get("id"),
                            client_order_id=data.get("client_order_id"),
                            symbol=data.get("symbol"),
                            side=OrderSide.BUY if data.get("side") == "buy" else OrderSide.SELL,
                            qty=self._f(data.get("qty")),
                            status=status,
                            filled_qty=self._f(data.get("filled_qty")),
                            filled_avg_price=self._f(data.get("filled_avg_price")) if data.get("filled_avg_price") else None,
                        )
                    if resp.status == 404:
                        return None                       # the venue has no such order
                    raise RuntimeError(f"Alpaca order status failed: HTTP {resp.status}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise RuntimeError(f"Alpaca order status network error: {exc}") from exc
