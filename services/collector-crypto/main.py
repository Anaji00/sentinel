"""
services/collector-crypto/main.py

ENTERPRISE CRYPTO COLLECTOR (HYBRID EDITION)
==============================================
Sources: 
1. Coinbase Advanced Trade (Large Trade Tape Reader - Top 10 Coins)
2. Coinbase Advanced Trade (1m OHLCV Candles - Market Structure)
3. Binance Futures (Global Liquidations Firehose)
4. Bitcoin blocks (whale and sanctioned-wallet flows)
"""

import aiohttp
import asyncio
import json
import logging
import os
import sys
import time

GEO_REFUSAL_STATUS = (403, 451)
VENUE_REFUSED_RETRY_SEC = 6 * 3600
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.kafka import SentinelProducer, Topics
from shared.utils import collection_switches, crypto_topics, exchange_flows, source_time, stablecoins, venue_funding, wallet_flows
from shared.utils.quiet_failures import dropped
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils.heartbeat import start_heartbeat_task

from shared.utils.logging import setup_sentinel_logging
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import swallowed

logger = setup_sentinel_logging("collector.crypto", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

WHALE_THRESHOLD_USD = 250_000

# The smallest movement by a watched wallet worth an event.
#
# A watched wallet bypassed the whale threshold entirely, at any size. Wallets
# join the watchlist by being the counterparty to one transfer over $5M, and the
# counterparties that do that are mostly routers and bots that then move dust
# all day. Measured on 1 October over one hour: 5,131 on-chain events, 5,096 of
# them under the whale threshold, median $271 -- one address alone produced
# 1,455 transfers averaging $326. That was 37.5% of every event on the platform
# during a US session, against 2.9% for equities.
#
# Sized from the same hour: no floor 4,912 events, $1k 1,011, $10k 199, $250k
# 36. At $10k a watched wallet still reports any move worth reading, and the
# whale threshold itself is unchanged.
WATCHED_WALLET_MIN_USD = float(os.getenv("WATCHED_WALLET_MIN_USD", "10000"))

# Bitcoin only (owner, 13 Dec 2026). Each new block is read once and only the transactions wallet_flows.classify keeps become
# events; ONCHAIN_WHALES=0 switches it off. The Ethereum streams that were here are gone: their transfers named wallet
# addresses, which no rule could join.
ONCHAIN_WHALES_ENABLED = os.getenv("ONCHAIN_WHALES", "1") != "0"
BINANCE_STREAMS_ENABLED = os.getenv("BINANCE_STREAMS_ENABLED", "0").strip().lower() in ("1", "true", "yes")
BLOCK_POLL_SEC = 60
MAX_BLOCKS_BACK = 6
LARGE_PER_BLOCK = 3                      # of the unlabelled very large moves, only the biggest few of a block
EXCHANGES_KEY = "sentinel:btc:exchange_wallets"     # addresses learned to be an exchange's, beyond the labelled ones
MAX_LEARNED = 50_000
_exchanges: Dict[str, str] = dict(wallet_flows.EXCHANGE_WALLETS)
SDN_URLS = ("https://www.treasury.gov/ofac/downloads/sdn.csv", "https://www.treasury.gov/ofac/downloads/sdn_comments.csv")
_last_price: Dict[str, float] = {}          # "BTC"/"ETH" -> the latest Coinbase trade, to value an on-chain amount
_sanctioned: frozenset = frozenset()
_watched: frozenset = frozenset()           # wallets the reasoning engine put under watch

# Coinbase Advanced Trade WebSocket URI
COINBASE_WS_URL = "wss://advanced-trade-ws.coinbase.com"
# Narrowed to the two assets this platform actually reasons about.
#
# The platform is an equities platform with a crypto sidecar, and the sidecar
# was the majority of everything it collected: measured over six hours, 176,094
# of 240,789 events came from crypto sources, at a mean anomaly of 0.02-0.07.
# Every downstream stage -- enrichment, correlation, the agents' gates and the
# inference budget -- paid for that ratio, and the eight assets below BTC and
# ETH produced no finding this audit has recorded.
COINBASE_PRODUCTS = ["BTC-USD", "ETH-USD"]

# ── 1. COINBASE SPOT TRADES & OHLCV CANDLES ───────────────────────────────────

async def stream_coinbase_market_data(producer: SentinelProducer):
    """
    Consolidates the Tape Reader (Large Trades) and Market Structure (1m Candles)
    into a single efficient WebSocket connection using the 'market_trades' channel.
    """
    from shared.utils.websocket import ResilientWebSocketClient

    subscribe_msg = {
        "type": "subscribe",
        "product_ids": COINBASE_PRODUCTS,
        "channel": "market_trades"
    }

    candles = {p: {"o": None, "h": 0, "l": float('inf'), "c": 0, "v": 0} for p in COINBASE_PRODUCTS}
    msg_count = 0

    async def on_connect(ws):
        await ws.send(json.dumps(subscribe_msg))
        logger.info(f"Connected to Coinbase Advanced Trade WS -> {len(COINBASE_PRODUCTS)} pairs")

    async def on_message(raw_msg):
        nonlocal msg_count
        try:
            data = json.loads(raw_msg)
            if data.get("channel") == "market_trades":
                for event in data.get("events", []):
                    for trade in event.get("trades", []):
                        symbol = trade["product_id"]
                        price = float(trade["price"])
                        qty = float(trade["size"])
                        side = trade["side"]
                        notional = price * qty

                        c = candles[symbol]
                        if c["o"] is None: c["o"] = price
                        c["h"] = max(c["h"], price)
                        c["l"] = min(c["l"], price)
                        c["c"] = price
                        _last_price[symbol.split("-")[0]] = price
                        c["v"] += qty

                        msg_count += 1
                        if msg_count % 5000 == 0:
                            logger.info(f"💓 Spot Heartbeat: Processed {msg_count} live Coinbase trades.")

                        if notional >= WHALE_THRESHOLD_USD:
                            raw_event = RawEvent(
                                source="coinbase_spot", occurred_at=datetime.now(timezone.utc),
                                raw_payload={
                                    "asset": symbol.replace("-USD", "USDT").lower(), 
                                    "trade_type": "LARGE_SPOT_TRADE",
                                    "side": side, "price": price, 
                                    "size_tokens": qty, "notional_usd": notional
                                }
                            )
                            await producer.send(Topics.RAW_CRYPTO, raw_event.model_dump(), key=symbol)
                            _collector_metrics("collector-crypto").ingested()
        except Exception as e:
            swallowed("collector_crypto.coinbase_ws_message", e, logger)

    async def candle_emitter():
        while True:
            await asyncio.sleep(60.0)
            try:
                for sym in list(candles.keys()):
                    c = candles[sym]
                    if c["o"] is not None:
                        snap = dict(c)
                        candles[sym] = {"o": None, "h": 0, "l": float('inf'), "c": 0, "v": 0}
                        raw_event = RawEvent(
                            source="coinbase_candles", occurred_at=datetime.now(timezone.utc),
                            raw_payload={
                                "asset": sym.replace("-USD", "USDT").lower(),
                                "trade_type": "OHLCV",
                                "open": snap["o"], "high": snap["h"],
                                "low": snap["l"], "close": snap["c"],
                                "volume": snap["v"]
                            }
                        )
                        await producer.send(Topics.RAW_CRYPTO, raw_event.model_dump(), key=sym)
                        _collector_metrics("collector-crypto").ingested()
            except Exception as err:
                swallowed("collector_crypto.coinbase_candle_emitter", err, logger)

    client = ResilientWebSocketClient(
        url=COINBASE_WS_URL,
        name="Coinbase_Spot",
        ping_interval=20.0,
        on_connect=on_connect,
        on_message=on_message
    )
    await client.start()
    safe_create_task(candle_emitter())

    while True:
        await asyncio.sleep(3600)


# ── 2. BINANCE FUTURES LIQUIDATIONS ───────────────────────────────────────────

async def stream_binance_liquidations(producer: SentinelProducer):
    from shared.utils.websocket import ResilientWebSocketClient
    url = "wss://fstream.binance.com/ws/!forceOrder@arr"
    msg_count = 0

    async def on_message(raw_msg):
        nonlocal msg_count
        try:
            data = json.loads(raw_msg)
            order = data.get("o", {})
            if not order:
                return

            symbol = order.get("s", "")
            side = order.get("S", "")
            price = float(order.get("p", 0))
            qty = float(order.get("q", 0))
            
            msg_count += 1
            if msg_count % 500 == 0:
                logger.info(f"💓 Liq Heartbeat: Processed {msg_count} liquidation events.")

            event = RawEvent(
                source="binance_futures", occurred_at=datetime.now(timezone.utc),
                raw_payload={
                    "asset": symbol.lower(), 
                    "trade_type": "LIQUIDATION", "side": side, 
                    "price": price, "size_tokens": qty, "notional_usd": price * qty
                }
            )
            await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=symbol)
            _collector_metrics("collector-crypto").ingested()
        except Exception as e:
            swallowed("collector_crypto.binance_liquidation_message", e, logger)

    client = ResilientWebSocketClient(
        url=url,
        name="Binance_Liquidations",
        ping_interval=20.0,
        on_connect=None,      # the stream is named in the URL: nothing to subscribe on connect
        on_message=on_message
    )
    await client.start()

    while True:
        await asyncio.sleep(3600)


# ── 3. BINANCE FUTURES FUNDING RATES (!markPrice@arr@1s) ──────────────────────

# Dynamically tracked perp symbols observed from the markPrice stream.
# Used by the OI REST poller so no hardcoded symbol list is needed.
_observed_perp_symbols: set = set()

async def stream_binance_funding_rates(producer: SentinelProducer, redis_client):
    """
    Streams Binance Futures !markPrice@arr@1s for funding rate, mark price,
    index price, and computes perp-spot basis in bps.  Uses the /market routed
    endpoint (same tier as the liquidation stream).
    """
    from shared.utils.websocket import ResilientWebSocketClient

    url = "wss://fstream.binance.com/ws/!markPrice@arr"
    msg_count = 0
    # In-memory statistics cache: symbol -> {"mean": float, "var": float}
    # Eliminates 750+ Redis network round-trips/sec while preserving exact math
    funding_stats_cache = {}

    FUNDING_EMA_ALPHA = float(os.getenv("FUNDING_EMA_ALPHA", "0.05"))
    FUNDING_ZSCORE_TRIGGER = float(os.getenv("FUNDING_ZSCORE_TRIGGER", "2.0"))

    async def on_message(raw_msg):
        nonlocal msg_count
        try:
            items = json.loads(raw_msg)
            if not isinstance(items, list):
                items = [items]

            for data in items:
                if data.get("e") != "markPriceUpdate":
                    continue

                symbol = data.get("s", "")
                if not symbol:
                    continue

                # Track observed perp symbols dynamically for OI poller
                _observed_perp_symbols.add(symbol)

                try:
                    funding_rate = float(data.get("r", "0"))
                    mark_price = float(data.get("p", "0"))
                    index_price = float(data.get("i", "0"))
                    next_funding_time = int(data.get("T", 0))
                except (ValueError, TypeError):
                    _collector_metrics("collector-crypto").rejected("markprice_unparseable")
                    continue

                if mark_price <= 0 or index_price <= 0:
                    _collector_metrics("collector-crypto").rejected("markprice_non_positive")
                    continue

                basis_bps = ((mark_price - index_price) / index_price) * 10_000.0

                msg_count += 1
                if msg_count % 10000 == 0:
                    logger.info(f"💓 Funding Heartbeat: Processed {msg_count} markPrice updates across {len(_observed_perp_symbols)} symbols.")

                # Cache latest funding data per symbol in Redis for enricher/agent lookups
                funding_data = {
                    "funding_rate": funding_rate,
                    "mark_price": mark_price,
                    "index_price": index_price,
                    "basis_bps": round(basis_bps, 4),
                    "next_funding_time": next_funding_time,
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
                try:
                    await redis_client.raw.set(
                        f"sentinel:crypto:funding:{symbol}",
                        json.dumps(funding_data),
                        ex=3600,
                    )
                except Exception as re:
                    logger.debug(f"Redis funding cache write failed for {symbol}: {re}")

                # Determine if funding rate is extreme via in-memory EMA z-score (0ms overhead)
                is_extreme = False
                try:
                    if symbol not in funding_stats_cache:
                        funding_stats_cache[symbol] = {"mean": funding_rate, "var": 1e-10}

                    stats = funding_stats_cache[symbol]
                    ema_mean = stats["mean"]
                    ema_var = stats["var"]

                    std = max(abs(ema_var) ** 0.5, 1e-10)
                    z = (funding_rate - ema_mean) / std

                    # Update in-memory EMA statistics instantly
                    new_mean = FUNDING_EMA_ALPHA * funding_rate + (1 - FUNDING_EMA_ALPHA) * ema_mean
                    new_var = FUNDING_EMA_ALPHA * (funding_rate - ema_mean) ** 2 + (1 - FUNDING_EMA_ALPHA) * ema_var
                    funding_stats_cache[symbol] = {"mean": new_mean, "var": new_var}

                    is_extreme = abs(z) >= FUNDING_ZSCORE_TRIGGER
                except Exception as _exc:
                    swallowed("collector_crypto.on_message", _exc)

                # Only emit Kafka events for extreme funding rates to avoid flooding
                if is_extreme:
                    event = RawEvent(
                        source="binance_futures",
                        occurred_at=datetime.now(timezone.utc),
                        raw_payload={
                            "asset": symbol.lower(),
                            "trade_type": "CRYPTO_PERP_FUNDING",
                            "funding_rate": funding_rate,
                            "mark_price": mark_price,
                            "index_price": index_price,
                            "basis_bps": round(basis_bps, 4),
                            "next_funding_time": next_funding_time,
                        },
                    )
                    await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=symbol)
                    _collector_metrics("collector-crypto").ingested()
                    logger.info(
                        f"⚡ FUNDING RATE EXTREME | {symbol} | Rate: {funding_rate:.6f} | "
                        f"Basis: {basis_bps:.2f}bps | Mark: {mark_price:.2f} | Index: {index_price:.2f}"
                    )

        except Exception as e:
            swallowed("collector_crypto.binance_markprice_message", e, logger)

    client = ResilientWebSocketClient(
        url=url,
        name="Binance_FundingRates",
        ping_interval=20.0,
        on_connect=None,      # the stream is named in the URL: nothing to subscribe on connect
        on_message=on_message,
    )
    await client.start()

    while True:
        await asyncio.sleep(3600)


# ── 3b. OKX PERPETUAL SURFACE (REST POLLER) ───────────────────────────────────
#
# Binance answers HTTP 451 -- "unavailable for legal reasons" -- to this host, on
# both fstream (websocket) and fapi (REST). The funding stream above therefore
# never connected, and because it is the only thing that fills
# _observed_perp_symbols, the open-interest poller sat on an empty set logging
# "No perp symbols observed yet" once a minute indefinitely.
#
# The measurable consequence: across 24 hours, every one of 34,000 stored crypto
# events had funding_rate, open_interest, basis_bps, mark_price and leverage
# null. The fields were declared on CryptoData, rendered by the frontend, and
# never once populated.
#
# OKX serves the same surface from here (checked: funding-rate, mark-price,
# open-interest and index-tickers all 200, 453 SWAP instruments).

OKX_BASE = "https://www.okx.com/api/v5"
OKX_POLL_INTERVAL_SEC = int(os.getenv("OKX_POLL_INTERVAL_SEC", "300"))
OKX_TOP_N = int(os.getenv("OKX_PERP_SYMBOLS", "2"))

# Emit only when funding moves enough to mean something. OKX pays funding every
# eight hours, so polling every five minutes mostly re-reads the same number;
# without a gate this would republish an unchanged rate ~96 times per interval.
OKX_FUNDING_DELTA_TRIGGER = float(os.getenv("OKX_FUNDING_DELTA_TRIGGER", "0.00005"))


async def _okx_get(session, path: str, params: str = "") -> list:
    """One OKX v5 read. Returns [] rather than raising: a poller that dies on a
    transient 5xx takes the whole perp surface down with it."""
    url = f"{OKX_BASE}{path}{params}"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status != 200:
                logger.warning("OKX %s -> HTTP %s", path, resp.status)
                return []
            body = await resp.json()
            if str(body.get("code")) != "0":
                logger.warning("OKX %s -> code %s %s", path, body.get("code"), body.get("msg"))
                return []
            return body.get("data") or []
    except Exception as e:
        logger.warning("OKX %s failed: %s", path, e)
        return []


def _f(value, default=0.0) -> float:
    """OKX returns every number as a string, and empty string for 'not set'."""
    try:
        if value in (None, ""):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


async def poll_okx_perpetuals(producer: SentinelProducer, redis_client):
    """Funding rate, mark/index price, basis and open interest for OKX swaps."""
    last_funding: dict = {}

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                tickers = await _okx_get(session, "/market/tickers", "?instType=SWAP")
                # Rank by quote volume so the poll spends its budget on the
                # instruments anyone is actually trading.
                usdt = [t for t in tickers if str(t.get("instId", "")).endswith("-USDT-SWAP")]
                # Ranked by USD notional, not volCcy24h. volCcy24h counts base
                # units, so a token priced at $0.00000001265 reports 100 trillion
                # of them and sorts above everything: the first run of this poller
                # tracked SATS, PEPE, SHIB, BONK and FLOKI while ignoring BTC and
                # ETH. Multiplying by last price gives ETH $7.97B, BTC $5.26B,
                # SOL $0.96B -- the instruments a desk actually watches.
                usdt.sort(key=lambda t: _f(t.get("volCcy24h")) * _f(t.get("last")), reverse=True)
                top = usdt[:OKX_TOP_N]
                if not top:
                    await asyncio.sleep(OKX_POLL_INTERVAL_SEC)
                    continue

                marks = {m.get("instId"): _f(m.get("markPx"))
                         for m in await _okx_get(session, "/public/mark-price", "?instType=SWAP")}
                ois = {o.get("instId"): o
                       for o in await _okx_get(session, "/public/open-interest", "?instType=SWAP")}

                emitted = 0
                for ticker in top:
                    inst = ticker.get("instId")
                    if not inst:
                        continue

                    funding_rows = await _okx_get(session, "/public/funding-rate", f"?instId={inst}")
                    if not funding_rows:
                        continue
                    funding = funding_rows[0]
                    funding_rate = _f(funding.get("fundingRate"))

                    mark_price = marks.get(inst) or _f(ticker.get("last"))
                    index_rows = await _okx_get(
                        session, "/market/index-tickers", f"?instId={inst.replace('-SWAP', '')}"
                    )
                    index_price = _f(index_rows[0].get("idxPx")) if index_rows else 0.0

                    # Perp premium over spot. Undefined without an index price,
                    # so it is left at zero rather than divided by nothing.
                    basis_bps = (
                        ((mark_price - index_price) / index_price) * 10000.0
                        if index_price > 0 else 0.0
                    )

                    oi_row = ois.get(inst) or {}
                    open_interest = _f(oi_row.get("oi"))
                    open_interest_usd = _f(oi_row.get("oiUsd"))

                    payload = {
                        "funding_rate": funding_rate,
                        "mark_price": mark_price,
                        "index_price": index_price,
                        "basis_bps": round(basis_bps, 4),
                        "open_interest": open_interest,
                        "open_interest_usd": open_interest_usd,
                        "next_funding_time": int(_f(funding.get("fundingTime"))),
                        "max_funding_rate": _f(funding.get("maxFundingRate")),
                        "ts": datetime.now(timezone.utc).isoformat(),
                    }
                    asset = inst.replace("-USDT-SWAP", "").upper()
                    try:
                        await redis_client.raw.set(
                            f"sentinel:crypto:funding:{inst}", json.dumps(payload), ex=3600
                        )
                        # Also under the bare asset. QuantTradingEngine's
                        # _fetch_funding_context() looks up "BTC" then "BTCUSDT"
                        # -- Binance's naming -- so a key written only as
                        # "BTC-USDT-SWAP" is invisible to the one agent that
                        # reads funding at all.
                        await redis_client.raw.set(
                            f"sentinel:crypto:funding:{asset}", json.dumps(payload), ex=3600
                        )
                        if open_interest:
                            # The key the enricher and other consumers already
                            # read; it was only ever written by the Binance
                            # poller, which cannot reach its API from here.
                            await redis_client.raw.set(
                                f"sentinel:crypto:oi:{asset}", str(open_interest), ex=3600
                            )
                    except Exception as re:
                        logger.debug("Redis funding cache write failed for %s: %s", inst, re)

                    previous = last_funding.get(inst)
                    moved = previous is None or abs(funding_rate - previous) >= OKX_FUNDING_DELTA_TRIGGER
                    last_funding[inst] = funding_rate
                    if not moved:
                        continue

                    event = RawEvent(
                        source="okx_swap",
                        occurred_at=datetime.now(timezone.utc),
                        raw_payload={
                            "asset": asset.lower(),
                            "pair": inst,
                            "trade_type": "CRYPTO_PERP_FUNDING",
                            **payload,
                        },
                    )
                    await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=inst)
                    _collector_metrics("collector-crypto").ingested()
                    emitted += 1

                if emitted:
                    logger.info(
                        "⚡ OKX PERP SURFACE | %s/%s instruments moved | top=%s",
                        emitted, len(top), top[0].get("instId"),
                    )
            except Exception as e:
                swallowed("collector_crypto.okx_perp_poller", e, logger)

            await asyncio.sleep(OKX_POLL_INTERVAL_SEC)


# ── 4. BINANCE FUTURES OPEN INTEREST (REST POLLER) ────────────────────────────

async def poll_binance_open_interest(producer: SentinelProducer, redis_client):
    """
    REST poller for Binance Futures /fapi/v1/openInterest.
    Polls symbols discovered dynamically from the markPrice stream.
    Cadence is configurable via BINANCE_OI_POLL_SECONDS env var (default 300s/5min).
    """
    import aiohttp

    poll_interval = int(os.getenv("BINANCE_OI_POLL_SECONDS", "300"))
    base_url = "https://fapi.binance.com/fapi/v1/openInterest"

    # Wait for the funding stream to discover some symbols before starting
    await asyncio.sleep(30)

    session_timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=session_timeout) as session:
        while True:
            try:
                # Use dynamically observed symbols, not a hardcoded list
                symbols = list(_observed_perp_symbols)
                if not symbols:
                    logger.debug(
                    "OI Poller: no perp symbols observed yet. This is expected when "
                    "Binance is unavailable from this host (HTTP 451); OKX carries "
                    "open interest instead."
                )
                    await asyncio.sleep(60)
                    continue

                # Prioritize top symbols by fetching latest funding rate magnitude from Redis
                scored = []
                for sym in symbols:
                    try:
                        cached = await redis_client.raw.get(f"sentinel:crypto:funding:{sym}")
                        if cached:
                            fr = abs(json.loads(cached).get("funding_rate", 0))
                        else:
                            fr = 0.0
                    except Exception:
                        fr = 0.0
                    scored.append((sym, fr))
                scored.sort(key=lambda x: x[1], reverse=True)

                # Cap per-cycle to top 50 most active to respect API rate limits
                poll_batch = [s[0] for s in scored[:50]]

                count = 0
                for symbol in poll_batch:
                    try:
                        async with session.get(base_url, params={"symbol": symbol}) as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                oi_value = float(data.get("openInterest", "0"))
                                if oi_value > 0:
                                    # Cache in Redis for enricher access
                                    await redis_client.raw.set(
                                        f"sentinel:crypto:oi:{symbol}",
                                        str(oi_value),
                                        ex=600,
                                    )
                                    event = RawEvent(
                                        source="binance_futures",
                                        occurred_at=datetime.now(timezone.utc),
                                        raw_payload={
                                            "asset": symbol.lower(),
                                            "trade_type": "OPEN_INTEREST",
                                            "open_interest": oi_value,
                                            "symbol": symbol,
                                        },
                                    )
                                    await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=symbol)
                                    _collector_metrics("collector-crypto").ingested()
                                    count += 1
                            elif resp.status == 429:
                                logger.warning("OI Poller: Binance rate limited, backing off 60s.")
                                await asyncio.sleep(60)
                                break
                            else:
                                text = await resp.text()
                                logger.debug(f"OI poll {symbol} returned {resp.status}: {text[:100]}")
                    except Exception as e:
                        logger.debug(f"OI poll error for {symbol}: {e}")

                    # Small delay between requests to respect rate limits
                    await asyncio.sleep(0.2)

                if count > 0:
                    logger.info(f"📊 OI Poller: Published {count}/{len(poll_batch)} open interest snapshots.")

            except Exception as e:
                logger.error(f"OI Poller cycle error: {e}", exc_info=True)

            await asyncio.sleep(poll_interval)


# ── 5. ON-CHAIN WHALE TRACKING ────────────────────────────────────────────────

# ── 5. MULTI-CHAIN ON-CHAIN WHALE TRACKING (§1.2) ───────────────────────────

async def poll_okx_liquidations(producer: SentinelProducer, redis_client):
    """BTC and ETH liquidations from OKX, published as five-minute bursts.

    The Binance stream answers 451 from this host, so no liquidation had ever
    reached the platform and both crypto rules lost their main trigger. Fills
    are summed per asset and side into five-minute buckets; a closed bucket is
    published only when it is several times that asset-and-side's median over
    the last day (shared/utils/liquidations.py). Each fill is counted once: the
    newest timestamp seen per asset is kept in Redis.
    """
    from shared.utils import liquidations as liq

    contract_value = dict(liq.DEFAULT_CONTRACT_VALUE)
    open_buckets: dict = {}
    raw = getattr(redis_client, "raw", redis_client)
    async with aiohttp.ClientSession() as session:
        for asset in contract_value:
            try:
                rows = await _okx_get(session, "/public/instruments", f"?instType=SWAP&uly={asset}-USDT")
                for r in rows:
                    if r.get("instId") == f"{asset}-USDT-SWAP" and _f(r.get("ctVal")) > 0:
                        contract_value[asset] = _f(r.get("ctVal"))
            except Exception as e:
                swallowed("collector_crypto.okx_liquidations.instruments", e, logger, variant=asset)
        while True:
            now_bucket = int(time.time() // liq.BUCKET_SEC)
            for asset, ct_val in contract_value.items():
                last_key = f"sentinel:crypto:okx_liq:last_ts:{asset}"
                try:
                    last_raw = await raw.get(last_key)
                    last_ts = int(last_raw) if last_raw else int(time.time() * 1000) - 60_000
                    rows = await _okx_get(
                        session, "/public/liquidation-orders",
                        f"?instType=SWAP&uly={asset}-USDT&state=filled&limit=100",
                    )
                    details = [d for row in rows for d in (row.get("details") or [])]
                    fresh = liq.aggregate(details, ct_val, last_ts)
                    for (bucket, side), agg in fresh.items():
                        slot = open_buckets.setdefault((asset, bucket, side),
                                                       {"notional": 0.0, "coins": 0.0, "px_weight": 0.0, "fills": 0})
                        for k in ("notional", "coins", "px_weight", "fills"):
                            slot[k] += agg[k]
                        last_ts = max(last_ts, int(agg["last_ts"]))
                    await raw.set(last_key, str(last_ts), ex=86400)
                except Exception as e:
                    swallowed("collector_crypto.okx_liquidations.poll", e, logger, variant=asset)
                    continue
                # Close every bucket for this asset that has ended, quiet ones included:
                # a quiet bucket is part of the baseline a burst is measured against.
                for side in ("LONG", "SHORT"):
                    hist_key = f"sentinel:crypto:liq_hist:{asset}:{side}"
                    closed = sorted(b for (a, b, s) in open_buckets if a == asset and s == side and b < now_bucket)
                    marker_key = f"sentinel:crypto:okx_liq:closed:{asset}:{side}"
                    try:
                        prev = await raw.get(marker_key)
                        prev_bucket = int(prev) if prev else now_bucket - 1
                        prev_bucket = max(prev_bucket, now_bucket - liq.HISTORY_BUCKETS)
                        for b in range(prev_bucket + 1, now_bucket):
                            slot = open_buckets.pop((asset, b, side), None) if b in closed else None
                            total = slot["notional"] if slot else 0.0
                            history = [float(x) for x in (await raw.lrange(hist_key, 0, liq.HISTORY_BUCKETS - 1) or [])]
                            multiple = liq.burst_multiple(total, history)
                            await raw.lpush(hist_key, str(round(total, 2)))
                            await raw.ltrim(hist_key, 0, liq.HISTORY_BUCKETS - 1)
                            await raw.expire(hist_key, 3 * 86400)
                            if multiple is None or not slot:
                                continue
                            event = RawEvent(
                                source="okx_swap",
                                occurred_at=datetime.fromtimestamp((b + 1) * liq.BUCKET_SEC, tz=timezone.utc),
                                raw_payload={
                                    "asset": asset, "trade_type": "LIQUIDATION", "side": side,
                                    "price": round(slot["px_weight"] / slot["notional"], 2) if slot["notional"] else 0.0,
                                    "size_tokens": round(slot["coins"], 6),
                                    "notional_usd": round(total, 2),
                                    "fills": int(slot["fills"]),
                                    "window_minutes": liq.BUCKET_SEC // 60,
                                    "baseline_multiple": multiple,
                                    "venue": "okx",
                                },
                            )
                            await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=asset)
                            _collector_metrics("collector-crypto").ingested()
                            logger.info("Liquidation burst: %s %s $%.0f in 5m, %.1fx baseline", asset, side, total, multiple)
                        await raw.set(marker_key, str(now_bucket - 1), ex=3 * 86400)
                        for b in closed:
                            open_buckets.pop((asset, b, side), None)
                    except Exception as e:
                        swallowed("collector_crypto.okx_liquidations.close", e, logger, variant=f"{asset}:{side}")
            await asyncio.sleep(60)


async def _publish_flow(producer: SentinelProducer, chain_name: str, found: Dict, usd: float, tx: str = "",
                        at: Optional[datetime] = None) -> None:
    event = RawEvent(source=f"{chain_name}_rpc", occurred_at=at or datetime.now(timezone.utc), raw_payload={
        "asset": "BTC", "chain": chain_name, "trade_type": "WHALE_TRANSFER", "amount": found["coins"], "notional_usd": round(usd, 2),
        "sender_wallet": found["sender"], "receiver_wallet": found["receiver"],
        "is_suspect_wallet": found["flow"] in (wallet_flows.SANCTIONED, wallet_flows.WATCHED),
        "flow": found["flow"], "flow_party": found["party"], "tx": tx,
    })
    await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key="BTC")
    _collector_metrics("collector-crypto").ingested()
    logger.info("On-chain: %s", wallet_flows.headline(found["flow"], found["party"], usd))


def _flows_in_block(
    body: bytes,
    price: float,
    sanctioned: Optional[frozenset] = None,
    watched: Optional[frozenset] = None,
    exchanges: Optional[Dict[str, str]] = None,
) -> List[Tuple[Dict, float, str]]:
    """The transactions of one block worth an event: (flow, dollars, transaction hash). Run off the event loop."""
    s_set = _sanctioned if sanctioned is None else sanctioned
    w_set = _watched if watched is None else watched
    ex_map = dict(_exchanges) if exchanges is None else exchanges
    kept, large = [], []
    for tx in json.loads(body).get("tx") or []:
        moved = wallet_flows.transfer_of(tx)
        if len(ex_map) < MAX_LEARNED:
            learned = wallet_flows.co_spenders(tx, moved["senders"], ex_map)
            if learned:
                ex_map.update(learned)
        found = wallet_flows.classify(moved["senders"], moved["outputs"], price, s_set, w_set, WATCHED_WALLET_MIN_USD,
                                      ex_map)
        if found:
            item = (found, found["coins"] * price, str(tx.get("hash") or ""))
            (large if found["flow"] == wallet_flows.LARGE else kept).append(item)
    return kept + sorted(large, key=lambda item: -item[1])[:LARGE_PER_BLOCK]


def _block_header(body: bytes) -> Tuple[str, datetime]:
    """The hash of the block before this one, and this block's own time (never later than now)."""
    block = json.loads(body)
    now = datetime.now(timezone.utc)
    return str(block.get("prev_block") or ""), min(now, datetime.fromtimestamp(int(block.get("time") or now.timestamp()), tz=timezone.utc))


async def watch_bitcoin_blocks(producer: SentinelProducer, redis_client):
    """Each new Bitcoin block from blockchain.info, about one every ten minutes."""
    global _watched, _exchanges
    last = ""
    async with aiohttp.ClientSession() as session:
        try:
            stored = await redis_client.raw.hgetall(EXCHANGES_KEY)
            merged_ex = dict(_exchanges)
            merged_ex.update({(k.decode() if isinstance(k, bytes) else str(k)): (v.decode() if isinstance(v, bytes) else str(v))
                              for k, v in (stored or {}).items()})
            _exchanges = merged_ex
        except Exception as e:
            swallowed("collector_crypto.learned_wallets.load", e, logger)
        while True:
            try:
                members = await redis_client.raw.smembers("sentinel:watched:wallets")
                _watched = frozenset(m.decode() if isinstance(m, bytes) else str(m) for m in members or ())
                async with session.get("https://blockchain.info/latestblock", timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    resp.raise_for_status()
                    newest = str((await resp.json(content_type=None)).get("hash") or "")
                price = _last_price.get("BTC")
                block, first = newest, last
                # Two blocks can arrive inside one poll: walk back to the last one read. After a start only the newest is read.
                for step in range(MAX_BLOCKS_BACK):
                    if not block or block == first or not price:
                        break
                    async with session.get(f"https://blockchain.info/rawblock/{block}", timeout=aiohttp.ClientTimeout(total=120)) as resp:
                        resp.raise_for_status()
                        body = await resp.read()
                    ex_snapshot = dict(_exchanges)
                    known_keys = set(ex_snapshot.keys())
                    flows = await asyncio.to_thread(_flows_in_block, body, price, _sanctioned, _watched, ex_snapshot)
                    new_entries = {k: v for k, v in ex_snapshot.items() if k not in known_keys}
                    if new_entries:
                        updated_ex = dict(_exchanges)
                        updated_ex.update(new_entries)
                        _exchanges = updated_ex
                        await redis_client.raw.hset(EXCHANGES_KEY, mapping=new_entries)
                    previous, mined_at = await asyncio.to_thread(_block_header, body)
                    for found, usd, tx in flows:
                        await _publish_flow(producer, "bitcoin", found, usd, tx, at=mined_at if step else None)
                    last = newest
                    logger.info("Bitcoin block %s: %d flows kept", block[-12:], len(flows))
                    block = previous if first else ""
            except Exception as e:
                swallowed("collector_crypto.bitcoin_block", e, logger)
            await asyncio.sleep(BLOCK_POLL_SEC)


async def sync_sanctioned_wallets():
    """Treasury's listed Bitcoin addresses, refreshed daily."""
    global _sanctioned
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                texts = []
                for url in SDN_URLS:
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=90)) as resp:
                        resp.raise_for_status()
                        texts.append(await resp.text(errors="replace"))
                found = await asyncio.to_thread(wallet_flows.sanctioned_addresses, *texts)
                if found:
                    _sanctioned = frozenset(found)
                logger.info("Sanctioned wallets: %d Bitcoin addresses", len(_sanctioned))
            except Exception as e:
                swallowed("collector_crypto.sanctioned_wallets", e, logger)
            await asyncio.sleep(86400 if _sanctioned else 600)


FLOW_LINE_KEY = "sentinel:btc:exchange_flow_line"
FLOW_SENT_KEY = "sentinel:btc:exchange_flow_sent"
FLOW_POLL_SEC = 6 * 3600


async def watch_exchange_flows(producer: SentinelProducer, redis_client):
    """Bitcoin into and out of all exchanges, once a day from Coin Metrics: a line for the models, a headline when unusual."""
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                start = (datetime.now(timezone.utc) - timedelta(days=exchange_flows.HISTORY_DAYS + 5)).date().isoformat()
                async with session.get(exchange_flows.URL, params=exchange_flows.params(start),
                                       timeout=aiohttp.ClientTimeout(total=60)) as resp:
                    resp.raise_for_status()
                    days = exchange_flows.parse(await resp.json())
                if days:
                    await redis_client.raw.set(FLOW_LINE_KEY, exchange_flows.line(days), ex=2 * 86400)
                    found = exchange_flows.headline(days)
                    sent_key = f"{FLOW_SENT_KEY}:{days[-1].day}"
                    if found and await redis_client.raw.set(sent_key, "1", nx=True, ex=7 * 86400):
                        payload = {**found, "category": "crypto", "source_type": "measurement"}
                        event = RawEvent(source=exchange_flows.SOURCE, occurred_at=datetime.now(timezone.utc), raw_payload=payload)
                        try:
                            await producer.send(Topics.RAW_NEWS, event.model_dump(), key="BTC")
                        except Exception:
                            try:
                                await redis_client.raw.delete(sent_key)
                            except Exception as del_exc:
                                swallowed("collector_crypto.exchange_flows.rollback", del_exc, logger)
                            raise
                        logger.info("%s", found["title"])
                    logger.info("%s", exchange_flows.line(days))
            except Exception as e:
                swallowed("collector_crypto.exchange_flows", e, logger)
            await asyncio.sleep(FLOW_POLL_SEC)


async def watch_stablecoin_pegs(producer, redis_client):
    """USDT and USDC against the dollar every minute (shared/utils/stablecoins.py, C6), one event per coin per hour at 0.5% off.

    16 Dec 2026: the stress test's stablecoin case (USDC at $0.88 in March 2023) had no price to read. Two free public tickers,
    on two venues, so one venue's outage does not blind both. Off with STABLECOIN_PEGS=0."""
    if os.getenv("STABLECOIN_PEGS", "1") != "1":
        return
    import uuid
    from shared.models.events import Entity, EntityType, EventType, NormalizedEvent
    raw = getattr(redis_client, "raw", redis_client)
    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": "Sentinel-Intelligence-Platform/1.0"}) as session:
        while True:
            for coin, (venue, url) in stablecoins.TICKERS.items():
                try:
                    async with session.get(url) as resp:
                        if resp.status != 200:
                            raise RuntimeError(f"{venue} HTTP {resp.status}")
                        body = await resp.json(content_type=None)
                    price = stablecoins.price_from(venue, body)
                    if price is None:
                        dropped("collector_crypto.stablecoin_unreadable", f"no price in {venue}'s answer", logger, detail=coin)
                        continue
                    found = stablecoins.depeg(coin, price)
                    if found is None:
                        continue
                    now = datetime.now(timezone.utc)
                    key = stablecoins.SENT_KEY.format(coin=coin, hour=now.strftime("%Y%m%d%H"))
                    if await raw.exists(key):
                        continue
                    event = NormalizedEvent(
                        event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, key)), type=EventType.MARKET_ANOMALY, occurred_at=now,
                        source=stablecoins.SOURCE, source_reliability=0.9,
                        primary_entity=Entity(id=coin, type=EntityType.INSTRUMENT, name=coin),
                        headline=found["headline"], tags=found["tags"], anomaly_score=found["score"],
                    )
                    message = RawEvent(event_id=event.event_id, source=stablecoins.SOURCE, type=event.type.value,
                                       occurred_at=now, raw_payload={"normalized_event": event.model_dump(mode="json"),
                                                                     "time_basis": source_time.OBSERVED})
                    await producer.send(Topics.RAW_TRADFI, message.model_dump(mode="json"), key=coin)
                    await raw.set(key, "1", ex=stablecoins.SENT_TTL_SEC)
                    logger.warning("Stablecoin off its peg: %s", found["headline"])
                except Exception as exc:
                    swallowed("collector_crypto.stablecoin_peg", exc, logger, detail=coin)
            await asyncio.sleep(stablecoins.POLL_SEC)


async def refresh_market_context(redis_client):
    """How BTC and ETH have traded beside SPY and QQQ, hourly, for the briefs and the big-move events."""
    headers = {"APCA-API-KEY-ID": os.getenv("ALPACA_API_KEY", ""), "APCA-API-SECRET-KEY": os.getenv("ALPACA_SECRET_KEY", "")}
    stocks = "https://data.alpaca.markets/v2/stocks/bars?symbols=SPY,QQQ&timeframe=1Day&feed=iex&limit=1000&start="
    coins = "https://data.alpaca.markets/v1beta3/crypto/us/bars?symbols=BTC/USD,ETH/USD&timeframe=1Day&limit=1000&start="
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                start = (datetime.now(timezone.utc) - timedelta(days=75)).date().isoformat()
                bars = {}
                for url in (stocks + start, coins + start):
                    async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                        resp.raise_for_status()
                        bars.update((await resp.json()).get("bars") or {})
                line = crypto_topics.context_line(crypto_topics.daily_closes(bars))
                flows = await redis_client.raw.get(FLOW_LINE_KEY)
                if flows:
                    line = f"{line} {flows.decode() if isinstance(flows, bytes) else flows}".strip()
                if line:
                    await redis_client.raw.set(crypto_topics.CONTEXT_KEY, line, ex=3 * 3600)
            except Exception as e:
                swallowed("collector_crypto.market_context", e, logger)
            await asyncio.sleep(3600)


async def stream_cross_exchange_divergence(producer: SentinelProducer, redis_client):
    """
    Monitors cross-exchange perpetual funding rate and mark price divergences
    between Binance, Bybit, and Kraken/Coinbase.
    """
    import aiohttp
    ASSETS = ["BTC", "ETH"]
    venue_refused = False
    logger.info("⚡ Cross-Exchange Funding & Basis Divergence Engine Online.")

    while True:
        try:
            async with aiohttp.ClientSession() as session:
                # 1. Fetch Binance Funding Rates
                venue_refused = False
                binance_rates = {}
                try:
                    async with session.get("https://fapi.binance.com/fapi/v1/premiumIndex", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        venue_refused |= resp.status in GEO_REFUSAL_STATUS
                        if resp.status == 200:
                            data = await resp.json()
                            for item in data:
                                sym = item.get("symbol", "")
                                for a in ASSETS:
                                    if sym == f"{a}USDT":
                                        binance_rates[a] = {
                                            "funding_rate": float(item.get("lastFundingRate", 0)),
                                            "mark_price": float(item.get("markPrice", 0)),
                                        }
                except Exception as be:
                    logger.debug(f"Binance rate fetch warning: {be}")

                # 2. Fetch Bybit Linear Tickers
                bybit_rates = {}
                try:
                    async with session.get("https://api.bybit.com/v5/market/tickers?category=linear", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        venue_refused |= resp.status in GEO_REFUSAL_STATUS
                        if resp.status == 200:
                            b_data = await resp.json()
                            for item in b_data.get("result", {}).get("list", []):
                                sym = item.get("symbol", "")
                                for a in ASSETS:
                                    if sym == f"{a}USDT":
                                        bybit_rates[a] = {
                                            "funding_rate": float(item.get("fundingRate", 0)),
                                            "mark_price": float(item.get("markPrice", 0)),
                                        }
                except Exception as ye:
                    logger.debug(f"Bybit rate fetch warning: {ye}")

                # 3. Compare divergences
                for asset in ASSETS:
                    b_info = binance_rates.get(asset)
                    by_info = bybit_rates.get(asset)
                    if b_info and by_info:
                        f_binance = b_info["funding_rate"]
                        f_bybit = by_info["funding_rate"]
                        funding_diff_bps = abs(f_binance - f_bybit) * 10000.0

                        p_binance = b_info["mark_price"]
                        p_bybit = by_info["mark_price"]
                        price_spread_pct = abs(p_binance - p_bybit) / p_binance * 100.0 if p_binance > 0 else 0.0

                        # Flag significant divergence (> 3.0 bps funding spread or > 0.35% price basis)
                        if funding_diff_bps >= 3.0 or price_spread_pct >= 0.35:
                            event = RawEvent(
                                source="crypto_divergence",
                                occurred_at=datetime.now(timezone.utc),
                                raw_payload={
                                    "asset": asset,
                                    "trade_type": "CROSS_EXCHANGE_FUNDING_DIVERGENCE",
                                    "binance_funding_rate": f_binance,
                                    "bybit_funding_rate": f_bybit,
                                    "funding_spread_bps": round(funding_diff_bps, 2),
                                    "price_spread_pct": round(price_spread_pct, 4),
                                    "binance_price": p_binance,
                                    "bybit_price": p_bybit,
                                    "divergence_score": min(1.0, 0.40 + (funding_diff_bps / 20.0)),
                                }
                            )
                            await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=asset)
                            _collector_metrics("collector-crypto").ingested()
                            logger.info(
                                f"⚡ Cross-Venue Divergence Detected | {asset} | "
                                f"Funding Spread: {funding_diff_bps:.1f} bps (Binance {f_binance*100:.4f}% vs Bybit {f_bybit*100:.4f}%)"
                            )

        except Exception as e:
            logger.debug(f"Cross exchange divergence loop notice: {e}")

        # Both venues refuse this host's location, so this engine has never had
        # a pair to compare. Ask again a few times a day rather than every minute.
        if venue_refused:
            dropped("collector_crypto.divergence", "venue_geo_blocked", logger)
            _collector_metrics("collector-crypto").upstream_error("divergence_venues")
        await asyncio.sleep(VENUE_REFUSED_RETRY_SEC if venue_refused else 60)


KRAKEN_TICKERS_URL = "https://futures.kraken.com/derivatives/api/v3/tickers"


async def read_open_venues(session: aiohttp.ClientSession) -> dict:
    """{asset: (OKX's quote, Kraken's quote)} for the assets both answered for."""
    async with session.get(KRAKEN_TICKERS_URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
        if resp.status != 200:
            _collector_metrics("collector-crypto").upstream_error("kraken_futures")
            logger.warning("Kraken futures tickers returned HTTP %s", resp.status)
            return {}
        kraken = venue_funding.kraken_quotes(await resp.json())
    out = {}
    for asset, inst in venue_funding.OKX_CONTRACTS.items():
        funding = await _okx_get(session, "/public/funding-rate", f"?instId={inst}")
        mark = await _okx_get(session, "/public/mark-price", f"?instType=SWAP&instId={inst}")
        okx = venue_funding.okx_quote(funding[0], mark[0]) if funding and mark else None
        if okx is None or asset not in kraken:
            dropped("collector_crypto.open_venues", "one of the two venues gave no usable rate", logger, detail=asset)
            _collector_metrics("collector-crypto").rejected("open_venue_missing")
            continue
        out[asset] = (okx, kraken[asset])
    return out


async def watch_open_venue_divergence(producer: SentinelProducer) -> None:
    """OKX against Kraken every five minutes; runs only with CRYPTO_DIVERGENCE_OPEN_VENUES=1."""
    said: dict = {}
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                for asset, (okx, kraken) in (await read_open_venues(session)).items():
                    found = venue_funding.divergence(asset, okx, kraken)
                    if found is None:
                        said.pop(asset, None)
                    elif venue_funding.worth_saying(found["funding_spread_bps"], time.time(), said.get(asset)):
                        event = RawEvent(source="crypto_divergence", occurred_at=datetime.now(timezone.utc),
                                         raw_payload={**found, "time_basis": source_time.OBSERVED})
                        await producer.send(Topics.RAW_CRYPTO, event.model_dump(), key=asset)
                        said[asset] = (found["funding_spread_bps"], time.time())
                        _collector_metrics("collector-crypto").ingested()
            except Exception as e:
                swallowed("collector_crypto.open_venues", e, logger)
            await asyncio.sleep(OKX_POLL_INTERVAL_SEC)


# ── ORCHESTRATION ─────────────────────────────────────────────────────────────

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL CRYPTO COLLECTOR ONLINE (HYBRID EDITION)")
    logger.info("=" * 60)
    
    producer = SentinelProducer(service_name="collector-crypto")
    await producer.start()
    redis_client = await get_redis()
    
    # §1.1 Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-crypto")
    await metrics.start(redis_client)
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "collector-crypto"))

    if not BINANCE_STREAMS_ENABLED:
        logger.info("Binance futures/OI streams disabled by default (BINANCE_STREAMS_ENABLED=0); using OKX feeds.")
    try:
        # Run all WebSocket streams, multi-chain whale trackers, and divergence engines concurrently
        await asyncio.gather(
            stream_coinbase_market_data(producer),
            *([
                stream_binance_liquidations(producer),
                stream_binance_funding_rates(producer, redis_client),
                poll_binance_open_interest(producer, redis_client),
            ] if BINANCE_STREAMS_ENABLED else []),
            # The Binance endpoints above answer 451 from this host; OKX carries the same
            # surface and is what actually populates funding/OI/basis.
            poll_okx_perpetuals(producer, redis_client),
            poll_okx_liquidations(producer, redis_client),
            *([sync_sanctioned_wallets(), watch_bitcoin_blocks(producer, redis_client)] if ONCHAIN_WHALES_ENABLED else []),
            watch_exchange_flows(producer, redis_client),
            refresh_market_context(redis_client),
            stream_cross_exchange_divergence(producer, redis_client),
            *([watch_open_venue_divergence(producer)] if collection_switches.on(collection_switches.DIVERGENCE_OPEN_VENUES) else []),
            watch_stablecoin_pegs(producer, redis_client),
        )
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        hb_task.cancel()
        await producer.close()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())