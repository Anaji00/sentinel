"""
services/collector-tradfi/main.py

ENTERPRISE TRADFI COLLECTOR (ENTERPRISE MULTI-SESSION EDITION)
=============================================================
Sources: 
 1. Finnhub (Equities WS - Regular Hours 09:30-16:00 ET)
 2. Alpaca (Stock Snapshots REST - Extended Hours Pre-Market 04:00-09:30 ET & After-Hours 16:00-20:00 ET)
 3. SEC EDGAR (Form 4 Insider Trading Atom RSS)
 4. Alpaca (Options Flow & Large Prints from Snapshots)
 5. Finnhub (Earnings Calendar REST & Watchlist Auto-Injection)

Dynamic: Watchlists are driven entirely by Redis (`sentinel:watched:equities`)
Telemetry: Structured 60s heartbeats across all sessions matching Sentinel telemetry standards.
"""

import asyncio
import aiohttp
import json
import logging
import math
from shared.utils.collector_metrics import parser_skip
from shared.utils.agent_conclusions import (
    TRADFI_BACKFILL_REPORT_KEY,
)
import os
import re
import sys
import feedparser
import time
import websockets
from datetime import date, datetime, timezone, timedelta
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo
from pathlib import Path
from typing import Dict, Optional
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.candles import candle_cache_key
from shared.utils.options_positioning import (
    POSITIONING_TTL_SEC, iv_measures, positioning_key,
    summarize as summarize_positioning,
)
from shared.utils import api_pace, block_prints
from shared.utils import options_flow as ofl
from shared.utils import stock_trades, switches
from shared.utils.quote_cache import QUOTE_CACHE_TTL_SEC, parse_quote, quote_key
from shared.kafka import SentinelProducer, Topics
from shared.utils.source_freshness import mark_source_filtered
from shared.utils.market_session import (
    Session, current_session, eastern_now, poll_interval,
)
from shared.models import RawEvent
from shared.db import get_redis
from shared.models.events import entity_cache_key
from shared.utils.equities import is_valid_primary_equity, parse_occ_option_symbol
from shared.utils.logging import setup_sentinel_logging
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.tasks import safe_create_task
from shared.utils.form4 import (
    parse_form4,
    document_url as form4_document_url,
    index_json_url as form4_index_json_url,
    primary_document_name as form4_primary_document_name,
    accession_of as form4_accession_of,
)
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.source_coverage import record_share
from shared.utils import filing_time
from shared.utils.publish_once import PublishLedger
from shared.utils.sec_rate import sec_slot
from shared.utils.watchlists import WATCHED_EQUITIES_KEY, WATCHLIST_MAX, WATCHLIST_TRIM_STOP
from shared.utils.liveness import declare as _declare, fired as _fired

# What counts as a block, per instrument rather than per market.
#
# `notional >= 50_000` was applied to every ticker regardless of liquidity.
# Measured over three hours of live market data: 8,174 block trades, median
# notional $71,764, and 7,371 of them (90%) between $50K and $200K -- below the
# conventional $200K threshold everywhere, and in a mega-cap far below anything
# a desk would call a block. A $0.10M AMZN print is 0.002% of that name's daily
# volume and was emitted as "SELL BLOCK" at logger.warning.
#
# A block is a trade that is large *for this instrument*, so the floor scales
# with what the instrument usually trades. The rolling notional the collector
# already maintains is the measurement; the absolute floor below it is the
# cold-start answer for a ticker with no history yet.
BLOCK_FLOOR_USD = float(os.getenv("BLOCK_FLOOR_USD", "200000"))
BLOCK_MULTIPLE_OF_TYPICAL = float(os.getenv("BLOCK_MULTIPLE_OF_TYPICAL", "8.0"))
_TYPICAL_NOTIONAL: dict = {}
_TYPICAL_ALPHA = 0.02  # slow EWMA: a block must not raise the bar it is judged against

# Where that average is kept between restarts.
#
# It was a module-level dict and nothing else. The collector restarts often --
# deploys, crashes, a host suspending -- and on the first trade after one,
# `prev = notional` seeds the baseline to whatever that trade happened to be,
# so a large first print sets the bar to eight times itself and silences the
# ticker. With alpha at 0.02 convergence needs on the order of a hundred
# observations, and the filtered feed now delivers about sixty block events a
# day across fifty symbols: roughly one per ticker per day, discarded before it
# converges. Every restart returned every ticker to the flat $200,000 floor the
# comment above explains is wrong for a mega-cap.
#
# The same collector already persists subscriptions, last prices and bar
# aggregates. This number, which decides what is emitted at all, was the one
# held only in memory.
_TYPICAL_NOTIONAL_KEY = "sentinel:tradfi:typical_notional"
_TYPICAL_NOTIONAL_TTL_SEC = 30 * 86400
_typical_dirty: set = set()


async def load_typical_notional(redis_client) -> int:
    """Restores the per-instrument baseline from Redis at startup."""
    if not redis_client:
        return 0
    try:
        raw = getattr(redis_client, "raw", redis_client)
        stored = await raw.hgetall(_TYPICAL_NOTIONAL_KEY)
        for k, v in (stored or {}).items():
            key = k.decode() if isinstance(k, bytes) else str(k)
            try:
                _TYPICAL_NOTIONAL[key] = float(v.decode() if isinstance(v, bytes) else v)
            except (TypeError, ValueError):
                parser_skip("collector-tradfi", "load_typical_notional")
                continue
        if _TYPICAL_NOTIONAL:
            logger.info(
                "Restored typical-notional baselines for %s instrument(s); "
                "block materiality is judged against measured history rather "
                "than the cold-start floor.",
                len(_TYPICAL_NOTIONAL),
            )
        return len(_TYPICAL_NOTIONAL)
    except Exception as e:
        logger.warning("Could not restore typical-notional baselines: %s", e)
        return 0


async def persist_typical_notional(redis_client) -> None:
    """Writes back the baselines that have moved since the last flush."""
    if not redis_client or not _typical_dirty:
        return
    try:
        raw = getattr(redis_client, "raw", redis_client)
        payload = {t: str(_TYPICAL_NOTIONAL[t]) for t in list(_typical_dirty) if t in _TYPICAL_NOTIONAL}
        _typical_dirty.clear()
        if payload:
            await raw.hset(_TYPICAL_NOTIONAL_KEY, mapping=payload)
            await raw.expire(_TYPICAL_NOTIONAL_KEY, _TYPICAL_NOTIONAL_TTL_SEC)
    except Exception as e:
        # Counted: losing these means every instrument reverts to the flat
        # cold-start floor on the next restart, which is the defect this
        # persistence was added for.
        swallowed("collector.tradfi.persist_typical_notional", e, logger)


# An option print older than this is not news: the poller sees each contract's
# last trade, and before this check yesterday's fills went out at the open.
#
# The indicative options feed is itself delayed 15 minutes -- measured: across
# 5,000 contracts the youngest latestTrade was 899s old. A 15-minute limit
# therefore rejected every fill, and options_flow went from 324 events to none.
# The feed's delay plus two five-minute poll cycles.
OPTION_FEED_DELAY_SEC = 15 * 60
OPTION_TRADE_MAX_AGE_SEC = OPTION_FEED_DELAY_SEC + 10 * 60


def _option_trade_time(latest_trade: dict) -> Optional[datetime]:
    """The fill's own timestamp from an Alpaca latestTrade, or None."""
    raw = latest_trade.get("t") or latest_trade.get("timestamp")
    if not raw:
        return None
    try:
        text = str(raw).replace("Z", "+00:00")
        # Alpaca sends nanoseconds; fromisoformat takes at most microseconds.
        if "." in text:
            head, rest = text.split(".", 1)
            frac = "".join(ch for ch in rest if ch.isdigit())
            tz = rest[len(frac):]
            text = f"{head}.{frac[:6]}{tz}"
        ts = datetime.fromisoformat(text)
    except ValueError:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


_LAST_TICK: Dict[str, str] = {}


def classify_tick(ticker: str, price: float, last_prices: Dict[str, float]) -> str:
    """Tick test with the zero-tick rule (Lee & Ready 1991): a trade at the
    last price takes the direction of the last price change. Measured 8 Oct
    2026: 53% of blocks were left neutral without it, so most of the market's
    block flow had no side."""
    prev = last_prices.get(ticker)
    last_prices[ticker] = price
    if prev is None:
        return "ZeroTick"
    if price > prev:
        _LAST_TICK[ticker] = "UpTick"
    elif price < prev:
        _LAST_TICK[ticker] = "DownTick"
    return _LAST_TICK.get(ticker, "ZeroTick")


def _is_block_trade(ticker: str, notional: float) -> bool:
    """Is this trade large for this instrument?

    The running average is updated *after* the comparison, so a large print is
    measured against the market before it rather than against a baseline it has
    already moved -- the mistake that made a first-ever earnings surprise look
    unremarkable, recorded elsewhere in this audit.
    """
    typical = _TYPICAL_NOTIONAL.get(ticker)

    if typical is None or typical <= 0:
        is_block = notional >= BLOCK_FLOOR_USD
    else:
        is_block = notional >= max(BLOCK_FLOOR_USD, typical * BLOCK_MULTIPLE_OF_TYPICAL)

    prev = typical if typical is not None else notional
    _TYPICAL_NOTIONAL[ticker] = prev + _TYPICAL_ALPHA * (notional - prev)
    _typical_dirty.add(ticker)
    return is_block



logger = setup_sentinel_logging("collector.tradfi", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")
# One definition. This file had it, on this line, and then typed the key
# out four more times below it.
REDIS_EQUITIES_KEY = WATCHED_EQUITIES_KEY

# Finnhub allows 50 concurrent symbol subscriptions, and that budget was spent
# entirely on recency: zrevrange takes the 50 most recently *added* watchlist
# entries, and the watchlist is scored by time.time() as the radar and quant
# agents encounter anomalies. The result on a live pre-market session was a
# subscription set of AAL, ACGL, ACM, BIIB, BRKR, CAG, CLH, DTM, EIX, EME ...
# -- mid-caps that print minutes apart before the open -- with no NVDA, AAPL,
# MSFT, TSLA, AMZN or META anywhere in it. The trade counter sat unchanged at
# 7,787 across 217 consecutive heartbeats while the collector reported
# "Streaming 50/50 symbols", because that figure counts subscriptions, not data.
#
# A desk always watches the same handful of anchors and rotates the rest onto
# whatever is moving today. These slots are reserved for the names that carry
# the market; the remainder still go to the newest discoveries.
CORE_EQUITY_SYMBOLS = [
    t.strip().upper()
    for t in os.getenv(
        "CORE_EQUITY_SYMBOLS",
        "NVDA,AAPL,MSFT,AMZN,META,GOOGL,TSLA,AVGO,JPM,XOM,SPY,QQQ",
    ).split(",")
    if t.strip()
]

# The cross-asset anchors, reserved the same way the equity core is.
#
# Without these the discovery engine cannot find an inverse relationship, and
# the reason is arithmetic rather than statistical. It computes signed Pearson
# and bidirectional Granger correctly -- and over the streamed universe it had
# produced five surviving edges, coefficients 0.657 to 0.991, every one
# positive. That universe was ten crypto pairs plus a rotating set of mid-caps:
# BTCUSDT, EXK, GAP, WU, CI, OKE, F, RGEN, ETSY, ELF. Everything in it is beta
# to the same factor, so "yields up, stocks down" is not a relationship the data
# was capable of expressing.
#
# MACRO_SYMBOLS has carried sixty of these since it was written, and
# macro_intelligence_engine names TNX, CL=F, GC=F and TLT explicitly. None were
# ever streamed: the fifty subscription slots went to the equity core plus
# whatever the radar touched most recently, and the radar touches crypto because
# crypto is 51.7% of the event stream. The attention loop fed itself.
#
# A relationship needs both legs present at the same time. These are the legs.
# Three of these legs are quoted by nothing.
#
# TNX, VIX and DXY return 200 with an empty body from the equity endpoint --
# noted a few lines below as "they cost nothing and are left in" -- and the
# consequence is that they have never produced a single bar. Measured
# 2026-09-21: of the correlation engine's 27 watchlist tickers, TNX, DXY,
# EURUSD, BTC-USD and ETH-USD have no rows in `tradfi_bars` under any spelling.
# So equities-against-rates, against-volatility and against-the-dollar cannot
# be tested at all, on a platform whose stated purpose is cross-asset
# correlation.
#
# UUP, VIXY and IEF are exchange-traded, liquid, priced by the same endpoint
# that already prices TLT and HYG, and track the same three things. They are
# added rather than swapped in: the index symbols cost nothing, and
# macro_intelligence_engine names TNX explicitly, so removing it would break a
# reference to fix a feed.
CORE_MACRO_SYMBOLS = [
    t.strip().upper()
    for t in os.getenv(
        "CORE_MACRO_SYMBOLS",
        # Declared order is spend order -- `CORE_MACRO_SYMBOLS[:macro_budget]`
        # takes the first ten and the eleventh is never subscribed. With the
        # dead index symbols listed early, they consumed three of the ten slots
        # and IEF fell off the end, so the list would have been reordered by
        # nothing and the fix would have shipped without taking effect.
        # Priceable legs first, the three empty ones last.
        "TLT,HYG,UUP,VIXY,IEF,CL=F,GC=F,ZB=F,TNX,VIX,DXY",
    ).split(",")
    if t.strip()
]

# Never let the core crowd out discovery entirely: at most this share of the
# budget is reserved, so the radar always keeps room to surface something new.
# The share now covers both cores together -- adding macro must cost the
# discoveries nothing it did not already cost them.
MAX_CORE_SHARE = float(os.getenv("CORE_EQUITY_MAX_SHARE", "0.5"))

# How the reserved half is split between the two cores. Equities carry more of
# the event volume; macro carries the relationships that volume cannot express.
MACRO_CORE_SHARE = float(os.getenv("CORE_MACRO_SHARE", "0.4"))

# What Alpaca's equity endpoints will parse.
#
# CORE_MACRO_SYMBOLS deliberately carries instruments that are not equities --
# CL=F, GC=F and ZB=F are Yahoo futures tickers, added so the discovery engine
# has both legs of a macro relationship to correlate. The websocket universe
# and the Alpaca snapshot universe are the same list, and Alpaca rejects the
# entire request when any one symbol in it is unparseable: one futures ticker
# returned `400 invalid symbol: CL=F` and took the other forty-nine symbols'
# extended-hours snapshots with it, once a minute, for the whole pre-market
# session.
#
# Verified against the live endpoint rather than assumed: TLT, HYG, SPY, QQQ
# and AAPL all return 200; TNX, VIX and DXY return 200 with an empty body, so
# they cost nothing and are left in; only the `=F` futures 400. The rule is
# therefore symbology, not membership of the macro list -- excluding the list
# would drop TLT and HYG, which Alpaca prices perfectly well.
_ALPACA_EQUITY_SYMBOL = re.compile(r"^[A-Z]{1,5}(?:[.-][A-Z]{1,2})?$")

FINNHUB_SUBSCRIPTION_LIMIT = int(os.getenv("FINNHUB_SUBSCRIPTION_LIMIT", "50"))

# How long a single read may block before the loop checks for staleness. Short,
# because its only job is to return control regularly.
WS_READ_TIMEOUT_SEC = float(os.getenv("FINNHUB_WS_READ_TIMEOUT_SEC", "30"))

# How long the feed may deliver nothing during an open session before the
# connection is treated as dead. Generous enough for a quiet pre-market minute
# on illiquid names, far short of an eight-hour outage.
WS_MAX_STALL_SEC = float(os.getenv("FINNHUB_WS_MAX_STALL_SEC", "300"))

# A send that cannot drain is a wedged socket, not a slow one.
WS_SEND_TIMEOUT_SEC = float(os.getenv("FINNHUB_WS_SEND_TIMEOUT_SEC", "15"))


def select_subscription_symbols(discovered, limit: int = None) -> list:
    """The symbols worth spending a scarce subscription slot on.

    Core anchors first, in declared order, then the most recent discoveries
    until the budget is full. Deduplicated, and capped so the core can never
    consume more than MAX_CORE_SHARE of the slots.

    `discovered` arrives newest-first (zrevrange), and that order is preserved
    for the non-core remainder -- recency is a reasonable tiebreak among
    discoveries, it was simply the wrong rule for the whole budget.
    """
    # `is None`, not `or`: an explicit limit of 0 means subscribe to nothing,
    # and `0 or 50` would quietly turn that into the full budget.
    limit = FINNHUB_SUBSCRIPTION_LIMIT if limit is None else int(limit)
    if limit <= 0:
        return []

    reserved = max(0, int(limit * MAX_CORE_SHARE))
    macro_budget = max(0, min(len(CORE_MACRO_SYMBOLS), int(reserved * MACRO_CORE_SHARE)))
    equity_budget = max(0, min(len(CORE_EQUITY_SYMBOLS), reserved - macro_budget))

    selected, seen = [], set()

    # Macro first. If the budget ever shrinks, the anchors that make a
    # cross-asset relationship expressible are the ones worth keeping: a
    # correlation engine with only one side of a pair discovers nothing.
    for symbol in CORE_MACRO_SYMBOLS[:macro_budget]:
        if symbol and symbol not in seen:
            seen.add(symbol)
            selected.append(symbol)

    for symbol in CORE_EQUITY_SYMBOLS[:equity_budget]:
        if symbol and symbol not in seen:
            seen.add(symbol)
            selected.append(symbol)

    for symbol in discovered:
        if len(selected) >= limit:
            break
        symbol = str(symbol).strip().upper()
        if symbol and symbol not in seen:
            seen.add(symbol)
            selected.append(symbol)

    return selected[:limit]


# ── MARKET SESSION HELPER ─────────────────────────────────────────────────────

def get_market_session() -> tuple:
    """Current US Eastern market session, as (name, human-readable detail).

    Delegates to shared.utils.market_session, which is the same logic this
    function used to hold privately. It was the only place in the platform that
    knew what time it was: the enrichers, the agents and every other collector
    had no notion of a session, and this one used it to pick a source and label
    a bar but never to decide how often to poll.

    The tuple shape is preserved because six call sites in this file unpack it.
    """
    session = current_session(asset_class="equities")
    now_et = eastern_now()
    stamp = now_et.strftime("%H:%M")

    detail = {
        Session.CLOSED: (
            f"{now_et.strftime('%a %H:%M')} ET (Weekend)" if now_et.weekday() >= 5
            else f"{stamp} ET (Overnight Closed)"
        ),
        Session.PRE_MARKET: f"{stamp} ET (Pre-Market 04:00-09:30)",
        Session.REGULAR: f"{stamp} ET (Regular Hours 09:30-16:00)",
        Session.AFTER_HOURS: f"{stamp} ET (After-Hours 16:00-20:00)",
    }.get(session, f"{stamp} ET")

    return session.name, detail


# ── SEC FORM 4 (REST POLLING) ─────────────────────────────────────────────────

# Which EDGAR form types this poller will accept.
#
# Form 4 is the statement of changes in beneficial ownership -- an actual
# insider transaction. 4/A is its amendment. Everything else beginning with "4"
# is a different document entirely.
_FORM4_TITLE = re.compile(r"^\s*(4|4/A)\s*(?:-|\s)", re.I)


def _is_form4(title: str) -> bool:
    """True when an EDGAR Atom entry is a Form 4 rather than a 424B."""
    if not title:
        return False
    return bool(_FORM4_TITLE.match(str(title).strip()))


# How many filing documents one cycle may fetch.
#
# SEC fair access allows ten requests a second and this loop already spends one
# on the feed. Bounded so a burst of filings cannot turn a poll into a crawl.
FORM4_DOC_TIMEOUT_SEC = float(os.getenv("FORM4_DOC_TIMEOUT_SEC", "10"))


_INSIDER_PRIOR_SQL = """
    SELECT traded FROM insider_transactions WHERE owner_cik = ANY($1::text[]) AND traded >= $2::date AND traded < $3::date
"""


async def _insider_class(parsed) -> Optional[str]:
    """Routine or opportunistic (shared/utils/insider_history.py) for a live
    filing's open-market trades, from its insiders' trades in the SEC data set
    history; None when the filing has none or the insiders lack three years."""
    from shared.db import get_timescale
    from shared.utils import insider_history as ih

    if not parsed.get("has_open_market_activity"):
        return None
    ciks = [o["cik"] for o in parsed.get("owners") or [] if o.get("cik")]
    if not ciks:
        return None
    today = datetime.now(timezone.utc).date()
    rows = await (await get_timescale()).query(_INSIDER_PRIOR_SQL, ciks, date(today.year - ih.CLASSIFY_YEARS, 1, 1), today)
    return ih.classify(today, [r["traded"] for r in rows or []], bool(parsed.get("planned_10b5_1")))


def _primary_role(owners) -> str:
    """The most senior relationship the filing states, in plain words."""
    if not owners:
        return ""
    for owner in owners:
        if owner.get("title"):
            return str(owner["title"]).upper()
    for flag, label in (
        ("is_officer", "OFFICER"),
        ("is_director", "DIRECTOR"),
        ("is_ten_percent_owner", "10% OWNER"),
    ):
        if any(o.get(flag) for o in owners):
            return label
    return ""


# Graph writer for insider links, made on first use: Form 4 is the one place a
# person is named as a director or officer of a listed company, and every filing
# was parsed down to its owners and then used only for an event.
_INSIDER_GRAPH = None
_ENTITY_OWNER = re.compile(
    r"\b(LP|L\.P|LLC|L\.L\.C|INC|CORP|FUND|TRUST|PARTNERS|CAPITAL|HOLDINGS|MANAGEMENT|LTD|PLC|GROUP)\b", re.I,
)


async def _link_insiders(producer, parsed) -> int:
    """Person -[INSIDER_OF {role}]-> Company for each reporting owner.

    The same director across several companies is a board interlock, which is
    who-knows-whom rather than who-owns-whom, and the graph had neither.
    """
    global _INSIDER_GRAPH
    if _INSIDER_GRAPH is None:
        try:
            from services.enrichment.graph_writer import GraphWriter
            _INSIDER_GRAPH = GraphWriter(producer)
        except Exception as e:
            swallowed("collector_tradfi.insider_graph", e, logger)
            return 0
    linked = 0
    for owner in parsed.get("owners") or []:
        name = str(owner.get("name") or "").strip()
        role = str(owner.get("title") or "").upper() or (
            "DIRECTOR" if owner.get("is_director") else
            "OFFICER" if owner.get("is_officer") else
            "10% OWNER" if owner.get("is_ten_percent_owner") else "")
        if not name or not role:
            continue
        await _INSIDER_GRAPH.link_entities(
            name.upper()[:80], "INSIDER_OF", parsed["ticker"],
            properties={"role": role, "is_director": bool(owner.get("is_director")),
                        "is_officer": bool(owner.get("is_officer")),
                        "is_ten_percent_owner": bool(owner.get("is_ten_percent_owner")),
                        "source": "form4", "confidence": 0.99},
            source_label="InstitutionalFiler" if _ENTITY_OWNER.search(name) else "Person",
            target_label="Company",
        )
        linked += 1
    return linked


async def _fetch_form4_document(session, index_link: str):
    """The parsed filing behind an RSS entry, or None.

    None on any failure: a filing that cannot be fetched is published with the
    stub fields it always had rather than dropped, because a missing document
    is a reason to know less about an event, not to pretend it did not happen.
    """
    # The document's name comes from the filing's own directory listing. It
    # was assumed to be `primary_doc.xml`, and on the live feed two filings in
    # three use another name and returned 404.
    index_url = form4_index_json_url(index_link)
    if not index_url:
        return None
    try:
        await sec_slot()
        async with session.get(
            index_url,
            timeout=aiohttp.ClientTimeout(total=FORM4_DOC_TIMEOUT_SEC),
            headers={"User-Agent": SEC_USER_AGENT},
        ) as resp:
            if resp.status != 200:
                dropped(
                    "collector_tradfi.form4_document",
                    "the filing index could not be fetched",
                    logger,
                    detail=f"HTTP {resp.status}",
                    variant=f"index_{resp.status}",
                )
                _collector_metrics("collector-tradfi").upstream_error("sec_form4_index")
                return None
            listing = await resp.json(content_type=None)
    except Exception as e:
        swallowed("collector_tradfi.form4_document", e, logger, detail=index_url, variant="index")
        return None
    name = form4_primary_document_name(listing)
    if not name:
        dropped(
            "collector_tradfi.form4_document",
            "the filing index lists no XML document",
            logger,
            detail=index_url,
            variant="no_xml",
        )
        _collector_metrics("collector-tradfi").rejected("form4_no_xml")
        return None

    url = form4_document_url(index_link, name)
    if not url:
        return None
    try:
        await sec_slot()
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=FORM4_DOC_TIMEOUT_SEC),
            headers={"User-Agent": SEC_USER_AGENT},
        ) as resp:
            if resp.status != 200:
                dropped(
                    "collector_tradfi.form4_document",
                    "the filing document could not be fetched",
                    logger,
                    detail=f"HTTP {resp.status}",
                    variant=str(resp.status),
                )
                _collector_metrics("collector-tradfi").upstream_error("sec_form4_document")
                return None
            body = await resp.read()
    except Exception as e:
        swallowed("collector_tradfi.form4_document", e, logger, detail=url)
        return None
    return parse_form4(body)


FORM4_PAGE_SIZE = 40
FORM4_MAX_PAGES = int(os.getenv("FORM4_MAX_PAGES", "5"))
FORM4_SEEN_TTL_SEC = 7 * 86400
FORM4_FEED_URL = ("https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=4&owner=include"
                  "&count=40&start={start}&output=atom")
_form4_publishes = PublishLedger()
_form4_reads = PublishLedger(max_build_attempts=15)      # one a minute: outlasts the short refusals EDGAR gives a busy client


async def poll_form4(session: aiohttp.ClientSession, producer: SentinelProducer, redis_client):
    """
    Polls the SEC's EDGAR database for Form 4 filings (Insider Trading).
    Tracks when C-suite executives buy or sell their own company's stock.
    """
    loop = asyncio.get_event_loop()
    try:
        # A User-Agent SEC accepts, and a log when it does not.
        #
        # This sent "SENTINEL/1.0", which carries no contact address, and SEC
        # fair-access returns 403 for it -- verified directly: "SENTINEL/1.0"
        # gives HTTP 403 while a UA with a contact address gives HTTP 200 and
        # 22,643 bytes of Form 4 atom feed.
        #
        # The rejection then returned silently, so the poller has been blocked
        # for the life of the deployment with nothing logged. That is why there
        # are zero insider_trade events in the database and why the insider
        # clustering, the insider correlation rule and the Form 4 enricher have
        # all sat idle: not a routing defect, a 403 nobody could see.
        skipped_non_form4 = 0
        # 30s, not 15. SEC answers in 0.3-5.5 seconds when the connection is
        # sound, so this is headroom for a slow cold connect rather than
        # patience with a broken one.
        # The feed is newest first and one page holds 40 entries (each filing twice). Pages are read until one reaches a filing already
        # stored, so a burst longer than a page is not lost; a failed send keeps the paging going so its filing is found again.
        for page in range(FORM4_MAX_PAGES):
            await sec_slot()
            async with session.get(FORM4_FEED_URL.format(start=page * FORM4_PAGE_SIZE), timeout=aiohttp.ClientTimeout(total=SEC_FORM4_TIMEOUT_SEC),
                                   headers={"User-Agent": SEC_USER_AGENT}) as resp:
                if resp.status != 200:
                    logger.warning(
                        "SEC Form 4 feed returned HTTP %s. Insider events will not "
                        "be produced this cycle; 403 usually means the User-Agent "
                        "lacks a contact address (set SEC_USER_AGENT in .env).",
                        resp.status,
                    )
                    _collector_metrics("collector-tradfi").upstream_error("sec_form4_feed")
                    return
                content = await resp.read()

            feed = await loop.run_in_executor(None, feedparser.parse, content)
            reached_stored = False
            for entry in feed.entries:
                outcome = await _publish_form4_entry(session, producer, redis_client, entry)
                if outcome == "not_form4":
                    skipped_non_form4 += 1
                reached_stored = reached_stored or outcome == "already_stored"
            if len(feed.entries) < FORM4_PAGE_SIZE or (reached_stored and not _form4_publishes.pending):
                await record_share(redis_client, "sec_form4_feed", page + 1, page + 1)
                return
        # The last allowed page still held only new filings: some older ones may be unread. The first pass after a long stop lands here too.
        _form4_publishes.pending.clear()        # whatever was waiting is past the pages this feed is read to
        await record_share(redis_client, "sec_form4_feed", FORM4_MAX_PAGES, None, complete=False)
        dropped("collector_tradfi.form4_page_cap", "the Form 4 feed was not read back to a stored filing within the page limit", logger,
                detail=f"{FORM4_MAX_PAGES} pages")
    except Exception as e:
        logger.error("SEC Form 4 error: %s", e, exc_info=True)
        swallowed("collector_tradfi.form4_poll", e, logger)


async def _publish_form4_entry(session: aiohttp.ClientSession, producer: SentinelProducer, redis_client, entry) -> str:
    """One feed entry. Returns 'not_form4', 'already_stored', 'published', 'rejected' or 'failed'. The seen key is written only after the
    event has been published (or the filing has been rejected for good); a failure leaves it unwritten for the next pass."""
    redis_key = ""
    try:
        # EDGAR's `type=` is a prefix match, so `type=4` returns 424B2,
        # 424B3 and 424B5 alongside Form 4.
        #
        # A 424B2 is a prospectus supplement -- routine structured-note
        # paperwork -- and its "insider" is the bank filing its own
        # offering. Live on 4 September: seven of seven events on this path
        # were 424B2 filings from JPMorgan and Bank of America, published as
        # source="sec_form4" and enriched into INSIDER_TRADE, the single
        # most sensitive event type this platform has. The informed-trading
        # sequence rule keys on insider_trade and would have taken a debt
        # issuance as the leading leg of a case.
        #
        # The form type is in the entry title, which this loop already reads
        # and renders into the headline.
        if not _is_form4(entry.get("title", "")):
            # Heard from, and deliberately dropped. Without this the
            # freshness tracker reads a run of 424B filings as a dead feed.
            safe_create_task(
                mark_source_filtered(redis_client, "sec_form4"),
                name="form4-filtered",
            )
            return "not_form4"

        link = entry.get("link", "")
        # By accession, not link: the feed lists each filing under the
        # owner's CIK and again under the issuer's, so a link key published
        # every filing twice.
        redis_key = f"sentinel:seen:form4:{form4_accession_of(link)}"

        if await redis_client.raw.exists(redis_key):
            return "already_stored"

        # The filing, not the headline about it.
        #
        # This published link/title/summary and nothing else, so the
        # enricher regexed intelligence out of an RSS title: role came out
        # as "4" (the form number), notional as $0.0M, insider_name never
        # at all, and the ticker as a parenthetical from the *filer's*
        # name -- "SLTA V (GP), L.L.C." became ticker GP, which is "General
        # Partner". The insider-cluster gate wants two distinct insiders
        # and $250,000 of net buying, and has therefore never fired once.
        #
        # `primary_doc.xml` sits in the same accession directory and states
        # all of it. Without it there is no trade to report: published empty, a
        # real purchase was filed under "Other" and never looked at again. So an
        # unread document is tried again on the next passes, then set aside and
        # counted.
        parsed = await _fetch_form4_document(session, link)
        if not parsed:
            if _form4_reads.build_failed(redis_key, "collector_tradfi.form4_unread", RuntimeError("document not read"), logger):
                _form4_publishes.pending.discard(redis_key)
                await redis_client.raw.set(redis_key, "1", ex=FORM4_SEEN_TTL_SEC)
                return "rejected"
            _form4_publishes.pending.add(redis_key)     # keeps the feed paged until it is read or set aside
            return "failed"
        payload = {
            "link": link,
            "title": entry.get("title", ""),
            "summary": entry.get("summary", ""),
        }
        if not parsed["ticker"]:
            # The document was read and the issuer has no listing. On an
            # equities platform there is nothing to attach it to, and
            # publishing it let a placeholder symbol become a cluster key.
            dropped(
                "collector_tradfi.form4_unlisted_issuer",
                "the filing's issuer has no trading symbol",
                logger,
                detail=parsed.get("issuer_name", "")[:80],
            )
            _collector_metrics("collector-tradfi").rejected("form4_unlisted_issuer")
            await redis_client.raw.set(redis_key, "1", ex=FORM4_SEEN_TTL_SEC)
            return "rejected"
        payload.update({
            "ticker": parsed["ticker"],
            "issuer_name": parsed["issuer_name"],
            "insider_names": parsed["insider_names"],
            # The gate reads one name per event; the full list travels
            # beside it so a cluster can count distinct filers.
            "insider_name": (parsed["insider_names"] or [""])[0],
            "transaction_value_usd": parsed["net_buy_usd"] or None,
            "open_market_buy_usd": parsed["open_market_buy_usd"],
            "open_market_sell_usd": parsed["open_market_sell_usd"],
            "has_open_market_activity": parsed["has_open_market_activity"],
            "role": _primary_role(parsed["owners"]),
            "transactions": parsed["transactions"],
            "planned_10b5_1": parsed.get("planned_10b5_1", False),
        })
        try:
            payload["insider_class"] = await _insider_class(parsed)
        except Exception as e:
            swallowed("collector_tradfi.insider_class", e, logger)
        try:
            await _link_insiders(producer, parsed)
        except Exception as e:
            swallowed("collector_tradfi.insider_link", e, logger)

        # The SEC's own time for the filing (the entry's `updated`), as the 8-K paths use; collection time only when it is unusable,
        # and the payload says which, so a late collection does not look like a new filing and latency can be measured.
        accepted_raw = entry.get("updated", "")
        stamped_at, used_acceptance = filing_time.occurred_at(accepted_raw, datetime.now(timezone.utc))
        payload["acceptance_time"] = accepted_raw if used_acceptance else None
        payload["time_basis"] = "source" if used_acceptance else "observed"
        event = RawEvent(
            source="sec_form4",
            occurred_at=stamped_at,
            raw_payload=payload,
        )
    except Exception as e:
        if redis_key and _form4_publishes.build_failed(redis_key, "collector_tradfi.form4_build", e, logger):
            await redis_client.raw.set(redis_key, "1", ex=FORM4_SEEN_TTL_SEC)
        elif not redis_key:
            swallowed("collector_tradfi.form4_entry", e, logger)
        return "failed"

    sent = await _form4_publishes.publish(
        redis_key, lambda: producer.send(Topics.RAW_TRADFI, event.model_dump(), key="form4"),
        lambda: redis_client.raw.exists(redis_key), lambda: redis_client.raw.set(redis_key, "1", ex=FORM4_SEEN_TTL_SEC),
        "collector_tradfi.form4_publish", logger)
    if not sent:
        return "failed"
    _collector_metrics("collector-tradfi").ingested()
    return "published"


# ── OHLCV MINUTE BAR AGGREGATOR ───────────────────────────────────────────────

# How long after a minute closes the buffer is flushed: late prints for the
# minute still land in it, and the next minute has barely started.
FLUSH_GRACE_SEC = 0.5


def minute_bar_start(flushed_at: datetime) -> datetime:
    """The minute a bar flushed just after a clock minute covers."""
    return flushed_at.replace(second=0, microsecond=0) - timedelta(minutes=1)


def seconds_to_next_minute(now: datetime) -> float:
    return 60.0 - (now.second + now.microsecond / 1e6)


NY_TZ = ZoneInfo("America/New_York")


def candle_bucket_start(now: datetime, minutes: int, tf: str) -> datetime:
    """The start of the candle `now` falls in, on the New York clock.

    Days and weeks were cut at midnight UTC -- 8 pm in New York -- so a daily
    candle ran from the previous evening and its date was not the session's;
    4-hour buckets split the session at UTC hours. Returned as the New York
    wall-clock start expressed in UTC: a daily candle is stamped with its
    session's date at New York midnight, a week from Monday."""
    ny = now.astimezone(NY_TZ)
    if tf == "1w":
        start = ny.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=ny.weekday())
    elif tf == "1d":
        start = ny.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        floored = ((ny.hour * 60 + ny.minute) // minutes) * minutes
        start = ny.replace(hour=floored // 60, minute=floored % 60, second=0, microsecond=0)
    return start.astimezone(timezone.utc)


class OHLCVAggregator:
    """Builds true Open, High, Low, Close, Volume candles and stores them in Redis and Kafka."""

    LUA_AGGREGATE_SCRIPT = """
    local key = KEYS[1]
    local ts = ARGV[1]
    local open = tonumber(ARGV[2])
    local high = tonumber(ARGV[3])
    local low = tonumber(ARGV[4])
    local close = tonumber(ARGV[5])
    local volume = tonumber(ARGV[6])
    local max_len = tonumber(ARGV[7])

    local latest = redis.call("LRANGE", key, 0, 0)
    if #latest == 0 then
        -- No previous candle, push new, with the same expiry as below: the
        -- first candle of a list was written without one.
        local new_candle = '{"ts":"' .. ts .. '","o":' .. open .. ',"h":' .. high .. ',"l":' .. low .. ',"c":' .. close .. ',"v":' .. volume .. '}'
        redis.call("LPUSH", key, new_candle)
        redis.call("EXPIRE", key, 604800)
    else
        local c = cjson.decode(latest[1])
        if c.ts == ts then
            -- Same interval, update
            c.h = math.max(c.h, high)
            c.l = math.min(c.l, low)
            c.c = close
            c.v = c.v + volume
            redis.call("LSET", key, 0, cjson.encode(c))
        else
            -- New interval, push
            local new_candle = '{"ts":"' .. ts .. '","o":' .. open .. ',"h":' .. high .. ',"l":' .. low .. ',"c":' .. close .. ',"v":' .. volume .. '}'
            redis.call("LPUSH", key, new_candle)
            redis.call("LTRIM", key, 0, max_len - 1)
        end
        -- Expiry, so the list can be evicted.
        --
        -- These were written without one. Under allkeys-lru that was invisible;
        -- under volatile-lru Redis may only evict keys that carry a TTL, so
        -- 3,436 permanent candle lists at up to 1,440 entries each filled the
        -- instance and every write began returning "command not allowed when
        -- used memory > maxmemory" -- including aircraft:last_seen, which left
        -- the dark-flight detector with nothing to scan.
        redis.call("EXPIRE", key, 604800)
    end
    return 1
    """

    TIMEFRAMES = {
        "5m": {"minutes": 5, "retention": 1000},
        "10m": {"minutes": 10, "retention": 1000},
        "15m": {"minutes": 15, "retention": 1000},
        "1h": {"minutes": 60, "retention": 1000},
        "4h": {"minutes": 240, "retention": 1000},
        "1d": {"minutes": 1440, "retention": 500},
        "1w": {"minutes": 10080, "retention": 260},
    }

    def __init__(self, producer: SentinelProducer, redis_client):
        self.producer = producer
        self.redis_client = redis_client
        self.buffer = {}

    def add_trade(self, ticker: str, price: float, volume: float):
        if ticker not in self.buffer:
            self.buffer[ticker] = {
                "O": price, "H": price, "L": price, "C": price, "V": volume,
                "pv_sum": price * volume,
                # How many prints this bar is built from.
                #
                # A bar with one trade has zero range by construction, and 110
                # of 852 live equity bars were exactly that -- open == high ==
                # low == close, with real volume, on thin instruments like SGOV
                # and CBRS where one print per five minutes is normal. The OHLC
                # is honest; what was missing is any way for a reader to tell a
                # genuinely flat five minutes from a five minutes containing a
                # single trade. Every range-based measure -- realised
                # volatility, the range-vol term in the structural detectors,
                # ATR-derived stops -- reads zero on both and cannot
                # distinguish them.
                "N": 1,
            }
        else:
            d = self.buffer[ticker]
            d["H"] = max(d["H"], price)
            d["L"] = min(d["L"], price)
            d["C"] = price
            d["V"] = d["V"] + volume
            d["pv_sum"] = d["pv_sum"] + price * volume
            d["N"] = d.get("N", 1) + 1

    def add_bar(self, ticker: str, open_p, high_p, low_p, close_p: float, volume: float):
        """Fold a vendor bar in with its full range; a bar missing any of open,
        high or low is only a print at its close."""
        try:
            o, h, lo = float(open_p), float(high_p), float(low_p)
        except (TypeError, ValueError):
            self.add_trade(ticker, close_p, volume)
            return
        if not (o > 0 and h > 0 and lo > 0 and lo <= min(o, close_p) and h >= max(o, close_p)):
            self.add_trade(ticker, close_p, volume)
            return
        d = self.buffer.get(ticker)
        if d is None:
            self.buffer[ticker] = {"O": o, "H": h, "L": lo, "C": close_p, "V": volume,
                                   "pv_sum": close_p * volume, "N": 1}
            return
        d["H"] = max(d["H"], h)
        d["L"] = min(d["L"], lo)
        d["C"] = close_p
        d["V"] = d["V"] + volume
        d["pv_sum"] = d["pv_sum"] + close_p * volume
        d["N"] = d.get("N", 1) + 1

    async def flush(self, bar_start: Optional[datetime] = None):
        # Stamped at the start of the minute the trades fell in, not at the
        # moment of the flush. Flush-time stamps (09:29:14.385) never met the
        # vendor's 09:29:00 bar for the same minute, so both were kept and every
        # rollup summed the minute twice; aligned, the two upsert into one row.
        now = bar_start or minute_bar_start(datetime.now(timezone.utc))
        session_name, _ = get_market_session()
        count = 0

        # Taken whole before the first await, and replaced with an empty one.
        #
        # This iterated `self.buffer` across `await producer.send(...)`, while
        # the websocket loop kept calling add_trade(). A trade for a ticker new
        # this minute raised "dictionary changed size during iteration" -- three
        # times in seventeen minutes of a regular session on 1 October -- and
        # the exception skipped both the Redis pipeline and the clear() below.
        # Bars already sent stayed in the buffer and went out again the next
        # minute merged with a second minute of trades: double volume, a
        # two-minute range, stamped as one bar. Without a crash, trades that
        # arrived during the awaits were wiped by the clear() unflushed.
        buffer, self.buffer = self.buffer, {}

        # Nothing trades while the session is closed. Prints that arrive then are
        # the feed replaying its last trade: NVDA carried six identical flat
        # 234.00 bars of exactly 71,905 shares across 3-5 October, a weekend,
        # and each went to the hot cache and downstream as a real bar.
        if session_name == "CLOSED":
            if buffer:
                logger.debug("Dropped %d bars built while the market was closed", len(buffer))
            return

        async with self.redis_client.raw.pipeline() as pipe:
            for ticker, data in buffer.items():
                if data["V"] > 0:
                    vwap = round(data["pv_sum"] / data["V"], 4) if data["V"] > 0 else data["C"]
                    vwap_dev = round((data["C"] - vwap) / vwap, 6) if vwap > 0 else 0.0
                    candle = {
                        "ticker": ticker,
                        "trade_type": "OHLCV_MINUTE_BAR",
                        "open": data["O"],
                        "high": data["H"],
                        "low": data["L"],
                        "close": data["C"],
                        # So a zero-range bar can be read as "one print" rather
                        # than "no movement".
                        "trade_count": data.get("N", 1),
                        "single_print": data.get("N", 1) <= 1,
                        "volume": data["V"],
                        "vwap": vwap,
                        "vwap_deviation": vwap_dev,
                        "notional_usd": round(data["pv_sum"], 2),
                        "session": session_name,
                    }
                    event = RawEvent(
                        source="finnhub_equities" if session_name == "REGULAR" else "alpaca_extended_hours",
                        occurred_at=now,
                        raw_payload={**candle, "time_basis": "observed"}      # the minute is cut by this process's clock
                    )
                    await self.producer.send(Topics.RAW_TRADFI, event.model_dump(), key=ticker)
                    _collector_metrics("collector-tradfi").ingested()
                    count += 1
                    try:
                        # Store 1m base candle
                        redis_list_key = candle_cache_key(ticker, "1m")
                        candle_json = json.dumps({"ts": now.isoformat(), **candle})
                        pipe.lpush(redis_list_key, candle_json)
                        pipe.ltrim(redis_list_key, 0, 1439)
                        # See the EXPIRE in the Lua aggregator above: a list
                        # with no TTL cannot be evicted under volatile-lru.
                        pipe.expire(redis_list_key, 604800)
                        
                        # Aggregate higher timeframes atomically via Lua script
                        for tf, cfg in self.TIMEFRAMES.items():
                            # Daily and weekly candles are the regular session's:
                            # a pre-market or after-hours print set their open,
                            # high and low (measured 29 Oct: 78% of Redis 1d opens
                            # off the official one by more than 0.2%).
                            if tf in ("1d", "1w") and session_name != "REGULAR":
                                continue
                            interval_ts = candle_bucket_start(now, cfg["minutes"], tf).isoformat()
                            # Canonical helper, not a hand-built key. Building
                            # it inline here is what let this producer's
                            # vocabulary drift from the crypto producer's.
                            tf_key = candle_cache_key(ticker, tf)
                            
                            pipe.eval(
                                self.LUA_AGGREGATE_SCRIPT, 
                                1, tf_key, 
                                interval_ts, data["O"], data["H"], data["L"], data["C"], data["V"], cfg["retention"]
                            )

                    except Exception as e:
                        logger.debug(f"Redis cache pipeline warning for {ticker}: {e}")

            try:
                await pipe.execute()
            except Exception as e:
                logger.error(f"Failed to execute Redis pipeline for candles: {e}")

        if count > 0:
            logger.info(f"📊 Flushed {count} minute bars [{session_name}] to Kafka and Redis.")
        else:
            logger.info(f"⏱️ Aggregator Flush [{session_name}]: 0 minute bars accumulated.")


# ── FINNHUB EQUITIES (WEBSOCKET - REGULAR MARKET HOURS) ───────────────────────

async def stream_equities(producer: SentinelProducer, redis_client, aggregator: OHLCVAggregator, watchlist_sync_event: asyncio.Event = None):
    if not FINNHUB_API_KEY:
        logger.error("FINNHUB_API_KEY missing. Cannot stream Finnhub equities.")
        return

    url = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"
    msg_counter = {"trades": 0}

    async def sync_subscriptions(ws):
        """Watches Redis and dynamically subscribes/unsubscribes using Finnhub JSON formats.
        
        §0.3 — Instant repointing: if watchlist_sync_event is set, we wake immediately
        instead of sleeping the full 60s poll interval.
        """
        current_subs = set()

        while True:
            try:
                # Read more than the budget: the core anchors are prepended, so
                # the discovery list needs headroom to still fill the remainder.
                raw_tickers = await redis_client.raw.zrevrange(
                    REDIS_EQUITIES_KEY, 0, FINNHUB_SUBSCRIPTION_LIMIT * 2
                )
                decoded_tickers = [t.decode('utf-8') if isinstance(t, bytes) else t for t in raw_tickers]
                # The portfolio's live focus ahead of the radar's discoveries:
                # after the core anchors, the ticks go where the money is.
                discovered = [t.upper() for t in list(LIVE_FOCUS) + decoded_tickers if is_valid_primary_equity(t)]

                # Core anchors first, discoveries after -- and the result is
                # already clamped to the Finnhub limit by construction, so the
                # separate truncation that used to follow is unnecessary.
                # The websocket carries equities, so ask it only for equities.
                #
                # CORE_MACRO_SYMBOLS puts CL=F, GC=F, ZB=F, DXY, TNX and VIX in
                # this list so the discovery engine has both legs of a macro
                # relationship. Finnhub's equity socket does not serve them:
                # measured over eight hours of a regular session, those six
                # produced zero bars while AAPL produced 229 and NVDA 255, and
                # TLT and HYG -- the two ETFs in the same core list -- produced
                # theirs. So this is symbology, not the list.
                #
                # The cost is the subscription cap. Six of fifty slots, 12% of
                # the streaming budget, were held by symbols that have never
                # delivered a trade, on a feed whose limit is the reason
                # select_subscription_symbols exists at all. Those instruments
                # reach the platform through the macro collector's ETF proxies
                # instead, which is where their symbology is handled.
                #
                # Same root cause as the Alpaca snapshot filter above, on a
                # different consumer: there it 400s the whole request, here it
                # silently costs capacity.
                desired_subs = {
                    t for t in select_subscription_symbols(discovered)
                    if _ALPACA_EQUITY_SYMBOL.match(t)
                }

                to_add = desired_subs - current_subs
                to_remove = current_subs - desired_subs

                # Bounded sends. On a half-open socket `ws.send` awaits a drain
                # that never happens, and this task is the one that also logs the
                # heartbeat -- so a wedged send silences the only signal that
                # would have shown the feed was dead.
                for ticker in to_add:
                    await asyncio.wait_for(
                        ws.send(json.dumps({"type": "subscribe", "symbol": ticker})),
                        timeout=WS_SEND_TIMEOUT_SEC,
                    )
                for ticker in to_remove:
                    await asyncio.wait_for(
                        ws.send(json.dumps({"type": "unsubscribe", "symbol": ticker})),
                        timeout=WS_SEND_TIMEOUT_SEC,
                    )

                if to_add or to_remove:
                    current_subs = desired_subs
                    FINNHUB_SUBSCRIBED.clear()
                    FINNHUB_SUBSCRIBED.update(current_subs)
                    logger.info(f"📈 Finnhub: Synced subscriptions ({len(current_subs)}/50 limit): {', '.join(sorted(current_subs))}")

                session_name, session_detail = get_market_session()
                logger.info(
                    f"⏱️ Finnhub WS Heartbeat [{session_name}] | Streaming {len(current_subs)}/50 symbols | "
                    f"Session: {session_detail} | Live Trades: {msg_counter['trades']}"
                )
            except Exception as e:
                logger.error("Sync Task Error: %s", e, exc_info=True)

            # §0.3 — Wait up to 60s, but wake instantly if PubSub triggers the event
            if watchlist_sync_event:
                try:
                    await asyncio.wait_for(watchlist_sync_event.wait(), timeout=60)
                    watchlist_sync_event.clear()
                    logger.info("⚡ Instant watchlist sync triggered via PubSub")
                except asyncio.TimeoutError:
                    pass  # Normal 60s poll interval
            else:
                await asyncio.sleep(60)

    async def flush_aggregator():
        """Timer task to flush the minute-bar buffer, on clock minutes.

        A plain sixty-second sleep drifted from whenever the collector started,
        so each bar straddled two clock minutes. Waking just after each minute
        closes makes the buffer hold that minute's trades."""
        while True:
            await asyncio.sleep(seconds_to_next_minute(datetime.now(timezone.utc)) + FLUSH_GRACE_SEC)
            try:
                await aggregator.flush()
            except Exception as e:
                logger.error(f"FATAL: TradFi Aggregator flush crashed: {e}", exc_info=True)

    last_prices = {}

    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                logger.info("Connected to Finnhub WebSocket")
                sync_task = safe_create_task(sync_subscriptions(ws))
                flush_task = safe_create_task(flush_aggregator())
                last_message_at = time.monotonic()

                try:
                    while True:
                        # Bounded read, with a staleness watchdog.
                        #
                        # A bare `await ws.recv()` blocks forever on a socket
                        # that is healthy at the protocol level but delivering
                        # nothing. That is not hypothetical: this feed went
                        # silent from 12:13 to 20:11 UTC -- the whole regular
                        # session -- while pings were still being answered, so
                        # the keepalive never fired. Heartbeats per hour ran
                        # 4, 0, 0, 0, 1, 0, 0, 0, 49.
                        #
                        # Pings prove the peer is alive. They cannot prove the
                        # subscription is still delivering, and only the second
                        # question matters here.
                        try:
                            message = await asyncio.wait_for(ws.recv(), timeout=WS_READ_TIMEOUT_SEC)
                            last_message_at = time.monotonic()
                        except asyncio.TimeoutError:
                            stalled_for = time.monotonic() - last_message_at
                            session_name, _ = get_market_session()
                            # Silence is expected when the market is shut. It is
                            # a fault only when trading is open.
                            if session_name != "CLOSED" and stalled_for > WS_MAX_STALL_SEC:
                                raise ConnectionError(
                                    f"Finnhub delivered nothing for {stalled_for:.0f}s "
                                    f"during {session_name}; reconnecting."
                                )
                            continue

                        data = json.loads(message)

                        if data.get("type") == "trade":
                            for item in data.get("data", []):
                                ticker = item.get("s")
                                # Anything deliberately subscribed to is ingested.
                                #
                                # is_valid_primary_equity() gates what may enter
                                # the *equity watchlist*, and correctly rejects
                                # SPY and QQQ -- they are funds, not companies.
                                # Applying it to the *feed* meant spending two
                                # of fifty scarce Finnhub slots on symbols whose
                                # trades were then thrown away on arrival.
                                if not ticker:
                                    continue
                                if not (is_valid_primary_equity(ticker)
                                        or ticker.upper() in CORE_EQUITY_SYMBOLS
                                        or ticker.upper() in CORE_MACRO_SYMBOLS):
                                    continue
                                try:
                                    price = float(item.get("p", 0))
                                    volume = float(item.get("v", 0))
                                except (TypeError, ValueError):
                                    parser_skip("collector-tradfi", "finnhub_trade")
                                    continue
                                if not (math.isfinite(price) and math.isfinite(volume)) or price <= 0 or volume < 0:
                                    continue
                                notional = price * volume
                                msg_counter["trades"] += 1

                                tick_direction = classify_tick(ticker, price, last_prices)

                                aggregator.add_trade(ticker, price, volume)

                                if _is_block_trade(ticker, notional):
                                    # The trade's own time and conditions, regular hours only, no repeats (18 Dec
                                    # 2026): the closing auction arrived twice, as the auction print and the official
                                    # close report 10 ms later, and was stored as two blocks stamped on arrival.
                                    # Outside regular hours blocks come from the SIP tape (extended_prints.py).
                                    traded_at = block_prints.websocket_time(item.get("t"))
                                    if traded_at is None:
                                        parser_skip("collector-tradfi", "finnhub_trade_time")
                                        traded_at = datetime.now(timezone.utc)
                                    if block_prints.session_of(traded_at) != "REGULAR":
                                        _collector_metrics("collector-tradfi").rejected("ws_block_outside_regular")
                                        continue
                                    at_ms = int(traded_at.timestamp() * 1000)
                                    if _WS_REPEATS.is_repeat(ticker, at_ms, price, volume):
                                        dropped("collector_tradfi.ws_block_repeat", "same ticker, price and size within 1 s",
                                                logger, detail=ticker)
                                        continue
                                    conditions = ",".join(str(c) for c in (item.get("c") or []))
                                    if tick_direction == "DownTick":
                                        logger.warning("🔴 SELL BLOCK: %s $%.2fM at $%.2f", ticker, notional / 1e6, price)
                                    elif tick_direction == "UpTick":
                                        logger.warning("🟢 BUY BLOCK: %s $%.2fM at $%.2f", ticker, notional / 1e6, price)
                                    else:
                                        logger.warning("⚪ NEUTRAL BLOCK: %s $%.2fM at $%.2f", ticker, notional / 1e6, price)

                                    event = RawEvent(
                                        source="finnhub_equities",
                                        occurred_at=traded_at,
                                        raw_payload={
                                            "ticker": ticker, "trade_type": "RAW_TRADE",
                                            "price": price, "size_shares": volume, "notional_usd": notional,
                                            "tick_direction": tick_direction,
                                            "trade_time_ms": at_ms, "sale_conditions": conditions,
                                        }
                                    )
                                    await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=ticker)
                                    _collector_metrics("collector-tradfi").ingested()
                finally:
                    sync_task.cancel()
                    flush_task.cancel()
        except websockets.exceptions.ConnectionClosed as e:
            logger.info("Finnhub disconnected (%s). Reconnecting in 5s...", e)
            await asyncio.sleep(5)
        except Exception as e:
            logger.error("Finnhub error: %s. Reconnecting...", e, exc_info=True)
            await asyncio.sleep(5)


# ── ALPACA EXTENDED-HOURS EQUITIES (PRE-MARKET & AFTER-HOURS REST POLLER) ───

# Watched names beyond the socket's fifty, polled by snapshot in regular hours.
OVERFLOW_SNAPSHOT_LIMIT = int(os.getenv("ALPACA_OVERFLOW_SYMBOLS", "300"))

# The names the poller last watched outside regular hours; extended_prints.py reads the SIP tape for these.
EXTENDED_WATCH: list = []
_WS_REPEATS = block_prints.RepeatFilter()


def overflow_symbols(watched_newest_first, limit: int = OVERFLOW_SNAPSHOT_LIMIT, extra=(), streamed=None) -> list:
    """Watched equities the Finnhub socket is not carrying, newest first.

    The socket streams fifty symbols: core anchors plus the newest discoveries.
    Everything older lost its live price the moment it was displaced -- on
    7 October MU, carrying the day's largest call sweeps, had no bar for two
    hours after a restart reshuffled the fifty. One snapshot request covers the
    rest at a minute's resolution.

    `extra` (names with fresh events) are polled too. `streamed` is what the socket
    is subscribed to. The socket gives its slots to the portfolio's live focus
    first, so a guess made from the watchlist alone called watched names streamed
    that were not; the guess is used only before the first subscription."""
    streamed = set(streamed) if streamed else set(select_subscription_symbols(watched_newest_first))
    out, seen = [], set()
    for t in list(watched_newest_first) + list(extra):
        t = str(t).upper().strip()
        if t in streamed or t in seen or not _ALPACA_EQUITY_SYMBOL.match(t):
            continue
        seen.add(t)
        out.append(t)
        if len(out) >= limit:
            break
    return out


ATTENTION_REFRESH_SEC = 300
_attention_cache: dict = {"at": 0.0, "tickers": []}
_ATTENTION_SQL = """
    SELECT primary_entity_id AS ticker, max(anomaly_score) AS score FROM events
    WHERE created_at > NOW() - INTERVAL '2 hours' AND anomaly_score >= 0.6
      AND type IN ('options_flow', 'equity_block', 'filing', 'insider_trade', 'market_anomaly')
      AND primary_entity_id IS NOT NULL
    GROUP BY 1 ORDER BY 2 DESC LIMIT 150
"""


async def _attention_tickers(redis_client=None) -> list:
    """Names the platform is acting on, which must be priced live whatever the
    watchlist holds: today's trade ideas first, then names with a scored market
    event in the last two hours, then the top of the signal board.

    On 8 October MU was a long in the weekly ideas and had no bar for hours: it
    had left the watchlist and drawn no fresh event, so nothing priced it."""
    out: list = []

    def add(ts) -> None:
        for t in ts:
            t = str(t or "").upper()
            if t and t not in out:
                out.append(t)

    raw = getattr(redis_client, "raw", redis_client) if redis_client is not None else None
    if raw is not None:
        try:
            from shared.utils.signal_store import RECOMMENDATIONS_KEY
            rec = json.loads(await raw.get(RECOMMENDATIONS_KEY) or "{}")
            add(i.get("ticker") for h in (rec.get("horizons") or {}).values() for i in h.get("ideas", []))
        except Exception as e:
            swallowed("collector.tradfi.attention_ideas", e, logger)
    try:
        from shared.db import get_timescale
        db = await get_timescale()
        add(r["ticker"] for r in await db.query(_ATTENTION_SQL) or [])
    except Exception as e:
        swallowed("collector.tradfi.attention_tickers", e, logger)
    if raw is not None:
        try:
            from shared.utils.signal_store import SIGNAL_MATRIX_INDEX_KEY
            board = json.loads(await raw.get(SIGNAL_MATRIX_INDEX_KEY) or "{}").get("board", [])
            add(b.get("ticker") for b in sorted(board, key=lambda b: -abs(b.get("net") or 0))[:100])
        except Exception as e:
            swallowed("collector.tradfi.attention_board", e, logger)
    return out


SNAPSHOT_BATCH = 100


def _dns_cached_connector() -> aiohttp.TCPConnector:
    """Resolved addresses kept five minutes, as news, radar and the agents keep
    them. Docker's resolver on this host has failed in bursts (8 Oct, 18:16-18:26
    and 18:57 UTC); with aiohttp's ten-second default every poll in a burst failed."""
    return aiohttp.TCPConnector(ttl_dns_cache=300)


class _snapshot_batches:
    """Snapshots for any number of symbols, a hundred per request, presented as
    one response (status, json, text) so the caller is unchanged."""

    def __init__(self, session, symbols, feed: str):
        self.session, self.symbols, self.feed = session, list(symbols), feed
        self.status, self._data, self._text = 0, {}, ""

    async def __aenter__(self):
        for k in range(0, len(self.symbols), SNAPSHOT_BATCH):
            chunk = self.symbols[k:k + SNAPSHOT_BATCH]
            url = (f"https://data.alpaca.markets/v2/stocks/snapshots?symbols={','.join(chunk)}"
                   f"&feed={self.feed}")
            async with self.session.get(url) as resp:
                if resp.status == 200:
                    self._data.update(await resp.json() or {})
                    self.status = 200
                elif self.status != 200:
                    self.status, self._text = resp.status, await resp.text()
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        return self._data

    async def text(self):
        return self._text


async def poll_extended_hours_equities(producer: SentinelProducer, redis_client, aggregator: OHLCVAggregator):
    """
    Polls Alpaca's Stock Snapshot API during Pre-Market (04:00-09:30 ET) and After-Hours (16:00-20:00 ET).
    Captures live extended-hours price movements, feeds the minute-bar aggregator, and emits block trades.
    """
    ALPACA_API_KEY = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not ALPACA_API_KEY or not ALPACA_SECRET_KEY:
        logger.warning("Alpaca API credentials missing. Extended-hours equities polling disabled.")
        return

    # Which symbols the snapshot request last dropped, so a stable watchlist
    # says so once instead of once a minute.
    _last_rejected_symbols: list = []

    headers = {
        "APCA-API-KEY-ID": ALPACA_API_KEY,
        "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY,
        "Accept": "application/json"
    }
    feed = os.getenv("ALPACA_DATA_FEED", "iex")
    seen_bar_timestamps = {}

    session_timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=session_timeout, headers=headers,
                                     connector=_dns_cached_connector()) as session:
        while True:
            try:
                session_name, session_detail = get_market_session()
                # Active during PRE_MARKET, AFTER_HOURS, or CLOSED (extended hours where Finnhub WS emits zero trades)
                is_extended = session_name in ("PRE_MARKET", "AFTER_HOURS", "CLOSED")

                raw_symbols = await redis_client.raw.zrevrange(REDIS_EQUITIES_KEY, 0, WATCHLIST_MAX - 1)
                raw_symbols = [s.decode() if isinstance(s, bytes) else s for s in raw_symbols] if raw_symbols else []
                # The same universe the websocket subscribes to, chosen by the
                # same function.
                #
                # This filtered on is_valid_primary_equity alone, which now
                # rejects broad-market funds -- so SPY and QQQ, two of the
                # CORE_EQUITY_SYMBOLS anchors the websocket ingest path admits
                # explicitly, were dropped here. The effect was regular-session
                # bars and no extended-hours bars at all for the two most
                # heavily traded names on the watchlist. Routing both paths
                # through select_subscription_symbols stops them drifting apart
                # again.
                watched_valid = [s.upper().strip() for s in raw_symbols if is_valid_primary_equity(s)]
                discovered = [t.upper() for t in LIVE_FOCUS if is_valid_primary_equity(t)] + watched_valid
                symbols = select_subscription_symbols(discovered, limit=FINNHUB_SUBSCRIPTION_LIMIT)
                if not symbols:
                    logger.debug(f"Extended-Hours Poller [{session_name}]: No symbols found in {REDIS_EQUITIES_KEY}. Waiting for dynamic watchlist.")
                    await asyncio.sleep(60)
                    continue

                snapshot_symbols = [
                    s for s in symbols if _ALPACA_EQUITY_SYMBOL.match(s)
                ]
                if is_extended:
                    # The socket emits nothing outside regular hours, and Alpaca snapshots are batched, so every
                    # watched name is polled here, not only as many as Finnhub could stream.
                    snapshot_symbols += overflow_symbols(watched_valid, streamed=set(symbols))
                    EXTENDED_WATCH[:] = snapshot_symbols
                if not is_extended:
                    # Regular hours: the socket carries fifty; the rest of the
                    # watchlist is read here. Volume on this feed is IEX-only,
                    # as the historical backfill's is.
                    raw_watch = await redis_client.raw.zrevrange(
                        REDIS_EQUITIES_KEY, 0, FINNHUB_SUBSCRIPTION_LIMIT * 2 + OVERFLOW_SNAPSHOT_LIMIT
                    )
                    watched = [
                        (t.decode() if isinstance(t, bytes) else str(t)).upper()
                        for t in raw_watch or []
                    ]
                    # And names with a scored event in the last two hours: the
                    # watchlist is bounded, so a name carrying the day's flow
                    # can have dropped off it while the flow is still news.
                    if time.time() - _attention_cache["at"] > ATTENTION_REFRESH_SEC:
                        _attention_cache["tickers"] = await _attention_tickers(redis_client)
                        _attention_cache["at"] = time.time()
                    snapshot_symbols = overflow_symbols(
                        [t for t in watched if is_valid_primary_equity(t)],
                        extra=[t for t in _attention_cache["tickers"] if is_valid_primary_equity(t)],
                        streamed=FINNHUB_SUBSCRIBED,
                    )
                if snapshot_symbols:
                    _rejected = [s for s in symbols if s not in snapshot_symbols] if is_extended else []
                    if _rejected and _rejected != _last_rejected_symbols:
                        _last_rejected_symbols[:] = _rejected
                        logger.info(
                            "Extended-hours snapshots exclude %s: not equity "
                            "symbology, and one of them 400s the whole batch.",
                            ", ".join(_rejected),
                        )
                    async with _snapshot_batches(session, snapshot_symbols, feed) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            ingested_count = 0

                            for ticker, snapshot in data.items():
                                if not snapshot:
                                    continue

                                bar = snapshot.get("minuteBar") or snapshot.get("latestTrade") or {}
                                if not bar:
                                    continue

                                bar_ts = bar.get("t")
                                if seen_bar_timestamps.get(ticker) == bar_ts:
                                    continue
                                seen_bar_timestamps[ticker] = bar_ts

                                price = float(bar.get("c") or bar.get("p") or 0.0)
                                volume = float(bar.get("v") or bar.get("s") or 0.0)
                                if price <= 0:
                                    continue

                                # A vendor minute bar keeps its own open, high and
                                # low; folded in as one trade at the close it
                                # became a flat bar (202 of AMD's 249 on 14 Oct).
                                aggregator.add_bar(ticker, bar.get("o"), bar.get("h"), bar.get("l"), price, volume)
                                ingested_count += 1

                                # A minute bar is not a print, in any session. Outside regular hours this raised
                                # a "block" from a minute's IEX volume, and the first poll after the close read the
                                # closing auction (18 Dec 2026); extended-hours blocks now come one print at a time
                                # from the SIP tape (extended_prints.py).

                                await redis_client.raw.set(
                                    quote_key(ticker), str(price), ex=QUOTE_CACHE_TTL_SEC,
                                )

                            if ingested_count > 0:
                                logger.info(f"📈 Extended-Hours Poller [{session_name}]: Ingested {ingested_count} updates across {len(snapshot_symbols)} watched symbols.")
                            else:
                                logger.info(f"⏱️ Extended-Hours Poller [{session_name}]: Checked {len(symbols)} symbols | 0 new bars (waiting for new trade tick).")
                        else:
                            text = await resp.text()
                            logger.error(f"Alpaca snapshots returned HTTP {resp.status}: {text[:200]}")
                else:
                    logger.info(f"⏱️ Extended-Hours Poller Idle [{session_name}]: Regular Market Hours active.")
            except Exception as e:
                logger.error(f"Extended-hours equities polling error: {e}", exc_info=True)

            # Paced by the session this loop already knows it is in.
            #
            # It computed the session, logged it, and then slept the same sixty
            # seconds whether the market was open or it was 03:00 on a Sunday --
            # spending quota to observe that nothing had happened. The base rate
            # is unchanged, so nothing slows down while the market is open.
            await asyncio.sleep(poll_interval(60, asset_class="equities"))


# The last option trade published per contract, so an unchanged snapshot is not
# republished. Bounded below by _prune_option_fingerprints: contracts expire and
# the chain rolls, so this would otherwise grow for the life of the process.
_last_option_trade: dict = {}

# Contracts to remember before pruning. A day's chain across the watchlist is a
# few thousand; this keeps well clear of that without growing without bound.
_MAX_OPTION_FINGERPRINTS = 20000


# Open interest settles overnight, so it is a daily fact cached for half a day.
#
# Long enough that one lookup serves every trade in a contract for a session,
# short enough that the figure is never more than one settlement stale. The
# provider dates it itself and is typically two days behind, which is normal:
# open interest is what was outstanding at the last settlement, and the ratio
# below is deliberately today's volume against it.
_OPTION_OI_TTL_SEC = 12 * 3600
_OPTION_OI_PREFIX = "sentinel:options:oi:"

# Finding 570: the volume/open-interest chain was wired end to end and received
# nothing for the life of the deployment.
_declare("options.open_interest.resolved",
         "open interest was fetched for a contract that cleared the size gate")

# Asked, as distinct from answered.
#
# The count above fires only when a provider returns a figure, so a chain that
# asks constantly and is refused every time reads as "never fired" -- the same
# shape as one nothing ever calls. Separating them makes the difference
# legible: "asked 400, resolved 0" is a provider problem, "asked 0" is a
# wiring problem, and finding 570 could not tell which it was.
# How often a print's side can be read on the delayed feed (options_flow.aggressor):
# the bought and opening option families have data only for these.
_declare("options.side.classified", "an option print was read as bought or sold from its quote")
_declare("options.side.unknown", "an option print's quote was too old, or the print sat inside it")
# Why, since two thirds of prints went unread even at the 60-second setting, whose
# tape holds a quote within a minute of every print on a contract it covers.
_declare("options.side.unknown.no_tape", "the contract had no quote on the tape when its print arrived")
_declare("options.side.unknown.quote_too_old", "the nearest quote on the tape was over five minutes from the print")
_declare("options.side.unknown.inside_stale_quote", "the nearest quote was one to five minutes off and the print sat inside it")
_declare("options.side.unknown.at_midpoint", "the print sat exactly on a fresh quote's midpoint")
_declare("options.open_interest.asked",
         "a contract cleared the size gate and open interest was requested")

# Alpaca serves contract reference data from the trading API, not the market
# data host the snapshots come from.
_ALPACA_CONTRACTS_URL = os.getenv(
    "ALPACA_CONTRACTS_URL", "https://paper-api.alpaca.markets/v2/options/contracts"
)


async def _contract_open_interest(session, redis_client, contract: str):
    """Contracts outstanding for one option, or None.

    The snapshot endpoint this collector polls does not carry open interest.
    Measured across 300 contracts it returns dailyBar, latestQuote, latestTrade,
    minuteBar and prevDailyBar and nothing else, so `snapshot.get("openInterest")`
    was None every time -- and with it `volume_oi_ratio`, which the enricher
    computes, the event model declares and the flow board was meant to rank on.
    Across 1,828 options events in 24 hours, exactly zero carried either.

    The figure does exist, one endpoint over: 28 of 28 near-the-money NVDA
    contracts return real open interest. It is fetched per contract rather than
    per underlying because a full chain is thousands of rows, and it is asked
    only for contracts that have already cleared the size and premium gate --
    roughly 1,400 distinct contracts a day, once each, against a cache.

    Why this matters for what the board shows: ranked by premium alone the flow
    is 89 deep-in-the-money contracts to 2 far out-of-the-money ones, because
    premium is dominated by intrinsic value and a deep ITM contract is a
    delta-one substitute rather than a directional bet. Volume against open
    interest is the standard discriminator and does not have that bias: a ratio
    above 1 means more contracts changed hands today than were outstanding at
    the start of it, which cannot be closing flow alone.
    """
    if not contract:
        return None
    key = f"{_OPTION_OI_PREFIX}{contract}"
    raw = getattr(redis_client, "raw", None) if redis_client is not None else None

    if raw is not None:
        try:
            cached = await raw.get(key)
            if cached is not None:
                text = cached.decode() if isinstance(cached, bytes) else str(cached)
                # "none" is a real answer -- the provider has no figure for this
                # contract -- and is cached so it is not re-asked all session.
                if text == "none":
                    return None
                return int(float(text))
        except Exception as _exc:
            swallowed("collector_tradfi.option_oi_cache", _exc, logger)

    value = None
    _fired("options.open_interest.asked")
    try:
        async with session.get(f"{_ALPACA_CONTRACTS_URL}/{contract}") as resp:
            if resp.status == 200:
                body = await resp.json()
                oi = body.get("open_interest")
                if oi is not None:
                    value = int(float(oi))
            elif resp.status in (401, 403, 429):
                # Not an answer about this contract. Left uncached so it is
                # retried, rather than recording a rate limit as a fact.
                return None
    except Exception as _exc:
        swallowed("collector_tradfi.option_oi_fetch", _exc, logger, detail=contract)
        return None

    if raw is not None:
        try:
            await raw.set(key, "none" if value is None else str(value), ex=_OPTION_OI_TTL_SEC)
        except Exception as _exc:
            swallowed("collector_tradfi.option_oi_store", _exc, logger)
    if value is not None:
        _fired("options.open_interest.resolved")
    return value


def _large_option_prints(snapshots: dict) -> list:
    """(contract, time, contracts traded) of each contract's last trade of $50,000 or more."""
    out = []
    for contract, snapshot in snapshots.items():
        trade = snapshot.get("latestTrade") or {}
        size = float(trade.get("s") or 0.0)
        if float(trade.get("p") or 0.0) * size * 100.0 >= ofl.MIN_EXTRINSIC_USD:
            out.append((contract, _option_trade_time(trade), size))
    return out


def _larger_order(contract: str, trade: dict, wanted: bool, legs: set) -> dict:
    """SPREAD_LEGS_NAMED: that the exchange reported the trade as part of a larger order, or that another contract traded the same number with it."""
    if not wanted:
        return {}
    mark = "exchange" if stock_trades.leg_condition(trade.get("c")) else "matched" if contract in legs else None
    return {"larger_order": mark} if mark else {}


async def _option_trade_is_new(redis_client, contract: str, fingerprint: str) -> bool:
    """Whether this contract's last trade differs from the one already seen.

    Redis-backed so a restart does not republish the entire chain. Falls back
    to the in-process map when Redis is unavailable, which is worse than Redis
    and much better than republishing everything on every poll.
    """
    key = f"sentinel:options:last_trade:{contract}"
    if redis_client is not None and getattr(redis_client, "raw", None) is not None:
        try:
            # SET NX returns None when the key exists, so an unchanged trade is
            # a single round trip and no write.
            stored = await redis_client.raw.get(key)
            if stored is not None:
                stored = stored.decode("utf-8") if isinstance(stored, bytes) else str(stored)
                if stored == fingerprint:
                    return False
            await redis_client.raw.set(key, fingerprint, ex=_OPTION_FINGERPRINT_TTL_SEC)
            return True
        except Exception as _exc:
            swallowed("collector_tradfi._option_trade_is_new", _exc)

    if _last_option_trade.get(contract) == fingerprint:
        return False
    _last_option_trade[contract] = fingerprint
    return True


async def _forget_option_trade(redis_client, contract: str) -> None:
    """Undoes the "seen" mark for a trade that was not sent. It is set before the size and age filters, so it cannot wait for the
    send; instead a failed send takes it back."""
    _last_option_trade.pop(contract, None)
    raw = getattr(redis_client, "raw", None)
    if raw is None:
        return
    try:
        await raw.delete(f"sentinel:options:last_trade:{contract}")
    except Exception as exc:
        swallowed("collector_tradfi.forget_option_trade", exc)


# Contracts expire and the chain rolls, so a fingerprint outlives its usefulness
# quickly. Two days spans a weekend without holding a quarter of stale keys.
_OPTION_FINGERPRINT_TTL_SEC = 2 * 86400


def _prune_option_fingerprints() -> None:
    """Drops the oldest half once the map gets large.

    Insertion order is preserved by dict, so the oldest entries are the ones
    whose contracts stopped trading -- expired, or rolled off the chain.
    """
    if len(_last_option_trade) <= _MAX_OPTION_FINGERPRINTS:
        return
    for key in list(_last_option_trade)[: len(_last_option_trade) // 2]:
        _last_option_trade.pop(key, None)


# SEC fair-access requires a User-Agent naming the requester with a contact
# address they read. The collector-filings service takes the same variable, so
# one setting covers both SEC callers.
# How long to wait for EDGAR. Measured: 0.3s to 5.5s on a sound connection.
SEC_FORM4_TIMEOUT_SEC = int(os.getenv("SEC_FORM4_TIMEOUT_SEC", "30"))

SEC_USER_AGENT = os.getenv(
    "SEC_USER_AGENT", "Sentinel-Intelligence-Platform/1.0 research@sentinel.local"
)


# Floor for the EPS surprise denominator.
#
# A nickel. Consensus below this is statistically indistinguishable from zero
# for percentage purposes, and dividing by it turns a small absolute miss into a
# four-figure percentage.
MIN_EPS_SURPRISE_DENOMINATOR = 0.05


# ── ALPACA OPTIONS FLOW (REST POLLING) ────────────────────────────────────────

_OPTION_DAILY_UPSERT = """
    INSERT INTO option_daily (ticker, day, call_volume, put_volume, put_call_ratio, iv_skew,
                              atm_iv, skew_expiry_days, cp_iv_spread, cp_pairs, whole_chain, updated_at)
    VALUES ($1, $2::date, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, NOW())
    ON CONFLICT (ticker, day) DO UPDATE SET
        call_volume = COALESCE(EXCLUDED.call_volume, option_daily.call_volume),
        put_volume = COALESCE(EXCLUDED.put_volume, option_daily.put_volume),
        put_call_ratio = COALESCE(EXCLUDED.put_call_ratio, option_daily.put_call_ratio),
        iv_skew = COALESCE(EXCLUDED.iv_skew, option_daily.iv_skew),
        atm_iv = COALESCE(EXCLUDED.atm_iv, option_daily.atm_iv),
        skew_expiry_days = COALESCE(EXCLUDED.skew_expiry_days, option_daily.skew_expiry_days),
        cp_iv_spread = COALESCE(EXCLUDED.cp_iv_spread, option_daily.cp_iv_spread),
        cp_pairs = COALESCE(EXCLUDED.cp_pairs, option_daily.cp_pairs),
        whole_chain = TRUE,
        updated_at = NOW()
"""


# The largest chains (SPY, QQQ) list about 10,000 contracts, 1,000 to a page.
OPTION_CHAIN_MAX_PAGES = 15
OPTION_PAGE_GAP_SEC = 0.3


async def read_option_chain(session, ticker: str) -> tuple[int, dict, bool, str]:
    """(status, snapshots, complete, error text) for every contract of one name.

    Until 24 Dec 2026 only the first page was read. Pages run in symbol order, nearest expiry first and calls before puts, so an
    active name's put/call volume, skew and large prints came from its first week or two. option_daily.whole_chain marks the rows since."""
    url = f"https://data.alpaca.markets/v1beta1/options/snapshots/{ticker}?limit=1000"
    chain: dict = {}
    token = ""
    for page in range(OPTION_CHAIN_MAX_PAGES):
        if page:
            await asyncio.sleep(OPTION_PAGE_GAP_SEC)
            await api_pace.slot(api_pace.ALPACA_OPTIONS)        # the first page never waits
        async with session.get(f"{url}&page_token={quote_plus(token)}" if token else url) as resp:
            if resp.status != 200:
                return (200 if page else resp.status), chain, False, await resp.text()
            body = await resp.json()
        chain.update(body.get("snapshots") or {})
        token = body.get("next_page_token") or ""
        if not token:
            return 200, chain, True, ""
    return 200, chain, False, ""


async def _record_option_positioning(redis_client, ticker: str, snapshots: dict) -> None:
    """Put/call volume for today's session plus IV skew and call-put IV spread,
    to Redis for the live thesis and to option_daily for good. `snapshots` is
    the whole chain: a ratio over part of it is a different measure."""
    now_ny = datetime.now(ZoneInfo("America/New_York"))
    today = now_ny.date()
    parsed = {c: parse_occ_option_symbol(c) or {} for c in snapshots}
    pos = summarize_positioning(
        ((parsed[c].get("option_type", "CALL"), s) for c, s in snapshots.items()),
        day=today.isoformat(),
    ) or {}

    iv = iv_measures(((parsed[c], s) for c, s in snapshots.items()), today) or {}
    pos.update(iv)
    if not pos:
        return
    pos["as_of"] = datetime.now(timezone.utc).isoformat()
    await redis_client.raw.set(positioning_key(ticker), json.dumps(pos), ex=POSITIONING_TTL_SEC)

    from shared.db import get_timescale
    db = await get_timescale()
    await db.execute(
        _OPTION_DAILY_UPSERT, ticker.upper(), today,
        pos.get("call_volume"), pos.get("put_volume"), pos.get("put_call_ratio"),
        iv.get("iv_skew"), iv.get("atm_iv"), iv.get("skew_expiry_days"),
        iv.get("cp_iv_spread"), iv.get("cp_pairs"),
    )


async def _options_opening_loop(session, producer: SentinelProducer, redis_client) -> None:
    """Each session morning: which of yesterday's bought prints opened a
    position. Open interest is published overnight, so the morning figure
    includes the print's own day; a rise of at least half its size means the
    buyer opened rather than closed (shared/utils/options_flow.py). Each
    confirmation is published as an options_flow event stamped now, tagged
    opening_confirmed, so the study measures from when it was knowable."""
    raw = redis_client.raw
    while True:
        try:
            now_ny = datetime.now(ZoneInfo("America/New_York"))
            if now_ny.weekday() < 5 and (now_ny.hour, now_ny.minute) >= (9, 35) and now_ny.hour < 16:
                for contract, blob in (await raw.hgetall(ofl.PENDING_OI_KEY) or {}).items():
                    contract = contract.decode() if isinstance(contract, bytes) else contract
                    item = json.loads(blob)
                    traded = datetime.fromisoformat(item["trade_at"]).astimezone(ZoneInfo("America/New_York")).date()
                    if traded >= now_ny.date():
                        continue
                    oi_after = await _contract_open_interest(session, redis_client, contract)
                    verdict = ofl.opened(item.get("oi_before"), oi_after, float(item.get("size") or 0))
                    if verdict is None and (now_ny.date() - traded).days <= ofl.PENDING_MAX_AGE_DAYS:
                        continue
                    if verdict:
                        payload = {k: v for k, v in item.items() if k not in ("oi_before", "trade_at")}
                        payload.update(opening_confirmed=True, open_interest=oi_after, oi_before=item.get("oi_before"),
                                       traded_at=item["trade_at"])
                        event = RawEvent(source="alpaca_options", occurred_at=datetime.now(timezone.utc),
                                         raw_payload=payload)
                        await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=item.get("ticker"))
                    await raw.hdel(ofl.PENDING_OI_KEY, contract)
        except Exception as e:
            swallowed("collector.tradfi.options_opening", e, logger)
        await asyncio.sleep(30 * 60)


# The free feed's trades are 15 minutes late, so a shorter sleep buys no freshness; it
# buys coverage. latestTrade shows a trade only until the contract's next one: replayed
# against the full trade history of nine sessions (5 Nov 2026), on contracts with a
# stored print, a 163-second cycle catches 12-17% fewer prints than the 84-second cycle
# a 60-second sleep gives, and a 313-second cycle 25-33% fewer. The tape's quotes must
# also sit close to the prints they classify: a midpoint read needs one within 60
# seconds, which at this cycle roughly three prints in four have. 300 was set on 4 Nov
# and replaced with this on 5 Nov before it saw a session. Compare with
# scripts/options_poll_compare.py.
OPTIONS_POLL_SLEEP_SEC = int(os.getenv("OPTIONS_POLL_SLEEP_SEC", "150"))


async def poll_options(producer: SentinelProducer, redis_client):
    """
    Polls Alpaca's options snapshot API for the watched symbols.
    Filters for large transactions and pipes raw events to Kafka.
    """
    ALPACA_API_KEY = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not ALPACA_API_KEY or not ALPACA_SECRET_KEY:
        logger.warning("Alpaca API credentials missing. Options flow collector will be disabled.")
        return

    headers = {
        "APCA-API-KEY-ID": ALPACA_API_KEY,
        "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY,
        "accept": "application/json"
    }

    session_timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=session_timeout, headers=headers,
                                     connector=_dns_cached_connector()) as session:
        safe_create_task(_options_opening_loop(session, producer, redis_client), name="options-opening")
        # Quotes as polled, so a delayed print meets the quote of its own moment.
        tape = ofl.QuoteTape()
        while True:
            total_sweeps = 0
            # Contracts this cycle actually looked at, counted here because the
            # heartbeat below cannot otherwise know it. See the note there.
            contracts_seen = 0
            chains_read = chains_whole = 0
            cycle_started = asyncio.get_running_loop().time()
            try:
                # Newest first: the chains below are polled for the first 50 only.
                raw_symbols = await redis_client.raw.zrevrange(REDIS_EQUITIES_KEY, 0, -1)
                raw_symbols = [s.decode() if isinstance(s, bytes) else s for s in raw_symbols] if raw_symbols else []
                symbols = [
                    s.upper().strip() for s in raw_symbols
                    if s and not (s.endswith("USDT") or s.endswith("USD") or "-" in s or "_" in s)
                ]

                if not symbols:
                    symbols = ["AAPL", "TSLA", "MSFT", "NVDA", "AMZN"]

                for ticker in symbols[:50]:
                    status, snapshots, complete, text = await read_option_chain(session, ticker)
                    if status == 200:
                        if not snapshots:
                            continue
                        chains_read += 1
                        chains_whole += complete

                        # The day's call and put volume across the chain, for
                        # the put/call positioning the evidence layer reads,
                        # and the chain's IV skew and call-put IV spread.
                        try:
                            if complete:
                                await _record_option_positioning(redis_client, ticker, snapshots)
                            else:
                                _collector_metrics("collector-tradfi").upstream_error("alpaca_option_chain_partial")
                        except Exception as e:
                            swallowed("collector.tradfi.options_positioning", e, logger)

                        count = 0
                        try:
                            spot = parse_quote(await redis_client.raw.get(quote_key(ticker)))
                        except Exception as e:
                            spot = None
                            swallowed("collector.tradfi.options_spot", e, logger)
                        polled_at = datetime.now(timezone.utc)
                        for contract, snapshot in snapshots.items():
                            lq = snapshot.get("latestQuote") or {}
                            if lq and ((snapshot.get("dailyBar") or {}).get("v") or 0) > 0:
                                tape.record(contract, _option_trade_time(lq) or polled_at, lq.get("bp"), lq.get("ap"))
                        name_legs = switches.set_on(switches.SPREAD_LEGS_NAMED)
                        legs = stock_trades.matched_legs(_large_option_prints(snapshots)) if name_legs else set()
                        for contract, snapshot in snapshots.items():
                            contracts_seen += 1
                            latest_trade = snapshot.get("latestTrade")
                            if not latest_trade:
                                continue

                            # Alpaca's market-data API abbreviates: a trade is
                            # {"c","p","s","t","x"}, not {"price","size"}. Reading
                            # the long names returned None for every contract, so
                            # `float(None or 0.0)` made every option trade worth
                            # zero dollars and the filter below could never pass.
                            #
                            # Measured against the live endpoint: 99 of 100 NVDA
                            # contracts carry a latestTrade, and the maximum
                            # premium across all of them computed as $0.00. The
                            # poller has reported "Checked 50 equity tickers |
                            # Sweeps published: 0" on every cycle since it was
                            # written, with no error, because a parse that yields
                            # zero is indistinguishable from a quiet market.
                            #
                            # Downstream this is why options_flow has never been
                            # produced, and why rule_options_darkpool_surge and
                            # rule_insider_options_convergence have never fired --
                            # both trigger on event types nothing emits, while
                            # _enrich_options_flow sits fully implemented and has
                            # never received a single event.
                            price = float(
                                latest_trade.get("p", latest_trade.get("price")) or 0.0
                            )
                            size = float(
                                latest_trade.get("s", latest_trade.get("size")) or 0.0
                            )
                            premium = price * size * 100.0
                            occ = parse_occ_option_symbol(contract) or {}
                            # The money paid for direction: premium above
                            # intrinsic value (shared/utils/options_flow.py).
                            # Deep in-the-money prints, mostly intrinsic,
                            # filled the board without saying anything about
                            # where the buyer thinks the stock goes.
                            extrinsic = ofl.extrinsic_premium(
                                price, size, occ.get("option_type", "CALL"), occ.get("strike"), spot)

                            # Money spent, not contract count. `or size >= 100`
                            # let 100 contracts at $0.05 -- $500 of premium --
                            # through as a sweep, and most of the panel was that.
                            # Extrinsic where the spot is known, total otherwise.
                            if (extrinsic if extrinsic is not None else premium) >= ofl.MIN_EXTRINSIC_USD:
                                # One fill, published once.
                                #
                                # latestTrade is the contract's last trade,
                                # so it does not change between polls unless
                                # the contract trades again -- and this loop
                                # republished it every cycle regardless. The
                                # macro collector had the identical defect
                                # against the identical Alpaca field and was
                                # fixed with a fingerprint; this path was
                                # missed.
                                #
                                # Measured over 24 hours: 15,970 options
                                # events carrying 1,392 distinct contracts,
                                # 91.3% duplicates, one contract published
                                # 200 times. Every copy was scored,
                                # correlated and counted, so a single
                                # $5.8m TEX sweep became 200 anomalies at a
                                # score of 1.000.
                                #
                                # The trade's own timestamp is the identity:
                                # a genuine new fill carries a new one, and
                                # the price and size are included so a
                                # feed that omits the timestamp still
                                # deduplicates on the trade itself.
                                trade_fp = "|".join(str(x) for x in (
                                    latest_trade.get("t") or latest_trade.get("timestamp"),
                                    price,
                                    size,
                                ))
                                # Kept in Redis rather than process memory.
                                #
                                # The in-process map meant every restart
                                # republished the whole chain once -- 36
                                # events per deploy. The aviation gap
                                # detector had the identical shape earlier
                                # in this audit, where 462 of 464 events
                                # turned out to be redeploys re-emitting a
                                # backlog, and the fix there was the same
                                # move.
                                #
                                # A miss falls through and publishes, which
                                # is the safe direction: a duplicate costs
                                # a row, a false suppression loses a fill.
                                if not await _option_trade_is_new(redis_client, contract, trade_fp):
                                    continue

                                # When the fill happened, not when this poll saw it.
                                # latestTrade is the contract's last print, which at
                                # the open is often yesterday's: stamped now(), it was
                                # published as this morning's sweep.
                                trade_at = _option_trade_time(latest_trade)
                                if trade_at is not None and (
                                    datetime.now(timezone.utc) - trade_at
                                ).total_seconds() > OPTION_TRADE_MAX_AGE_SEC:
                                    continue

                                parsed = occ
                                opt_type = parsed.get("option_type", "CALL")
                                strike_val = parsed.get("strike")
                                expiry_val = parsed.get("expiry")
                                quote = snapshot.get("latestQuote") or {}
                                quote_at = _option_trade_time(quote) if quote else None
                                # The quote that stood when the print happened, from the
                                # tape; the snapshot's own quote is fifteen minutes newer.
                                then = tape.at(contract, trade_at) if trade_at is not None else None
                                if then is not None:
                                    side = ofl.aggressor(price, then[0], then[1], trade_at, then[2])
                                else:
                                    side = ofl.aggressor(price, quote.get("bp"), quote.get("ap"), trade_at, quote_at)
                                _fired("options.side.classified" if side else "options.side.unknown")
                                if not side:
                                    if then is None:
                                        _fired("options.side.unknown.no_tape")
                                    else:
                                        _fired("options.side.unknown." + ofl.side_miss_reason(then[0], then[1], trade_at, then[2]))
                                greeks_val = snapshot.get("greeks") or {}
                                iv_val = snapshot.get("impliedVolatility") if snapshot.get("impliedVolatility") is not None else snapshot.get("implied_volatility")
                                oi_val = snapshot.get("openInterest") if snapshot.get("openInterest") is not None else snapshot.get("open_interest")
                                # The snapshot has never carried it on this
                                # feed; the contracts endpoint does. Asked
                                # only now, after the trade has cleared both
                                # the novelty check and the size gate, so
                                # the lookup is bounded by contracts that
                                # actually traded in size.
                                if oi_val is None:
                                    oi_val = await _contract_open_interest(
                                        session, redis_client, contract
                                    )

                                event = RawEvent(
                                    source="alpaca_options",
                                    occurred_at=trade_at or datetime.now(timezone.utc),
                                    raw_payload={
                                        "ticker": ticker,
                                        "option_symbol": contract,
                                        "price": price,
                                        "volume": size,
                                        "size": size,
                                        "premium_usd": premium,
                                        "option_type": opt_type,
                                        "strike": strike_val,
                                        "expiry": expiry_val,
                                        "implied_volatility": float(iv_val) if iv_val is not None else None,
                                        "open_interest": int(oi_val) if oi_val is not None else None,
                                        "greeks": greeks_val,
                                        "underlying_price": spot,
                                        "extrinsic_premium_usd": round(extrinsic, 2) if extrinsic is not None else None,
                                        "intrinsic_share": ofl.intrinsic_share(price, opt_type, strike_val, spot),
                                        "aggressor": side,
                                        **_larger_order(contract, latest_trade, name_legs, legs),
                                    }
                                )
                                try:
                                    await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=ticker)
                                except Exception:
                                    await _forget_option_trade(redis_client, contract)
                                    raise
                                # Bought (or side unknown) with open interest
                                # on record: checked next morning for an opening.
                                if oi_val is not None and side != "sell" and trade_at is not None:
                                    try:
                                        await redis_client.raw.hset(ofl.PENDING_OI_KEY, contract, json.dumps(
                                            {**event.raw_payload, "oi_before": int(oi_val),
                                             "trade_at": trade_at.isoformat()}, default=str))
                                    except Exception as e:
                                        swallowed("collector.tradfi.options_pending_oi", e, logger)
                                _collector_metrics("collector-tradfi").ingested()
                                count += 1
                                total_sweeps += 1

                        if count > 0:
                            logger.info(f"Published {count} options flow events for {ticker} to Kafka.")
                    else:
                        if status in (401, 403):
                            logger.warning(f"Alpaca Options API returned HTTP {status} (Subscription level restricted). Throttling retry 10m.")
                            await asyncio.sleep(600)
                            break
                        else:
                            logger.error(f"Alpaca API options snapshots for {ticker} returned {status}: {text}")

                await record_share(redis_client, "option_chains", chains_whole, chains_read)
                _prune_option_fingerprints()
                tape.prune(datetime.now(timezone.utc))
                # "Contracts tracked" reported `len(_last_option_trade)`, which
                # is the IN-PROCESS FALLBACK map -- populated only when Redis is
                # unavailable. With Redis healthy it is empty by design, so the
                # heartbeat printed "Contracts tracked: 0" on every cycle while
                # 3,018 contract fingerprints sat in Redis doing their job. A
                # number that reads as "tracking nothing" when tracking is
                # working is worse than no number: it describes which branch the
                # code took, not what the collector saw.
                logger.info(
                    "⏱️ Options Poller Heartbeat: Checked %s equity tickers | "
                    "Large prints published: %s | Contracts seen: %s%s",
                    len(symbols[:50]), total_sweeps, contracts_seen,
                    f" | fallback map: {len(_last_option_trade)}" if _last_option_trade else "",
                )
            except Exception as e:
                logger.error(f"Error in Options flow collector: {e}", exc_info=True)

            # Following pages takes time: past the 13 seconds the first pages used, it comes out of the sleep, so the cycle keeps its length.
            extra = asyncio.get_running_loop().time() - cycle_started - 13
            await asyncio.sleep(max(30.0, OPTIONS_POLL_SLEEP_SEC - max(0.0, extra)))


async def run_polling(producer: SentinelProducer, redis_client):
    # force_close, because the connection is not worth keeping.
    #
    # This session lives for the life of the process and polls SEC once a
    # minute. A keep-alive connection idle for sixty seconds is routinely closed
    # at the far end, and aiohttp then hands the next request a socket nobody is
    # listening on -- which does not fail, it hangs, until the timeout fires.
    #
    # That is the whole of the "intermittent EDGAR feed": measured from inside
    # this container, three requests down a reused pool at the poller's own
    # cadence gave one TimeoutError and two successes, and the same three with
    # force_close gave three successes in 0.3s, 1.4s and 0.4s. A direct request
    # outside the pool returns 23,122 bytes in 2.7 seconds, and the User-Agent
    # is accepted -- so SEC was never the problem.
    #
    # Reuse buys nothing at one request a minute. The handshake costs
    # milliseconds; the stale socket cost nine days of insider data.
    connector = aiohttp.TCPConnector(limit=5, ttl_dns_cache=300, force_close=True)
    async with aiohttp.ClientSession(connector=connector) as session:
        while True:
            await asyncio.gather(
                poll_form4(session, producer, redis_client),
            )
            await asyncio.sleep(60)


# ── FINNHUB EARNINGS CALENDAR (REST POLLING) ──────────────────────────────────

EARNINGS_LOOKBACK_DAYS = 2
EARNINGS_WINDOW_DAYS = 2
EARNINGS_CALL_SPACING_SEC = 1.0


async def poll_finnhub_earnings(producer: SentinelProducer, redis_client):
    """
    Polls Finnhub's /calendar/earnings endpoint daily.
    - Deduplicates via Redis (sentinel:seen:earnings:{symbol}:{date}).
    - Auto-injects T-minus-N day upcoming earnings tickers into sentinel:watched:equities.
    - Emits EARNINGS_REPORT (pre-announcement) or EARNINGS_SURPRISE (post-actual).
    All cadence, lookahead, and surprise thresholds are configurable via env vars.
    """
    import time as _time

    poll_interval = int(os.getenv("EARNINGS_POLL_SECONDS", "3600"))
    lookahead_days = int(os.getenv("EARNINGS_LOOKAHEAD_DAYS", "7"))
    watchlist_inject_days = int(os.getenv("EARNINGS_WATCHLIST_INJECT_DAYS", "3"))

    session_timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=session_timeout, connector=_dns_cached_connector()) as session:
        while True:
            try:
                today = datetime.now(timezone.utc).date()
                # From two days back: an after-close result is posted once the UTC date has turned, and a Friday's can wait for Saturday. In
                # short windows, because a full earnings week overruns the source's row limit (earnings_estimates.py).
                start = today - timedelta(days=EARNINGS_LOOKBACK_DAYS)
                from_date, to_date = start.isoformat(), (today + timedelta(days=lookahead_days)).isoformat()

                url = "https://finnhub.io/api/v1/calendar/earnings"
                earnings_list = []
                while start.isoformat() <= to_date:
                    stop = min(start + timedelta(days=EARNINGS_WINDOW_DAYS - 1), today + timedelta(days=lookahead_days))
                    params = {"from": start.isoformat(), "to": stop.isoformat(), "token": FINNHUB_API_KEY}
                    await api_pace.slot(api_pace.FINNHUB)
                    async with session.get(url, params=params) as resp:
                        if resp.status != 200:
                            text = await resp.text()
                            logger.error(f"Finnhub earnings API returned {resp.status}: {text[:200]}")
                            _collector_metrics("collector-tradfi").upstream_error("finnhub_earnings")
                        else:       # one refused window does not cost the others
                            earnings_list += (await resp.json()).get("earningsCalendar") or []
                    start = stop + timedelta(days=1)
                    await asyncio.sleep(EARNINGS_CALL_SPACING_SEC)
                if not earnings_list:
                    logger.debug("Finnhub earnings calendar returned empty results.")
                    await asyncio.sleep(poll_interval)
                    continue

                emit_count = 0
                watchlist_count = 0
                for entry in earnings_list:
                    symbol = (entry.get("symbol") or "").upper().strip()
                    report_date = entry.get("date", "")
                    if not symbol or not report_date:
                        continue

                    dedup_key = f"sentinel:seen:earnings:{symbol}:{report_date}"
                    eps_actual = entry.get("epsActual")
                    if eps_actual is None and report_date < today.isoformat():
                        continue        # a past date still waiting for its result is not an upcoming report
                    eps_estimate = entry.get("epsEstimate")
                    revenue_actual = entry.get("revenueActual")
                    revenue_estimate = entry.get("revenueEstimate")
                    hour = entry.get("hour", "")

                    fingerprint = f"{eps_actual}:{revenue_actual}"
                    existing = await redis_client.raw.get(dedup_key)
                    if existing:
                        existing_str = existing.decode() if isinstance(existing, bytes) else str(existing)
                        if existing_str == fingerprint:
                            continue

                    # A percentage surprise divided by a near-zero estimate
                    # measures the estimate, not the miss.
                    #
                    # The only guard was `eps_estimate != 0`, so an estimate of
                    # $0.0051 passed it. Live rows:
                    #
                    #   SECZ  actual -2.37   estimate 0.0051  ->  <span> -46,570.6%
                    #   RRGB  actual  0.12   estimate 0.0034  ->   +3,429.4%
                    #   MLCI  actual -0.37   estimate 0.0102  ->   -3,727.5%
                    #
                    # None of those describe the size of a miss; they describe
                    # how close a consensus sat to zero. 70 of 101 surprises
                    # cleared the radar agent's 10% gate on this arithmetic.
                    #
                    # The denominator is floored at a nickel, which bounds the
                    # artifact without discarding a real miss, and the absolute
                    # difference is published beside it so a consumer can judge
                    # magnitude directly rather than inferring it from a ratio.
                    eps_surprise_pct = None
                    eps_surprise_abs = None
                    if eps_actual is not None and eps_estimate is not None:
                        try:
                            actual_f = float(eps_actual)
                            estimate_f = float(eps_estimate)
                        except (TypeError, ValueError):
                            actual_f = estimate_f = None
                        if actual_f is not None:
                            eps_surprise_abs = round(actual_f - estimate_f, 4)
                            denominator = max(abs(estimate_f), MIN_EPS_SURPRISE_DENOMINATOR)
                            eps_surprise_pct = ((actual_f - estimate_f) / denominator) * 100.0

                    has_actual = eps_actual is not None
                    trade_type = "EARNINGS_SURPRISE" if has_actual else "EARNINGS_REPORT"

                    mcap_floor_b = float(os.getenv("EARNINGS_MCAP_FLOOR_B", "500"))
                    try:
                        report_dt = datetime.strptime(report_date, "%Y-%m-%d").date()
                        days_until = (report_dt - today).days
                        if 0 <= days_until <= watchlist_inject_days:
                            mcap_b = None
                            mcap_cache_key = f"sentinel:mcap:{symbol}"
                            try:
                                cached_mcap = await redis_client.raw.get(mcap_cache_key)
                                if cached_mcap:
                                    mcap_b = float(cached_mcap)
                                else:
                                    profile_url = "https://finnhub.io/api/v1/stock/profile2"
                                    await api_pace.slot(api_pace.FINNHUB)
                                    async with session.get(profile_url, params={"symbol": symbol, "token": FINNHUB_API_KEY}) as profile_resp:
                                        if profile_resp.status == 200:
                                            profile_data = await profile_resp.json()
                                            mcap_raw = profile_data.get("marketCapitalization", 0)
                                            # Finnhub reports this in the currency
                                            # of the primary listing, and the floor
                                            # below is 500 billion DOLLARS. TSM's
                                            # profile resolves to Taiwan and reads
                                            # 61,719,038 million TWD, which clears a
                                            # 500bn floor by a factor of 123 -- so a
                                            # non-USD listing could inject itself
                                            # into the watchlist on its exchange
                                            # rate rather than its size. Every
                                            # currency weaker than the dollar fails
                                            # this way, which is most of them.
                                            currency = str(
                                                profile_data.get("currency") or ""
                                            ).strip().upper()
                                            if currency and currency != "USD":
                                                mcap_b = 0.0
                                            else:
                                                mcap_b = float(mcap_raw) / 1000.0 if mcap_raw else 0.0
                                                await redis_client.raw.set(mcap_cache_key, str(mcap_b), ex=86400)
                                        elif profile_resp.status == 429:
                                            logger.debug(f"Finnhub rate limited during mcap lookup for {symbol}")
                                            mcap_b = None
                                        else:
                                            mcap_b = 0.0
                            except Exception as mcap_err:
                                logger.debug(f"Market cap lookup failed for {symbol}: {mcap_err}")

                            if mcap_b is not None and mcap_b >= mcap_floor_b:
                                await redis_client.raw.zadd(
                                    REDIS_EQUITIES_KEY,
                                    mapping={symbol: _time.time()},
                                )
                                await redis_client.raw.zremrangebyrank(REDIS_EQUITIES_KEY, 0, WATCHLIST_TRIM_STOP)
                                watchlist_count += 1
                                logger.debug(f"Earnings watchlist inject: {symbol} (mcap ${mcap_b:.0f}B >= ${mcap_floor_b:.0f}B floor)")
                            elif mcap_b is not None:
                                logger.debug(f"Earnings watchlist skip: {symbol} (mcap ${mcap_b:.0f}B < ${mcap_floor_b:.0f}B floor)")
                    except (ValueError, TypeError) as _exc:
                        swallowed("collector_tradfi.poll_finnhub_earnings", _exc)

                    earnings_context = {
                        "report_date": report_date,
                        "session": hour,
                        "eps_estimate": float(eps_estimate) if eps_estimate is not None else None,
                        "eps_actual": float(eps_actual) if eps_actual is not None else None,
                        "eps_surprise_pct": round(eps_surprise_pct, 2) if eps_surprise_pct is not None else None,
                            "eps_surprise_abs": eps_surprise_abs,
                        "revenue_estimate": float(revenue_estimate) if revenue_estimate is not None else None,
                        "revenue_actual": float(revenue_actual) if revenue_actual is not None else None,
                        "trade_type": trade_type,
                        "ts": datetime.now(timezone.utc).isoformat(),
                    }
                    try:
                        await redis_client.raw.set(
                            entity_cache_key("sentinel:earnings", symbol),
                            json.dumps(earnings_context),
                            ex=604800,
                        )
                    except Exception as re:
                        logger.debug(f"Redis earnings cache write for {symbol}: {re}")

                    # Published only for an instrument the platform prices. The
                    # calendar lists every filer reporting this week, and of 173
                    # tickers with earnings events in the thirty days to 4
                    # October, 5 had a quote -- NKE, COST, DAL, AZO, FDX. The
                    # context above is still cached for every symbol, because the
                    # block-trade enricher reads it for earnings proximity.
                    try:
                        priced = bool(await redis_client.raw.exists(quote_key(symbol)))
                    except Exception as _exc:
                        swallowed("collector_tradfi.earnings_quote_check", _exc)
                        priced = True
                    if not priced:
                        dropped(
                            "collector_tradfi.earnings_unpriced",
                            "earnings for a ticker the platform does not quote",
                            logger, variant=trade_type,
                        )
                        _collector_metrics("collector-tradfi").rejected("earnings_unpriced")
                        await redis_client.raw.set(dedup_key, fingerprint, ex=604800)
                        continue

                    event = RawEvent(
                        source="finnhub_earnings",
                        occurred_at=datetime.now(timezone.utc),
                        raw_payload={
                            "ticker": symbol,
                            "trade_type": trade_type,
                            "report_date": report_date,
                            "session": hour,
                            "eps_estimate": float(eps_estimate) if eps_estimate is not None else None,
                            "eps_actual": float(eps_actual) if eps_actual is not None else None,
                            "eps_surprise_pct": round(eps_surprise_pct, 2) if eps_surprise_pct is not None else None,
                            "eps_surprise_abs": eps_surprise_abs,
                            "revenue_estimate": float(revenue_estimate) if revenue_estimate is not None else None,
                            "revenue_actual": float(revenue_actual) if revenue_actual is not None else None,
                        },
                    )
                    await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=symbol)
                    await redis_client.raw.set(dedup_key, fingerprint, ex=604800)   # only once the broker has it
                    _collector_metrics("collector-tradfi").ingested()
                    emit_count += 1

                if emit_count > 0 or watchlist_count > 0:
                    logger.info(
                        f"📅 Earnings Calendar: Emitted {emit_count} events, "
                        f"injected {watchlist_count} tickers into watchlist "
                        f"(window: {from_date} → {to_date})"
                    )

            except Exception as e:
                logger.error(f"Finnhub earnings calendar error: {e}", exc_info=True)

            await asyncio.sleep(poll_interval)


# ── INSTITUTIONAL FIX 4.4 CLIENT ──────────

# The fields that make a market-data message a book rather than a price.
#
# FIX carries MDEntries as a repeating group: each entry opens with 269
# (MDEntryType) and is followed by its own price, size, side and -- on an
# incremental refresh -- what happened to it.
#
#   269  MDEntryType      0 bid, 1 offer, 2 trade, 4 open, 7 high, 8 low
#   270  MDEntryPx        the price of this entry
#   271  MDEntrySize      the size resting at it
#   279  MDUpdateAction   0 New, 1 Change, 2 Delete
#   1023 MDPriceLevel     where in the book it sits
#   278  MDEntryID        the venue's handle for this order
MD_ENTRY_TYPE, MD_ENTRY_PX, MD_ENTRY_SIZE = 269, 270, 271
MD_UPDATE_ACTION, MD_ENTRY_ID, MD_PRICE_LEVEL = 279, 278, 1023
# 55 is the message's symbol in a snapshot and the *entry's* symbol in an
# incremental refresh, which may carry several instruments in one message.
MD_SYMBOL = 55

_MD_ENTRY_FIELDS = {
    MD_ENTRY_PX: "price",
    MD_ENTRY_SIZE: "size",
    MD_ENTRY_ID: "entry_id",
    MD_PRICE_LEVEL: "price_level",
    MD_SYMBOL: "symbol",
}

# Either of these can be the first field of an entry, and which one it is
# depends on the message.
#
# In a snapshot (35=W) the group opens with 269 MDEntryType. In an incremental
# refresh (35=X) it opens with 279 MDUpdateAction and 269 follows it. Starting
# a new entry only on 269 therefore drops the update action of every entry in
# every incremental message -- which is to say every cancellation, which is the
# only field the order-based typologies are defined by.
#
# Found by a test, after writing the parser the other way. It is the same
# defect as the one this function exists to fix, one layer further in.
_MD_ENTRY_OPENERS = {MD_ENTRY_TYPE: "entry_type", MD_UPDATE_ACTION: "update_action"}

MD_ENTRY_TYPE_NAMES = {"0": "bid", "1": "offer", "2": "trade"}
MD_UPDATE_ACTION_NAMES = {"0": "new", "1": "change", "2": "delete"}


def _fix_str(value) -> str:
    return value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)


def _set_md_field(entry: dict, name: str, raw: str) -> None:
    """One field onto an entry, dropping only what cannot be read.

    A malformed price costs that price and not the cancellation beside it: an
    entry that says a resting bid was deleted is still worth carrying when its
    price field is junk.
    """
    if name in ("price", "size"):
        try:
            entry[name] = float(raw)
        except ValueError:
            return
    elif name == "entry_type":
        entry[name] = MD_ENTRY_TYPE_NAMES.get(raw, raw)
    elif name == "update_action":
        entry[name] = MD_UPDATE_ACTION_NAMES.get(raw, raw)
    else:
        entry[name] = raw


def market_data_entries(pairs) -> list:
    """MDEntries from a FIX message's tag/value pairs, in order.

    Pure, and separated from the socket on purpose: it is the part that can be
    wrong, and it is the part a test can reach.

    The client requested `264=0` -- Full Book -- and parsed the reply with
    `fix_msg.get(270) or fix_msg.get(44)`, which takes the first price in the
    message and discards everything else. A bid resting at level five being
    *cancelled* and a trade printing at the touch both arrived downstream as
    `{"ticker": ..., "price": ...}` and were indistinguishable.

    What that threw away is specifically the book. 269 says whether an entry is
    a bid, an offer or a trade; 271 says how much is resting there; and **279
    says whether the entry was added, changed or deleted**. Order-based
    manipulation is defined by cancellations, so a venue was being asked for the
    one field those patterns are made of, and it was dropped in the parser.

    A repeating group has no delimiter, so an entry ends where the next one
    begins: at whichever of 269 or 279 comes round again.
    """
    entries, current = [], None
    for tag, value in pairs or []:
        try:
            tag = int(tag)
        except (TypeError, ValueError):
            parser_skip("collector-tradfi", "market_data_entries")
            continue

        if tag in _MD_ENTRY_OPENERS:
            name = _MD_ENTRY_OPENERS[tag]
            # Seeing an opener the current entry already carries means the
            # group has come round to the next one.
            if current is not None and name in current:
                entries.append(current)
                current = None
            if current is None:
                current = {}
            _set_md_field(current, name, _fix_str(value))
        elif current is not None and tag in _MD_ENTRY_FIELDS:
            _set_md_field(current, _MD_ENTRY_FIELDS[tag], _fix_str(value))

    if current is not None:
        entries.append(current)
    return entries


class InstitutionalFIXClient:
    """
    State Street / Tier-1 Institutional FIX 4.4 & FIXT 1.1 Market Data Client.
    Sends Logon (MsgType=A) & MarketDataRequest (MsgType=V) and processes snapshots (MsgType=W) and
    incremental updates (MsgType=X), streaming order book & trade ticks to Kafka.
    """
    def __init__(self, host: str, port: int, sender_comp_id: str = "SENTINEL_PROD", target_comp_id: str = "STATE_STREET"):
        self.host = host
        self.port = port
        self.sender_comp_id = sender_comp_id
        self.target_comp_id = target_comp_id
        self.is_connected = False

    def build_logon(self) -> bytes:
        import simplefix
        msg = simplefix.FixMessage()
        msg.append_pair(8, "FIX.4.4")
        msg.append_pair(35, "A")  # Logon
        msg.append_pair(49, self.sender_comp_id)
        msg.append_pair(56, self.target_comp_id)
        msg.append_pair(34, "1")  # MsgSeqNum
        msg.append_pair(52, datetime.now(timezone.utc).strftime("%Y%m%d-%H:%M:%S.%f")[:-3])
        msg.append_pair(98, "0")  # EncryptMethod: None
        msg.append_pair(108, "30") # HeartBtInt: 30s
        return msg.encode()

    def build_market_data_request(self, symbols: list) -> bytes:
        import simplefix
        msg = simplefix.FixMessage()
        msg.append_pair(8, "FIX.4.4")
        msg.append_pair(35, "V")  # MarketDataRequest
        msg.append_pair(49, self.sender_comp_id)
        msg.append_pair(56, self.target_comp_id)
        msg.append_pair(34, "2")
        msg.append_pair(52, datetime.now(timezone.utc).strftime("%Y%m%d-%H:%M:%S.%f")[:-3])
        msg.append_pair(262, f"MDR_{int(time.time())}")
        msg.append_pair(263, "1")  # Snapshot + Updates
        msg.append_pair(264, "0")  # Full Book
        msg.append_pair(146, str(len(symbols)))
        for s in symbols:
            msg.append_pair(55, s)
        return msg.encode()

async def run_institutional_fix(producer: SentinelProducer, redis_client):
    """
    Institutional FIX engine loop for watched equities.
    Connects to real institutional FIX venue via TCP socket. If no venue is configured,
    idles in standby mode (publishing zero synthetic quotes to maintain true provenance).
    """
    logger.info("⚡ Institutional FIX 4.4 Engine initialized for watched equities.")
    fix_host = os.getenv("FIX_ENGINE_HOST")
    fix_port_str = os.getenv("FIX_ENGINE_PORT", "9800")
    enable_fix = os.getenv("ENABLE_FIX_CLIENT", "false").lower() in ("true", "1", "yes")

    if not fix_host or not enable_fix:
        logger.info("⚡ FIX 4.4 Engine: No active venue configured (ENABLE_FIX_CLIENT=false). Standby mode active (zero synthetic provenance).")
        while True:
            await asyncio.sleep(60)

    try:
        fix_port = int(fix_port_str)
    except ValueError:
        fix_port = 9800

    while True:
        try:
            raw_watchlist = await redis_client.raw.zrange(REDIS_EQUITIES_KEY, 0, -1)
            symbols = [s.decode() if isinstance(s, bytes) else s for s in raw_watchlist] if raw_watchlist else []
            if not symbols:
                await asyncio.sleep(5)
                continue

            client = InstitutionalFIXClient(fix_host, fix_port)
            logger.info(f"⚡ FIX 4.4 Client connecting to {fix_host}:{fix_port} for {len(symbols)} symbols...")
            reader, writer = await asyncio.open_connection(fix_host, fix_port)
            client.is_connected = True

            # Send FIX Logon & MarketDataRequest
            writer.write(client.build_logon())
            await writer.drain()
            await asyncio.sleep(0.5)

            writer.write(client.build_market_data_request(symbols))
            await writer.drain()

            import simplefix
            parser = simplefix.FixParser()           # one per connection: a message split across two reads was lost
            while client.is_connected:
                raw_data = await reader.read(4096)
                if not raw_data:
                    break
                parser.append_buffer(raw_data)
                while True:
                    fix_msg = parser.get_message()
                    if fix_msg is None:
                        break
                    msg_type = fix_msg.get(35)
                    sym_tag = fix_msg.get(55)
                    price_tag = fix_msg.get(270) or fix_msg.get(44)
                    if sym_tag and price_tag:
                        try:
                            sym = _fix_str(sym_tag)
                            p_val = float(price_tag)
                            # The book, not just the first price in it. A
                            # collector that discards what a venue sent has
                            # made a decision no downstream consumer can undo.
                            entries = market_data_entries(getattr(fix_msg, "pairs", None))
                            event = RawEvent(
                                source="institutional_fix",
                                occurred_at=datetime.now(timezone.utc),
                                raw_payload={
                                    "ticker": sym,
                                    "price": p_val,
                                    "msg_type": _fix_str(msg_type),
                                    "source_protocol": "FIX.4.4",
                                    "md_entries": entries,
                                }
                            )
                            await producer.send(Topics.RAW_TRADFI, event.model_dump(), key=sym)
                            _collector_metrics("collector-tradfi").ingested()
                        except Exception as fe:
                            logger.warning(f"Error parsing FIX message: {fe}")
        except Exception as e:
            logger.debug(f"FIX 4.4 engine connection loop: {e}")

        await asyncio.sleep(10)


# ── PUBSUB WATCHLIST SYNC LISTENER (§0.3) ─────────────────────────────────────

async def _watchlist_pubsub_listener(redis_client, sync_event: asyncio.Event):
    """Subscribes to sentinel:collector:watchlist_sync PubSub channel.
    
    When the API gateway mutates the watchlist, it publishes to this channel.
    We set the sync_event so stream_equities wakes immediately and repoints the
    Finnhub WebSocket subscriptions without waiting for the 60s poll cycle.
    """
    pubsub = redis_client.raw.pubsub()
    await pubsub.subscribe("sentinel:collector:watchlist_sync")
    logger.info("🔔 Watchlist PubSub listener active on sentinel:collector:watchlist_sync")

    try:
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg and msg.get("type") == "message":
                logger.info(f"📡 Watchlist sync signal received: {msg.get('data', b'').decode() if isinstance(msg.get('data'), bytes) else msg.get('data')}")
                sync_event.set()
            await asyncio.sleep(0.1)
    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe("sentinel:collector:watchlist_sync")
        await pubsub.close()


# ── ORCHESTRATION ─────────────────────────────────────────────────────────────

async def _run_historical_backfill(redis_client) -> None:
    """Load split- and dividend-adjusted vendor bars for the tracked universe.

    Runs once per process start and records the outcome in Redis, so the result
    is inspectable rather than only visible in a log line that scrolls away.
    Every failure path here is logged at warning or above: a backfill that
    silently does nothing is indistinguishable from one that was not needed,
    which is the failure mode this codebase has repeatedly produced.
    """
    try:
        from historical_backfill import backfill_bars, DEFAULT_LOOKBACK_DAYS
    except ImportError:
        try:
            from services.collector_tradfi.historical_backfill import (  # type: ignore
                backfill_bars, DEFAULT_LOOKBACK_DAYS,
            )
        except ImportError as e:
            logger.warning("Historical backfill module unavailable: %s", e)
            return

    if os.getenv("ENABLE_HISTORICAL_BACKFILL", "true").lower() not in ("1", "true", "yes"):
        logger.info("Historical backfill disabled by ENABLE_HISTORICAL_BACKFILL.")
        return

    try:
        from shared.db import get_timescale
        db = await get_timescale()
    except Exception as e:
        logger.warning("Historical backfill: no database handle (%s); skipped.", e)
        return

    tickers: list = []
    try:
        raw = getattr(redis_client, "raw", redis_client)
        members = await raw.zrange(REDIS_EQUITIES_KEY, 0, -1)
        tickers = [
            (m.decode("utf-8") if isinstance(m, bytes) else str(m)).upper()
            for m in (members or [])
        ]
    except Exception as e:
        logger.warning("Historical backfill: could not read the watchlist (%s).", e)

    # The instruments signal families point at, so the reaction study can
    # measure them whether or not they are streamed.
    try:
        from shared.utils.signal_families import backfill_universe
        tickers = sorted(set(tickers) | set(backfill_universe()))
    except Exception as e:
        swallowed("collector.tradfi.signal_universe", e, logger)

    if not tickers:
        # A cold platform has no watchlist yet. Seed from the core symbols this
        # collector already reserves capacity for, so the first run produces
        # usable history rather than nothing.
        #
        # This previously referenced BASE_CIK_MAP, which lives in the filings
        # collector and does not exist in this module -- guarded by a
        # `in globals()` check that made the whole fallback dead code. The
        # undefined-name check caught it.
        tickers = list(CORE_EQUITY_SYMBOLS)
    if not tickers:
        logger.info("Historical backfill: no tickers to load yet; will run again on next start.")
        return

    logger.info("Historical backfill starting for %s ticker(s).", len(tickers))
    report = await backfill_bars(db, tickers, timeframe="1Min", lookback_days=DEFAULT_LOOKBACK_DAYS)

    try:
        raw = getattr(redis_client, "raw", redis_client)
        await raw.set(TRADFI_BACKFILL_REPORT_KEY, json.dumps(report, default=str), ex=86400 * 7)
    except Exception as e:
        logger.debug("Could not record backfill report: %s", e)


SIGNAL_BACKFILL_INTERVAL_SEC = 12 * 3600
SIGNAL_BACKFILL_DAYS = 5
# After the start-up backfill, and long enough for a first study to say what it needs.
SIGNAL_BACKFILL_FIRST_DELAY_SEC = 15 * 60


# Every listed, tradable US name, screened for liquidity before it is loaded deep.
VALID_EQUITIES_KEY = "sentinel:equities:valid_set"      # written by collector-radar from Alpaca assets
DAILY_ILLIQUID_KEY = "sentinel:daily_bars:illiquid"
# Weekly. Monthly left a name that turned liquid (a squeeze, a new listing:
# IQMM traded $443M on 7 Oct) without daily bars for up to thirty days; the
# rescreen is ~140 small requests, cheap at any cadence.
ILLIQUID_RECHECK_SEC = 7 * 86400
BREADTH_SCREEN_DAYS = 35
BREADTH_DEEP_CHUNK = 300

_LIQUIDITY_SQL = """
    SELECT ticker, avg(close * volume) AS dv, last(close, day) AS px, count(*) AS n
    FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 40
    GROUP BY ticker
"""
_HAVE_DEEP_SQL = """
    SELECT ticker FROM daily_bars WHERE ticker = ANY($1::text[])
    GROUP BY ticker HAVING min(day) < CURRENT_DATE - 300 OR count(*) >= 200
"""


def _clean_equity(t: str) -> bool:
    return bool(t) and "=" not in t and "-" not in t and not t.endswith("USDT") \
        and t.replace(".", "").isalpha() and len(t) <= 6


def liquid_names(rows, min_price: float, min_dollar_volume: float) -> list:
    """Tickers whose last close and 35-day mean dollar volume clear the floors."""
    out = []
    for r in rows or []:
        try:
            if float(r["px"]) >= min_price and float(r["dv"]) >= min_dollar_volume:
                out.append(str(r["ticker"]).upper())
        except (TypeError, ValueError, KeyError):
            parser_skip("collector-tradfi", "liquid_names")
            continue
    return sorted(out)


async def _breadth_backfill(db, raw, backfill_daily_bars, deep_years: int) -> dict:
    """Five years of daily bars for every listed name liquid enough to trade.

    The cross-sectional model ranked the ~1,900 names the platform happened to
    collect. Alpaca lists ~12,000; most are warrants, units and names nobody
    can trade in size. So: 35 days for every unscreened name, keep those
    clearing the model's own price and dollar-volume floors, and only those go
    five years deep. The rest are rescreened monthly."""
    from shared.utils.factor_model import MIN_FEED_DOLLAR_VOLUME, MIN_PRICE
    from shared.utils.signal_store import DAILY_DEEP_KEY

    dec = lambda m: (m.decode() if isinstance(m, bytes) else str(m)).upper()  # noqa: E731
    listed = {dec(m) for m in (await raw.smembers(VALID_EQUITIES_KEY) or [])}
    deep = {dec(m) for m in (await raw.smembers(DAILY_DEEP_KEY) or [])}
    illiquid = {dec(m) for m in (await raw.smembers(DAILY_ILLIQUID_KEY) or [])}
    probe = sorted(t for t in listed if _clean_equity(t) and t not in deep and t not in illiquid)
    stats = {"listed": len(listed), "screened": len(probe), "liquid": 0, "loaded_deep": 0}
    if not probe:
        return stats
    await backfill_daily_bars(db, probe, lookback_days=BREADTH_SCREEN_DAYS)
    liquid = liquid_names(await db.query(_LIQUIDITY_SQL, probe), MIN_PRICE, MIN_FEED_DOLLAR_VOLUME)
    stats["liquid"] = len(liquid)
    below = sorted(set(probe) - set(liquid))
    if below:
        await raw.sadd(DAILY_ILLIQUID_KEY, *below)
        if await raw.ttl(DAILY_ILLIQUID_KEY) < 0:
            await raw.expire(DAILY_ILLIQUID_KEY, ILLIQUID_RECHECK_SEC)
    for k in range(0, len(liquid), BREADTH_DEEP_CHUNK):
        chunk = liquid[k:k + BREADTH_DEEP_CHUNK]
        await backfill_daily_bars(db, chunk, lookback_days=365 * deep_years + 7)
        landed = [str(r["ticker"]).upper() for r in await db.query(_HAVE_DEEP_SQL, chunk) or []]
        if landed:
            await raw.sadd(DAILY_DEEP_KEY, *landed)
            stats["loaded_deep"] += len(landed)
    logger.info("Daily breadth: %s listed, %s screened, %s liquid, %s loaded five years deep.",
                stats["listed"], stats["screened"], stats["liquid"], stats["loaded_deep"])
    return stats


# v2 (30 Oct 2026): bankrupt OTC roots added, and the model's eleven-year lookback.
DELISTED_DONE_KEY = "sentinel:daily_bars:delisted_done:v2"
DELISTED_DEEP_YEARS = int(os.getenv("DELISTED_BARS_YEARS", "11"))


async def _delisted_backfill(db, raw, backfill_daily_bars, deep_years: int) -> dict:
    """Five years of daily bars for stocks that have since delisted.

    The cross-section was today's listings, so every name that failed and left
    was missing from the model's history -- survivorship, the bias that makes
    any backtest look better than trading would have been. Alpaca still serves
    history for about four in ten delisted exchange-listed stocks; those are
    loaded once. Point in time: a delisted name is ranked only on days it
    traded and cleared the liquidity floor."""
    import aiohttp
    from shared.utils.asset_universe import bankrupt_roots, delisted_stocks, fetch_assets

    if await raw.exists(DELISTED_DONE_KEY):
        return {"skipped": True}
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret} if key and secret else None
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as session:
        active_assets = await fetch_assets(session, headers, "active")
        inactive = await fetch_assets(session, headers, "inactive")
    active = {str(a.get("symbol") or "").upper() for a in active_assets}
    if not active or not inactive:
        return {"skipped": "asset lists unavailable"}
    # And bankruptcies, under the exchange ticker they had (bankrupt_roots).
    names = sorted(set(delisted_stocks(inactive, active))
                   | set(bankrupt_roots(list(active_assets) + list(inactive), active)))
    # As far back as the factor model looks, not the five years active names keep.
    years = max(deep_years, DELISTED_DEEP_YEARS)
    rep = await backfill_daily_bars(db, names, lookback_days=365 * years + 7)
    await raw.set(DELISTED_DONE_KEY, "1", ex=90 * 86400)
    logger.info("Delisted history: %s delisted stocks requested, %s with bars, %s bars written.",
                len(names), rep.get("tickers_with_data"), rep.get("bars_written"))
    return {"requested": len(names), "with_data": rep.get("tickers_with_data")}


async def _signal_backfill_loop(redis_client) -> None:
    """Keep the signal instruments' history current between restarts.

    The start-up backfill runs once per process; without this, an instrument
    that is not streamed stops accruing bars the day after a deploy, and every
    signal on it becomes unmeasurable. Five days per pass, idempotent upserts.
    """
    try:
        from historical_backfill import (
            backfill_bars, backfill_daily_bars, DAILY_DEEP_YEARS, DAILY_TOPUP_DAYS, DEFAULT_LOOKBACK_DAYS, names_to_load, names_with_history,
        )
    except ImportError:
        return
    from shared.db import get_timescale
    from shared.utils.signal_families import backfill_universe
    from shared.utils.signal_store import BARS_BACKFILLED_KEY, BARS_HISTORY_KEY, DAILY_DEEP_KEY, NEEDS_BARS_KEY, NEEDS_DAILY_KEY

    raw = getattr(redis_client, "raw", redis_client)
    tries: Dict[str, int] = {}
    await asyncio.sleep(SIGNAL_BACKFILL_FIRST_DELAY_SEC)
    while True:
        try:
            db = await get_timescale()
            # Instruments the reaction study could not measure: their full
            # history, once each.
            needed = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                      for m in (await raw.smembers(NEEDS_BARS_KEY) or [])}
            done = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                    for m in (await raw.smembers(BARS_BACKFILLED_KEY) or [])}
            # A name counts as loaded once its request was answered, with bars or without. The older marks were also given to names whose request
            # had failed, so those are looked up among the stored bars, and what is missing is asked for again, some in each pass.
            loaded = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                      for m in (await raw.smembers(BARS_HISTORY_KEY) or [])}
            held = await names_with_history(db, sorted(done - loaded))
            if held:
                await raw.sadd(BARS_HISTORY_KEY, *held)
                await raw.expire(BARS_HISTORY_KEY, 30 * 86400)
            fresh = names_to_load(needed, done, loaded | set(held), tries)
            if fresh:
                report = await backfill_bars(db, fresh, timeframe="1Min",
                                             lookback_days=DEFAULT_LOOKBACK_DAYS)
                failed = set(fresh) if not report.get("pages") else set(report.get("failed_tickers") or [])
                for name in failed:
                    tries[name] = tries.get(name, 0) + 1
                await raw.sadd(BARS_BACKFILLED_KEY, *fresh)
                await raw.expire(BARS_BACKFILLED_KEY, 30 * 86400)
                if set(fresh) - failed:
                    await raw.sadd(BARS_HISTORY_KEY, *sorted(set(fresh) - failed))
                    await raw.expire(BARS_HISTORY_KEY, 30 * 86400)
                logger.info("Study-requested backfill: %s bars for %s of %s tickers, %s failed and are tried again",
                            report.get("bars_written"), report.get("tickers_with_data"), len(fresh), len(failed))
            # Everything the signals point at, topped up.
            report = await backfill_bars(db, sorted(set(backfill_universe()) | done),
                                         timeframe="1Min", lookback_days=SIGNAL_BACKFILL_DAYS)
            logger.info("Signal-universe backfill: %s bars for %s tickers",
                        report.get("bars_written"), report.get("tickers_with_data"))

            # Roll what was just written into the hourly and daily views. Their
            # policies refresh only a trailing window, so backfilled weeks never
            # reached them; refreshing the window written is what does.
            lookback = DEFAULT_LOOKBACK_DAYS if fresh else SIGNAL_BACKFILL_DAYS
            await refresh_rollups(db, datetime.now(timezone.utc) - timedelta(days=lookback + 1))

            # Daily history, kept permanently: years deep for any ticker not yet
            # loaded, then a short top-up for all of them.
            watched = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                       for m in (await raw.zrange(REDIS_EQUITIES_KEY, 0, -1) or [])}
            # Every equity the platform has bars for: a cross-sectional model
            # needs breadth, and five years of daily bars for ~1,900 names is
            # a few million rows.
            seen_rows = await db.query(
                "SELECT DISTINCT ticker FROM tradfi_bars WHERE time > NOW() - INTERVAL '60 days'"
            )
            seen = {str(r["ticker"]).upper() for r in seen_rows or []}
            daily_universe = sorted(
                t for t in (set(backfill_universe()) | done | watched | seen)
                if t and "=" not in t and "-" not in t and not t.endswith("USDT")
                and t.replace(".", "").isalpha() and len(t) <= 6
            )
            deep = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                    for m in (await raw.smembers(DAILY_DEEP_KEY) or [])}
            # The study's longer daily-only list (up to 1,500 names it could not price), same symbol filter: it was
            # capped at 300 names with minute bars before, so most of the gap was never asked for.
            asked = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                     for m in (await raw.smembers(NEEDS_DAILY_KEY) or [])}
            daily_universe = sorted(set(daily_universe) | {
                t for t in asked if t and "=" not in t and "-" not in t and not t.endswith("USDT")
                and t.replace(".", "").isalpha() and len(t) <= 6})
            shallow = [t for t in daily_universe if t not in deep]
            if shallow:
                rep_deep = await backfill_daily_bars(db, shallow, lookback_days=365 * DAILY_DEEP_YEARS + 7)
                # One failed group kept every other name from being marked, and five years were read again for all of them twelve hours later.
                answered = sorted(set(shallow) - set(rep_deep.get("failed_tickers") or [])) if rep_deep.get("pages") else []
                if answered:
                    await raw.sadd(DAILY_DEEP_KEY, *answered)
            # Every name already loaded deep is kept current, not only the ones
            # the platform happens to stream.
            deep_now = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                        for m in (await raw.smembers(DAILY_DEEP_KEY) or [])} | await _tracked_daily_names(db)
            await backfill_daily_bars(db, sorted(set(daily_universe) | deep_now), lookback_days=DAILY_TOPUP_DAYS)
        except Exception as e:
            swallowed("collector.tradfi.signal_backfill", e, logger)
        try:
            await _breadth_backfill(await get_timescale(), raw, backfill_daily_bars, DAILY_DEEP_YEARS)
        except Exception as e:
            swallowed("collector.tradfi.breadth_backfill", e, logger)
        try:
            await _delisted_backfill(await get_timescale(), raw, backfill_daily_bars, DAILY_DEEP_YEARS)
        except Exception as e:
            swallowed("collector.tradfi.delisted_backfill", e, logger)
        await asyncio.sleep(SIGNAL_BACKFILL_INTERVAL_SEC)


# Settling the day's minute bars. The live stream is one venue's prints (a few
# percent of the tape); the vendor's consolidated bars arrive once they are
# fifteen minutes old. Every half hour through the trading day the watched
# names' recent minutes are replaced by consolidated bars -- same timestamps,
# so each upsert overwrites the provisional live row rather than adding one.
SETTLE_INTERVAL_SEC = int(os.getenv("SETTLE_MINUTE_BARS_SEC", str(30 * 60)))
SETTLE_SESSIONS = {"PRE_MARKET", "REGULAR", "AFTER_HOURS"}
_PROVISIONAL_SQL = "SELECT DISTINCT ticker FROM tradfi_bars WHERE time >= $1 AND source IS DISTINCT FROM 'alpaca_sip'"


async def _settle_minute_bars_loop(redis_client) -> None:
    from historical_backfill import SEAM_GUARD_MINUTES, backfill_bars
    from shared.db import get_timescale

    raw = getattr(redis_client, "raw", redis_client)
    settled_to: Optional[datetime] = None
    while True:
        await asyncio.sleep(SETTLE_INTERVAL_SEC)
        session_name, _ = get_market_session()
        if session_name not in SETTLE_SESSIONS and settled_to is not None:
            continue
        try:
            watched = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                       for m in (await raw.zrange(REDIS_EQUITIES_KEY, 0, -1) or [])}
            names = sorted(t for t in (watched | MINUTE_UNIVERSE) if _clean_equity(t))
            now_ts = datetime.now(timezone.utc)
            # From where the last pass stopped (or the start of today's
            # pre-market), a little overlapped; the backfill clamps the end to
            # what the free plan serves.
            start = (settled_to - timedelta(minutes=10)) if settled_to else \
                now_ts.replace(hour=8, minute=0, second=0, microsecond=0)
            db = await get_timescale()
            # And every name that has provisional minutes in the window, so a
            # stock streamed only through Finnhub is settled too: on 28 Oct, 118
            # stocks had live-feed minutes and no consolidated bar at all.
            provisional = {str(r["ticker"]).upper() for r in await db.query(_PROVISIONAL_SQL, start) or []}
            names = sorted(set(names) | {t for t in provisional if _clean_equity(t)})
            if names:
                report = await backfill_bars(db, names, timeframe="1Min", start=start, end=now_ts)
                settled_to = now_ts - timedelta(minutes=SEAM_GUARD_MINUTES)
                await refresh_rollups(db, start, views=("tradfi_bars_5m", "tradfi_bars_15m", "tradfi_bars_30m",
                                                        "tradfi_bars_1h"))
                logger.info("Settled minute bars from %s: %s consolidated bars for %s of %s names.",
                            start.strftime("%H:%M"), report.get("bars_written"),
                            report.get("tickers_with_data"), len(names))
        except Exception as e:
            swallowed("collector.tradfi.settle_minute_bars", e, logger)


# The minute universe: names worth live minute bars from the Alpaca stream and
# a settle every half hour -- the most liquid by recent consolidated dollar
# volume, plus the watchlist and whatever the signals point at.
MINUTE_UNIVERSE_SIZE = int(os.getenv("MINUTE_UNIVERSE_SIZE", "1500"))
MINUTE_UNIVERSE: set = set()
FINNHUB_SUBSCRIBED: set = set()

# The live focus (shared/utils/live_focus.py): who gets the free plan's live
# tick slots, refreshed every LIVE_FOCUS_EVERY_SEC from the book the portfolio
# holds and trades. Read in place by the Alpaca stream and the Finnhub selector.
LIVE_FOCUS: list = []
LIVE_FOCUS_EVERY_SEC = 300
_FOCUS_TRADING_SQL = "SELECT DISTINCT symbol FROM auto_trade_orders WHERE day = $1::date"
_FOCUS_BOOK_SQL = "SELECT long_book, short_book, pending FROM model_portfolio_state WHERE portfolio = $1"
_FOCUS_EARNINGS_SQL = "SELECT DISTINCT ticker FROM earnings_estimates WHERE report_date = $1::date"


def _json_list(x) -> list:
    if x is None:
        return []
    if isinstance(x, (str, bytes)):
        try:
            x = json.loads(x)
        except ValueError:
            return []
    return list(x) if isinstance(x, (list, tuple)) else []


async def _live_focus_loop(redis_client) -> None:
    """Rank the names that deserve live ticks and publish the list."""
    from shared.db import get_timescale
    from shared.utils import live_focus as lf
    from shared.utils import model_portfolio as mp
    from shared.utils.signal_store import factor_scores_key

    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            db = await get_timescale()
            today = datetime.now(ZoneInfo("America/New_York")).date()
            trading = [r["symbol"] for r in await db.query(_FOCUS_TRADING_SQL, today) or []]
            book = await db.query_one(_FOCUS_BOOK_SQL, mp.HEADLINE_PORTFOLIO) or {}
            held = _json_list(book.get("long_book")) + _json_list(book.get("short_book"))
            pending = book.get("pending")
            if isinstance(pending, (str, bytes)):
                try:
                    pending = json.loads(pending)
                except ValueError:
                    pending = None
            changing = []
            if isinstance(pending, dict):
                new = set(_json_list(pending.get("long"))) | set(_json_list(pending.get("short")))
                changing = sorted(new ^ set(held))
            scores_raw = await raw.get(factor_scores_key(mp.HORIZON))
            scores = json.loads(scores_raw) if scores_raw else {}
            pct = {str(t).upper(): float(v.get("percentile")) for t, v in (scores or {}).items()
                   if isinstance(v, dict) and v.get("percentile") is not None}
            earnings = [r["ticker"] for r in await db.query(_FOCUS_EARNINGS_SQL, today) or []]
            watched = [(m.decode() if isinstance(m, bytes) else str(m))
                       for m in (await raw.zrevrange(REDIS_EQUITIES_KEY, 0, -1) or [])]
            ranked = [t for t in lf.rank_focus(trading, changing, held, pct, earnings, watched)
                      if is_valid_primary_equity(t)]
            LIVE_FOCUS[:] = ranked
            async with raw.pipeline() as pipe:
                pipe.delete(lf.LIVE_FOCUS_KEY)
                if ranked:
                    pipe.zadd(lf.LIVE_FOCUS_KEY, lf.focus_scores(ranked))
                    pipe.expire(lf.LIVE_FOCUS_KEY, 3 * LIVE_FOCUS_EVERY_SEC)
                await pipe.execute()
            logger.info("Live focus: %s names (%s trading today, %s changing, %s held); top %s",
                        len(ranked), len(trading), len(changing), len(held), ", ".join(ranked[:8]))
        except Exception as e:
            swallowed("collector.tradfi.live_focus", e, logger)
        await asyncio.sleep(LIVE_FOCUS_EVERY_SEC)
_MINUTE_UNIVERSE_SQL = """
    SELECT ticker FROM daily_bars
    WHERE day > CURRENT_DATE - 30 AND volume > 0
    GROUP BY ticker HAVING count(*) >= 10
    ORDER BY avg(close * volume) DESC LIMIT $1
"""


async def _minute_universe_loop(redis_client) -> None:
    from shared.db import get_timescale
    from shared.utils.signal_families import backfill_universe

    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            db = await get_timescale()
            liquid = {str(r["ticker"]).upper() for r in await db.query(_MINUTE_UNIVERSE_SQL, MINUTE_UNIVERSE_SIZE) or []}
            watched = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                       for m in (await raw.zrange(REDIS_EQUITIES_KEY, 0, -1) or [])}
            universe = {t for t in liquid | watched | set(backfill_universe()) if _clean_equity(t)}
            if universe:
                MINUTE_UNIVERSE.clear()
                MINUTE_UNIVERSE.update(universe)
                logger.info("Minute universe: %s names (%s by dollar volume, %s watched).",
                            len(universe), len(liquid), len(watched))
                await _load_minute_history(db, raw, sorted(universe))
        except Exception as e:
            swallowed("collector.tradfi.minute_universe", e, logger)
        await asyncio.sleep(1800)


async def _bar_quality_loop(redis_client) -> None:
    """Every two hours: do the minute bars of the last full session add up to
    the day? The report is served at /api/v1/radar/data-quality."""
    from shared.db import get_timescale
    from shared.utils.bar_quality import BAR_QUALITY_KEY, RECONCILE_SQL, reconcile

    raw = getattr(redis_client, "raw", redis_client)
    await asyncio.sleep(10 * 60)
    while True:
        try:
            names = sorted(MINUTE_UNIVERSE)
            if names:
                db = await get_timescale()
                report = reconcile([dict(r) for r in await db.query(RECONCILE_SQL, names) or []])
                report["checked_at"] = datetime.now(timezone.utc).isoformat()
                await raw.set(BAR_QUALITY_KEY, json.dumps(report, default=str), ex=3 * 86400)
                log = logger.info if report.get("ok") else logger.warning
                log("Bar check %s: median coverage %s of daily volume across %s stocks; %s below %s, %s with no minutes.",
                    report.get("day"), report.get("median_coverage"), report.get("stocks"),
                    report.get("below_floor"), report.get("floor"), report.get("missing"))
        except Exception as e:
            swallowed("collector.tradfi.bar_quality", e, logger)
        await asyncio.sleep(2 * 3600)


# A name entering the minute universe gets its recent minutes once, so the
# daily bar check and anything reading recent bars has history from the start
# rather than from the day it joined: on 15 Oct, 807 of the 1,504 names had no
# minute bars at all for the previous session. Recorded per ticker, so a
# restart resumes rather than repeats.
MINUTE_HISTORY_KEY = "sentinel:minute_history:loaded"
MINUTE_HISTORY_DAYS = int(os.getenv("MINUTE_HISTORY_DAYS", "5"))
MINUTE_HISTORY_CHUNK = 100


async def _load_minute_history(db, raw, names: list) -> None:
    from historical_backfill import backfill_bars

    done = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
            for m in (await raw.smembers(MINUTE_HISTORY_KEY) or [])}
    todo = [t for t in names if t not in done]
    if not todo:
        return
    loaded = 0
    for k in range(0, len(todo), MINUTE_HISTORY_CHUNK):
        chunk = todo[k:k + MINUTE_HISTORY_CHUNK]
        report = await backfill_bars(db, chunk, timeframe="1Min", lookback_days=MINUTE_HISTORY_DAYS)
        if report.get("errors"):
            logger.warning("Minute history: %s errors on %s..%s; retried next pass.",
                           len(report["errors"]), chunk[0], chunk[-1])
            continue
        await raw.sadd(MINUTE_HISTORY_KEY, *chunk)
        loaded += len(chunk)
    if loaded:
        await refresh_rollups(db, datetime.now(timezone.utc) - timedelta(days=MINUTE_HISTORY_DAYS + 1))
        logger.info("Minute history: %s days of consolidated minutes loaded for %s new names (%s queued).",
                    MINUTE_HISTORY_DAYS, loaded, len(todo))


async def _daily_crosscheck_loop(redis_client) -> None:
    """Once a day: the latest stored daily bars against a second vendor
    (shared/utils/daily_crosscheck.py). With a POLYGON_API_KEY, Polygon's
    grouped-daily (every stock, one request); without one, a keyless Yahoo
    sample of about a hundred names."""
    from shared.db import get_timescale
    from shared.utils import daily_crosscheck as dc

    key = os.getenv("POLYGON_API_KEY", "").strip()
    if not key:
        logger.info("Daily cross-check: no POLYGON_API_KEY, checking a daily Yahoo sample instead.")
    raw = getattr(redis_client, "raw", redis_client)
    await asyncio.sleep(15 * 60)
    while True:
        try:
            db = await get_timescale()
            row = await db.query_one("SELECT max(day) AS day FROM daily_bars WHERE ticker = 'SPY' AND day < CURRENT_DATE")
            day = row.get("day") if row else None
            if day:
                rows = await db.query("SELECT ticker, close, volume FROM daily_bars WHERE day = $1 "
                                      "ORDER BY close * volume DESC NULLS LAST", day) or []
                ours = {str(r["ticker"]).upper(): {"close": r["close"], "volume": r["volume"]} for r in rows}
                if key:
                    theirs = await _polygon_grouped(dc, day, key)
                    vendor = "Polygon"
                else:
                    theirs = await _yahoo_sample(dc, day, list(ours))
                    ours = {t: ours[t] for t in theirs}
                    vendor = "Yahoo (sample)"
                report = {"day": day.isoformat(), "vendor": vendor, **dc.compare(ours, theirs),
                          "checked_at": datetime.now(timezone.utc).isoformat()}
                await raw.set(dc.CROSSCHECK_KEY, json.dumps(report), ex=4 * 86400)
                log = logger.info if report["ok"] else logger.warning
                log("Daily cross-check %s: %s stocks compared, %s closes and %s volumes off.", day,
                    report["compared"], report["close_mismatches"], report["volume_mismatches"])
        except Exception as e:
            swallowed("collector.tradfi.daily_crosscheck", e, logger)
        await asyncio.sleep(24 * 3600)


async def _polygon_grouped(dc, day, key: str) -> Dict[str, Dict[str, float]]:
    async with aiohttp.ClientSession() as session:
        async with session.get(dc.GROUPED_URL.format(day=day.isoformat()),
                               params={"adjusted": "true", "apiKey": key},
                               timeout=aiohttp.ClientTimeout(total=120)) as resp:
            body = await resp.json(content_type=None) if resp.status == 200 else {}
    return dc.parse_grouped(body)


async def _yahoo_sample(dc, day, by_dollar_volume: list) -> Dict[str, Dict[str, float]]:
    """The day's sample from Yahoo's chart endpoint, one gentle request at a
    time; names Yahoo does not answer for are left out of the comparison."""
    out: Dict[str, Dict[str, float]] = {}
    async with aiohttp.ClientSession(headers=dc.YAHOO_HEADERS) as session:
        for t in dc.yahoo_sample(by_dollar_volume, day):
            try:
                async with session.get(dc.YAHOO_DAILY_URL.format(symbol=dc.yahoo_symbol(t)),
                                       params={"range": "1mo", "interval": "1d"},
                                       timeout=aiohttp.ClientTimeout(total=20)) as resp:
                    body = await resp.json(content_type=None) if resp.status == 200 else {}
                bar = dc.parse_yahoo_daily(body, day)
                if bar:
                    out[t] = bar
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                logger.debug("Yahoo cross-check %s: %s", t, e)
            await asyncio.sleep(0.5)
    return out


ROLLUP_VIEWS = ("tradfi_bars_5m", "tradfi_bars_15m", "tradfi_bars_30m", "tradfi_bars_1h",
                "tradfi_bars_4h", "tradfi_bars_1d")
# How far behind now each view may be refreshed: a bucket still filling is left
# to the view's own policy.
_ROLLUP_END_LAG = {"tradfi_bars_5m": timedelta(minutes=5), "tradfi_bars_15m": timedelta(minutes=15),
                   "tradfi_bars_30m": timedelta(minutes=30), "tradfi_bars_1h": timedelta(hours=1),
                   "tradfi_bars_4h": timedelta(hours=4), "tradfi_bars_1d": timedelta(days=1)}
_ROLLUP_CHUNK_SPAN = {"tradfi_bars_5m": timedelta(days=1), "tradfi_bars_15m": timedelta(days=1),
                      "tradfi_bars_30m": timedelta(days=2), "tradfi_bars_1h": timedelta(days=3),
                      "tradfi_bars_4h": timedelta(days=7), "tradfi_bars_1d": timedelta(days=14)}


async def refresh_rollups(db, start: datetime, views=ROLLUP_VIEWS) -> None:
    """Re-materialise the rollups over a window just rewritten.

    Each view's policy refreshes only a trailing window (the 5m view: one day),
    so bars a backfill rewrote further back -- consolidated replacing IEX, or a
    re-adjusted history after a split -- never reached the 5m, 15m and 30m
    views. Only the hourly and daily views used to be refreshed after a backfill."""
    now_ts = datetime.now(timezone.utc)
    for view in views:
        lag = _ROLLUP_END_LAG.get(view, timedelta(hours=1))
        chunk_span = _ROLLUP_CHUNK_SPAN.get(view, timedelta(days=1))
        end = now_ts - lag
        # The lag is one bucket, so it is also the bucket width. A window under
        # two buckets may hold no whole one once aligned, and Timescale refuses
        # it ("refresh window too small": 28 a day from the settle pass, whose
        # window opens at 08:00 UTC). The view's own policy covers that span.
        if end - start < 2 * lag:
            continue
        cur = start
        while cur < end:
            chunk_end = min(cur + chunk_span, end)
            if timedelta(0) < (end - chunk_end) < 2 * lag:
                chunk_end = end
            try:
                await db.execute_without_transaction(
                    f"CALL refresh_continuous_aggregate('{view}', $1::timestamptz, $2::timestamptz)",
                    (cur, chunk_end), timeout=1800,
                )
            except Exception as e:
                swallowed("collector.tradfi.refresh_aggregate", e, logger, detail=view)
            cur = chunk_end


# Corporate actions: a split, spin-off or dividend re-adjusts every earlier
# bar at the vendor, and the stored copy must be re-downloaded to match.
CORP_ACTIONS_KEY = "sentinel:corporate_actions:checked_through"
CORP_ACTIONS_INTERVAL_SEC = 6 * 3600
CORP_ACTIONS_CATCHUP_DAYS = 400
CORP_ACTIONS_URL = "https://data.alpaca.markets/v1/corporate-actions"


async def _fetch_corporate_actions(session, headers, start, end) -> dict:
    from shared.utils.corporate_actions import PRICE_ACTION_TYPES
    merged: dict = {"corporate_actions": {}}
    token = None
    for _ in range(50):
        params = {"types": ",".join(PRICE_ACTION_TYPES), "start": start.isoformat(), "end": end.isoformat(),
                  "limit": 1000}
        if token:
            params["page_token"] = token
        async with session.get(CORP_ACTIONS_URL, params=params, headers=headers,
                               timeout=aiohttp.ClientTimeout(total=180)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"corporate actions HTTP {resp.status}: {(await resp.text())[:200]}")
            body = await resp.json()
        for k, v in (body.get("corporate_actions") or {}).items():
            merged["corporate_actions"].setdefault(k, []).extend(v or [])
        token = body.get("next_page_token")
        if not token:
            break
    return merged


# Each weekday's full daily bars, written just after the session ends: the
# twelve-hourly top-up lands wherever the collector's start put it, and a
# post-midnight one left the 22:00 UTC model run reading the morning's partial
# bar (or, now partial bars are refused, yesterday's close) as today's.
POST_CLOSE_TOPUP_NY = (16, 35)
POST_CLOSE_TOPUP_DAYS = 5


TRACKED_DAILY_DAYS = 45


async def _tracked_daily_names(db) -> set:
    """Every name that has had a daily bar in the last TRACKED_DAILY_DAYS days.

    The post-close and twelve-hourly top-ups read only DAILY_DEEP_KEY, about 7,400 names, while 12,060 names had a bar each day until 6 Nov.
    The other 5,800 (SANA, GTR, DIM and the like) were loaded in bulk and never joined that set, so since 9 Nov they got no new bars; the factor
    model then dropped sessions 9 to 11 Nov as incomplete (coverage 52%) and its scores stayed as of 6 Nov. A name already tracked is kept
    current whether or not it is in the set."""
    rows = await db.query("SELECT DISTINCT ticker FROM daily_bars WHERE day > CURRENT_DATE - $1::int", TRACKED_DAILY_DAYS)
    return {str(r["ticker"]).upper() for r in rows or [] if r.get("ticker")}


async def _post_close_daily_loop(redis_client) -> None:
    from zoneinfo import ZoneInfo
    from shared.db import get_timescale
    from shared.utils.signal_store import DAILY_DEEP_KEY
    from historical_backfill import backfill_daily_bars

    ny = ZoneInfo("America/New_York")
    raw = getattr(redis_client, "raw", redis_client)
    done_for: Optional[str] = None
    while True:
        try:
            now = datetime.now(timezone.utc).astimezone(ny)
            today = now.date().isoformat()
            if now.weekday() < 5 and (now.hour, now.minute) >= POST_CLOSE_TOPUP_NY and done_for != today:
                db = await get_timescale()
                names = sorted({(m.decode() if isinstance(m, bytes) else str(m)).upper()
                                for m in (await raw.smembers(DAILY_DEEP_KEY) or [])} | await _tracked_daily_names(db))
                if names:
                    rep = await backfill_daily_bars(db, names, lookback_days=POST_CLOSE_TOPUP_DAYS)
                    logger.info("Post-close daily bars: %s bars for %s names", rep.get("bars_written"),
                                rep.get("tickers_with_data"))
                done_for = today
        except Exception as e:
            swallowed("collector.tradfi.post_close_daily", e, logger)
        await asyncio.sleep(120)


async def _corporate_actions_loop(redis_client) -> None:
    from datetime import date as _date
    from historical_backfill import DAILY_DEEP_YEARS, _credentials, backfill_bars, backfill_daily_bars
    from shared.db import get_timescale
    from shared.utils.corporate_actions import affected, split_events
    from shared.utils.ownership import SPLIT_DATES_KEY

    raw = getattr(redis_client, "raw", redis_client)
    await asyncio.sleep(20 * 60)
    while True:
        try:
            headers = _credentials()
            stored = await raw.get(CORP_ACTIONS_KEY)
            today = datetime.now(timezone.utc).date()
            since = (_date.fromisoformat(stored.decode() if isinstance(stored, bytes) else stored)
                     if stored else today - timedelta(days=CORP_ACTIONS_CATCHUP_DAYS))
            if headers:
                db = await get_timescale()
                # Thirty days at a time, saving progress after each: a year of
                # actions with dividends in one request timed out (15 Oct), and
                # a timeout should cost one window, not the whole catch-up.
                window_start = since - timedelta(days=3)
                while window_start < today:
                    window_end = min(today, window_start + timedelta(days=30))
                    async with aiohttp.ClientSession() as session:
                        body = await _fetch_corporate_actions(session, headers, window_start, window_end)
                    hits = affected(body, today)
                    # Split dates are kept for the 13F flows: shares as filed are unadjusted, so a split reads as every
                    # holder adding or cutting (shared/utils/ownership.py split_tickers_in).
                    for sym, dates in split_events(body, today).items():
                        old = await raw.hget(SPLIT_DATES_KEY, sym)
                        merged = sorted(set(json.loads(old) if old else []) | set(dates))
                        await raw.hset(SPLIT_DATES_KEY, sym, json.dumps(merged))
                    held = {str(r["ticker"]).upper() for r in await db.query(
                        "SELECT DISTINCT ticker FROM daily_bars WHERE ticker = ANY($1::text[])", sorted(hits)) or []}
                    names = sorted(held)
                    for k in range(0, len(names), 200):
                        await backfill_daily_bars(db, names[k:k + 200], lookback_days=365 * DAILY_DEEP_YEARS + 7)
                    # Minute history re-scales on splits only; a dividend moves
                    # it by a fraction of a percent, not worth sixty days of bars.
                    split_names = sorted(t for t in held if hits[t]["split"])
                    if split_names:
                        await backfill_bars(db, split_names, timeframe="1Min", lookback_days=60)
                        await refresh_rollups(db, datetime.now(timezone.utc) - timedelta(days=61))
                    await raw.set(CORP_ACTIONS_KEY, window_end.isoformat())
                    logger.info("Corporate actions %s to %s: %s symbols named, %s stored and re-adjusted "
                                "(%s splits/spin-offs re-scaled in minute history).",
                                window_start, window_end, len(hits), len(names), len(split_names))
                    window_start = window_end
        except Exception as e:
            swallowed("collector.tradfi.corporate_actions", e, logger)
        await asyncio.sleep(CORP_ACTIONS_INTERVAL_SEC)


async def _persist_baselines_loop(redis_client, interval_sec: int = 300) -> None:
    """Writes the typical-notional baselines back every few minutes."""
    while True:
        try:
            await asyncio.sleep(interval_sec)
            await persist_typical_notional(redis_client)
        except asyncio.CancelledError:
            # Last write on the way out, so a clean shutdown keeps what it learnt.
            await persist_typical_notional(redis_client)
            raise
        except Exception as e:
            swallowed("collector.tradfi.baseline_flush", e, logger)


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL TradFi Service (Enterprise Multi-Session Edition)")
    logger.info("=" * 60)
    producer = SentinelProducer(service_name="collector-tradfi")
    await producer.start()
    redis_client = await get_redis()
    logger.info("Starting TradFi Collector (Finnhub WS, SEC EDGAR, Alpaca Extended Hours & Options, Finnhub Earnings, FIX 4.4 Engine)")

    aggregator = OHLCVAggregator(producer, redis_client)

    # What counts as a block, restored rather than relearned.
    #
    # Without this every restart returns every instrument to the flat cold-start
    # floor and the per-instrument baseline begins converging again from the
    # first trade it happens to see.
    await load_typical_notional(redis_client)

    # §0.3 — Shared event for instant watchlist repointing
    watchlist_sync_event = asyncio.Event()

    # §1.1 — Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-tradfi")
    await metrics.start(redis_client)
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "collector-tradfi"))

    # §0.3 — PubSub listener for instant watchlist sync
    pubsub_task = safe_create_task(_watchlist_pubsub_listener(redis_client, watchlist_sync_event))

    # Adjusted vendor history, once, before the live loops start filling bars.
    #
    # Detached rather than awaited: a backfill of two years across the tracked
    # universe takes minutes, and the live feeds must not wait on it. Scoped to
    # the watchlist rather than the full radar universe -- 11,644 symbols is a
    # rate-limit problem, and the names the platform reasons about are the ones
    # whose history it needs.
    backfill_task = safe_create_task(_run_historical_backfill(redis_client))
    # A session the host slept through is repaired for the whole universe, within the bound in bar_hole_repair.py.
    from bar_hole_repair import bar_hole_repair_loop
    from shared.db import get_timescale
    _bar_hole_task = safe_create_task(bar_hole_repair_loop(get_timescale, getattr(redis_client, "raw", redis_client)),
                                      name="bar-hole-repair")
    # Days a backfill wrote that the 5-minute aggregate has not been refreshed for, drained on a timer (historical_backfill.py).
    from historical_backfill import aggregate_refresh_loop
    from shared.db import get_timescale
    _aggregate_refresh_task = safe_create_task(aggregate_refresh_loop(get_timescale, store=getattr(redis_client, "raw", redis_client)),
                                              name="bar-aggregate-refresh")
    signal_backfill_task = safe_create_task(_signal_backfill_loop(redis_client), name="signal-backfill")
    settle_task = safe_create_task(_settle_minute_bars_loop(redis_client), name="settle-minute-bars")
    universe_task = safe_create_task(_minute_universe_loop(redis_client), name="minute-universe")
    corp_actions_task = safe_create_task(_corporate_actions_loop(redis_client), name="corporate-actions")
    post_close_task = safe_create_task(_post_close_daily_loop(redis_client), name="post-close-daily")
    bar_quality_task = safe_create_task(_bar_quality_loop(redis_client), name="bar-quality")
    crosscheck_task = safe_create_task(_daily_crosscheck_loop(redis_client), name="daily-crosscheck")
    from alpaca_stream import run_stream as _alpaca_stream
    from historical_backfill import _credentials as _alpaca_credentials
    from shared.db import get_timescale as _get_timescale
    alpaca_stream_task = safe_create_task(
        _alpaca_stream(_alpaca_credentials, _get_timescale, getattr(redis_client, "raw", redis_client),
                       lambda: MINUTE_UNIVERSE, lambda: FINNHUB_SUBSCRIBED, lambda: LIVE_FOCUS),
        name="alpaca-iex-stream",
    )
    live_focus_task = safe_create_task(_live_focus_loop(redis_client), name="live-focus")
    # Pre-market and after-hours blocks, one SIP print at a time, 16 minutes late (extended_prints.py).
    from extended_prints import run_forever as _extended_prints
    _alpaca_headers = _alpaca_credentials()
    extended_prints_task = safe_create_task(
        _extended_prints(_alpaca_headers, producer, redis_client,
                         lambda: list(EXTENDED_WATCH) or sorted(FINNHUB_SUBSCRIBED), _TYPICAL_NOTIONAL.get),
        name="extended-sip-blocks",
    ) if _alpaca_headers else None
    # Live option quotes and trades for the focus on the free indicative feed
    # (option_stream.py): 200 contracts, MessagePack.
    from option_stream import run_stream as _option_stream
    option_stream_task = safe_create_task(
        _option_stream(_alpaca_credentials, _get_timescale, getattr(redis_client, "raw", redis_client),
                       lambda: LIVE_FOCUS),
        name="alpaca-option-stream",
    )

    # Flush the baselines periodically, so a crash loses minutes of learning
    # rather than all of it.
    _baseline_task = safe_create_task(_persist_baselines_loop(redis_client))

    # Free short-side data: FINRA daily short volume and IB's borrow file
    # (services/collector-tradfi/short_data.py).
    from short_data import run_forever as _short_data_forever
    short_data_task = safe_create_task(_short_data_forever(), name="short-data")
    from sec_holdings import run_forever as _sec_holdings_forever
    sec_holdings_task = safe_create_task(_sec_holdings_forever(), name="sec-holdings")
    # Finnhub's earnings calendar and surprises, kept (earnings_estimates.py).
    from earnings_estimates import run_forever as _estimates_forever
    estimates_task = safe_create_task(_estimates_forever(), name="earnings-estimates")
    # Company news from Alpaca, live and back to mid-2022 (stock_news.py).
    from stock_news import run_forever as _stock_news_forever
    stock_news_task = safe_create_task(_stock_news_forever(), name="stock-news")
    # Option implied-volatility history, rebuilt from daily option bars (option_history.py).
    from option_history import run_forever as _option_history_forever
    option_history_task = safe_create_task(_option_history_forever(), name="option-iv-history")
    # Each evening's full option chains from Cboe's free delayed quotes:
    # volume, open interest, IV and skew per stock (cboe_chains.py).
    from cboe_chains import run_forever as _cboe_chains_forever
    cboe_chains_task = safe_create_task(_cboe_chains_forever(), name="cboe-chains")
    # The same measures from Alpaca's free indicative feed, in a table of their own (alpaca_surface.py).
    from alpaca_surface import run_forever as _alpaca_surface_forever
    alpaca_surface_task = safe_create_task(_alpaca_surface_forever(), name="alpaca-surface")
    # Futures, memory-chip spot and GPU rental prices, and each linked stock's
    # exposure to them (commodities.py, shared/utils/commodity_links.py).
    from commodities import run_forever as _commodities_forever
    commodities_task = safe_create_task(_commodities_forever(), name="commodities")

    try:
        await asyncio.gather(
            run_polling(producer, redis_client),
            stream_equities(producer, redis_client, aggregator, watchlist_sync_event),
            poll_extended_hours_equities(producer, redis_client, aggregator),
            poll_options(producer, redis_client),
            poll_finnhub_earnings(producer, redis_client),
            run_institutional_fix(producer, redis_client),
        )
    finally:
        hb_task.cancel()
        pubsub_task.cancel()
        backfill_task.cancel()
        _bar_hole_task.cancel()
        _aggregate_refresh_task.cancel()
        signal_backfill_task.cancel()
        settle_task.cancel()
        universe_task.cancel()
        corp_actions_task.cancel()
        post_close_task.cancel()
        bar_quality_task.cancel()
        crosscheck_task.cancel()
        alpaca_stream_task.cancel()
        live_focus_task.cancel()
        if extended_prints_task is not None:
            extended_prints_task.cancel()
        option_stream_task.cancel()
        _baseline_task.cancel()
        short_data_task.cancel()
        sec_holdings_task.cancel()
        stock_news_task.cancel()
        option_history_task.cancel()
        cboe_chains_task.cancel()
        alpaca_surface_task.cancel()
        commodities_task.cancel()
        estimates_task.cancel()
        await producer.close()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())