"""
services/collector-macro/main.py

ENTERPRISE REAL-MARKET MACRO FEED COLLECTOR
=============================================
3-Tier Live Market Data Provider Chain:
  1. Alpaca Market Data API v2 (STOCKS Snapshots with feed=iex/sip)
  2. Finnhub REST Quote API (Equities & ETF Real Quotes)
  3. yfinance Executor Download (Futures & Index History)

Instruments Tracked:
  CL=F   — Crude Oil Futures      (USO ETF Proxy)
  BZ=F   — Brent Crude Futures    (BNO / USO ETF Proxy)
  NG=F   — Natural Gas Futures    (UNG ETF Proxy)
  GC=F   — Gold Futures           (GLD ETF Proxy)
  SI=F   — Silver Futures         (SLV ETF Proxy)
  ZC=F   — Corn Futures           (CORN ETF Proxy)
  ZW=F   — Wheat Futures          (WEAT ETF Proxy)
  NQ=F   — Nasdaq 100 Futures     (QQQ ETF Proxy)
  ES=F   — S&P 500 Futures        (SPY ETF Proxy)
  VXX    — Volatility Index ETN   (VXX ETN)
  TIP    — iShares TIPS Bond ETF  (TIP ETF)
  TLT    — 20+ Year Treasury ETF  (TLT ETF)
"""

import json
import os
import sys
import time
import asyncio
import logging
from datetime import datetime, timezone
from pathlib import Path
import uuid
from typing import Any, Dict, List, Optional, Tuple
import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils import api_pace
from shared.utils.collector_metrics import parser_skip
from shared.kafka import SentinelProducer, Topics
from shared.db import get_redis
from shared.utils.feed_status import failing_feeds
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quote_cache import QUOTE_CACHE_TTL_SEC, quote_key
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.logging import setup_sentinel_logging

try:
    from economic_calendar import EconomicCalendarCollector
except ImportError:
    try:
        from services.collector_macro.economic_calendar import EconomicCalendarCollector
    except ImportError:
        import importlib.util
        spec = importlib.util.spec_from_file_location("economic_calendar", Path(__file__).parent / "economic_calendar.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        EconomicCalendarCollector = mod.EconomicCalendarCollector

# Credential redaction rides on the shared handler.
#
# This called logging.basicConfig(), which installs a plain StreamHandler
# with no RedactingFilter -- so any credential appearing in an exception
# message reached stdout in clear. asyncpg and aioredis raise connection
# errors whose text embeds the full DSN, password included, and this
# service connects to both. Fourteen of nineteen services already went
# through setup_sentinel_logging; these five did not.
logger = setup_sentinel_logging("feed.macro", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))
logging.getLogger("yfinance").setLevel(logging.CRITICAL)

# Macro tickers to track
MACRO_TICKERS = {
    "CL=F": "Crude Oil Futures",
    "BZ=F": "Brent Crude Oil Futures",
    "NG=F": "Natural Gas Futures",
    "GC=F": "Gold Futures",
    "SI=F": "Silver Futures",
    "ZC=F": "Corn Futures",
    "ZW=F": "Wheat Futures",
    "NQ=F": "Nasdaq 100 Futures",
    "ES=F": "S&P 500 Futures",
    "VXX":  "Volatility Index ETN",
    "TIP":  "iShares TIPS Bond ETF",
    "TLT":  "20+ Year Treasury Bond ETF",
    # Read by the macro engine for the credit spread and tracked by nothing.
    # The quote cache is populated from the tradfi collector's equity
    # watchlist, which is where these two fell between the desks: they are
    # macro instruments, so they belong to the macro collector.
    "HYG":  "High Yield Corporate Bond ETF",
    "LQD":  "Investment Grade Corporate Bond ETF",

    # The eleven GICS sector ETFs, for the same reason HYG and LQD are here.
    #
    # `discover_sector_hawkes_contagion` builds a point process per sector out
    # of these funds' returns and fits a Hawkes kernel to find which sector's
    # volatility excites which. It is wired end to end -- it writes
    # HAWKES_EXCITES edges, it runs on a ten-minute loop -- and it has produced
    # nothing, because `tradfi_bars` holds **zero bars for all eleven**.
    #
    # They were not missing by oversight. `is_valid_primary_equity` classifies
    # every one of them INDEX_SECTOR_ETF, "not a company", which is correct for
    # an equity watchlist and is what kept them out of the tradfi collector's
    # subscription budget. Nothing then collected them anywhere else, so the
    # exclusion that was right for one consumer starved the only consumer that
    # needed them.
    #
    # They are macro instruments and this is where macro instruments live.
    "XLK":  "Technology Select Sector SPDR",
    "XLV":  "Health Care Select Sector SPDR",
    "XLF":  "Financial Select Sector SPDR",
    "XLY":  "Consumer Discretionary Select Sector SPDR",
    "XLC":  "Communication Services Select Sector SPDR",
    "XLI":  "Industrial Select Sector SPDR",
    "XLP":  "Consumer Staples Select Sector SPDR",
    "XLE":  "Energy Select Sector SPDR",
    "XLU":  "Utilities Select Sector SPDR",
    "XLRE": "Real Estate Select Sector SPDR",
    "XLB":  "Materials Select Sector SPDR",
}

# Proxy ETF map for Alpaca & Finnhub APIs
# Each future maps to a distinct ETF, or to none.
#
# CL=F and BZ=F both mapped to USO, so WTI and Brent were the same series:
# live 5-minute bars carried BZ=F=141.54 and CL=F=141.54, identical to the cent
# across every bar, for two benchmarks that normally trade three to five dollars
# apart. The platform believed it tracked both and tracked one, and any
# correlation discovered between them was 1.0 by construction -- which is a
# likely source of the perfect coefficients the peer-discovery pass reported.
#
# BNO is the Brent-specific fund and is the correct proxy. A future with no
# distinct proxy is better left unmapped than aliased onto another instrument's
# price, so it is absent here rather than pointed at the nearest thing.
FALLBACK_MAP = {
    "CL=F": "USO",
    "BZ=F": "BNO",
    "NG=F": "UNG",
    "GC=F": "GLD",
    "SI=F": "SLV",
    "ZC=F": "CORN",
    "ZW=F": "WEAT",
    "NQ=F": "QQQ",
    "ES=F": "SPY",
    "VXX":  "VXX",
    "TIP":  "TIP",
    "TLT":  "TLT",
    # Tracked above and quoted as themselves. Left out until 29 Nov 2026, so Alpaca was never asked for them.
    "HYG": "HYG", "LQD": "LQD",
    "XLK": "XLK", "XLV": "XLV", "XLF": "XLF", "XLY": "XLY", "XLC": "XLC", "XLI": "XLI",
    "XLP": "XLP", "XLE": "XLE", "XLU": "XLU", "XLRE": "XLRE", "XLB": "XLB",
}

# Credentials
ALPACA_API_KEY = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID") or os.getenv("ALPACA_KEY")
ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY") or os.getenv("ALPACA_SECRET")
ALPACA_DATA_URL = "https://data.alpaca.markets/v2/stocks/snapshots"

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")

# Was 30 until 4 Nov 2026. Forecasts and exposures read daily closes and discovery reads
# 5-minute rollups. The exception counts ticks: the macro engine's pair correlation keeps
# 300, about five hours now rather than two and a half, and needs 30 before it speaks.
POLL_INTERVAL = 60


def snapshots_of(payload: object) -> dict:
    """{symbol: snapshot} from Alpaca's multi-symbol snapshot reply. It has the symbols at the top level; reading a "snapshots" key found
    nothing, so every quote fell through to the second source (live, 29 Nov 2026: HTTP 200 and 0 of 12 quotes)."""
    if not isinstance(payload, dict):
        return {}
    inner = payload.get("snapshots")
    return inner if isinstance(inner, dict) else {k: v for k, v in payload.items() if isinstance(v, dict)}


async def fetch_alpaca_quotes(tickers: list) -> dict:
    """Tier 1: Fetch ETF proxy quotes from Alpaca Snapshot API."""
    if not ALPACA_API_KEY or not ALPACA_SECRET_KEY:
        return {}

    etf_symbols = list(set(FALLBACK_MAP[t] for t in tickers if t in FALLBACK_MAP))
    if not etf_symbols:
        return {}

    headers = {
        "APCA-API-KEY-ID": ALPACA_API_KEY,
        "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY,
        "Accept": "application/json"
    }

    try:
        async with aiohttp.ClientSession() as session:
            url = f"{ALPACA_DATA_URL}?symbols={','.join(etf_symbols)}&feed=iex"
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=8.0)) as resp:
                if resp.status == 403:
                    url_sip = f"{ALPACA_DATA_URL}?symbols={','.join(etf_symbols)}"
                    async with session.get(url_sip, headers=headers, timeout=aiohttp.ClientTimeout(total=8.0)) as resp_sip:
                        if resp_sip.status == 200:
                            payload = await resp_sip.json()
                            snapshots = snapshots_of(payload)
                        else:
                            return {}
                elif resp.status == 200:
                    payload = await resp.json()
                    snapshots = snapshots_of(payload)
                else:
                    return {}

                results = {}
                for ticker in tickers:
                    etf = FALLBACK_MAP.get(ticker)
                    if etf and etf in snapshots:
                        snap = snapshots[etf]
                        trade = snap.get("latestTrade") or {}
                        quote = snap.get("latestQuote") or {}
                        daily = snap.get("dailyBar") or {}
                        minute = snap.get("minuteBar") or {}
                        prev = snap.get("prevDailyBar") or {}

                        bid = float(quote.get("bp") or 0.0)
                        ask = float(quote.get("ap") or 0.0)
                        mid = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else (bid or ask)

                        price = float(trade.get("p") or mid or minute.get("c") or daily.get("c") or prev.get("c") or 0.0)
                        # A minute bar's range, or none: falling back to the
                        # daily bar stored the whole day's high and low as one
                        # minute, stretching every 5m candle built on it.
                        open_p = float(minute.get("o") or price)
                        high_p = max(float(minute.get("h") or price), price)
                        low_p  = min(float(minute.get("l") or price), price)
                        vol    = float(minute.get("v") or 0.0)

                        if price > 0.0:
                            results[ticker] = {
                                "close": price,
                                "open": open_p,
                                "high": high_p,
                                "low": low_p,
                                "volume": vol,
                                # The instrument actually quoted, carried on the
                                # event rather than only in this module's docstring.
                                "proxy_symbol": etf,
                                "is_proxy": etf != ticker,
                                "provider": f"Alpaca ({etf})"
                            }
                return results
    except Exception as e:
        logger.debug(f"Alpaca quote fetch bypass: {e}")
        return {}


async def fetch_finnhub_quote(session: aiohttp.ClientSession, ticker: str) -> dict:
    """Tier 2: Fetch ETF proxy quotes from Finnhub REST API."""
    if not FINNHUB_API_KEY:
        return {}

    etf = FALLBACK_MAP.get(ticker, ticker)
    url = f"https://finnhub.io/api/v1/quote?symbol={etf}&token={FINNHUB_API_KEY}"
    if not await api_pace.try_slot(api_pace.FINNHUB):
        return {}
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=5.0)) as resp:
            if resp.status == 200:
                data = await resp.json()
                current_p = float(data.get("c") or 0.0)

                if current_p > 0.0:
                    # A quote is one print. Finnhub's o/h/l are the day's, and
                    # published as a minute bar they gave CL=F a 153.37-158.10
                    # "minute" (15 Oct). The day's range rides along under its
                    # own names for anything that wants it.
                    return {
                        "close": current_p,
                        "open": current_p,
                        "high": current_p,
                        "low": current_p,
                        "day_open": float(data.get("o") or data.get("pc") or current_p),
                        "day_high": float(data.get("h") or current_p),
                        "day_low": float(data.get("l") or current_p),
                        # Volume the feed did not supply is absent, not invented.
                        #
                        # This was a hardcoded 1000.0, and the 5-minute
                        # continuous aggregate SUMs it -- which is why every
                        # macro bar read exactly 4000 or 5000, four or five
                        # polls of a constant, never 4237. The identical defect
                        # is described in a comment further down this file,
                        # noting that the figure measures poll count rather than
                        # market; the description was written and the constant
                        # left in place. A null volume makes a detector refuse
                        # to measure, which is the honest outcome when there is
                        # nothing to measure.
                        "volume": None,
                        "proxy_symbol": etf,
                        "is_proxy": etf != ticker,
                        "provider": f"Finnhub ({etf})"
                    }
    except Exception as e:
        logger.debug(f"Finnhub quote fetch bypass for {ticker}: {e}")
    return {}


# Real futures prices, not ETF stand-ins. Until 15 Oct 2026 CL=F was stored
# at USO's price ($153 against crude at $96.60), GC=F at GLD's, ES=F at SPY's:
# returns roughly tracked, every level was wrong. Yahoo's chart endpoint serves
# the contracts themselves (CME, NYMEX, COMEX, CBOT), free, in minute bars.
#
# Off until the stored proxy-level history under the futures symbols has been
# moved to the ETF symbols it really is (scripts/relabel_futures_proxies.sql);
# switched on before that, the first real crude print would read as a -37% move.
REAL_FUTURES = os.getenv("MACRO_REAL_FUTURES", "0") == "1"
YAHOO_CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?range=1d&interval=1m"
FUTURES_MAX_AGE_SEC = 30 * 60


def last_complete_bar(chart: dict, now_ts: float) -> dict:
    """The newest finished minute bar in a Yahoo chart response, or {}.

    The last bar is still filling, so the one before it is taken; a bar older
    than half an hour is a closed market, not a price."""
    try:
        res = chart["chart"]["result"][0]
        ts = res.get("timestamp") or []
        q = res["indicators"]["quote"][0]
    except (KeyError, IndexError, TypeError):
        return {}
    for i in range(len(ts) - 2, -1, -1):
        o, h, lo, c, v = (q.get(k, [None] * len(ts))[i] for k in ("open", "high", "low", "close", "volume"))
        if None in (o, h, lo, c) or c <= 0:
            continue
        if now_ts - ts[i] > FUTURES_MAX_AGE_SEC:
            return {}
        return {"close": float(c), "open": float(o), "high": float(max(h, o, c)), "low": float(min(lo, o, c)),
                "volume": float(v) if v is not None else None, "bar_time": int(ts[i])}
    return {}


async def fetch_yahoo_future(session: aiohttp.ClientSession, ticker: str) -> dict:
    """Tier 0 for futures: the contract's own latest minute bar."""
    try:
        async with session.get(YAHOO_CHART.format(symbol=ticker), headers={"User-Agent": "Mozilla/5.0"},
                               timeout=aiohttp.ClientTimeout(total=8.0)) as resp:
            if resp.status != 200:
                return {}
            bar = last_complete_bar(await resp.json(content_type=None), time.time())
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
        swallowed("collector_macro.yahoo_future", e, logger, detail=ticker)
        return {}
    if not bar:
        return {}
    return {**bar, "is_proxy": False, "proxy_symbol": ticker,
            "provider": f"Yahoo ({ticker}, exchange data, may be delayed up to 10 min)"}


async def fetch_yfinance_single(ticker: str) -> dict:
    """Tier 3: Fetch yfinance single ticker historical quote in thread executor."""
    loop = asyncio.get_running_loop()

    def _sync_yf():
        try:
            import yfinance as yf
            t = yf.Ticker(ticker)
            p = 0.0
            try:
                # Its own guard: yfinance raises KeyError 'currentTradingPeriod' inside fast_info for some symbols, and that used to skip the history fallback below.
                fi = getattr(t, 'fast_info', {})
                if isinstance(fi, dict) or hasattr(fi, '__getitem__'):
                    p = float(fi.get('lastPrice') or fi.get('last_price') or fi.get('previousClose') or 0.0)
            except Exception as _fast_exc:
                swallowed("collector_macro._sync_yf.fast_info", _fast_exc, logger, detail=str(ticker))
                p = 0.0
            if p <= 0:
                df = t.history(period="2d")
                if not df.empty and "Close" in df.columns:
                    p = float(df["Close"].iloc[-1])
            if p > 0.0:
                return {
                    "close": p,
                    "open": p,
                    "high": p,
                    "low": p,
                    # Absent rather than invented, as above.
                    "volume": None,
                    "is_proxy": False,
                    "provider": f"yfinance ({ticker})"
                }
        except Exception as _exc:
            swallowed("collector_macro._sync_yf", _exc, logger)
        return {}

    try:
        return await loop.run_in_executor(None, _sync_yf)
    except Exception:
        return {}


async def fetch_live_sofr_rate(session: aiohttp.ClientSession) -> dict:
    """
    Tier 1 Official Live SOFR Rate Collector via Federal Reserve Bank of New York API.
    Fallback: 13-Week T-Bill Yield (^IRX) via yfinance.
    """
    nyfed_url = "https://markets.newyorkfed.org/api/rates/secured/sofr/last/1.json"
    try:
        async with session.get(nyfed_url, timeout=aiohttp.ClientTimeout(total=5.0)) as resp:
            if resp.status == 200:
                data = await resp.json()
                ref_rates = data.get("refRates", [])
                if ref_rates:
                    pct = float(ref_rates[0].get("percentRate", 0.0))
                    if pct > 0:
                        return {
                            "rate_pct": pct,
                            "rate_decimal": round(pct / 100.0, 5),
                            "effective_date": ref_rates[0].get("effectiveDate", ""),
                            "provider": "Federal Reserve Bank of New York (SOFR)",
                            "source_type": "LIVE_FED_SOFR"
                        }
    except Exception as e:
        logger.debug(f"NY Fed SOFR fetch bypass: {e}")

    # Fallback: 13-Week T-Bill (^IRX)
    yf_res = await fetch_yfinance_single("^IRX")
    if yf_res and yf_res.get("close", 0.0) > 0.0:
        pct = yf_res["close"]
        return {
            "rate_pct": pct,
            "rate_decimal": round(pct / 100.0, 5),
            "effective_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "provider": "Treasury 13-Week T-Bill (^IRX)",
            "source_type": "LIVE_TBILL_YIELD"
        }

    logger.warning("SOFR fetch unavailable from both NY Fed and ^IRX; skipping SOFR publish.")
    return None


# Last quote published per ticker, as (close, high, low, volume).
#
# The macro tier polls on a fixed cadence and used to publish on every cycle
# whether or not the quote had moved. Outside regular hours the IEX feed's
# latestTrade is the previous session's last print and does not change, so a
# six-hour overnight window produced 211 rows per ticker carrying exactly ONE
# distinct close -- twelve of twelve macro instruments, against QQQ's 45
# distinct closes in 61 rows on a live feed.
#
# That is not a cosmetic duplication. Three things downstream read it as fact:
#
#   * The hourly continuous aggregate SUMs volume, so one real print of 1,000
#     was reported as 111,000 -- the figure measured the poll count.
#   * Bar-over-bar returns are exactly zero on every repeat, so two frozen
#     series correlate at |r| = 1.000 on the handful of bars that did move.
#     The first live peer-graph run published six such pairs.
#   * Any volume-spike or trend detector reading these bars was measuring the
#     polling cadence rather than the market.
#
# A quote that has not moved is not new information. Republishing it invents
# observations, and every consumer that counts bars was counting this one.
_last_published: Dict[str, tuple] = {}


# Constant-maturity Treasury yields, published daily by the Treasury itself.
#
# The macro engine reads sentinel:quotes:latest:US2Y and :US10Y and refuses to
# publish a rates regime without both. Nothing in the codebase had ever written
# either key, so the refusal was permanent: every 2s10s spread, curve-inversion
# signal and rates regime this platform could produce was unavailable, and the
# engine correctly logged that it was skipping rather than inventing a curve.
#
# The audit's standing note said closing this needed a data source rather than a
# code change, and named FRED -- which requires an API key nobody had issued.
# The Treasury publishes the same constant-maturity series itself, as CSV, with
# no key and no registration.
TREASURY_YIELD_CSV = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
    "daily-treasury-rates.csv/{year}/all"
    "?type={series}&field_tdr_date_value={year}&page&_format=csv"
)

# A yield, not a price. The TIP ETF trades near 107 and was once written to a
# yield key, which produced a fabricated 230bp breakeven; the macro engine now
# rejects that on read, and this rejects it on write.
YIELD_PLAUSIBLE_RANGE = (-5.0, 25.0)

# Column headings in the Treasury CSVs.
#
# The two series do not agree on capitalisation -- the nominal curve publishes
# "10 Yr" and the real curve "10 YR" -- so they are listed separately rather
# than shared. A single map would have matched one series and silently returned
# nothing for the other, which is the failure mode this whole collector exists
# to end.
TREASURY_COLUMNS = {
    "US2Y":  "2 Yr",
    "US10Y": "10 Yr",
    "US30Y": "30 Yr",
}

# The real (inflation-indexed) curve. Its ten-year point is the TIPS yield the
# macro engine reads, and nominal minus real is the inflation breakeven -- the
# number that was once fabricated at 230bp by treating the TIP ETF's price as a
# yield. Measured today it is 4.79 - 2.45, or 234bp.
TREASURY_REAL_COLUMNS = {
    "TIPS_YIELD": "10 YR",
}


def _parse_treasury_csv(text: str, columns: dict) -> dict:
    """The most recent row of a Treasury rates CSV, as {key: yield}.

    Rows are newest-first in the published file, but that is not relied on --
    the date column is parsed and the latest row wins, so a change in the
    Treasury's ordering cannot silently start returning January's curve.
    """
    import csv, io
    from datetime import datetime as _dt

    latest_date, latest_row = None, None
    for row in csv.DictReader(io.StringIO(text)):
        raw_date = (row.get("Date") or "").strip()
        if not raw_date:
            continue
        try:
            parsed = _dt.strptime(raw_date, "%m/%d/%Y")
        except ValueError:
            parser_skip("collector-macro", "parse_treasury_csv")
            continue
        if latest_date is None or parsed > latest_date:
            latest_date, latest_row = parsed, row

    if latest_row is None:
        return {}

    out = {"__date__": latest_date.strftime("%Y-%m-%d")}
    lo, hi = YIELD_PLAUSIBLE_RANGE
    for key, column in columns.items():
        raw = (latest_row.get(column) or "").strip()
        if not raw:
            continue
        try:
            value = float(raw)
        except ValueError:
            parser_skip("collector-macro", "parse_treasury_csv")
            continue
        if not (lo < value < hi):
            logger.warning(
                "Discarding %s=%s from the Treasury feed: outside the range a "
                "yield occupies.", key, value,
            )
            continue
        out[key] = value
    return out


async def fetch_treasury_yields(session: aiohttp.ClientSession, redis_client) -> dict:
    """Writes the constant-maturity curve to the quote cache.

    Returns what was written, empty when nothing could be. A yield that cannot
    be fetched leaves the key absent rather than stale-but-plausible: the macro
    engine's refusal is the correct behaviour on a missing input, and this must
    not defeat it by writing a guess.
    """
    if not redis_client:
        return {}

    year = datetime.now(timezone.utc).year
    written = {}
    series = (
        ("daily_treasury_yield_curve", TREASURY_COLUMNS),
        # Fetched separately because the two curves publish on their own
        # schedules -- the real curve is often a day ahead of the nominal one --
        # and a failure on either must not cost the other.
        ("daily_treasury_real_yield_curve", TREASURY_REAL_COLUMNS),
    )
    try:
        parsed = {}
        for series_name, columns in series:
            parsed_series = {}
            for fetch_year in (year, year - 1):
                url = TREASURY_YIELD_CSV.format(year=fetch_year, series=series_name)
                try:
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=20.0)) as resp:
                        if resp.status != 200:
                            logger.warning("Treasury %s (%s) returned HTTP %s", series_name, fetch_year, resp.status)
                            continue
                        body = await resp.text()
                except Exception as se:
                    logger.warning("Treasury %s (%s) fetch failed: %s", series_name, fetch_year, se)
                    continue
                parsed_series = _parse_treasury_csv(body, columns)
                if parsed_series:
                    break
            for key, value in parsed_series.items():
                # Each series reports its own date; the later one wins the label.
                if key == "__date__":
                    parsed[key] = max(parsed.get(key, ""), value)
                else:
                    parsed[key] = value

        for key, value in parsed.items():
            if key.startswith("__"):
                continue
            # Two days, so a long weekend or a federal holiday does not empty
            # the cache while the curve is simply unchanged.
            await redis_client.raw.set(
                quote_key(key), str(value), ex=QUOTE_CACHE_TTL_SEC,
            )
            written[key] = value

        if written:
            logger.info(
                "Treasury curve %s: %s",
                parsed.get("__date__", "?"),
                " ".join(f"{k}={v:.2f}%" for k, v in sorted(written.items())),
            )
    except Exception as e:
        logger.warning("Treasury yield fetch failed: %s", e)

    return written


def _quote_fingerprint(quote: dict) -> tuple:
    """What has to change before a quote counts as a new observation."""
    return (
        round(float(quote.get("close") or 0.0), 6),
        round(float(quote.get("high") or 0.0), 6),
        round(float(quote.get("low") or 0.0), 6),
        round(float(quote.get("volume") or 0.0), 6),
    )


async def fetch_and_publish(producer: SentinelProducer, redis_client=None):
    logger.info("Fetching real macro market quotes across 3-Tier API provider chain...")
    tickers = list(MACRO_TICKERS.keys())
    now = datetime.now(timezone.utc).isoformat()
    published = 0
    unchanged = 0

    async with aiohttp.ClientSession() as session:
        # Fetch and publish live SOFR / Risk-Free Rate
        sofr_data = await fetch_live_sofr_rate(session)
        # SOFR is set once a day. Publishing it on every 30-second poll made a
        # daily fixing look like a stream of ~2,880 observations, which is the
        # same defect as the frozen macro quotes and lands in the same
        # consumers. The effective_date is what changes when the rate is new.
        if sofr_data is not None:
            sofr_fingerprint = (sofr_data.get("effective_date"), sofr_data.get("rate_pct"))
            sofr_is_new = _last_published.get("__SOFR__") != sofr_fingerprint
            sofr_event = {
                "source": "nyfed_sofr",
                "raw_payload": {
                    "ticker": "SOFR",
                    "rate_pct": sofr_data["rate_pct"],
                    "risk_free_rate": sofr_data["rate_decimal"],
                    "effective_date": sofr_data["effective_date"],
                    "provider": sofr_data["provider"],
                    "source_type": sofr_data["source_type"]
                },
                "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"sofr_{int(time.time())}")),
                "occurred_at": now,
            }
            if sofr_is_new:
                await producer.send(Topics.RAW_TRADFI, sofr_event, key="SOFR")
                _last_published["__SOFR__"] = sofr_fingerprint
                logger.info(f"🏛️ Live Risk-Free Rate (SOFR) Published: {sofr_data['rate_pct']}% ({sofr_data['rate_decimal']}) via {sofr_data['provider']}")

        # 1. Fetch Alpaca snapshots for all ETF proxies simultaneously
        alpaca_quotes = await fetch_alpaca_quotes(tickers)
        if alpaca_quotes:
            logger.info(f"✅ Alpaca API returned real quotes for {len(alpaca_quotes)} instruments.")

        for ticker in tickers:
            try:
                q = {}

                # Tier 0: the futures contract itself.
                if REAL_FUTURES and ticker.endswith("=F"):
                    q = await fetch_yahoo_future(session, ticker)

                # Tier 1: Alpaca API
                if (not q or q.get("close", 0.0) <= 0.0) and ticker in alpaca_quotes:
                    q = alpaca_quotes[ticker]

                # Tier 2: Finnhub REST API
                if not q or q.get("close", 0.0) <= 0.0:
                    q = await fetch_finnhub_quote(session, ticker)

                # Tier 3: yfinance Single-Ticker Fetch
                if not q or q.get("close", 0.0) <= 0.0:
                    q = await fetch_yfinance_single(ticker)

                if not q or q.get("close", 0.0) <= 0.0:
                    logger.warning(f"No real market quote returned for {ticker}. Skipping ticker.")
                    continue

                fingerprint = _quote_fingerprint(q)
                current_price = q["close"]

                # The cache is refreshed before the dedup check, not after it.
                #
                # This is a latest-known-value store, not an event stream: an
                # unchanged price is still the current price. Writing it below
                # the `continue` meant the cache only refreshed while the market
                # was moving, so the moment it went quiet the entries aged out
                # and HYG, LQD and TIP disappeared from what the macro engine
                # reads. The dedup below is right -- it governs publication,
                # which is a claim that something happened -- and it should not
                # govern a cache whose only claim is "this is the last price we
                # saw".
                if redis_client:
                    try:
                        await redis_client.raw.set(
                            quote_key(ticker), str(current_price), ex=QUOTE_CACHE_TTL_SEC,
                        )
                    except Exception as qe:
                        logger.debug("Quote cache write failed for %s: %s", ticker, qe)

                # A quote that has not moved since the last cycle is the same
                # observation, not a new one. Skipping it is what keeps the
                # overnight window honest: gaps where the market was closed,
                # rather than rows asserting a print that never happened.
                if _last_published.get(ticker) == fingerprint:
                    unchanged += 1
                    continue

                # Direction against the day's open, as before; the bar's own
                # open is now the print itself.
                previous_price = q.get("day_open", q["open"])
                high_val       = q["high"]
                low_val        = q["low"]
                volume         = q["volume"]
                provider       = q["provider"]

                tick_direction = (
                    "UpTick" if current_price > previous_price
                    else ("DownTick" if current_price < previous_price else "ZeroTick")
                )

                # A futures minute bar is stamped at its own minute, so it lands
                # on the minute grid like every other bar; a quote at its fetch.
                bar_at = (datetime.fromtimestamp(q["bar_time"], tz=timezone.utc).isoformat()
                          if q.get("bar_time") else now)
                payload = {
                    # The enrichment path keys on this name; the provider rides
                    # in the payload.
                    "source": "finnhub_equities",
                    "raw_payload": {
                        "ticker": ticker,
                        "trade_type": "OHLCV_MINUTE_BAR",
                        "open": q["open"],
                        "close": current_price,
                        "high": high_val,
                        "low": low_val,
                        # Volume and notional are absent when the feed did not
                        # supply them, rather than zero or invented. A detector
                        # that cannot tell "no volume reported" from "no volume
                        # traded" will read the poll rate as market activity,
                        # which is precisely what the hardcoded constant caused.
                        "volume": volume,
                        "notional_usd": (current_price * volume) if volume is not None else None,
                        # What was actually quoted. MACRO_TICKERS are futures
                        # symbols and several are served by an ETF proxy, so a
                        # consumer reading close=141.54 under CL=F needs to know
                        # it is holding USO rather than crude.
                        "proxy_symbol": q.get("proxy_symbol"),
                        "is_proxy": bool(q.get("is_proxy")),
                        "tick_direction": tick_direction,
                        "name": MACRO_TICKERS[ticker],
                        "provider": provider
                    },
                    # Derived from the quote itself, not the clock. A clock-derived id is
                    # unique by construction, which means no consumer downstream can
                    # ever recognise a repeat.
                    "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"macro_{ticker}_{fingerprint}")),
                    "occurred_at": bar_at,
                }

                await producer.send(Topics.RAW_TRADFI, payload, key=ticker)
                _collector_metrics("collector-macro").ingested()

                _last_published[ticker] = fingerprint
                published += 1
                logger.info(f"📊 Real Macro Tick Published | {ticker} ({MACRO_TICKERS[ticker]}): ${current_price:.2f} via {provider}")

            except Exception as e:
                logger.error(f"Error processing macro ticker {ticker}: {e}", exc_info=True)

    if published > 0:
        logger.info(
            f"✅ Published {published}/{len(tickers)} real macro market ticks "
            f"({unchanged} unchanged since last cycle, not republished)."
        )
    elif unchanged:
        # The normal state of a closed market, and worth saying plainly rather
        # than warning about: nothing moved, so nothing was invented.
        logger.info(f"⏸️ Macro quotes unchanged for all {unchanged} ticker(s); nothing published.")
    else:
        logger.warning("No real macro ticks published this cycle.")


EIA_INTERVAL_SEC = 6 * 3600
_EIA_UPSERT_SQL = """
    INSERT INTO eia_weekly (series, week_ending, value) VALUES ($1, $2, $3)
    ON CONFLICT (series, week_ending) DO UPDATE SET value = EXCLUDED.value
"""


KALSHI_CONSENSUS_INTERVAL_SEC = 600
KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"


async def _kalshi_consensus_loop(redis_client) -> None:
    """Every ten minutes, each indicator's Kalshi-implied median for its next
    release (shared/utils/kalshi_consensus.py). Kept only when a median exists,
    so the last snapshot before the markets close is the one the release meets."""
    from economic_calendar import KALSHI_CONSENSUS_KEY
    from shared.utils import kalshi_consensus as kc

    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            async with aiohttp.ClientSession() as session:
                for indicator, (series, _factor) in kc.SERIES.items():
                    async with session.get(f"{KALSHI_BASE}/markets",
                                           params={"series_ticker": series, "status": "open", "limit": 200},
                                           timeout=aiohttp.ClientTimeout(total=30)) as resp:
                        if resp.status != 200:
                            continue
                        markets = (await resp.json()).get("markets") or []
                    snap = kc.consensus(markets, indicator, datetime.now(timezone.utc))
                    if snap:
                        await raw.hset(KALSHI_CONSENSUS_KEY, indicator, json.dumps(snap))
                    await asyncio.sleep(1)
        except Exception as e:
            swallowed("collector_macro.kalshi_consensus", e, logger)
        await asyncio.sleep(KALSHI_CONSENSUS_INTERVAL_SEC)


FIRST_RELEASE_INTERVAL_SEC = 24 * 3600
_FIRST_RELEASE_SQL = """
    INSERT INTO macro_first_release (series_id, period, value, realtime_start) VALUES ($1, $2, $3, $4)
    ON CONFLICT (series_id, period) DO NOTHING
"""


async def _first_release_loop() -> None:
    """Each macro series as first published, before revisions (FRED
    output_type=4, ALFRED's initial-release view): what a model could actually
    have known on the day, rather than today's revised history."""
    import fred_releases as fred
    from datetime import date as _date
    from shared.db import get_timescale
    from shared.utils.macro_publishers import PUBLISHED
    from shared.utils.retry_sleep import next_delay

    failures = 0
    while True:
        try:
            if fred.FRED_API_KEY:
                db = await get_timescale()
                async with aiohttp.ClientSession() as session:
                    # Only what is still read from FRED: since 4 Dec 2026 the other series are not archived from it.
                    kept = [s for s in fred.FRED_SERIES if s.series_id not in PUBLISHED]
                    for series in kept:
                        params = {"series_id": series.series_id, "api_key": fred.FRED_API_KEY, "file_type": "json",
                                  "output_type": 4, "observation_start": "2015-01-01",
                                  # Every vintage: output_type=4 reads the first of them, and
                                  # the default real-time window (today only) holds none.
                                  "realtime_start": "1776-07-04", "realtime_end": "9999-12-31"}
                        async with session.get(f"{fred.FRED_BASE}/series/observations", params=params,
                                               timeout=aiohttp.ClientTimeout(total=60)) as resp:
                            if resp.status != 200:
                                logger.warning("First release %s: HTTP %s %s", series.series_id, resp.status,
                                               (await resp.text())[:160])
                                continue
                            obs = (await resp.json()).get("observations") or []
                        rows = []
                        for o in obs:
                            try:
                                v = float(o["value"])
                            except (KeyError, TypeError, ValueError):
                                parser_skip("collector-macro", "first_release_loop")
                                continue
                            rows.append((series.series_id, _date.fromisoformat(o["date"]), v,
                                         _date.fromisoformat(o["realtime_start"])))
                        if rows:
                            await db.execute_many(_FIRST_RELEASE_SQL, rows)
                        await asyncio.sleep(1)
                logger.info("First-release macro values refreshed for %s series.", len(kept))
            failures = 0
        except Exception as e:
            failures += 1
            swallowed("collector_macro.first_release", e, logger)
        # A failed pass retries in 15 minutes, up to four times, instead of waiting the full interval.
        await asyncio.sleep(next_delay(failures, FIRST_RELEASE_INTERVAL_SEC))


# Each source's status, for the heartbeat (shared/utils/feed_status.py).
FEED_STATUS: Dict[str, Dict[str, Any]] = {}


async def _eia_history(session: aiohttp.ClientSession, name: str, api_key: str) -> List[Tuple[Any, float]]:
    """One series' weekly history. Raises EiaRefused with the reason when the EIA gives none."""
    from shared.utils import eia
    from shared.utils.feed_status import http_reason

    if api_key:
        url, params = eia.api_request(name, api_key)
    else:
        url, params = eia.HISTORY_URL.format(series=eia.SERIES[name][0] if name in eia.SERIES else eia.PRICES[name]), {}
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            body = await resp.text()
            if resp.status != 200:
                raise EiaRefused(http_reason(resp.status, body.replace(api_key, "***") if api_key else body))
        rows = eia.parse_api(json.loads(body)) if api_key else eia.parse_history(body)
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        # The address carries the key, so only the kind of failure is recorded.
        raise EiaRefused(f"request failed: {type(exc).__name__}") from None
    if not rows:
        raise EiaRefused("the answer holds no readings")
    return rows


class EiaRefused(Exception):
    """The EIA gave no usable answer; the text says why."""


async def refresh_eia(db: Any, session: aiohttp.ClientSession) -> Tuple[List[str], Optional[str]]:
    """The names of the series stored, and why the rest were not (None when all were)."""
    from shared.utils import eia

    api_key = os.getenv("EIA_API_KEY", "").strip()
    names = [*eia.SERIES, *eia.PRICES]
    stored: List[str] = []
    error: Optional[str] = None
    for name in names:
        try:
            rows = await _eia_history(session, name, api_key)
        except EiaRefused as exc:
            error = str(exc)
            dropped("collector_macro.eia", "the EIA gave no usable answer", logger, detail=f"{name}: {error}")
            _collector_metrics("collector-macro").rejected("eia")
            if error.startswith(("HTTP 401", "HTTP 403", "HTTP 429")):
                break                                # it refuses us, not this series
            continue
        await db.execute_many(_EIA_UPSERT_SQL, [(name, d, v) for d, v in rows])
        stored.append(name)
        await asyncio.sleep(2)
    if error and not api_key:
        error += " (EIA_API_KEY is not set)"
    return stored, error


async def _eia_loop(redis_client: Any = None) -> None:
    """The EIA's weekly petroleum stocks and gasoline price, full history each
    pass (shared/utils/eia.py). Published Mondays and Wednesdays; every six
    hours catches it."""
    from shared.db import get_timescale
    from shared.utils import eia
    from shared.utils.feed_status import next_status
    from shared.utils.retry_sleep import next_delay

    raw = getattr(redis_client, "raw", redis_client)
    failures = 0
    while True:
        try:
            if raw is not None and not FEED_STATUS and (blob := await raw.get(eia.FEED_STATUS_KEY)):
                FEED_STATUS.update(json.loads(blob))
            db = await get_timescale()
            async with aiohttp.ClientSession(headers={"User-Agent": "SENTINEL Intelligence Platform/1.0"}) as session:
                stored, error = await refresh_eia(db, session)
            total = len(eia.SERIES) + len(eia.PRICES)
            if error:
                logger.warning("EIA weekly stocks and prices: %d of %d series refreshed; %s", len(stored), total, error)
            else:
                logger.info("EIA weekly stocks and prices refreshed for %d series.", total)
            FEED_STATUS["eia"] = next_status(FEED_STATUS.get("eia"), datetime.now(timezone.utc), error=error)
            if raw is not None:
                await raw.set(eia.FEED_STATUS_KEY, json.dumps(FEED_STATUS))
            failures = 0
        except Exception as e:
            failures += 1
            swallowed("collector_macro.eia", e, logger)
        # A failed pass retries in 15 minutes, up to four times, instead of waiting the full interval. A refusal waits it out.
        await asyncio.sleep(next_delay(failures, EIA_INTERVAL_SEC))


async def main():
    logger.info(f"Starting Real-Market Macro Feed... Tracking {len(MACRO_TICKERS)} instruments.")
    producer = SentinelProducer(service_name="collector-macro")
    await producer.start()

    redis_client = None
    try:
        redis_client = await get_redis()
    except Exception as re:
        logger.warning(f"Redis unavailable for heartbeat: {re}")

    # §1.1 Universal heartbeat
    hb_task = None
    if redis_client:
        # Throughput counters. The heartbeat proves this process is alive;
        # these prove it is still producing.
        metrics = _collector_metrics("collector-macro")
        await metrics.start(redis_client)
        hb_task = safe_create_task(start_heartbeat_task(
            redis_client, "collector-macro", metadata=lambda: {"failing_feeds": failing_feeds(FEED_STATUS)}))

    from alt_publishers import record_values
    calendar_collector = EconomicCalendarCollector(
        producer=producer, poll_interval_sec=120, redis_client=redis_client, record=record_values,
    )

    # Loaded by file path: this package directory is `collector-macro`, and a
    # hyphen cannot appear in a Python module path, so `services.collector_macro`
    # does not resolve however the files are laid out.
    import importlib.util as _ilu

    def _load_sibling(mod_name: str):
        spec = _ilu.spec_from_file_location(
            f"collector_macro_{mod_name}", str(Path(__file__).parent / f"{mod_name}.py")
        )
        module = _ilu.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    # No freight loop. freight.py fetched nothing: it multiplied the last value
    # by a random drift of -1.5% to +2% every three minutes and published the
    # result as "live_measurement" -- 324 Baltic Dry, Freightos and HARPEX
    # prints a day, on weekends too, drifting from a 1,850 seed to 4,517. Cut on
    # 4 October; a real source goes here, not a simulated one.
    _regulatory = _load_sibling("regulatory")
    poll_federal_register = _regulatory.poll_federal_register
    RegulatoryDeduplicator = _regulatory.RegulatoryDeduplicator
    reg_dedup = RegulatoryDeduplicator(redis_client)

    async def _calendar_polling_loop():
        logger.info("📅 Economic Calendar polling loop initialized.")
        while True:
            try:
                events = await calendar_collector.poll_and_publish()
                if events:
                    logger.info(f"📊 Published {len(events)} new economic calendar release events.")
            except Exception as ce:
                logger.error(f"Economic calendar poll error: {ce}")
            await asyncio.sleep(calendar_collector.poll_interval_sec)

    async def _regulatory_polling_loop():
        logger.info("🏛️ Federal Register & Regulatory Policy loop initialized.")
        connector = aiohttp.TCPConnector(limit=10)
        async with aiohttp.ClientSession(connector=connector) as session:
            while True:
                try:
                    count = await poll_federal_register(session, producer, reg_dedup)
                    if count > 0:
                        logger.info(f"🏛️ Regulatory Policy Poll: Ingested {count} new rules/notices.")
                except Exception as re_err:
                    logger.debug(f"Regulatory poll notice: {re_err}")
                await asyncio.sleep(300)

    async def _treasury_polling_loop():
        """The constant-maturity curve, refreshed on a business-day cadence.

        Yields are published once each business day, so polling faster only
        re-reads the same row. Hourly is frequent enough to pick up the day's
        publication without waiting most of a day for it, and cheap enough that
        a missed fetch costs nothing -- the keys carry a two-day TTL, which
        spans a weekend or a federal holiday.
        """
        logger.info("🏦 Treasury constant-maturity yield loop initialized.")
        connector = aiohttp.TCPConnector(limit=4)
        async with aiohttp.ClientSession(connector=connector) as session:
            while True:
                try:
                    written = await fetch_treasury_yields(session, redis_client)
                    if not written:
                        # Said out loud. An empty write means the macro engine
                        # will keep refusing to publish a rates regime, and a
                        # silent failure here is indistinguishable from the
                        # years in which nothing wrote these keys at all.
                        logger.warning(
                            "Treasury yields unavailable this cycle; the rates "
                            "regime stays unpublished."
                        )
                except Exception as te:
                    logger.warning(f"Treasury poll notice: {te}")
                await asyncio.sleep(3600)

    treasury_task = safe_create_task(_treasury_polling_loop())
    eia_task = safe_create_task(_eia_loop(redis_client), name="eia")
    consensus_task = safe_create_task(_kalshi_consensus_loop(redis_client), name="kalshi-consensus")
    first_release_task = safe_create_task(_first_release_loop(), name="first-release")
    calendar_task = safe_create_task(_calendar_polling_loop())
    reg_task = safe_create_task(_regulatory_polling_loop())
    # Free datasets stored for measurement only (CFTC COT, Treasury auctions, Reg SHO list); none feeds an alert.
    dataset_tasks = [safe_create_task(_load_sibling(m).run_forever(), name=m)
                     for m in ("cftc_cot", "treasury_auctions", "reg_sho", "alt_data", "alt_wiki", "alt_keyed",
                               "alt_series", "alt_publishers", "alt_events", "public_macro_expansion",
                               "public_macro_wave4", "strait_reports")]

    try:
        while True:
            try:
                await fetch_and_publish(producer, redis_client)
            except Exception as e:
                logger.error(f"Macro feed iteration error: {e}", exc_info=True)

            await asyncio.sleep(POLL_INTERVAL)
    finally:
        if hb_task:
            hb_task.cancel()
        treasury_task.cancel()
        eia_task.cancel()
        consensus_task.cancel()
        first_release_task.cancel()
        calendar_task.cancel()
        reg_task.cancel()
        for t in dataset_tasks:
            t.cancel()
        await calendar_collector.close()
        await producer.close()


if __name__ == "__main__":
    try:
        from shared.utils.shutdown import run_service
        run_service(main())
    except KeyboardInterrupt:
        logger.info("Macro feed stopped by user.")
