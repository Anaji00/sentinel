"""Split- and dividend-adjusted historical bars from the vendor.

Every price series this platform reasons over was built by aggregating its own
live snapshots, which has two consequences that between them undermine most of
the statistics above it.

The first is corporate actions. Nothing in the tree handled splits, dividends
or spin-offs, and `simple_returns` guards only against division by zero -- so a
4:1 split arrived as a clean, finite -74.97% return. Measured through the
platform's own functions on a 120-bar series with one split in the middle, the
largest absolute return went from 0.0101 to 0.7497 and annualised GARCH
volatility from 10.2% to 18.2%; with beta=0.90 that variance shock has a
6.6-bar half-life, so the estimate stays wrong for days. A split is scheduled,
announced weeks ahead and carries no information at all, and it was producing
the strongest signal the detector can emit.

The second is depth. History equalled uptime: `tradfi_bars_1h` held 42 to 46
bars and a restart put it back to zero. Granger needs max_lag+20 observations,
cointegration and Hurst want hundreds, and the radar carries a 20-observation
warm-up that reset on every deploy. It is also why the methodology endpoint's
claim of "5-year rolling backtests" was not merely unimplemented but
unimplementable from this source.

Alpaca's historical bars endpoint takes an `adjustment` parameter accepting
raw, split, dividend, spin-off and all -- and its default is `raw`. This module
asks for `all`.

Three things it deliberately does not pretend to solve:

  * Survivorship. Alpaca's asset list is current listings, so backfilling only
    surviving symbols overstates any backtest run across it. The universe is
    passed in rather than discovered here, so the caller owns that choice, and
    `backfill_report` states the bias rather than burying it.

  * Point-in-time. Adjusted history is adjusted as of today, so a backtest
    reading it knows about splits that had not happened yet. That is standard
    for signal research and wrong for P&L claims, and the distinction is
    recorded on every row through `adjustment`.

  * The seam. Vendor bars and self-aggregated bars are built by different
    rules -- feed, extended-hours inclusion, which trades count. Backfill stops
    at `SEAM_GUARD_MINUTES` before now so the two do not interleave inside one
    bucket, and the vendor is authoritative for everything older.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import date, datetime, time as dtime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

import aiohttp

logger = logging.getLogger("collector.tradfi.backfill")

ALPACA_DATA_URL = "https://data.alpaca.markets/v2/stocks/bars"

# split, dividend and spin-off. The endpoint's default is `raw`, which is the
# defect this module exists to close, so it is named explicitly rather than
# relied upon.
ADJUSTMENT = os.getenv("ALPACA_BAR_ADJUSTMENT", "all")

# Consolidated (every exchange) minute bars. The free plan serves them once
# they are fifteen minutes old -- the seam guard below keeps backfill well past
# that -- and IEX alone is a different object: on 14 Oct its minute bars summed
# to 3.4M NVDA shares against 113.4M consolidated (119.4M with the auctions),
# and 0.6M AMD against 21.2M. Nothing downstream scales minute volume by the
# IEX share (the 5m z-score is on price; volume spikes read the live stream
# against its own baselines), so the backfilled record simply becomes the tape.
FEED = os.getenv("ALPACA_BAR_FEED", "sip")
# Daily history from every exchange. The free plan serves consolidated (SIP)
# bars older than fifteen minutes, and an IEX daily bar is a different object:
# its close is IEX's last trade, measured 25-40 bps from the official close on
# low-priced names (PLUG, AMC; 8 Oct 2026) and 3-4 bps on large caps, and its
# volume is 2-7% of the tape depending on the stock. Minute bars are
# consolidated too since 15 Oct 2026 (FEED above).
from shared.utils import api_pace  # noqa: E402
from shared.utils.collector_metrics import parser_skip  # noqa: E402
from shared.utils.bar_feed import DAILY_FEED  # noqa: E402  one setting for the data and its readers
from shared.utils.market_session import session_label_at  # noqa: E402
from shared.utils.quiet_failures import swallowed  # noqa: E402
DAILY_SOURCE = "alpaca_adjusted" if DAILY_FEED == "iex" else f"alpaca_adjusted_{DAILY_FEED}"

# The endpoint caps at 10,000 data points per response and the limit applies to
# the TOTAL across symbols, not per symbol -- so a large batch with a long
# window returns one symbol per page and paginates hard.
PAGE_LIMIT = int(os.getenv("ALPACA_BAR_PAGE_LIMIT", "10000"))

# Symbols per request. Kept well below the point where a single page holds one
# symbol's bars, so pagination stays shallow and a failure loses little work.
SYMBOLS_PER_REQUEST = int(os.getenv("ALPACA_BACKFILL_SYMBOLS_PER_REQUEST", "50"))

# How far back to reach on a first backfill.
#
# Sixty days of 1-minute bars is about 23,400 rows per ticker, which rolls up
# to roughly 390 hourly and 4,700 five-minute buckets -- enough for Hurst,
# GARCH, cointegration and Granger, all of which want hundreds of observations
# and were running on the 42 to 46 bars uptime had produced.
#
# Two years would be 196,000 rows per ticker, which against 1,132 tickers is
# 222 million rows on a host with a 26 GiB total allocation. That is still the
# binding constraint and 60 days is still the right answer -- but the reason
# given here used to include "and no retention policy", which stopped being
# true when migration 0020 added compression at 14 days and retention at 90.
# The number stands on its own merits; half its stated justification did not.
DEFAULT_LOOKBACK_DAYS = int(os.getenv("ALPACA_BACKFILL_DAYS", "60"))

# tradfi_bars is the ONE-MINUTE base table, and every continuous aggregate --
# 5m, 15m, 30m, 1h, 4h, 1d, 1w, 1mth -- is a time_bucket rollup of it. Writing
# bars of any other width into it would silently corrupt all of them: an hourly
# bar inserted here would be bucketed as though it were one minute's trading.
# The guard is in the function rather than the docstring because a comment
# cannot stop a caller.
BASE_TABLE_TIMEFRAME = "1Min"

# Vendor bars stop this far short of now, so they never land in the same bucket
# the live aggregator is still filling.
SEAM_GUARD_MINUTES = int(os.getenv("ALPACA_BACKFILL_SEAM_GUARD_MIN", "30"))

# Politeness between pages. The data API is rate limited per key and a backfill
# is not urgent work.
INTER_REQUEST_SLEEP_SEC = float(os.getenv("ALPACA_BACKFILL_SLEEP_SEC", "0.35"))
WRITE_CHUNK_ROWS = 2000
DAILY_WRITE_RETRY_SEC = 5.0

_INSERT_SQL = """
    INSERT INTO tradfi_bars (ticker, time, open, high, low, close, volume, session, source)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (ticker, time) DO UPDATE
    SET open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume,
        session = EXCLUDED.session,
        source = EXCLUDED.source;
"""


def _credentials() -> Optional[Dict[str, str]]:
    """Alpaca headers, or None when the key pair is absent.

    Absent credentials are a configuration state, not an error: the platform
    runs without a backfill, just with the short history it had before.
    """
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = (
        os.getenv("ALPACA_SECRET_KEY")
        or os.getenv("ALPACA_API_SECRET")
        or os.getenv("APCA_API_SECRET_KEY")
    )
    if not key or not secret:
        return None
    return {
        "APCA-API-KEY-ID": key,
        "APCA-API-SECRET-KEY": secret,
        "Accept-Encoding": "gzip, deflate",
    }


def _chunk(items: List[str], size: int) -> Iterable[List[str]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


# Alpaca refuses a whole request over one symbol it cannot read. The reaction study's list holds event subjects such as "Z AND ZG", "N/A", "TSX:ENB" and
# "600036": on 30 and 31 Dec 2026 they cost 20 of about 46 groups of fifty, and 334 of 2,282 names got bars. A name no US symbol can look like is not
# asked for. One that looks right and is refused by name is left out, and not asked for again until the collector restarts.
_SYMBOL = re.compile(r"[A-Z]{1,6}(?:[.-][A-Z]{1,3}){0,2}")
_REFUSED: set = set()
MAX_REFUSED_PER_RUN = 100         # each costs one more request


class SymbolRefused(RuntimeError):
    """Alpaca refused the request and named the symbol."""

    def __init__(self, symbol: str, message: str) -> None:
        super().__init__(message)
        self.symbol = symbol


def _askable(tickers: Iterable[str]) -> List[str]:
    """The names worth sending, in upper case. The rest are counted."""
    names = [str(t).strip().upper() for t in tickers]
    good = []
    for name in names:
        if _SYMBOL.fullmatch(name) and name not in _REFUSED:
            good.append(name)
        else:
            parser_skip("collector-tradfi", "backfill_symbol_not_asked")
    return good


def _without_refused(batch: List[str], error: Exception, report: Dict[str, Any]) -> Optional[List[str]]:
    """The group without the symbol Alpaca named, or None when the error is another one or too many were refused."""
    symbol = getattr(error, "symbol", None)
    if symbol not in batch or len(report["refused_symbols"]) >= MAX_REFUSED_PER_RUN:
        return None
    report["refused_symbols"].append(symbol)
    _REFUSED.add(symbol)
    parser_skip("collector-tradfi", "backfill_symbol_refused")
    logger.info("Alpaca does not know %s; the rest of its group is asked for again without it.", symbol)
    return [t for t in batch if t != symbol]


# The full history of names whose request failed when they were first asked for, a few at a time: sixty days of minutes for 150 names is at most
# about two and a half million rows, and all of the roughly 1,900 at once would be more than the database takes in a night.
HISTORY_REPAIR_PER_PASS = 150
HISTORY_MAX_TRIES = 3             # then left alone until the collector restarts
_OLD_BARS_SQL = ("SELECT DISTINCT ticker FROM tradfi_bars WHERE ticker = ANY($1::text[]) "
                 "AND time > NOW() - INTERVAL '55 days' AND time < NOW() - INTERVAL '20 days'")


def names_to_load(needed: Iterable[str], done: Iterable[str], loaded: Iterable[str], tries: Dict[str, int], room: int = HISTORY_REPAIR_PER_PASS) -> List[str]:
    """The names to ask sixty days for in this pass: every newly requested one, then up to `room` of those marked as done and never answered."""
    done, loaded = set(done), set(loaded)

    def wanted(names: Iterable[str]) -> List[str]:
        return sorted(t for t in names if _SYMBOL.fullmatch(t) and t not in loaded and tries.get(t, 0) < HISTORY_MAX_TRIES)

    return wanted(set(needed) - done) + wanted(done)[:room]


async def names_with_history(db_client: Any, names: List[str]) -> List[str]:
    """Of `names`, those that hold minute bars older than any top-up reaches, so their first request was answered."""
    rows = await db_client.query(_OLD_BARS_SQL, names) if names else []
    return sorted({str(r["ticker"]).upper() for r in rows or []})


def _parse_bar_time(raw: str) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except (ValueError, TypeError, AttributeError):
        return None


async def _fetch_page(
    session: aiohttp.ClientSession,
    headers: Dict[str, str],
    symbols: List[str],
    timeframe: str,
    start_iso: str,
    end_iso: str,
    page_token: Optional[str],
    feed: str = FEED,
) -> Tuple[Dict[str, List[dict]], Optional[str]]:
    """One page of bars. Returns ({symbol: [bar, ...]}, next_page_token)."""
    params = {
        "symbols": ",".join(symbols),
        "timeframe": timeframe,
        "start": start_iso,
        "end": end_iso,
        "adjustment": ADJUSTMENT,
        "feed": feed,
        "limit": str(PAGE_LIMIT),
    }
    if page_token:
        params["page_token"] = page_token

    await api_pace.slot(api_pace.ALPACA_STOCKS)
    async with session.get(ALPACA_DATA_URL, params=params, headers=headers, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        if resp.status == 429:
            # Rate limited. Surfaced rather than retried blindly, so a backfill
            # cannot turn into an unbounded loop against a throttled key.
            body = (await resp.text())[:200]
            raise RuntimeError(f"Alpaca rate limited the backfill (429): {body}")
        if resp.status != 200:
            body = (await resp.text())[:300]
            named = re.search(r'invalid symbol:\s*([^"}]+)', body, re.IGNORECASE)
            if named:
                raise SymbolRefused(named.group(1).strip().upper(), f"Alpaca bars returned {resp.status}: {body}")
            raise RuntimeError(f"Alpaca bars returned {resp.status}: {body}")
        payload = await resp.json()

    return (payload.get("bars") or {}), payload.get("next_page_token")


# The tradfi_bars_5m aggregate's own policy refreshes only the last day, so bars written for older days (a backfill, a repaired outage) stay invisible
# in it until it is refreshed for them (swe-review R2). One large refresh pushed Postgres to an out-of-memory kill at 07:29 UTC on 22 Nov, so the days
# written are only marked here and refreshed a day at a time: at most REFRESH_BATCH_DAYS per flush, flushes at least REFRESH_MIN_INTERVAL_SEC apart
# (a chunked backfill calls backfill_bars many times), failures counted and a day parked after REFRESH_MAX_ATTEMPTS. aggregate_refresh_loop drains what is left on its
# own timer under the same rate limit (36 days an hour at most from both paths together). State is per process: a restart
# forgets pending days, and scripts/refresh_bars_5m.py START END covers them by hand.
# 27 Nov: the 15m, 30m and 1h views are refreshed too (they were done by hand on 26 Nov), as separate (view, day) calls under the same budget of
# REFRESH_BATCH_DAYS calls a flush, 36 an hour, 5m first. What is pending or parked is kept in Redis, so a recreate no longer forgets it.
REFRESH_VIEWS = ("tradfi_bars_5m", "tradfi_bars_15m", "tradfi_bars_30m", "tradfi_bars_1h")
REFRESH_BATCH_DAYS = 3           # calls per flush; one call is one view for one day
REFRESH_MIN_INTERVAL_SEC = 300.0
REFRESH_PAUSE_SEC = 2.0
REFRESH_MAX_ATTEMPTS = 3
REFRESH_STATE_KEY = "sentinel:bars:aggregate_refresh"
REFRESH_STATE_TTL_SEC = 30 * 86400
_REFRESH_PENDING: set = set()    # (view index, day), so sorting gives every 5m day before any 15m day
_REFRESH_ATTEMPTS: Dict[Tuple[int, date], int] = {}
_REFRESH_PARKED: set = set()
_REFRESH_LAST_FLUSH: List[float] = []
_REFRESH_BUSY: List[bool] = []
_REFRESH_STORE: List[Any] = []   # the Redis client, bound by the collector; one-off scripts have none and keep the state in memory
_REFRESH_LOADED: List[bool] = []


def reset_aggregate_refresh() -> None:
    _REFRESH_PENDING.clear()
    _REFRESH_ATTEMPTS.clear()
    _REFRESH_PARKED.clear()
    _REFRESH_LAST_FLUSH.clear()
    _REFRESH_BUSY.clear()
    _REFRESH_STORE.clear()
    _REFRESH_LOADED.clear()


def pending_refresh_days() -> List[date]:
    return sorted({d for _, d in _REFRESH_PENDING})


def pending_refresh_calls() -> int:
    return len(_REFRESH_PENDING)


def parked_refresh_days() -> List[date]:
    return sorted({d for _, d in _REFRESH_PARKED})


def bind_refresh_store(raw: Any) -> None:
    _REFRESH_STORE[:] = [raw]
    _REFRESH_LOADED.clear()


async def load_refresh_state() -> None:
    """Merge what an earlier process left in Redis. A failed read is counted and tried again at the next save."""
    if not _REFRESH_STORE or _REFRESH_LOADED:
        return
    try:
        blob = await _REFRESH_STORE[0].get(REFRESH_STATE_KEY)
        data = json.loads(blob.decode() if isinstance(blob, bytes) else blob) if blob else {}
        for name, target in (("pending", _REFRESH_PENDING), ("parked", _REFRESH_PARKED)):
            for view, day in data.get(name) or []:
                if view in REFRESH_VIEWS:
                    target.add((REFRESH_VIEWS.index(view), date.fromisoformat(day)))
        _REFRESH_LOADED.append(True)
    except Exception as exc:
        swallowed("collector_tradfi.backfill.refresh_state_read", exc, logger)


async def save_refresh_state() -> None:
    """Write the state, only once the earlier one has been merged: an unread store is never overwritten with a partial list."""
    if not _REFRESH_STORE:
        return
    await load_refresh_state()
    if not _REFRESH_LOADED:
        return
    try:
        state = {name: [[REFRESH_VIEWS[i], d.isoformat()] for i, d in sorted(items)]
                 for name, items in (("pending", _REFRESH_PENDING), ("parked", _REFRESH_PARKED))}
        await _REFRESH_STORE[0].set(REFRESH_STATE_KEY, json.dumps(state), ex=REFRESH_STATE_TTL_SEC)
    except Exception as exc:
        swallowed("collector_tradfi.backfill.refresh_state_write", exc, logger)


def mark_refresh_window(start: datetime, end: datetime, now: Optional[datetime] = None) -> int:
    """Mark the days in [start, end] older than the aggregate policy's last day as needing a refresh of each view; returns the days added."""
    cutoff = ((now or datetime.now(timezone.utc)).date()) - timedelta(days=1)
    day, last, added = start.date(), end.date(), 0
    while day < cutoff and day <= last:
        new = {(i, day) for i in range(len(REFRESH_VIEWS))} - _REFRESH_PENDING - _REFRESH_PARKED
        _REFRESH_PENDING.update(new)
        added += 1 if new else 0
        day += timedelta(days=1)
    return added


async def flush_aggregate_refresh(db_client, max_days: int = REFRESH_BATCH_DAYS, min_interval_sec: float = REFRESH_MIN_INTERVAL_SEC,
                                  pause_sec: float = REFRESH_PAUSE_SEC, mono: Optional[float] = None) -> Dict[str, Any]:
    """Run up to `max_days` pending (view, day) refreshes, 5m and oldest first, one CALL each outside a transaction. Rate-limited; never raises."""
    import time as _time
    out: Dict[str, Any] = {"refreshed": 0, "failed": 0, "pending": len(_REFRESH_PENDING), "skipped": None}
    t = _time.monotonic() if mono is None else mono
    if not _REFRESH_PENDING:
        out["skipped"] = "nothing_pending"
        return out
    if _REFRESH_BUSY:
        out["skipped"] = "in_progress"      # a slow CALL must not be joined by a second one
        return out
    if _REFRESH_LAST_FLUSH and t - _REFRESH_LAST_FLUSH[-1] < min_interval_sec:
        out["skipped"] = "rate_limited"
        return out
    _REFRESH_LAST_FLUSH.append(t)
    _REFRESH_BUSY.append(True)
    done: List[str] = []
    try:
        for item in sorted(_REFRESH_PENDING)[:max_days]:
            index, day = item
            view, nxt = REFRESH_VIEWS[index], day + timedelta(days=1)
            try:
                await db_client.execute_without_transaction(f"CALL refresh_continuous_aggregate('{view}', '{day}', '{nxt}')")
                _REFRESH_PENDING.discard(item)
                _REFRESH_ATTEMPTS.pop(item, None)
                done.append(f"{view.rsplit('_', 1)[-1]} {day}")
                out["refreshed"] += 1
            except Exception as exc:
                out["failed"] += 1
                _REFRESH_ATTEMPTS[item] = _REFRESH_ATTEMPTS.get(item, 0) + 1
                swallowed("collector_tradfi.backfill.aggregate_refresh", exc, logger, detail=f"{view} {day}")
                if _REFRESH_ATTEMPTS[item] >= REFRESH_MAX_ATTEMPTS:
                    _REFRESH_PENDING.discard(item)
                    _REFRESH_PARKED.add(item)
            await asyncio.sleep(pause_sec)
    finally:
        _REFRESH_BUSY.clear()
    logger.info("Aggregate refresh: refreshed %d call(s) [%s], failed %d, pending %d, parked %d",
                len(done), ", ".join(done), out["failed"], len(_REFRESH_PENDING), len(_REFRESH_PARKED))
    out["pending"] = len(_REFRESH_PENDING)
    await save_refresh_state()
    return out


async def aggregate_refresh_loop(get_db, interval_sec: float = REFRESH_MIN_INTERVAL_SEC, pause_sec: float = REFRESH_PAUSE_SEC,
                                 sleep=asyncio.sleep, clock=None, store: Any = None) -> None:
    """Drain pending days on a timer, so they do not wait for another backfill that may never come. The flush keeps the rate limit, so this
    and the flush after a backfill together stay within one batch per interval. Never raises except on cancellation."""
    import time as _time
    clock = clock or _time.monotonic
    if store is not None:
        bind_refresh_store(store)
        await load_refresh_state()
    while True:
        await sleep(max(interval_sec, REFRESH_MIN_INTERVAL_SEC))
        if not _REFRESH_PENDING:
            continue
        try:
            await flush_aggregate_refresh(await get_db(), pause_sec=pause_sec, mono=clock())
        except Exception as exc:
            swallowed("collector_tradfi.backfill.aggregate_refresh_loop", exc, logger)


async def backfill_bars(
    db_client,
    tickers: List[str],
    timeframe: str = "1Min",
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    session: Optional[aiohttp.ClientSession] = None,
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Load adjusted vendor bars into tradfi_bars for the given tickers.

    `start`/`end` bound an exact window (the settle pass); otherwise the window
    is `lookback_days` back from the seam guard. `end` is clamped to the seam
    guard either way: the free plan refuses consolidated bars under fifteen
    minutes old.

    Idempotent: the insert upserts on (ticker, time), so a re-run repairs rows
    rather than duplicating them -- which is also how an unadjusted history
    already in the table gets corrected once this has run over it.
    """
    if str(timeframe) != BASE_TABLE_TIMEFRAME:
        raise ValueError(
            f"tradfi_bars is the {BASE_TABLE_TIMEFRAME} base table that every "
            f"continuous aggregate rolls up from; writing {timeframe} bars into "
            f"it would corrupt every rollup. Aggregate from the base instead."
        )

    report: Dict[str, Any] = {
        "requested_tickers": len(tickers),
        "timeframe": timeframe,
        "adjustment": ADJUSTMENT,
        "feed": FEED,
        "lookback_days": lookback_days,
        "bars_written": 0,
        "tickers_with_data": 0,
        "pages": 0,
        "errors": [],
        "refused_symbols": [],
        "failed_tickers": [],
        # Stated on every run, because a caller reading bar counts will not
        # otherwise know which biases the numbers carry.
        "caveats": [
            "survivorship: the ticker list is current listings, so backtests "
            "across this history exclude names that have since delisted",
            "point-in-time: prices are adjusted as of today, so a backtest "
            "reading them knows about splits that had not yet occurred",
        ],
    }

    headers = _credentials()
    if headers is None:
        report["errors"].append("no Alpaca credentials; backfill skipped")
        logger.warning(
            "Historical backfill skipped: ALPACA_API_KEY / ALPACA_SECRET_KEY are not set. "
            "Price history will remain limited to what this process has observed live."
        )
        return report

    if not tickers:
        return report

    guard = datetime.now(timezone.utc) - timedelta(minutes=SEAM_GUARD_MINUTES)
    end = min(end, guard) if end else guard
    start = start or (end - timedelta(days=lookback_days))
    if start >= end:
        return report
    start_iso, end_iso = start.isoformat(), end.isoformat()
    source = f"alpaca_{FEED}"

    owns_session = session is None
    session = session or aiohttp.ClientSession()
    seen_tickers: set = set()

    try:
        for batch in _chunk(_askable(tickers), SYMBOLS_PER_REQUEST):
            page_token: Optional[str] = None
            while batch:
                try:
                    bars_by_symbol, page_token = await _fetch_page(
                        session, headers, batch, timeframe, start_iso, end_iso, page_token
                    )
                except Exception as e:
                    rest = _without_refused(batch, e, report)
                    if rest is not None:
                        batch = rest
                        await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)
                        continue
                    report["errors"].append(f"{batch[0]}..{batch[-1]}: {e}")
                    report["failed_tickers"].extend(batch)
                    logger.warning("Backfill page failed for %s symbols: %s", len(batch), e)
                    break

                report["pages"] += 1
                rows: List[tuple] = []
                for symbol, bars in bars_by_symbol.items():
                    if not bars:
                        continue
                    seen_tickers.add(symbol)
                    for b in bars:
                        ts = _parse_bar_time(b.get("t"))
                        if ts is None:
                            continue
                        try:
                            rows.append((
                                symbol,
                                ts,
                                float(b.get("o", 0.0)),
                                float(b.get("h", 0.0)),
                                float(b.get("l", 0.0)),
                                float(b.get("c", 0.0)),
                                float(b.get("v", 0.0) or 0.0),
                                # The session by the bar's own time, and the
                                # provider in its own column (was session =
                                # 'vendor_backfill', which lost both).
                                session_label_at(symbol, ts),
                                source,
                            ))
                        except (TypeError, ValueError):
                            parser_skip("collector-tradfi", "backfill_bars")
                            continue

                if rows:
                    written = await _write_rows(db_client, rows)
                    report["bars_written"] += written
                    if written < len(rows):
                        report["failed_tickers"].extend(t for t in bars_by_symbol if t not in report["failed_tickers"])

                if not page_token:
                    break
                await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)

            await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)
    finally:
        if owns_session:
            await session.close()

    if report["bars_written"]:
        # After the writes: mark the days older than the aggregate policy's last day, then refresh a bounded few of them.
        mark_refresh_window(start, end)
        await save_refresh_state()
        report["aggregate_refresh"] = await flush_aggregate_refresh(db_client)

    report["tickers_with_data"] = len(seen_tickers)
    logger.info(
        "Historical backfill complete: %s bars for %s/%s tickers over %s days "
        "(timeframe=%s adjustment=%s feed=%s, %s pages, %s errors)",
        report["bars_written"], report["tickers_with_data"], report["requested_tickers"],
        lookback_days, timeframe, ADJUSTMENT, FEED, report["pages"], len(report["errors"]),
    )
    return report


_DAILY_INSERT_SQL = """
    INSERT INTO daily_bars (ticker, day, open, high, low, close, volume, source)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (ticker, day) DO UPDATE
    SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
        close = EXCLUDED.close, volume = EXCLUDED.volume, source = EXCLUDED.source;
"""

# Today's daily bar is not stored until the session is over. Alpaca serves the
# current day's bar as it stands at the request, and a top-up that ran at 09:39
# New York time on 19 Oct 2026 stored Monday's "close" from nine minutes of
# trading (AAPL 2.8M shares of a 60M day) -- read that night as the session's
# close by the factor model, the paper ledger and the portfolio's marks.
SESSION_FINAL_NY = dtime(16, 30)
_NY = ZoneInfo("America/New_York")


def is_final(bar_day: date, now: Optional[datetime] = None) -> bool:
    """Whether a daily bar for `bar_day` is complete: any earlier day, or
    today once New York is past SESSION_FINAL_NY."""
    ny = (now or datetime.now(timezone.utc)).astimezone(_NY)
    return bar_day < ny.date() or (bar_day == ny.date() and ny.time() >= SESSION_FINAL_NY)


# How deep a ticker's first daily load goes, and how much a top-up rewrites.
DAILY_DEEP_YEARS = int(os.getenv("DAILY_BARS_DEEP_YEARS", "5"))
DAILY_TOPUP_DAYS = 10


async def backfill_daily_bars(
    db_client,
    tickers: List[str],
    lookback_days: int,
    session: Optional[aiohttp.ClientSession] = None,
    until: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Adjusted daily bars into the permanent daily_bars table.

    Separate from tradfi_bars on purpose: that is the one-minute base every
    continuous aggregate rolls up from, retained 400 days. Daily history is
    small, kept forever, and is what anything measured over months or years
    reads. Idempotent: upserts on (ticker, day), so a top-up also repairs.

    `until` ends the window earlier than now, so older years can be added to
    names already loaded without fetching their recent history again."""
    report: Dict[str, Any] = {"requested_tickers": len(tickers), "lookback_days": lookback_days,
                              "bars_written": 0, "tickers_with_data": 0, "pages": 0, "errors": [], "refused_symbols": [], "failed_tickers": []}
    headers = _credentials()
    if headers is None or not tickers:
        if headers is None:
            report["errors"].append("no Alpaca credentials; daily backfill skipped")
        return report
    end = min(until, datetime.now(timezone.utc)) if until else datetime.now(timezone.utc)
    end -= timedelta(minutes=SEAM_GUARD_MINUTES)
    start = end - timedelta(days=lookback_days)
    owns_session = session is None
    session = session or aiohttp.ClientSession()
    seen: set = set()
    try:
        for batch in _chunk(_askable(tickers), SYMBOLS_PER_REQUEST):
            page_token: Optional[str] = None
            while batch:
                try:
                    bars_by_symbol, page_token = await _fetch_page(
                        session, headers, batch, "1Day", start.isoformat(), end.isoformat(), page_token,
                        feed=DAILY_FEED,
                    )
                except Exception as e:
                    rest = _without_refused(batch, e, report)
                    if rest is not None:
                        batch = rest
                        await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)
                        continue
                    report["errors"].append(f"{batch[0]}..{batch[-1]}: {e}")
                    report["failed_tickers"].extend(batch)
                    logger.warning("Daily backfill page failed for %s symbols: %s", len(batch), e)
                    break
                report["pages"] += 1
                rows: List[tuple] = []
                for symbol, bars in bars_by_symbol.items():
                    for b in bars or []:
                        ts = _parse_bar_time(b.get("t"))
                        if ts is None:
                            continue
                        try:
                            close = float(b.get("c"))
                        except (TypeError, ValueError):
                            parser_skip("collector-tradfi", "backfill_daily_bars")
                            continue
                        if close <= 0 or not is_final(ts.astimezone(_NY).date()):
                            continue
                        seen.add(symbol)
                        rows.append((
                            symbol, ts.date(),
                            float(b.get("o") or close), float(b.get("h") or close),
                            float(b.get("l") or close), close, float(b.get("v") or 0.0), DAILY_SOURCE,
                        ))
                if rows:
                    # Sorted so two writers overlapping on a day take row locks in
                    # one order; 30 Oct 2026 lost a page to "deadlock detected".
                    rows.sort(key=lambda r: (r[0], r[1]))
                    for attempt in range(2):
                        try:
                            executemany = getattr(db_client, "execute_many", None) or getattr(db_client, "executemany", None)
                            if callable(executemany):
                                await executemany(_DAILY_INSERT_SQL, rows)
                            else:
                                for row in rows:
                                    await db_client.execute(_DAILY_INSERT_SQL, *row)
                            report["bars_written"] += len(rows)
                            break
                        except Exception as e:
                            if attempt == 0:
                                await asyncio.sleep(DAILY_WRITE_RETRY_SEC)
                                continue
                            report["errors"].append(f"write {batch[0]}..: {type(e).__name__}: {e}")
                            report["failed_tickers"].extend(t for t in bars_by_symbol if t not in report["failed_tickers"])
                            logger.error("Daily bar write failed: %s: %s", type(e).__name__, e)
                if not page_token:
                    break
                await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)
            await asyncio.sleep(INTER_REQUEST_SLEEP_SEC)
    finally:
        if owns_session:
            await session.close()
    report["tickers_with_data"] = len(seen)
    logger.info("Daily backfill: %s bars for %s/%s tickers over %s days (%s pages, %s errors)",
                report["bars_written"], len(seen), len(tickers), lookback_days,
                report["pages"], len(report["errors"]))
    return report


async def _write_rows(db_client, rows: List[tuple]) -> int:
    """Upsert bars, preferring a batched executemany where the client offers one.

    In chunks, each its own transaction: 10,000 rows at once outlast the pool's
    60 s statement timeout while the database is catching up (4 Nov 2026), and
    the whole batch was lost for one timeout."""
    written = 0
    executemany = getattr(db_client, "execute_many", None) or getattr(db_client, "executemany", None)
    for k in range(0, len(rows), WRITE_CHUNK_ROWS):
        chunk = rows[k:k + WRITE_CHUNK_ROWS]
        try:
            if callable(executemany):
                await executemany(_INSERT_SQL, chunk)
            else:
                for row in chunk:
                    await db_client.execute(_INSERT_SQL, *row)
            written += len(chunk)
        except Exception as e:
            # Loud, unlike the debug-level handler the live bar writer uses. A
            # backfill that silently writes nothing looks exactly like a backfill
            # that was never needed. By type too: a timeout's message is empty.
            logger.error("Backfill insert failed for %s rows: %s: %s", len(chunk), type(e).__name__, e)
    return written
