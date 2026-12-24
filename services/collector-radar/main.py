"""
services/collector-radar/main.py

QUANTITATIVE RADAR COLLECTOR (ALPACA EDITION)
=============================================
Scans the entire US Equities universe dynamically using Alpaca's Snapshot API.
Maintains rolling volume/volatility baselines via Exponential Moving Average.
Emits mathematical anomalies (Z-Score > 3.0) to the Agentic tier for LLM arbitration.
"""

import socket
import asyncio
import aiohttp
import logging
import os
import sys
import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.quiet_failures import dropped, swallowed
from shared.utils import api_pace, day_moves, dividends, filing_time, session_move, usual_volume
from shared.utils.market_cap import has_been_resolved, store_market_cap
from shared.utils.watchlists import WATCHED_EQUITIES_KEY
from shared.kafka import SentinelProducer, Topics
from shared.utils.radar_keys import (
    MOVERS_DAY_ZSET,
    MOVERS_TTL_SEC,
    RADAR_SWEEP_STATE_KEY,
    movers_snapshot_key,
    radar_baseline_key,
    radar_observations_key,
    radar_variance_key,
)
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.equities import is_valid_primary_equity

from regime import MarketRegime
import cross_asset_watch
import after_hours_watch
import cap_fallback
import day_move_watch
import dividends_today
import halts_watch
from usual_volume_store import UsualVolume
from zoneinfo import ZoneInfo
from shared.utils.collector_metrics import CollectorMetrics, us_equity_active_window_open
from shared.utils.tasks import safe_create_task

# ─── CONFIGURATION & STANDARDS ────────────────────────────────────────────────
from shared.utils.market_session import poll_interval, wait_for_next_poll
from shared.utils.logging import setup_sentinel_logging
# Credential redaction rides on the shared handler.
#
# This called logging.basicConfig(), which installs a plain StreamHandler
# with no RedactingFilter -- so any credential appearing in an exception
# message reached stdout in clear. asyncpg and aioredis raise connection
# errors whose text embeds the full DSN, password included, and this
# service connects to both. Fourteen of nineteen services already went
# through setup_sentinel_logging; these five did not.
logger = setup_sentinel_logging("collector.radar", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

# What the radar wants when the market is busy. Everything slower than this is
# derived from the session rather than configured separately.
RADAR_BASE_POLL_SEC = 60.0


ALPACA_API_KEY = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
ALPACA_DATA_URL = "https://data.alpaca.markets/v2/stocks/snapshots"

# How long a per-ticker volume baseline is kept.
#
# Long enough that a ticker trading weekly keeps its history, short enough that
# the long tail of 11,631 evaluated symbols does not accumulate forever.
BASELINE_TTL_SEC = 14 * 86400

# A z-score needs a distribution behind it.
#
# The baseline carried no observation count, so the second bar a ticker ever
# traded was measured against a variance built from one -- effectively zero --
# and came back thousands of sigma from a mean of almost nothing. Measured over
# 24 hours: 2,918 volume-spike events, median z 3.42, and 91 of them above
# 1,000, topping out at 78,542.32. A z of 78,542 is not a large measurement; it
# is a division by a variance that collapsed.
#
# Below this count the ticker is still tracked and its baseline still updated,
# but no spike is emitted: the honest answer for an instrument the platform has
# barely seen is that it does not yet know what normal looks like. This is the
# same rule the aviation gap detector applies with its sixty-sample floor.
MIN_BASELINE_OBSERVATIONS = 20

# The variance floor was `max(1.0, var)` -- one share, absolute.
#
# For a ticker whose mean bar is 800 shares that is no floor at all, and for one
# whose mean bar is 2,000,000 it is meaninglessly small. Volume is heteroscedastic
# across instruments, so the floor has to scale with the instrument: a standard
# deviation is never taken as less than this share of the mean. 0.10 is
# deliberately loose -- it bounds the pathology without flattening genuine
# low-variance names.
MIN_CV_FLOOR = 0.10

# Beyond this, the number describes the denominator rather than the trade. Kept
# generous -- a genuine 30-sigma volume event is real and should still read as
# extraordinary -- but bounded, because everything downstream treats this as a
# continuous magnitude: radar multiplies it, correlation derives confidence from
# it, and the reasoning prompt prints it to a model.
Z_SCORE_REPORTING_CAP = 50.0

# A spike is published only while its minute bar is this recent. The free feed can run fifteen minutes late.
MAX_LIVE_BAR_AGE = timedelta(minutes=30)


class QuantRadar:
    def __init__(self, redis_client):
        self.redis = redis_client
        # The minute bar last evaluated for each ticker. The snapshot returns the latest bar whether or not it is new, so without this
        # one quiet-hours bar was counted on every poll until the baseline was that bar and the open looked like a spike.
        self._last_bar: Dict[str, str] = {}
        self.usual = UsualVolume(getattr(redis_client, "raw", None))

    def is_new_bar(self, ticker: str, bar_time: Any) -> bool:
        """True the first time a ticker's bar is offered. A bar with no time cannot be told apart, so it counts."""
        stamp = str(bar_time or "")
        if not stamp:
            return True
        if self._last_bar.get(ticker) == stamp:
            return False
        self._last_bar[ticker] = stamp
        return True

    async def _get_baseline(self, ticker: str) -> Tuple[float, float, int]:
        mean_key = radar_baseline_key(ticker)
        var_key = radar_variance_key(ticker)
        n_key = radar_observations_key(ticker)

        mean = float(await self.redis.raw.get(mean_key) or 0.0)
        var = float(await self.redis.raw.get(var_key) or 0.0)
        # How many bars this baseline is built from. Without it there is no way
        # to tell a settled distribution from one observation.
        try:
            n = int(await self.redis.raw.get(n_key) or 0)
        except (TypeError, ValueError):
            n = 0

        return mean, var, n
    
    async def _update_baseline(self, ticker: str, current_vol: float, mean: float, var: float, alpha: float):
        new_mean = (alpha * current_vol) + ((1 - alpha) * mean)
        new_var = (alpha * (current_vol - mean)**2) + ((1 - alpha) * var)

        # An expiry, so the baseline can be evicted.
        #
        # The radar evaluates 11,631 symbols a scan and wrote two permanent keys
        # per ticker: 3,548 of them with no TTL, the largest non-evictable family
        # in the instance. Under volatile-lru Redis may only reclaim keys that
        # carry a TTL, so these accumulated until every write began returning
        # "command not allowed when used memory > 'maxmemory'" -- which took the
        # supervisor's dispatch down with it.
        #
        # A volume baseline for a ticker nobody has traded in a month is not
        # worth holding, and an active ticker rewrites its own key on every
        # scan, so the expiry never bites on anything in use.
        pipe = self.redis.raw.pipeline()
        pipe.set(radar_baseline_key(ticker), new_mean, ex=BASELINE_TTL_SEC)
        pipe.set(radar_variance_key(ticker), new_var, ex=BASELINE_TTL_SEC)
        # Counted with the same expiry as the moments it describes, so a
        # baseline and its observation count can never disagree about how much
        # history there is.
        pipe.incr(radar_observations_key(ticker))
        pipe.expire(radar_observations_key(ticker), BASELINE_TTL_SEC)
        await pipe.execute()

    async def evaluate_volume(self, ticker:str, current_vol: float, current_price: float, alpha: float, z_threshold: float) -> Tuple[bool, float]:
        # 1. PRIMARY EQUITY & DERIVATIVE FILTER: Exclude derivative ETFs (NVDY), crypto, and options
        if not is_valid_primary_equity(ticker):
            return False, 0.0

        # 2. HEIGHTENED NOTIONAL GATEKEEPER: Ignore retail noise.
        # Evaluate if >= $150,000 is moving in a single bar.
        notional_flow = current_vol * current_price
        if notional_flow < 150_000:
            return False, 0.0
        # 3. INTRADAY VWAP CURVE NORMALIZATION
        # Standardize volume spikes against intraday U-shaped volume curve profile
        vwap_mult = MarketRegime.get_intraday_volume_multiplier()
        normalized_vol = current_vol / vwap_mult

        mean, var, n = await self._get_baseline(ticker)

        # The baseline is updated whether or not a spike is emitted, so a
        # warming-up ticker still accumulates history. It is updated *after* the
        # comparison, so a spike is measured against the market before it rather
        # than against a baseline it has already moved -- the mistake that made
        # a first-ever earnings surprise look unremarkable.
        await self._update_baseline(ticker, current_vol, mean, var, alpha)

        # A baseline with moments but no count predates the counter.
        #
        # 2,179 tickers hold 1m_mean and 1m_var; 1,178 hold 1m_n. The counter was
        # introduced after the moments, so roughly a thousand instruments have a
        # baseline they cannot use and emit nothing until they have been observed
        # MIN_BASELINE_OBSERVATIONS more times. Waiting is the correct behaviour
        # -- a count of zero is the honest statement about a baseline whose
        # history was never recorded -- but it was silent, and the only way to
        # discover it was to compare Redis key counts by hand.
        if n == 0 and mean > 0:
            self._uncounted_baselines = getattr(self, "_uncounted_baselines", 0) + 1
            if self._uncounted_baselines % 500 == 1:
                logger.info(
                    "%s tickers have a baseline with no observation count and are "
                    "warming up before they can report a spike. This resolves as "
                    "each is next observed.", self._uncounted_baselines,
                )

        if n < MIN_BASELINE_OBSERVATIONS or mean <= 0:
            # Not enough history to say what unusual means here.
            return False, 0.0

        # The floor scales with the instrument. `max(1.0, var)` was one share,
        # which for a thinly-traded name is no floor at all -- and it is exactly
        # the thin names that produced the four- and five-figure z-scores, where
        # the flows were *smaller* than the ones scoring in the twenties.
        std_dev = max(math.sqrt(max(0.0, var)), mean * MIN_CV_FLOOR)
        if std_dev <= 0:
            return False, 0.0

        z_score = (normalized_vol - mean) / std_dev

        # A z above this is not a measurement of the market, it is a
        # measurement of the baseline. Reported at its cap and logged, rather
        # than published as though 78,542 sigma were a finding.
        if z_score > Z_SCORE_REPORTING_CAP:
            logger.warning(
                "%s z-score %.1f exceeds the reporting cap (%d bars of history, "
                "mean %.0f, sd %.1f). Capped -- a z this size measures the "
                "baseline, not the flow.",
                ticker, z_score, n, mean, std_dev,
            )
            z_score = Z_SCORE_REPORTING_CAP

        return z_score > z_threshold, z_score

async def fetch_tradable_universe(session: aiohttp.ClientSession) -> List[str]:
    api_key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret_key = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    headers = {"APCA-API-KEY-ID": api_key, "APCA-API-SECRET-KEY": secret_key}
    
    urls = [
        "https://paper-api.alpaca.markets/v2/assets?status=active&asset_class=us_equity",
    ]
    
    for url in urls:
        try:
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 200:
                    assets = await resp.json()
                    tickers = [
                        a["symbol"] for a in assets 
                        if a.get("tradable") and a.get("exchange") != "OTC" and is_valid_primary_equity(a["symbol"])
                    ]
                    if len(tickers) > 100:
                        logger.info(f"🌐 Dynamic Tradable Universe Acquired: Tracking {len(tickers)} US equities via {url}.")
                        try:
                            redis_client = await get_redis()
                            await redis_client.raw.delete("sentinel:equities:valid_set")
                            await redis_client.raw.sadd("sentinel:equities:valid_set", *tickers)
                        except Exception as rx:
                            logger.warning(f"Failed to cache valid equities set to Redis: {rx}")
                        return tickers
                else:
                    body = await resp.text()
                    logger.warning(f"Universe fetch {url} returned HTTP {resp.status}: {body[:100]}")
        except Exception as e:
            logger.warning(f"Universe fetch error for {url}: {e}")
            
    logger.error("Could not acquire dynamic Alpaca assets directory.")
    return []

def chunk_list(data: List[str], chunk_size: int):
    for i in range(0, len(data), chunk_size): yield data [i:i + chunk_size]

async def heartbeat_loop(state: dict):
    start_time = asyncio.get_event_loop().time()
    while True:
        await asyncio.sleep(60)
        elapsed = asyncio.get_event_loop().time() - start_time
        logger.info(
            f"⏱ RADAR HEARTBEAT | uptime={int(elapsed)}s "
            f"| total_evaluated={state.get('total_evaluated', 0)} "
            f"| total_anomalies={state.get('total_anomalies', 0)} "
            f"| polls={state.get('polls', 0)}"
        )

def _as_float(value) -> float:
    """A number, or 0.0. A missing bar is not a price of zero anywhere below."""
    try:
        out = float(value)
    except (TypeError, ValueError):
        return 0.0
    return out if out == out and out not in (float("inf"), float("-inf")) else 0.0


def _percent_moves(prev_close: float, day_open: float, day_close: float):
    """gap, intraday and day moves as percentages, or None if unknowable.

    None rather than zero: a symbol with no previous close has not been flat,
    it has not been measured, and a zero here would rank it in the middle of
    the movers list rather than leaving it out.
    """
    if prev_close <= 0 or day_close <= 0:
        return None
    day_pct = (day_close / prev_close - 1.0) * 100.0
    out = {"day_pct": round(day_pct, 4), "prev_close": prev_close, "last_price": day_close}
    if day_open > 0:
        out["gap_pct"] = round((day_open / prev_close - 1.0) * 100.0, 4)
        out["intraday_pct"] = round((day_close / day_open - 1.0) * 100.0, 4)
        out["day_open"] = day_open
    return out


FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY", "").strip()

# How many Finnhub profile lookups a minute the backfill may spend.
#
# Finnhub's limit is sixty a minute and this key is shared with the tradfi
# collector, so half of it is the most this may take.
MCAP_LOOKUPS_PER_PASS = int(os.getenv("RADAR_MCAP_LOOKUPS_PER_PASS", "25"))
# How long one pass may wait, in all, for names the day-move watch queued. With no wait, a single background Finnhub reader left the
# radar about one lookup a pass, and a big mover without a cap on file raised no alert until that reader was done (24 Dec 2026).
MCAP_PRIORITY_WAIT_SEC = 10.0

# How far in from each end of the board to bother resolving.
#
# Only symbols that could appear on a gated board need a market capitalisation,
# and those are the extremes of the move distribution. Walking inward from both
# ends resolves the displayable names first and reaches the middle -- which
# nobody asks about -- never.
MCAP_CANDIDATE_DEPTH = int(os.getenv("RADAR_MCAP_CANDIDATE_DEPTH", "400"))


async def _resolve_market_cap(
    session, ticker: str, max_wait: float = 0.0
) -> Optional[Tuple[float, str]]:
    """Market capitalisation and its currency from Finnhub, or None.

    None covers both "the provider has no figure" -- warrants, units, rights
    and index tickers, which is most of what tops an ungated board -- and a
    failed call. The caller records the first as an answer and leaves the
    second to be retried, because a rate limit is not a statement about the
    company.
    """
    if not FINNHUB_API_KEY:
        return None
    url = "https://finnhub.io/api/v1/stock/profile2"
    if not await api_pace.try_slot(api_pace.FINNHUB, max_wait=max_wait):     # inside the sweep, so only queued names may wait
        raise _MarketCapUnavailable("the shared request limit is used up")
    try:
        async with session.get(
            url, params={"symbol": ticker, "token": FINNHUB_API_KEY}, timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            if resp.status != 200:
                # 429 included: a rate limit is not an answer about this symbol.
                raise _MarketCapUnavailable(f"HTTP {resp.status}")
            profile = await resp.json()
    except _MarketCapUnavailable:
        raise
    except Exception as exc:
        raise _MarketCapUnavailable(str(exc)[:80])
    # Finnhub reports millions, in the currency of the PRIMARY listing.
    #
    # The currency is returned and was being ignored. TSM's profile2 resolves to
    # the Taiwan Stock Exchange and reports 61,719,038 million TWD, which this
    # stored as $61.7 trillion -- fifty times the company and more than world
    # GDP. The caller decides what to do with a non-USD figure; this only stops
    # asserting one currency's number in another's name.
    millions = profile.get("marketCapitalization")
    try:
        value = float(millions) if millions is not None else 0.0
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    return value * 1_000_000.0, str(profile.get("currency") or "").strip().upper()


class _MarketCapUnavailable(Exception):
    """The provider could not be asked, as opposed to having no figure."""


async def _backfill_market_caps(redis_client, session) -> int:
    """Resolve a bounded number of unresolved board candidates. Returns count.

    Deliberately does not touch the movers board itself. The gate is applied by
    the endpoint against this cache, so a slow backfill makes the gated board
    fill in rather than making it wrong.
    """
    if not redis_client:
        return 0
    raw = getattr(redis_client, "raw", redis_client)
    try:
        top = await raw.zrevrange(MOVERS_DAY_ZSET, 0, MCAP_CANDIDATE_DEPTH - 1)
        bottom = await raw.zrange(MOVERS_DAY_ZSET, 0, MCAP_CANDIDATE_DEPTH - 1)
    except Exception as _exc:
        swallowed("collector_radar.market_cap_candidates", _exc, logger)
        return 0

    # The watchlist, first.
    #
    # This walked the movers board alone, which is the two ends of a ranking by
    # percentage move -- by construction the most volatile microcaps and
    # warrants on the venue, which is the right population for the gate this
    # cache was built to serve. It is close to the complement of the watchlist.
    # Measured: 1,231 symbols resolved, and exactly ONE of them was among the
    # fifty watched equities. ASML, BRK.B, DXCM and CBRE had never been asked
    # about at all.
    #
    # Every consumer that wants a size-weighted view of the portfolio -- the
    # Black-Litterman equilibrium prior above all -- reads this cache for the
    # watched names and finds nothing. The watchlist is fifty symbols on a
    # weekly TTL, so resolving it costs nothing and it goes first, because
    # `MCAP_LOOKUPS_PER_PASS` is a budget and the board has four hundred
    # candidates a pass to spend it on.
    watched: list = []
    try:
        watched = list(await raw.zrange(WATCHED_EQUITIES_KEY, 0, -1))
    except Exception as _exc:
        swallowed("collector_radar.market_cap_watchlist", _exc, logger)

    # Companies the day-move watch found past every bar but the cap's go first, then names stored as "not in USD" before the
    # local figure was kept, so it can be converted (cap_fallback.py, 18 Dec 2026). A failure here leaves the old order.
    priority: list = []
    reask: set = set()
    full_sweep = False
    try:
        await cap_fallback.refresh_fx(session, raw)
        priority = await cap_fallback.needs_cap(raw)
        reask = await cap_fallback.lacking_local(raw, priority)
        full_sweep = cap_fallback.sweep_due()
        if full_sweep:
            reask |= set(await cap_fallback.non_usd_without_local(raw))
    except Exception as _exc:
        swallowed("collector_radar.cap_fallback_candidates", _exc, logger)

    seen, candidates = set(), []
    for member in priority + sorted(reask) + watched + list(top) + list(bottom):
        ticker = member.decode() if isinstance(member, bytes) else str(member)
        if ticker and ticker not in seen:
            seen.add(ticker)
            candidates.append(ticker)

    resolved = 0
    asked: set = set()
    queued = set(priority)
    clock = asyncio.get_running_loop().time
    wait_until = clock() + MCAP_PRIORITY_WAIT_SEC
    for ticker in candidates:
        if resolved >= MCAP_LOOKUPS_PER_PASS:
            break
        if ticker not in reask and await has_been_resolved(redis_client, ticker):
            continue
        try:
            quote = await _resolve_market_cap(session, ticker, max(0.0, wait_until - clock()) if ticker in queued else 0.0)
        except _MarketCapUnavailable as exc:
            # Not recorded: retry next pass rather than cache a rate limit as
            # though it were a fact about the company.
            swallowed("collector_radar.market_cap_lookup", exc, logger, detail=ticker)
            break
        usd, currency = quote if quote else (None, None)
        await store_market_cap(redis_client, ticker, usd, currency)
        asked.add(ticker)
        resolved += 1

    # The fallback table: the queued names, whatever was asked now, and hourly every name with a local figure.
    try:
        targets = set(priority) | asked
        if full_sweep:
            targets |= await cap_fallback.local_cap_tickers(raw)
        await cap_fallback.update_fallback(raw, targets)
    except Exception as _exc:
        swallowed("collector_radar.cap_fallback_update", _exc, logger)
    return resolved


async def _publish_movers(redis_client, movers: Dict[str, Dict[str, float]], evaluated: int) -> None:
    """One sorted set scored by the day's move, plus the components per ticker.

    ZREVRANGE gives the gainers and ZRANGE gives the losers off the same
    structure, so neither needs its own list to fall out of date.

    The zset is replaced rather than updated: a ticker that has stopped
    reporting should leave the board, not sit at yesterday's number. The
    per-ticker hashes carry a TTL for the same reason.
    """
    if not redis_client or not movers:
        return
    try:
        raw = getattr(redis_client, "raw", redis_client)
        staging = f"{MOVERS_DAY_ZSET}:staging"
        pipe = raw.pipeline()
        pipe.delete(staging)
        pipe.zadd(staging, {t: m["day_pct"] for t, m in movers.items()})
        for ticker, move in movers.items():
            key = movers_snapshot_key(ticker)
            # Replaced, not merged: a move without a session must not keep an earlier sweep's session_day.
            pipe.delete(key)
            pipe.hset(key, mapping={k: str(v) for k, v in move.items()})
            pipe.expire(key, MOVERS_TTL_SEC)
        # Swapped in one step, so a reader never sees a half-built board.
        pipe.rename(staging, MOVERS_DAY_ZSET)
        pipe.expire(MOVERS_DAY_ZSET, MOVERS_TTL_SEC)
        # What this sweep actually covered, so the endpoint reporting it does
        # not have to hold a literal.
        pipe.hset(RADAR_SWEEP_STATE_KEY, mapping={
            "evaluated": str(evaluated),
            "priced": str(len(movers)),
            "at": datetime.now(timezone.utc).isoformat(),
        })
        pipe.expire(RADAR_SWEEP_STATE_KEY, MOVERS_TTL_SEC)
        await pipe.execute()
    except Exception as _exc:
        swallowed("collector_radar.publish_movers", _exc, logger)


# The official previous close, once a day.
#
# The day's move was measured against the IEX feed's previous close -- IEX's
# last trade, 25-40 bps from the official close on lower-priced names -- so
# every percentage on the movers board carried that error. The free plan's
# delayed_sip snapshots carry yesterday's consolidated bar exactly (only the
# current day is delayed), so one sweep a day fixes the reference while the
# live price stays on the real-time feed.
#
# Each close is kept with its bar's date and used only for the same session as
# the live previous bar (18 Dec 2026 fact-check). Loaded at the UTC date change
# -- 19:00 New York, when delayed_sip's previous bar is still the session
# before -- the next whole session was measured from the close two sessions
# back, until the radar restarted: 155 of 17 Dec's 211 day-move alerts were
# really under the 8% bar. The load is keyed to the New York date now, and
# repeated (at most every 15 minutes) while the closes are behind the live feed.
_OFFICIAL_PREV_CLOSE: Dict[str, Tuple[str, float]] = {}
_OFFICIAL_PREV_DAY: Dict[str, object] = {"day": "", "behind": False, "retry_after": 0.0}
OFFICIAL_RELOAD_GAP_SEC = 900.0


async def _refresh_official_prev_close(session: aiohttp.ClientSession, headers: dict, universe: List[str]) -> None:
    now = datetime.now(timezone.utc)
    today = now.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    fresh_enough = _OFFICIAL_PREV_DAY["day"] == today and not _OFFICIAL_PREV_DAY["behind"]
    if _OFFICIAL_PREV_CLOSE and (fresh_enough or now.timestamp() < float(_OFFICIAL_PREV_DAY["retry_after"])):
        return
    _OFFICIAL_PREV_DAY["retry_after"] = now.timestamp() + OFFICIAL_RELOAD_GAP_SEC
    fresh: Dict[str, Tuple[str, float]] = {}
    for chunk in chunk_list(universe, 1000):
        try:
            async with session.get(f"{ALPACA_DATA_URL}?symbols={','.join(chunk)}&feed=delayed_sip",
                                   headers=headers, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status != 200:
                    logger.warning("Official previous close: HTTP %s from delayed_sip", resp.status)
                    return
                for ticker, snap in (await resp.json() or {}).items():
                    prev_bar = (snap or {}).get("prevDailyBar") or {}
                    c = _as_float(prev_bar.get("c"))
                    if c > 0 and session_move.bar_day(prev_bar):
                        fresh[ticker] = (session_move.bar_day(prev_bar), c)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed("collector.radar.official_prev_close", e, logger)
            return
        await asyncio.sleep(0.3)
    if fresh:
        _OFFICIAL_PREV_CLOSE.clear()
        _OFFICIAL_PREV_CLOSE.update(fresh)
        _OFFICIAL_PREV_DAY["day"] = today
        _OFFICIAL_PREV_DAY["behind"] = False
        days = sorted({d for d, _ in fresh.values()})
        logger.info("Official previous closes loaded for %s symbols (delayed_sip), bars dated %s.", len(fresh), ", ".join(days[-2:]))


async def poll_alpaca_snapshots(session: aiohttp.ClientSession, producer: SentinelProducer, radar: QuantRadar, universe: List[str], alpha: float, z_threshold: float, state: dict, metrics: Optional[CollectorMetrics] = None):
    state["polls"] += 1
    headers = {"APCA-API-KEY-ID": ALPACA_API_KEY, "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY, "Accept": "application/json"}
    feed = os.getenv("ALPACA_DATA_FEED", "iex")
    chunks = list(chunk_list(universe, 1000))
    await _refresh_official_prev_close(session, headers, universe)

    semaphore = asyncio.Semaphore(10)

    async def fetch_chunk(chunk_tickers: List[str]) -> dict:
        async with semaphore:
            chunk_url = f"{ALPACA_DATA_URL}?symbols={','.join(chunk_tickers)}&feed={feed}"
            for attempt in range(3):
                try:
                    async with session.get(chunk_url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        if resp.status == 200:
                            return await resp.json()
                        elif resp.status == 429:
                            await asyncio.sleep(1.0 * (attempt + 1))
                except Exception as ex:
                    if attempt == 2:
                        logger.warning(f"Snapshot fetch timeout for chunk after 3 attempts: {ex}")
                    await asyncio.sleep(0.5)
            return {}

    snapshot_results = await asyncio.gather(*[fetch_chunk(c) for c in chunks], return_exceptions=True)

    total_evaluated = 0
    anomalies_detected = 0
    top_ticker = None
    max_z = 0.0
    top_vol = 0.0
    top_price = 0.0

    movers: Dict[str, dict] = {}
    # Today's dollar volume, only for symbols whose daily bar is today's: a weekend sweep still returns Friday's bar.
    sweep_at = datetime.now(timezone.utc)
    today_ny = sweep_at.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    day_dollar_volume: Dict[str, float] = {}
    official_matched = official_behind = 0
    await radar.usual.begin_sweep(sweep_at)

    for snapshots in snapshot_results:
        if not isinstance(snapshots, dict):
            continue

        for ticker, snap in snapshots.items():
            if not snap or not isinstance(snap, dict):
                continue
            minute_bar = snap.get("minuteBar") or {}
            daily_bar = snap.get("dailyBar") or {}
            prev_daily_bar = snap.get("prevDailyBar") or {}

            # Use minuteBar for interval volume to evaluate 1-minute spikes
            volume = minute_bar.get("v", 0)
            close_price = minute_bar.get("c", 0) or daily_bar.get("c", 0) or prev_daily_bar.get("c", 0)

            # The day's move, from bars already in hand.
            #
            # Both of these were bound above and used only as the second and
            # third terms of that price fallback. Alpaca returns today's bar and
            # yesterday's bar for every symbol in the sweep, so percent-on-the-
            # day was one division away and was never performed -- for the whole
            # tradable universe, on every poll, for as long as this collector
            # has run. The platform could say what traded unusually much and had
            # no way at all to say what went up.
            #
            # Three numbers rather than one, because they answer different
            # questions: `gap_pct` is what happened overnight, `intraday_pct` is
            # what the session has done since the open, and `day_pct` is the
            # two together. A name up 6% that gapped 7% and has been sold all
            # day is not the same event as one that ground higher from the bell.
            official = _OFFICIAL_PREV_CLOSE.get(ticker)
            live_prev_day = session_move.bar_day(prev_daily_bar)
            if official:
                if official[0] == live_prev_day:
                    official_matched += 1
                elif session_move.official_is_behind(official[0], live_prev_day):
                    official_behind += 1
            prev_close = session_move.reference_close(official, live_prev_day, _as_float(prev_daily_bar.get("c")))
            day_open = _as_float(daily_bar.get("o"))
            day_close = _as_float(daily_bar.get("c")) or _as_float(minute_bar.get("c"))
            move = _percent_moves(prev_close, day_open, day_close)
            if move:
                # The session the move belongs to: before the open the daily bar
                # is still the last session's, and its move is not today's.
                if session_move.bar_day(daily_bar):
                    move[session_move.SESSION_DAY_FIELD] = session_move.bar_day(daily_bar)
                movers[ticker] = move
                if str(daily_bar.get("t", ""))[:10] == today_ny:
                    day_dollar_volume[ticker] = _as_float(daily_bar.get("v")) * day_close

            if volume == 0 or close_price == 0:
                continue

            total_evaluated += 1
            if not radar.is_new_bar(ticker, minute_bar.get("t")):
                continue
            bar_at = filing_time.parse_accepted(minute_bar.get("t"))
            usual = radar.usual.note(ticker, volume, bar_at)
            is_anomaly, z_score = await radar.evaluate_volume(ticker, volume, close_price, alpha, z_threshold)

            if z_score > max_z:
                max_z = z_score
                top_ticker = ticker
                top_vol = volume
                top_price = close_price

            if is_anomaly and bar_at is not None and sweep_at - bar_at > MAX_LIVE_BAR_AGE:
                # The first bar read after a restart can be hours old: history for the baseline, not news.
                if metrics is not None:
                    metrics.rejected("stale_bar")
                dropped("collector_radar.stale_bar", "a volume spike in a bar too old to be news", logger, detail=ticker)
                continue

            if is_anomaly:
                anomalies_detected += 1
                logger.warning(f"🚨 RADAR ANOMALY DETECTED: {ticker} | Volume: {volume:,.0f} | Z-Score: {z_score:.2f} | Price: ${close_price:.2f}")

                event = RawEvent(
                    source="alpaca_quant_radar",
                    type="volume_anomaly",
                    financial_data={
                        "ticker": ticker,
                        "volume": volume,
                        "close_price": close_price,
                        "z_score": z_score,
                        "notional_usd": volume * close_price
                    },
                    raw_payload={
                        "ticker": ticker,
                        "volume": volume,
                        "close_price": close_price,
                        "z_score": z_score,
                        # evaluate_volume() already computed this and refused to
                        # emit below $150k, then dropped the number. RadarAgent
                        # re-checks notional against its own $50k floor and read
                        # a missing key as 0.0, so every anomaly this collector
                        # raised was discarded one hop later.
                        "notional_usd": float(volume) * float(close_price),
                        # Against this stock's own average for the same half hour of earlier sessions. Recorded only.
                        "times_usual_volume": usual_volume.times_usual(volume, usual),
                        "usual_volume_days": usual.days if usual else 0,
                        # A volume spike on a name up 14% is a different event
                        # from the same spike on a name that is flat, and until
                        # now nothing downstream could tell them apart.
                        **(movers.get(ticker) or {}),
                    },
                    occurred_at=bar_at or datetime.now(timezone.utc)
                )

                event_dict = event.model_dump(mode="json") if hasattr(event, "model_dump") else event.dict()
                await producer.send(Topics.RAW_RADAR, event_dict, key=ticker)

    state["total_evaluated"] += total_evaluated
    state["total_anomalies"] += anomalies_detected

    # What actually arrived from upstream, told to the thing that watches for it
    # not arriving.
    #
    # `metrics.start()` and `metrics.watch_for_starvation(source="alpaca")` were
    # both called in main() and `metrics.ingested()` was called nowhere, because
    # `metrics` was local to main() and the data arrives here. So `_ingested`
    # stayed 0 for the life of the process and the watcher took its first branch
    # forever:
    #
    #   collector-radar has received NOTHING from alpaca in 360s despite a
    #   successful connection. The credential may be inactive...
    #
    # logged at ERROR, while this function was evaluating 11,672 symbols a poll.
    # A starvation alarm that is always on is worse than no alarm: it is the
    # loudest message this platform emits, it blames the operator's credentials,
    # and it is the one thing that would be ignored when a feed genuinely died.
    if metrics is not None and total_evaluated:
        metrics.ingested(total_evaluated)

    # Official closes for an older session than the live feed's: reload them (rate-limited in the refresh).
    if official_behind > official_matched and not _OFFICIAL_PREV_DAY["behind"]:
        _OFFICIAL_PREV_DAY["behind"] = True
        logger.info("Official previous closes are behind the live feed for %s symbols; reloading.", official_behind)
    await _publish_movers(radar.redis, movers, total_evaluated)

    # A covered stock's big day beyond SPY becomes an event the stock-shock rules can join to its news and filings.
    try:
        if os.getenv("DAY_MOVE_EVENTS", "1") == "1" and day_dollar_volume:
            spy = await day_move_watch.spy_day_pct(session, headers, ALPACA_DATA_URL, feed, today_ny)
            # A dividend going ex today is not a fall (16 Dec 2026, X2): taken off the previous close before the move is judged.
            big = [t for t, m in movers.items() if t in day_dollar_volume and abs(m.get("day_pct") or 0.0) >= day_moves.MIN_MOVE_PCT]
            judged = dict(movers)
            for ticker, cash in (await dividends_today.cash_today(session, headers, big, today_ny)).items():
                adj = dividends.adjusted_move(judged[ticker].get("last_price"), judged[ticker].get("prev_close"), cash)
                if adj is not None:
                    judged[ticker] = {**judged[ticker], "day_pct": round(adj, 4), "dividend": cash}
            await day_move_watch.check(producer, radar.redis, judged, day_dollar_volume, today_ny, sweep_at, spy)
    except Exception as _exc:
        swallowed("collector_radar.day_move_watch", _exc, logger)

    # Commodity and country funds: an unusual day becomes an event the rules can join to news, ships and odds.
    try:
        await cross_asset_watch.check(session, producer, radar.redis, headers, ALPACA_DATA_URL)
    except Exception as _exc:
        swallowed("collector_radar.cross_asset_watch", _exc, logger)

    # Resolve a few more board candidates while the session is open.
    #
    # Bounded and best-effort: the gated board fills in over successive sweeps
    # rather than blocking this one. Deliberately after the publish, so a
    # Finnhub problem can never delay or prevent the movers board itself.
    try:
        n = await _backfill_market_caps(radar.redis, session)
        if n:
            logger.info("Resolved market capitalisation for %d board candidate(s).", n)
    except Exception as _exc:
        swallowed("collector_radar.market_cap_backfill", _exc, logger)

    if total_evaluated > 0:
        top_str = f" | Top Dynamic Mover: {top_ticker} (Z={max_z:.2f}, ${top_price*top_vol/1e6:.2f}M)" if top_ticker else ""
        logger.info(
            f"📡 RADAR SCAN COMPLETE: Evaluated {total_evaluated} symbols{top_str} "
            f"| Anomalies: {anomalies_detected} | Regime (α={alpha:.3f}, Z_th={z_threshold:.1f})"
        )

async def main():
    if not ALPACA_API_KEY:
        logger.error("ALPACA_API_KEY is not set in environment. Radar collector exiting.")
        sys.exit(1)
    producer = SentinelProducer(service_name="collector-radar")
    await producer.start()
    redis_client = await get_redis()

    radar = QuantRadar(redis_client)
    regime = MarketRegime(redis_client)

    state = {"total_evaluated": 0, "total_anomalies": 0, "polls": 0}
    heartbeat_task = safe_create_task(heartbeat_loop(state))

    # §1.1 Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = CollectorMetrics("collector-radar")
    await metrics.start(redis_client)
    hb_shared_task = safe_create_task(start_heartbeat_task(redis_client, "collector-radar"))

    connector = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300, family=socket.AF_INET)
    async with aiohttp.ClientSession(connector=connector) as session:
        universe = await fetch_tradable_universe(session)
        # A collector that connects and then evaluates nothing is the hardest
        # failure to see: no exception, no restart, a healthy heartbeat, an empty
        # panel indistinguishable from a quiet market.
        safe_create_task(metrics.watch_for_starvation(source="alpaca", window_open=us_equity_active_window_open))
        # After the close, on the delayed consolidated feed (16 Dec 2026, C1).
        safe_create_task(after_hours_watch.run(
            session, {"APCA-API-KEY-ID": ALPACA_API_KEY, "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY, "Accept": "application/json"},
            ALPACA_DATA_URL, producer, redis_client))
        # Trading halts (C5): off until the owner accepts the feed's terms (HALTS_FEED=1).
        safe_create_task(halts_watch.run(session, producer, redis_client))
        refresh_every = 60          # cycles; one cycle is ~60s
        try:
            while True:
                t0 = asyncio.get_event_loop().time()
                # The universe was fetched once at startup. A transient 503 or a
                # missing ALPACA_SECRET_KEY therefore stranded this process
                # permanently: it polled an empty list forever while reporting
                # total_evaluated=0 as though the market were simply quiet.
                # Re-acquire until it succeeds, then refresh hourly so listings
                # and delistings are picked up.
                if not universe or state["polls"] % refresh_every == 0:
                    refreshed = await fetch_tradable_universe(session)
                    if refreshed:
                        universe = refreshed
                    elif not universe:
                        logger.error(
                            "Radar universe is empty -- Alpaca rejected the credentials "
                            "(check ALPACA_API_KEY and ALPACA_SECRET_KEY). Retrying next cycle; "
                            "no symbols are being evaluated until this resolves."
                        )
                alpha, z_threshold = await regime.get_dynamic_thresholds()
                logger.info(f"Starting radar evaluation cycle | dynamic thresholds: alpha={alpha:.4f}, z_threshold={z_threshold:.2f}")
                await poll_alpaca_snapshots(session, producer, radar, universe, alpha, z_threshold, state, metrics)
                elapsed = asyncio.get_event_loop().time() - t0

                # Paced by the session, not by a constant.
                #
                # The interval was a flat 60 seconds, so with the market shut
                # this process re-evaluated all 11,644 symbols every minute
                # against bars that cannot change until it reopens. Observed
                # after the close on 4 September: eight consecutive scans
                # reporting the identical top mover, "FSTA (Z=0.01, $0.16M)",
                # to the same two decimal places -- ninety thousand symbol
                # evaluations to re-derive one unchanged answer.
                #
                # poll_interval only ever slows the loop down, so the open is
                # untouched at 60s while a closed market stretches to the
                # 900-second ceiling. The ceiling matters: a feed nobody polls
                # cannot notice it has broken, and the freshness tracker would
                # correctly start calling this source stale.
                interval = poll_interval(RADAR_BASE_POLL_SEC, "equities")
                if elapsed > interval:
                    logger.warning(
                        "⚠️ Radar poll cycle exceeded its %.0fs budget! Elapsed: %.2fs",
                        interval, elapsed,
                    )
                # In steps, so a long closed-market wait ends within a minute of the session reopening.
                await wait_for_next_poll(RADAR_BASE_POLL_SEC, t0, asyncio.get_event_loop().time, asyncio.sleep)
        finally:
            heartbeat_task.cancel()
            hb_shared_task.cancel()
            await producer.close()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())