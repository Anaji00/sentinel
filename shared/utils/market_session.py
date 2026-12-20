"""
shared/utils/market_session.py

What time it is, and what that should change.

Nothing in this platform knew. The tradfi collector polled at the same rate at
03:00 on a Sunday as at the opening bell, the enrichers scored a Tuesday
lunchtime block against a baseline containing Saturday, and the agents spent the
same inference budget on both. The event model has carried `earnings_session`
since it was written, so the idea that sessions matter was already present --
nothing acted on it.

Two things follow from knowing the session, and they pull in opposite
directions, which is why one module answers both:

  - Collection. Polling a US equities feed every thirty seconds through a
    weekend spends quota to observe that nothing happened. The same thirty
    seconds at the open is arguably too slow.
  - Interpretation. A volume spike at 09:31 and one at 03:00 are different
    claims. Overnight and pre-market liquidity is thin, so the same absolute
    move is a smaller signal about conviction and a larger one about
    desperation.

Deliberately conservative about what it asserts
-----------------------------------------------
This computes sessions from the clock, not from a holiday calendar it does not
have. It knows weekends and daily session boundaries; it does not know that the
NYSE is shut on Thanksgiving. So `is_open` is really "would be open on an
ordinary week", and every caller treats a wrong answer as a pacing decision
rather than a fact about the market -- polling a closed market slowly costs
nothing, and the freshness tracker notices if a feed goes quiet when it should
not have.

Times are US/Eastern because that is where the equities and options feeds are.
Crypto never closes and is handled explicitly rather than by omission.
"""

import logging
from datetime import datetime, time as dtime, timezone, timedelta
from enum import Enum
from typing import Awaitable, Callable, Optional

logger = logging.getLogger("shared.market_session")


class Session(str, Enum):
    """Which part of the trading day it is."""
    CLOSED = "closed"            # weekend, or overnight on a weekday
    PRE_MARKET = "pre_market"    # 04:00-09:30 ET
    REGULAR = "regular"          # 09:30-16:00 ET
    AFTER_HOURS = "after_hours"  # 16:00-20:00 ET
    ALWAYS_OPEN = "always_open"  # crypto, FX


# US/Eastern, from the timezone database where it exists.
#
# zoneinfo is standard library and correct about DST transitions, leap seconds
# and the historical changes a hand-rolled offset gets wrong twice a year. The
# tradfi collector already did this correctly and privately; this is the same
# implementation, in one place, so every service answers the question the same
# way instead of one service knowing and the rest guessing.
#
# The fixed-offset fallback exists because a container without tzdata should
# degrade to being an hour wrong for part of the year rather than crash.
def _eastern_tz():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("America/New_York")
    except Exception:
        return timezone(timedelta(hours=-5))


def eastern_now(utc_now: Optional[datetime] = None) -> datetime:
    """The current wall clock in US/Eastern."""
    now = utc_now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(_eastern_tz())


_PRE_OPEN = dtime(4, 0)
_OPEN = dtime(9, 30)
_CLOSE = dtime(16, 0)
_POST_CLOSE = dtime(20, 0)


# US equity market full closures and early closes.
#
# Deliberately a table rather than a rule: the NYSE calendar is not derivable
# from the date -- Good Friday moves with Easter, observed holidays shift
# around weekends, and the exchange has closed for national days of mourning
# with a few days' notice. A table is honest about being maintained, and the
# helper below says so loudly when it runs past its last known year rather than
# silently treating an unknown December as an ordinary trading month.
_MARKET_HOLIDAYS = {
    # 2025
    "2025-01-01", "2025-01-09", "2025-01-20", "2025-02-17", "2025-04-18",
    "2025-05-26", "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27",
    "2025-12-25",
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
}

# Early closes: the session ends at 13:00 ET.
_HALF_DAYS = {
    "2025-07-03", "2025-11-28", "2025-12-24",
    "2026-11-27", "2026-12-24",
    "2027-11-26",
}

# Public, so a health surface can report the horizon alongside the verdict.
# A reader who learns the table has aged out immediately wants to know when it
# was last good for.
HOLIDAY_TABLE_THROUGH = 2027
_HOLIDAY_TABLE_THROUGH = HOLIDAY_TABLE_THROUGH

# Early-close bell.
_HALF_DAY_CLOSE = dtime(13, 0)
_HALF_DAY_POST_CLOSE = dtime(17, 0)


def _is_market_holiday(day) -> bool:
    """Whether US equity markets are fully closed on this date."""
    return day.isoformat() in _MARKET_HOLIDAYS


def _is_half_day(day) -> bool:
    """Whether US equity markets close early (13:00 ET) on this date."""
    return day.isoformat() in _HALF_DAYS


def holiday_table_is_current(utc_now=None) -> bool:
    """Whether the calendar above still covers the current year.

    Exposed so a health check can notice the table has aged out instead of the
    platform silently treating every holiday as an ordinary session again.
    """
    year = eastern_now(utc_now).year
    return year <= _HOLIDAY_TABLE_THROUGH


def current_session(utc_now: Optional[datetime] = None, asset_class: str = "equities") -> Session:
    """Which session an asset class is in right now.

    `asset_class` matters: crypto and FX do not close, and treating them as
    closed overnight would throttle the feeds that are busiest then.
    """
    if str(asset_class).lower() in ("crypto", "fx", "forex"):
        return Session.ALWAYS_OPEN

    et = eastern_now(utc_now)
    if et.weekday() >= 5:  # Saturday, Sunday
        return Session.CLOSED
    if _is_market_holiday(et.date()):
        # A full closure reads as CLOSED, which is what it is.
        #
        # This module computed sessions from the clock alone and argued the gap
        # was harmless because "every caller treats a wrong answer as a pacing
        # decision". session_liquidity_factor in this same file is documented
        # "for interpretation rather than pacing" and divides an options score
        # by its result -- and on a holiday the clock said regular, so the depth
        # was 1.00 and the guard `if 0 < depth < 1.0` applied no adjustment at
        # all. The thin-session amplification was switched off on precisely the
        # thirteen days a year the book is thinnest.
        return Session.CLOSED
    if _is_half_day(et.date()) and et.time() >= _HALF_DAY_CLOSE:
        # Late trading ends at 17:00 on a half day; until 29 Nov 2026 the whole evening read as after-hours.
        return Session.AFTER_HOURS if et.time() < _HALF_DAY_POST_CLOSE else Session.CLOSED

    t = et.time()
    if _OPEN <= t < _CLOSE:
        return Session.REGULAR
    if _PRE_OPEN <= t < _OPEN:
        return Session.PRE_MARKET
    if _CLOSE <= t < _POST_CLOSE:
        return Session.AFTER_HOURS
    return Session.CLOSED


_CRYPTO_BASES = frozenset({"BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "AVAX", "LTC", "BNB"})
# Coin symbols that are also New York listed companies: bare, they are the stock, which does close.
_STOCKS_SHARING_A_COIN_SYMBOL = frozenset({"LTC", "SOL"})


def _is_coin(t: str) -> bool:
    if t.endswith("-USD"):
        return True
    base = t.replace("USDT", "").replace("USD", "") if t else t
    return base in _CRYPTO_BASES and t not in _STOCKS_SHARING_A_COIN_SYMBOL


def instrument_closed_at(ticker: str, utc_ts: Optional[datetime] = None) -> bool:
    """Was this instrument's market shut at `utc_ts`, so no bar can be real?

    A price stamped while the market is shut is the feed repeating its last
    print or a quote endpoint returning Friday's close with today's time. Both
    were stored as bars: 446 of them over three weekends, NVDA six times at an
    identical 234.00 x 71,905 shares, and every futures contract at volume 0.

    Equities and ETFs: closed whenever the equity session is CLOSED (weekends,
    holidays, 20:00-04:00 ET). CME futures: closed Friday 17:00 ET to Sunday
    18:00 ET and in the daily 17:00-18:00 ET halt. Crypto never closes.
    """
    t = str(ticker or "").strip().upper()
    if _is_coin(t):
        return False
    if t.endswith("=F"):
        et = eastern_now(utc_ts)
        wd, hour = et.weekday(), et.hour
        if wd == 5:                      # Saturday
            return True
        if wd == 6:                      # Sunday: reopens at 18:00
            return hour < 18
        if wd == 4 and hour >= 17:       # Friday from the close
            return True
        return hour == 17                # daily maintenance halt
    return current_session(utc_ts, asset_class="equities") == Session.CLOSED


def session_label_at(ticker: str, utc_ts: Optional[datetime] = None) -> str:
    """The session a bar at `utc_ts` belongs to, by its own time.

    Bars arriving without a session were stored as REGULAR whatever the clock
    said: 06:59 and 22:01 ET equity bars were labelled regular hours, so anything
    filtering on the session counted pre-market and evening prints as the day.
    Crypto and futures trade around the clock and keep REGULAR."""
    t = str(ticker or "").strip().upper()
    if _is_coin(t) or t.endswith("=F"):
        return Session.REGULAR.name
    return current_session(utc_ts, asset_class="equities").name


# How much to stretch a poll interval in each session.
#
# A multiplier rather than a table of intervals, so each collector keeps its own
# base rate -- the rate it needs when the market is busiest -- and this only
# says how much of that rate is worth paying for now. A collector that polls
# every 30s at the open polls every 8 minutes on a Sunday.
SESSION_POLL_MULTIPLIER = {
    Session.REGULAR: 1.0,
    Session.PRE_MARKET: 2.0,
    Session.AFTER_HOURS: 3.0,
    Session.CLOSED: 16.0,
    Session.ALWAYS_OPEN: 1.0,
}

# No interval is stretched past this, whatever the session. A feed that has not
# been polled for an hour cannot notice that it broke, and the freshness tracker
# would rightly call it stale.
MAX_IDLE_POLL_SEC = 900


def poll_interval(
    base_seconds: float,
    asset_class: str = "equities",
    utc_now: Optional[datetime] = None,
) -> float:
    """The interval to actually sleep, given the session.

    The base is the rate the collector wants when the market is busy. This only
    ever slows it down, never speeds it up: a collector that needs 30s at the
    open is not made to poll faster because something looks interesting, which
    would put rate-limit behaviour in the hands of the market.
    """
    try:
        base = float(base_seconds)
    except (TypeError, ValueError):
        return float(base_seconds)
    if base <= 0:
        return base

    session = current_session(utc_now, asset_class)
    multiplier = SESSION_POLL_MULTIPLIER.get(session, 1.0)
    return min(MAX_IDLE_POLL_SEC, base * multiplier)


async def wait_for_next_poll(
    base_seconds: float,
    started: float,
    clock: Callable[[], float],
    sleep: Callable[[float], Awaitable[None]],
    asset_class: str = "equities",
    interval: Callable[[float, str], float] = poll_interval,
) -> None:
    """Sleep until the next poll is due, asking the session again at least every `base_seconds`.

    One long sleep chosen while the market was shut ran on past the reopening: on 27 Nov 2026 the radar's first pre-market scan came at 04:07 New
    York, seven minutes after the open, and its starvation alarm fired meanwhile. `started` is the clock's reading when the last poll began."""
    while True:
        remaining = interval(base_seconds, asset_class) - (clock() - started)
        if remaining <= 0:
            return
        await sleep(min(float(base_seconds), remaining))


def session_liquidity_factor(
    utc_now: Optional[datetime] = None,
    asset_class: str = "equities",
) -> float:
    """How much of normal liquidity this session carries, roughly.

    For interpretation rather than pacing. The same absolute volume means
    something different at 03:00 than at 10:00, and a detector that does not
    know the difference reads thin-book noise as conviction. Callers divide a
    normalised magnitude by this to ask "how large was this *for the session it
    happened in*".

    Deliberately coarse. These are order-of-magnitude adjustments and pretending
    to more precision than that would be inventing a microstructure model.
    """
    session = current_session(utc_now, asset_class)
    return {
        Session.REGULAR: 1.0,
        Session.PRE_MARKET: 0.15,
        Session.AFTER_HOURS: 0.10,
        Session.CLOSED: 0.05,
        Session.ALWAYS_OPEN: 1.0,
    }.get(session, 1.0)

# An is_open() predicate was written here and never called. current_session()
# answers the same question with more information, and every caller wanted the
# session rather than the boolean. Removed for the reason above.


# ── Look-back windows that skip days with no US session (18 Dec 2026) ───────
#
# A rule looking back 24 hours from a Monday open sees Sunday and most of
# Saturday: Boeing's door-panel story landed at 23:00 ET on Friday 5 Jan 2024
# and the fall came at 09:36 ET on Monday, 58.6 hours later, so every story-to-
# move rule missed it (reports/Four signal proposals pre-registration - 18 Dec.md).
# Days with no US session are skipped whole, by Eastern date. Before the
# holiday table's first year only weekends are skipped.

# Windows longer than this are written in calendar time and are not stretched.
SESSION_WINDOW_MAX_HOURS = 72.0
# The most a window is stretched: a four-day closure.
MAX_CLOSED_STRETCH_HOURS = 96.0


def us_session_day(day) -> bool:
    """Whether US equities trade on this Eastern date."""
    return day.weekday() < 5 and not _is_market_holiday(day)


def is_us_stock(ticker: Optional[str], instrument_type: Optional[str]) -> bool:
    """A US-listed stock: an equity whose ticker is not a coin and carries no foreign exchange suffix (ASML.AS)."""
    t = str(ticker or "").strip().upper()
    return str(instrument_type or "").lower() == "equity" and bool(t) and "." not in t and not _is_coin(t)


def trading_day_span_hours(hours: float, end_utc: datetime) -> float:
    """The wall-clock hours back from `end_utc` that hold `hours` of time on US session days.

    Closed days count for nothing, so a 24-hour window ending at a Monday open reaches back into Friday. At most
    MAX_CLOSED_STRETCH_HOURS are added. Pure: no clock is read.
    """
    if hours <= 0:
        return max(0.0, float(hours))
    tz = _eastern_tz()
    end = end_utc if end_utc.tzinfo else end_utc.replace(tzinfo=timezone.utc)
    end = end.astimezone(timezone.utc)
    remaining = float(hours) * 3600.0
    closed = 0.0
    cursor = end
    while remaining > 0:
        day = (cursor - timedelta(microseconds=1)).astimezone(tz).date()
        day_start = datetime(day.year, day.month, day.day, tzinfo=tz).astimezone(timezone.utc)
        length = (cursor - day_start).total_seconds()
        if us_session_day(day):
            remaining -= min(length, remaining)
        else:
            closed += length
            if closed >= MAX_CLOSED_STRETCH_HOURS * 3600.0:
                return float(hours) + MAX_CLOSED_STRETCH_HOURS
        cursor = day_start
    return float(hours) + closed / 3600.0
