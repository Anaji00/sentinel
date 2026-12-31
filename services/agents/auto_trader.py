"""
services/agents/auto_trader.py

Takes the monthly model's strongest calls as positions in a paper brokerage
account (book B1, shared/utils/auto_trade.py): the bottom tenth that can be
borrowed sold short, the 90th to 99th percentile bought, equal weight, no index
fund. The book is rebuilt from the model's monthly scores every 21 sessions and
held in between. Each session it sizes the book to the account and sends the orders
that move the account there, in two windows: risk-off cuts and the closing half
of a side change from 09:40 New York, everything else from
AUTO_TRADE_REBALANCE_AFTER (10:15), planned again from what is then held. Between runs, an unfilled opening or adding order is cancelled if
fresh quotes have turned against it. Loss, profit and fading-signal exit rules are recorded only: they sell nothing.

Paper only. The venue is Alpaca's paper endpoint, fixed here, whatever
BROKER_TYPE says: this runs unattended, and an unattended loop must not be one
environment variable away from real money. Off unless AUTO_TRADE_ENABLED is set.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import re
import threading
from contextlib import nullcontext
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

from shared.broker.alpaca import AlpacaBroker
from shared.broker.base import OrderSide, OrderStatus, OrderType
from shared.utils import auto_trade as at
from shared.utils import engine_liveness as el
from shared.utils.feature_flags import master_stop
from shared.utils import execution_policy as ex
from shared.utils import net_of_reality as nr
from shared.utils import position_lifecycle as pl
from shared.utils import model_portfolio as mp
from shared.utils import market_cap as mc
from shared.utils.market_session import Session, current_session
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.auto_trader")

INTERVAL_SEC = 5 * 60
NY = ZoneInfo("America/New_York")
# After the opening auction, so a market order meets a settled book.
TRADE_AFTER = time(9, 40)
# The day's plan waits for the divergence watch's post-open scan, which holds the overnight and after-hours news, until this time; then it goes on
# without it and says so. A silent watch must not stop the book trading.
WATCH_WAIT_UNTIL = time(9, 55)
# The venue allows 200 requests a minute.
ORDER_GAP_SEC = 0.4
FLIP_WAIT_SEC = 30
# Live reference prices are refreshed for this many orders at a time, and again after waiting on a flip's close: one fetch before a long
# loop priced the last orders minutes late.
PRICE_BATCH = 20
# A day order the venue holds as cancelled, or rejected with nothing filled, keeps its client id; the replacement takes the next of these.
RESEND_SUFFIXES = ("", "-r2", "-r3", "-r4")
DONE_KEY = "auto_trade:done:{portfolio}:{day}"
# Set once the day's early (risk-off) window has run; holds how many orders it sent.
DONE_URGENT_KEY = "auto_trade:done_urgent:{portfolio}:{day}"
SLICE_MEAN_SEC = 20.0
DEFAULT_LEG = 0.5
PORTFOLIO = "b1_extremes"
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY as BOOK_KEY      # {"rebalanced_on", "long", "short", "scores_as_of"}

_SESSIONS_SINCE_SQL = "SELECT count(*) AS n FROM daily_bars WHERE ticker = 'SPY' AND day > $1::date AND day < $2::date"
# A short costing more than the hard-to-borrow fee a year is not taken.
_FEES_SQL = """
    SELECT ticker, fee_rate FROM borrow_rates
    WHERE day = (SELECT max(day) FROM borrow_rates) AND fee_rate IS NOT NULL
"""
_FEES_WITH_DAY_SQL = """
    SELECT ticker, fee_rate, day FROM borrow_rates
    WHERE day = (SELECT max(day) FROM borrow_rates) AND fee_rate IS NOT NULL
"""
_PRICES_SQL = """
    SELECT DISTINCT ON (ticker) ticker, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND close > 0 ORDER BY ticker, day DESC
"""
# Every name this trader has actually opened (filled_qty > 0), under any book name:
# positions from an earlier book are still its own to close, while aborted or
# rejected orders never claim ownership over a stranger's position.
_MANAGED_SQL = "SELECT DISTINCT symbol FROM auto_trade_orders WHERE filled_qty > 0"
# Filled orders for this portfolio so open-position checks can apply splits before
# summing signed balances.
_NET_FILLED_SQL = """
    SELECT symbol, day, side, filled_qty FROM auto_trade_orders
    WHERE portfolio = $1 AND filled_qty > 0 AND status <> 'duplicate'
    ORDER BY day ASC
"""
_SESSIONS_AFTER_SQL = "SELECT count(DISTINCT day) AS n FROM daily_bars WHERE ticker = 'SPY' AND day > $1::date AND day < CURRENT_DATE"
# The book's names with an alert in the last ALERT_RISK_DAYS, and the rule that fired.
# Three days, not seven (30 Oct 2026): the graded lift is a 1- and 5-session
# effect, and a week of alerts covered half the book.
ALERT_RISK_DAYS = 3
SIZE_UNKNOWN_KEY = "sentinel:auto_trade:size_unknown:{portfolio}"
_RECENT_ALERTS_SQL = f"""
    SELECT DISTINCT primary_entity_id AS ticker, rule_id, rule_name FROM correlations
    WHERE detected_at > NOW() - INTERVAL '{ALERT_RISK_DAYS} days' AND primary_entity_id = ANY($1::text[])
      AND rule_id IS DISTINCT FROM 'USER_SCENARIO_REQUEST' AND rule_id IS DISTINCT FROM 'DIVERGENCE_OFF_HOURS'
"""
# Hard risk-off vetoes between rebuilds (shared/utils/auto_trade.py veto_names): an 8-K on a book name, or a peer
# divergence from the divergence watch (services/agents/divergence_watch.py) against the position.
_EIGHT_K_ITEM = re.compile(r"\b(\d\.\d\d):")
_VETO_8K_SQL = """
    SELECT primary_entity_id AS ticker, summary FROM events
    WHERE type = 'filing' AND summary LIKE 'Material 8-K Event%' AND created_at > NOW() - INTERVAL '3 days'
      AND primary_entity_id = ANY($1::text[])
"""
# The same filings with every item they list (TRADER_VETO_ALL_ITEMS). The event keeps only the first; the filing record keeps them all. `live_ticker`
# is the name the event went out under, so this adds items and no company the event feed did not match.
_VETO_8K_RECORD_SQL = """
    SELECT live_ticker AS ticker, items FROM eight_k_filings
    WHERE live_ticker = ANY($1::text[]) AND items && $2::text[] AND first_seen_at > NOW() - INTERVAL '3 days'
"""
_VETO_DIVERGENCE_SQL = """
    SELECT primary_entity_id AS ticker, (metrics_summary->>'return')::float AS ret, (metrics_summary->>'z')::float AS z
    FROM correlations
    WHERE rule_id IN ('DIVERGENCE_NEWS', 'DIVERGENCE_UNEXPLAINED') AND detected_at > NOW() - INTERVAL '3 days'
      AND primary_entity_id = ANY($1::text[])
"""
_LOG_SQL = """
    INSERT INTO auto_trade_orders (day, portfolio, symbol, side, qty, reason, order_id, status, error, ref_price, client_order_id)
    VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
    ON CONFLICT (client_order_id) WHERE client_order_id IS NOT NULL AND status IN ('submitted', 'unknown')
    DO UPDATE SET
        order_id = COALESCE(EXCLUDED.order_id, auto_trade_orders.order_id),
        status = CASE WHEN auto_trade_orders.status = 'submitted' THEN 'submitted' ELSE EXCLUDED.status END,
        error = CASE WHEN auto_trade_orders.status = 'submitted' THEN auto_trade_orders.error ELSE EXCLUDED.error END,
        ref_price = COALESCE(auto_trade_orders.ref_price, EXCLUDED.ref_price)
"""
_UPGRADE_UNKNOWN_DUPLICATE_SQL = """
    UPDATE auto_trade_orders SET order_id = $2, status = 'submitted', error = NULL
    WHERE client_order_id = $1 AND status = 'unknown' AND order_id IS NULL
"""
_HEAL_DUPLICATE_SQL = """
    INSERT INTO auto_trade_orders (day, portfolio, symbol, side, qty, reason, order_id, status, error, ref_price, client_order_id)
    VALUES ($1::date, $2, $3, $4, $5, $6, $7, 'submitted', NULL, $8, $9)
    ON CONFLICT DO NOTHING
"""
_REQUEST_ID_SQL = "UPDATE auto_trade_orders SET request_id = $2 WHERE client_order_id = $1 AND status <> 'duplicate'"
_UNKNOWN_ORDERS_SQL = """
    SELECT id, client_order_id FROM auto_trade_orders
    WHERE status = 'unknown' AND order_id IS NULL AND fill_status IS NULL AND client_order_id IS NOT NULL AND day <= $1::date
    ORDER BY id LIMIT $2
"""
_RESOLVE_UNKNOWN_SQL = "UPDATE auto_trade_orders SET order_id = $2, status = 'submitted' WHERE id = $1 AND status = 'unknown'"
# Orders whose outcome is not yet on record, once their session is over. Read only
# from the venue: this path places nothing and decides nothing.
FILLS_PER_PASS = 100
FILL_GAP_SEC = 0.4
FILLS_AFTER = time(16, 5)
_UNCHECKED_FILLS_SQL = """
    SELECT id, order_id, qty FROM auto_trade_orders
    WHERE order_id IS NOT NULL AND fill_status IS NULL AND status <> 'duplicate' AND day <= $1::date
    ORDER BY id LIMIT $2
"""
_FILL_SQL = "UPDATE auto_trade_orders SET filled_qty = $2, fill_price = $3, fill_status = $4, fill_checks = fill_checks + 1 WHERE id = $1"
_FILL_MISS_SQL = """
    UPDATE auto_trade_orders SET fill_checks = fill_checks + 1,
        fill_status = CASE WHEN fill_checks + 1 >= $2 THEN 'unknown' END
    WHERE id = $1
"""
# Realised cost beside the shadow's prediction (migration 0111). Over the limit it warns and halts; AUTO_TRADE_SHORTFALL_HALT=0 leaves the warning.
_UNMEASURED_SQL = """
    SELECT id, day, symbol, side, reason, ref_price, fill_price FROM auto_trade_orders
    WHERE fill_price > 0 AND ref_price > 0 AND filled_qty > 0 AND status <> 'duplicate' AND realized_bps IS NULL AND day <= $1::date ORDER BY id LIMIT 500
"""
_REALIZED_SQL = "UPDATE auto_trade_orders SET realized_bps = $2, predicted_cost_bps = $3 WHERE id = $1"
# The close of the first session after the order's day, signed so positive means the price then moved the order's way.
_MARKOUT_SQL = """
    UPDATE auto_trade_orders o SET markout_1d_bps = (CASE WHEN o.side = 'buy' THEN 1 ELSE -1 END) * (b.close / o.fill_price - 1.0) * 1e4
    FROM daily_bars b
    WHERE o.markout_1d_bps IS NULL AND o.fill_price > 0 AND o.filled_qty > 0 AND o.status <> 'duplicate' AND o.day > CURRENT_DATE - 30 AND b.ticker = o.symbol AND b.close > 0
      AND b.day = (SELECT min(day) FROM daily_bars WHERE ticker = 'SPY' AND day > o.day)
"""
# Whole days, not a count of orders: at 74 to 144 filled orders a day, the last 100 orders never spanned the five days the ratio needs.
_ROLLING_COST_SQL = """
    SELECT day, realized_bps, predicted_cost_bps, filled_qty * fill_price AS usd FROM auto_trade_orders
    WHERE portfolio = $1 AND status <> 'duplicate' AND realized_bps IS NOT NULL AND predicted_cost_bps IS NOT NULL AND day IN (
        SELECT DISTINCT day FROM auto_trade_orders
        WHERE portfolio = $1 AND status <> 'duplicate' AND realized_bps IS NOT NULL AND predicted_cost_bps IS NOT NULL ORDER BY day DESC LIMIT 10)
"""
SHORTFALL_ALARM_KEY = "sentinel:auto_trade:shortfall_alarm:{portfolio}:{day}"
# Why an order reduced a position, and how far from the reference its limit was set (migration 0112).
_ORDER_NOTE_SQL = "UPDATE auto_trade_orders SET exit_reason = $2, limit_offset_bps = $3 WHERE client_order_id = $1 AND status <> 'duplicate'"
# The move in the hour after the order, signed so positive means the price then moved the order's way. Orders fill within seconds of being sent,
# so the send time stands for the fill; the first stored bar 60 to 70 minutes later, or none.
_MARKOUT_1H_SQL = """
    UPDATE auto_trade_orders o SET markout_1h_bps = s.m FROM (
        SELECT a.id, (CASE WHEN a.side = 'buy' THEN 1 ELSE -1 END) * (b.close / a.fill_price - 1.0) * 1e4 AS m
        FROM auto_trade_orders a CROSS JOIN LATERAL (
            SELECT close FROM tradfi_bars WHERE ticker = a.symbol AND time >= a.submitted_at + interval '60 minutes'
              AND time < a.submitted_at + interval '70 minutes' AND close > 0 ORDER BY time LIMIT 1) b
        WHERE a.markout_1h_bps IS NULL AND a.fill_price > 0 AND a.filled_qty > 0 AND a.status <> 'duplicate' AND a.submitted_at > now() - interval '5 days'
    ) s WHERE o.id = s.id
"""
# The after-cost equity series (shared/utils/net_of_reality.py), rebuilt whole once a day: it is a few rows a week.
_NET_EQUITY_HISTORY_SQL = "SELECT day, equity FROM auto_trade_equity WHERE portfolio = $1 ORDER BY day"
_NET_ORDERS_SQL = """
    SELECT day, symbol, side, filled_qty AS qty, fill_price AS price FROM auto_trade_orders
    WHERE portfolio = $1 AND filled_qty > 0 AND fill_price > 0 AND status <> 'duplicate' ORDER BY day, id
"""
_NET_BARS_SQL = """
    SELECT ticker, day, open, high, low, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day
"""
_NET_FEES_SQL = "SELECT ticker, day, fee_rate FROM borrow_rates WHERE ticker = ANY($1::text[]) AND day >= $2::date ORDER BY ticker, day"
_NET_UPSERT_SQL = """
    INSERT INTO auto_trade_net_equity (day, portfolio, equity, net_equity, borrow, impact, fees, dividends, cum_drag, cum_dividends, complete,
        unmeasured, shorts_without_fee, orders_without_impact)
    VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::text[], $13, $14)
    ON CONFLICT (day, portfolio) DO UPDATE SET equity = EXCLUDED.equity, net_equity = EXCLUDED.net_equity, borrow = EXCLUDED.borrow,
        impact = EXCLUDED.impact, fees = EXCLUDED.fees, dividends = EXCLUDED.dividends, cum_drag = EXCLUDED.cum_drag,
        cum_dividends = EXCLUDED.cum_dividends, complete = EXCLUDED.complete, unmeasured = EXCLUDED.unmeasured,
        shorts_without_fee = EXCLUDED.shorts_without_fee, orders_without_impact = EXCLUDED.orders_without_impact, recorded_at = now()
"""
NET_EQUITY_KEY = "sentinel:auto_trade:net_equity:{portfolio}:{day}"
# Shadow ex-ante expected beta logged beside dollar-ratio net_beta for 21 sessions (Option D9a).
EXPECTED_BETA_SHADOW_KEY = "sentinel:auto_trade:expected_beta_shadow:{portfolio}:{day}"
# Safety (shared/utils/auto_trade.py): the halt flag, the book's equity record,
# SPY's latest close, and 20-session average dollar volume per name.
HALT_KEY = "sentinel:auto_trade:halt:{portfolio}"
# When a person last cleared a halt (UTC, ISO). Written only by services/agents/clear_halt.py; a halt kept in the local file or in memory holds
# until this is later than it. Deleting HALT_KEY is not enough: a Redis that lost its data looks the same as a person who deleted the key.
HALT_CLEARED_KEY = "sentinel:auto_trade:halt_cleared:{portfolio}"
CLEAR_COMMAND = "docker exec sentinel-auto-trader python -m services.agents.trader_service halt --clear"
# One hash a day: what the run did or why it did not (orders_submitted, skip_reason, scores_sessions_behind, halted). Record only.
RUN_RECORD_KEY = "sentinel:auto_trade:run:{portfolio}:{day}"
RUN_RECORD_TTL_SEC = 90 * 86400
# Shadow run of the shortfall gate (shared/utils/shortfall_shadow.py): what it would veto, never applied. JSON, one key a day.
_SHADOW_QUOTES_SQL = """
    SELECT ticker, percentile_cont(0.5) WITHIN GROUP (ORDER BY (ask - bid) / ((ask + bid) / 2) * 1e4) AS med, count(*) AS n
    FROM tick_quotes
    WHERE ticker = ANY($1::text[]) AND time > now() - interval '5 days' AND bid > 0 AND ask > bid AND (ask - bid) / ((ask + bid) / 2) < 0.05
      AND extract(hour FROM time AT TIME ZONE 'America/New_York') BETWEEN 10 AND 15
    GROUP BY ticker HAVING count(*) >= 200
"""
SHORTFALL_SHADOW_KEY = "sentinel:auto_trade:shortfall_shadow:{portfolio}:{day}"
# What the record-only exit rules would have closed (shared/utils/position_lifecycle.py shadow_exits). JSON, one key a day, kept to be judged.
EXIT_SHADOW_KEY = "sentinel:auto_trade:exit_rules_shadow:{portfolio}:{day}"
EXIT_SHADOW_TTL_SEC = 400 * 86400
# The guard on unfilled opening orders (shared/utils/execution_policy.py quote_guard). One hash a day: symbol -> when it was cancelled.
QUOTE_GUARD_KEY = "sentinel:auto_trade:quote_guard:{portfolio}:{day}"
_RESTING_SQL = """
    SELECT order_id, symbol, side FROM auto_trade_orders
    WHERE portfolio = $1 AND day = $2::date AND order_id IS NOT NULL AND status <> 'duplicate' AND reason IN ('open', 'add', 'flip-open') AND limit_offset_bps IS NOT NULL
"""
_GUARD_QUOTES_SQL = """
    SELECT extract(epoch FROM time)::float8 AS ts, bid, bid_size, ask, ask_size FROM tick_quotes
    WHERE ticker = $1 AND time > $2::timestamptz - interval '70 minutes' AND time <= $2::timestamptz ORDER BY time
"""
_GUARD_BARS_SQL = """
    SELECT open, high, low, close, volume FROM (
        SELECT time, open, high, low, close, volume FROM tradfi_bars
        WHERE ticker = $1 AND time > $2::timestamptz - interval '70 minutes' AND time <= $2::timestamptz AND close > 0 ORDER BY time DESC LIMIT 60
    ) x ORDER BY time
"""
GUARD_UNTIL = time(15, 55)
_SHADOW_BARS_SQL = """
    SELECT ticker, day, open, high, low, close, volume FROM (
        SELECT ticker, day, open, high, low, close, volume, row_number() OVER (PARTITION BY ticker ORDER BY day DESC) AS k
        FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 60 AND close > 0
    ) x WHERE k <= 22 ORDER BY ticker, day
"""
_EQUITY_HISTORY_SQL = """
    SELECT day, equity, spy_close, spy_at_equity FROM auto_trade_equity WHERE portfolio = $1 AND day < $2 ORDER BY day DESC
"""
_EQUITY_UPSERT_SQL = """
    INSERT INTO auto_trade_equity (day, portfolio, equity, spy_close, spy_at_equity) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (day, portfolio) DO UPDATE SET equity = EXCLUDED.equity, spy_close = EXCLUDED.spy_close,
        spy_at_equity = EXCLUDED.spy_at_equity
"""
_SPY_SQL = "SELECT close FROM daily_bars WHERE ticker = 'SPY' AND close > 0 ORDER BY day DESC LIMIT 1"
_ADV_SQL = """
    SELECT ticker, avg(close * volume) AS adv FROM (
        SELECT ticker, close, volume, row_number() OVER (PARTITION BY ticker ORDER BY day DESC) AS k
        FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 45
    ) x WHERE k <= 20 GROUP BY ticker
"""


def _setting(name: str, default: float) -> float:
    """A positive number from the environment, or the default."""
    try:
        v = float((os.getenv(name) or "").strip() or default)
    except ValueError:
        return default
    return v if v > 0 else default


def enabled() -> bool:
    return (os.getenv("AUTO_TRADE_ENABLED") or "").strip().lower() in ("1", "true", "yes", "on")


def alert_risk_scale() -> float:
    """B1_ALERT_RISK_SCALE: the weight, within its leg, of a name with a recent
    alert from a family graded to precede bigger moves (default 0.5; 1 = off)."""
    try:
        return min(1.0, max(0.0, float(os.getenv("B1_ALERT_RISK_SCALE", "0.5"))))
    except ValueError:
        return 0.5


def veto_reads_every_item() -> bool:
    """TRADER_VETO_ALL_ITEMS=1: an 8-K cuts a name when a veto item stands anywhere in it, not only first. Off, the owner's decision."""
    return os.getenv("TRADER_VETO_ALL_ITEMS", "").strip() == "1"


def veto_scale() -> float:
    """B1_VETO_SCALE: the share of a vetoed name's weight that is kept (default 0 = exit; 1 = vetoes off)."""
    try:
        return min(1.0, max(0.0, float(os.getenv("B1_VETO_SCALE", "0"))))
    except ValueError:
        return 0.0


def drawdown_since() -> Optional[date]:
    """AUTO_TRADE_DRAWDOWN_SINCE (YYYY-MM-DD): the first session the drawdown peak is measured from. Unset or unreadable means the whole
    record. The owner sets it after reviewing a drawdown halt: with the whole record, clearing the halt alone would trip it again."""
    raw = (os.getenv("AUTO_TRADE_DRAWDOWN_SINCE") or "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        logger.warning("AUTO_TRADE_DRAWDOWN_SINCE %r is not a date; measuring the drawdown from the whole record", raw)
        return None


def capital_cap() -> Optional[float]:
    """AUTO_TRADE_CAPITAL_USD: trade at most this much of the account (all of it when unset)."""
    raw = (os.getenv("AUTO_TRADE_CAPITAL_USD") or "").strip()
    try:
        v = float(raw) if raw else None
    except ValueError:
        return None
    return v if v and v > 0 else None


def leg_fraction() -> float:
    """AUTO_TRADE_LEG_FRACTION: each side's share of the capital (default half
    long, half short: dollar-neutral, so the result is the picking alone)."""
    raw = (os.getenv("AUTO_TRADE_LEG_FRACTION") or "").strip()
    try:
        v = float(raw) if raw else DEFAULT_LEG
    except ValueError:
        return DEFAULT_LEG
    return v if 0 < v <= 1 else DEFAULT_LEG


def side_fractions() -> Tuple[float, float]:
    """(long, short) shares of the capital: AUTO_TRADE_LONG_FRACTION and AUTO_TRADE_SHORT_FRACTION, each defaulting to leg_fraction(). The
    owner chose 1.0 and 0.4 on 1 Dec 2026. If either is set to something unusable, both sides fall back to leg_fraction(): one good value
    beside a mistyped one would be a book nobody chose."""
    leg = leg_fraction()
    out = []
    for name in ("AUTO_TRADE_LONG_FRACTION", "AUTO_TRADE_SHORT_FRACTION"):
        raw = (os.getenv(name) or "").strip()
        try:
            v = float(raw) if raw else leg
        except ValueError:
            v = float("nan")
        if not 0 < v <= 1:
            dropped("agents.auto_trader.side_fraction_unusable", "a side's size setting is unusable; both sides use the equal size", logger,
                    detail=f"{name}={raw}")
            return leg, leg
        out.append(v)
    return out[0], out[1]


def _json(x: Any, default: Any) -> Any:
    if x is None:
        return default
    if isinstance(x, (str, bytes)):
        try:
            return json.loads(x)
        except ValueError:
            return default
    return x


def _open_from_fills(
    rows: Sequence[Mapping[str, Any]],
    splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None,
    through: Optional[date] = None,
) -> List[str]:
    """Return sorted symbols still open from filled order rows, adjusting for splits through `through` when full fill rows are provided."""
    if not rows:
        return []
    if not any("side" in r and "filled_qty" in r for r in rows):
        return sorted({str(r["symbol"]).upper() for r in rows if r.get("symbol")})
    orders: List[Dict[str, Any]] = []
    for r in rows:
        sym = r.get("symbol")
        side = r.get("side")
        qty = r.get("filled_qty")
        day = r.get("day")
        if not sym or side not in ("buy", "sell") or qty is None or day is None:
            continue
        orders.append({"day": day, "symbol": str(sym).upper(), "side": str(side), "qty": float(qty)})
    if not orders:
        return []
    as_of = through if through is not None else max(o["day"] for o in orders)
    held = nr._held(orders, as_of, splits=splits)
    return sorted(s for s, q in held.items() if abs(q) > 0.001)


def utc_stamp(stamp: str) -> datetime:
    at_ = datetime.fromisoformat(stamp)
    return at_ if at_.tzinfo else at_.replace(tzinfo=timezone.utc)


def latch_written_at(path: Path) -> Optional[datetime]:
    """When the halt file was written: its own stamp, or the file's time when it cannot be read. None without a file."""
    try:
        return utc_stamp(str(json.loads(path.read_text(encoding="utf-8"))["ts"]))
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError):
        try:
            return datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        except OSError:
            return None


class AutoTrader:
    _pending_book: Optional[Dict[str, Any]] = None      # a rebuild chosen this run, not saved until the checks pass

    def __init__(self, db: Any, redis: Any = None, portfolio: str = PORTFOLIO,
                 broker: Optional[AlpacaBroker] = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)
        self.portfolio = portfolio
        self.broker = broker or AlpacaBroker(paper=True, reuse_connection=True)
        self.rng = random.Random()                      # slice sizes and waits
        # An optional venue algorithm (VWAP, TWAP) for routine orders: async (plan, side, client_id, limit_price) -> Order, or None to fall
        # back to the limit order below. Connected when AUTO_TRADE_ALGO names one; on paper it always declines.
        self.algo_name = ex.venue_algorithm(os.getenv("AUTO_TRADE_ALGO"))
        self.algo_adapter: Optional[Callable[[at.Plan, OrderSide, str, float], Awaitable[Any]]] = self._venue_algo if self.algo_name else None
        self._algo_declined_logged = False
        self._exits: Dict[Tuple[str, str], Optional[str]] = {}
        self._spreads: Dict[str, float] = {}
        self._state_lock = asyncio.Lock()
        self._latch_lock = threading.Lock()
        self._local_halt: Optional[str] = None
        self._local_halt_at: Optional[datetime] = None
        self._local_latch_persisted: bool = False
        self._borrow_stale: bool = False
        self._own_cancelled: int = 0

    def _halt_latch_path(self) -> Optional[Path]:
        raw = (os.getenv("AUTO_TRADE_HALT_LATCH_PATH") or "").strip()
        return Path(raw) if raw else None

    def _read_local_latch(self, cleared_at: Optional[datetime] = None) -> Optional[str]:
        """The halt kept in this process or in its file, or None. One set at or before `cleared_at` was ended by a person and is dropped."""
        lock = getattr(self, "_latch_lock", None)
        if lock is None:
            lock = threading.Lock()
            self._latch_lock = lock
        with lock:
            path = self._halt_latch_path()
            if cleared_at is not None:
                set_at = getattr(self, "_local_halt_at", None)
                if set_at is not None and set_at <= cleared_at:
                    self._local_halt, self._local_halt_at, self._local_latch_persisted = None, None, False
                if path is not None and (written := latch_written_at(path)) is not None and written <= cleared_at:
                    try:
                        path.unlink()
                    except OSError as exc:              # still ended: the clear is later than the file
                        swallowed("agents.auto_trader.local_latch_remove", exc, logger)
                        return getattr(self, "_local_halt", None)
            if path is None:
                return getattr(self, "_local_halt", None)
            if not path.exists():
                # If the halt was persisted to disk and an operator deleted the latch file to resume,
                # clear the in-memory copy so trading can resume without restarting the container.
                # If the disk write had failed, keep failing closed via the in-memory latch.
                if getattr(self, "_local_latch_persisted", False):
                    self._local_halt = None
                    self._local_latch_persisted = False
                    return None
                return getattr(self, "_local_halt", None)
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    return "local halt latch unreadable (invalid payload)"
                portfolio = getattr(self, "portfolio", PORTFOLIO)
                if data.get("portfolio") not in (None, portfolio):
                    return getattr(self, "_local_halt", None)
                reason = str(data.get("reason") or "").strip()
                return reason or "local halt latch active"
            except Exception as exc:
                swallowed("agents.auto_trader.local_latch_read", exc, logger)
                return "local halt latch unreadable"

    def _write_local_latch(self, reason: str) -> None:
        lock = getattr(self, "_latch_lock", None)
        if lock is None:
            lock = threading.Lock()
            self._latch_lock = lock
        with lock:
            self._local_halt = reason
            self._local_halt_at = datetime.now(timezone.utc)
            self._local_latch_persisted = False
            path = self._halt_latch_path()
            if path is None:
                return
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.with_suffix(path.suffix + ".tmp")
                payload = {
                    "portfolio": getattr(self, "portfolio", PORTFOLIO),
                    "reason": reason,
                    "ts": self._local_halt_at.isoformat(),
                }
                tmp.write_text(json.dumps(payload), encoding="utf-8")
                os.replace(tmp, path)
                self._local_latch_persisted = True
            except Exception as exc:
                swallowed("agents.auto_trader.local_latch_write", exc, logger)
                logger.error("Auto-trader: the halt file %s could not be written (%s). The halt holds in Redis and in this process only.", path, exc)

    async def run(self) -> None:
        if not enabled():
            logger.info("Auto-trader off (AUTO_TRADE_ENABLED is not set)")
            return
        if not self.broker.paper:
            logger.error("Auto-trader refuses a live venue")
            return
        logger.info("Auto-trader on: book %s in the Alpaca paper account", self.portfolio)
        try:
            while True:
                out: Dict[str, Any] = {}
                try:
                    out = await self._run_once_recorded()
                    if out.get("orders") is not None:
                        logger.info("Auto-trader: %s", out)
                except Exception as exc:
                    logger.error("Auto-trader failed: %s", exc, exc_info=True)
                try:
                    # Asked every cycle, not only when a run stops: a halt set after the day's orders went out ends no run.
                    stopped = out.get("halted") or await self._halted()
                    if stopped:
                        await self.cancel_growth_orders(str(stopped))
                except Exception as exc:
                    swallowed("agents.auto_trader.halt_cancel", exc, logger)
                try:
                    await self.watch_resting_orders()
                except Exception as exc:
                    swallowed("agents.auto_trader.quote_guard", exc, logger)
                try:
                    await self.record_fills()
                except Exception as exc:
                    swallowed("agents.auto_trader.record_fills", exc, logger)
                try:
                    await self.record_realized_shortfall()
                except Exception as exc:
                    swallowed("agents.auto_trader.realized_shortfall", exc, logger)
                try:
                    await self.record_net_equity()
                except Exception as exc:
                    swallowed("agents.auto_trader.net_equity", exc, logger)
                await asyncio.sleep(INTERVAL_SEC)
        finally:
            close = getattr(self.broker, "close", None)
            if close is not None:
                await close()

    async def _run_once_recorded(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        """run_once, then one durable record of the attempt. The result is returned unchanged; a failed write is counted."""
        now = now or datetime.now(NY)
        try:
            out = await self.run_once(now)
        except Exception as exc:
            # A crash day is the day the record exists for: write it, then let the same exception go on as before.
            try:
                await self._record_run(now, {"day": now.date().isoformat(), "skipped": f"error:{type(exc).__name__}"})
            except Exception as write_exc:
                swallowed("agents.auto_trader.run_record", write_exc, logger)
            raise
        try:
            await self._record_run(now, out)
        except Exception as exc:
            swallowed("agents.auto_trader.run_record", exc, logger)
        return out

    async def _record_run(self, now: datetime, out: Dict[str, Any]) -> None:
        if self.raw is None:
            return
        today = now.date()
        key = RUN_RECORD_KEY.format(portfolio=self.portfolio, day=today.isoformat())
        if not out:
            # Silent returns: before the trade time, or already traded today (a record exists), or market closed / no book. The
            # last is the unrecoverable case of 19 Nov: written once, never over a real record.
            if now.time() < TRADE_AFTER or await self._done(today) or await self.raw.exists(key):
                return
            # A first attempt after the cash close on a trading day is a late wake (the host was asleep or off), not a closed market.
            noon = datetime.combine(today, time(12, 0), tzinfo=NY)
            late = now.time() >= time(16, 0) and current_session(noon.astimezone(timezone.utc)) == Session.REGULAR
            reason, halted = ("no_run: first attempt after the close" if late else "no_run: market closed or no stored book"), False
        else:
            reason = str(out.get("skipped") or out.get("halted") or "")
            halted = bool(out.get("halted"))
        behind = await self._scores_sessions_behind()
        await self.raw.hset(key, mapping={
            "day": str(out.get("day") or today.isoformat()),
            "orders_submitted": str(int(out.get("orders") or 0)),
            "skip_reason": reason,
            "scores_sessions_behind": "" if behind is None else str(behind),
            "halted": "1" if halted else "0",
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })
        await self.raw.expire(key, RUN_RECORD_TTL_SEC)

    async def record_fills(self, now: Optional[datetime] = None) -> int:
        """Store what finished orders did. Today's wait for the close, since a day
        order can still fill; one the venue will not describe is parked as unknown."""
        now = now or datetime.now(NY)
        last_day = now.date() if now.time() >= FILLS_AFTER else now.date() - timedelta(days=1)
        stored = 0
        await self._resolve_unknown(last_day)
        for r in await self.db.query(_UNCHECKED_FILLS_SQL, last_day, FILLS_PER_PASS) or []:
            try:
                order = await self.broker.get_order_status(str(r["order_id"]))
            except Exception as exc:
                # Unreachable, not missing: no miss is counted, so an outage cannot park a real order as unknown. Read again next pass.
                swallowed("agents.auto_trader.fill_status_read", exc, logger)
                continue
            if order is None:
                dropped("agents.auto_trader.fill_unread", "the venue did not describe an order", logger,
                        detail=str(r["order_id"]))
                await self.db.execute(_FILL_MISS_SQL, r["id"], at.FILL_MAX_CHECKS)
            elif getattr(order, "status", None) in (OrderStatus.PENDING, OrderStatus.PARTIALLY_FILLED):
                # Still working: what has filled so far is not the outcome, and a stored outcome is never read again.
                dropped("agents.auto_trader.fill_still_working", "an order was not finished, so its outcome was not stored yet", logger,
                        detail=str(r["order_id"]))
            else:
                await self.db.execute(_FILL_SQL, r["id"], order.filled_qty, order.filled_avg_price,
                                      at.fill_outcome(float(r["qty"]), order.filled_qty))
                stored += 1
            await asyncio.sleep(FILL_GAP_SEC)
        if stored:
            logger.info("Auto-trader: recorded %s order outcomes", stored)
        return stored

    async def record_realized_shortfall(self, now: Optional[datetime] = None) -> Optional[float]:
        """Each filled order's cost against its reference price, the shadow's predicted cost for it, and the next session's markout; then the
        rolling realised-to-predicted ratio. Above SHORTFALL_RATIO_LIMIT it warns and counts once a day. Returns the ratio or None."""
        now = now or datetime.now(NY)
        last_day = now.date() if now.time() >= FILLS_AFTER else now.date() - timedelta(days=1)
        shadows: Dict[str, Dict[Tuple[str, str], Optional[float]]] = {}
        for r in await self.db.query(_UNMEASURED_SQL, last_day) or []:
            day = str(r["day"])[:10]
            if day not in shadows:
                blob = {}
                if self.raw is not None:
                    blob = _json(await self.raw.get(SHORTFALL_SHADOW_KEY.format(portfolio=self.portfolio, day=day)), {}) or {}
                shadows[day] = {(str(x.get("symbol")), str(x.get("plan_reason"))): x.get("cost_bps") for x in blob.get("rows") or []}
            realized = at.slippage_bps(str(r["side"]), float(r["fill_price"]), float(r["ref_price"]))
            if realized is not None:
                await self.db.execute(_REALIZED_SQL, r["id"], realized, shadows[day].get((str(r["symbol"]), str(r["reason"]))))
        await self.db.execute(_MARKOUT_SQL)
        await self.db.execute(_MARKOUT_1H_SQL)
        ratio = at.shortfall_ratio(await self.db.query(_ROLLING_COST_SQL, self.portfolio) or [])
        if ratio is None or ratio <= at.SHORTFALL_RATIO_LIMIT or self.raw is None:
            return ratio
        if await self.raw.set(SHORTFALL_ALARM_KEY.format(portfolio=self.portfolio, day=now.date().isoformat()), f"{ratio:.2f}", nx=True, ex=7 * 86400):
            why = f"realised shortfall is {ratio:.1f}x the predicted cost over the last filled orders"
            logger.warning("Auto-trader: %s", why)
            dropped("agents.auto_trader.shortfall_over_prediction", "realised shortfall is over the limit against the predicted cost", logger,
                    detail=why)
            if (os.getenv("AUTO_TRADE_SHORTFALL_HALT") or "").strip() != "0":
                await self._halt(why)
        return ratio

    async def watch_resting_orders(self, now: Optional[datetime] = None) -> int:
        """Cancels this trader's unfilled opening and adding orders whose fresh quotes have turned against them. Orders that reduce a position
        are never touched, a name without fresh quotes is left alone, and under a halt this changes nothing: cancel_growth_orders has
        already taken them all. The next session's plan is made from what is then held. Returns how many were cancelled."""
        now = now or datetime.now(NY)
        if (os.getenv("AUTO_TRADE_QUOTE_GUARD") or "").strip() == "0" or now.weekday() >= 5 or not ex.OPEN_AT <= now.time() <= GUARD_UNTIL:
            return 0
        lister = getattr(self.broker, "list_open_orders", None)
        if lister is None or await self._halted():
            return 0
        prefix = f"{self.portfolio}-"
        working = {str(o["order_id"]) for o in await lister() if o["client_order_id"].startswith(prefix)}
        if not working:
            return 0
        cancelled = 0
        for r in await self.db.query(_RESTING_SQL, self.portfolio, now.date()) or []:
            if str(r["order_id"]) not in working:
                continue
            symbol, side = str(r["symbol"]).upper(), str(r["side"])
            quotes = [(float(q["ts"]), float(q["bid"] or 0), float(q["bid_size"] or 0), float(q["ask"] or 0), float(q["ask_size"] or 0))
                      for q in await self.db.query(_GUARD_QUOTES_SQL, symbol, now) or []]
            bars = [(float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]), float(b["volume"] or 0))
                    for b in await self.db.query(_GUARD_BARS_SQL, symbol, now) or []]
            if ex.quote_guard(side, quotes, bars, now.timestamp()) is not True:
                continue
            if not await self.broker.cancel_order(str(r["order_id"])):
                dropped("agents.auto_trader.quote_guard_cancel_failed", "the venue did not cancel an order the quote guard asked it to", logger,
                        detail=symbol)
                continue
            cancelled += 1
            logger.warning("Auto-trader: cancelled the unfilled %s order for %s: its quotes turned against it", side, symbol)
            if self.raw is not None:
                key = QUOTE_GUARD_KEY.format(portfolio=self.portfolio, day=now.date().isoformat())
                await self.raw.hset(key, symbol, now.isoformat())
                await self.raw.expire(key, RUN_RECORD_TTL_SEC)
            await asyncio.sleep(ORDER_GAP_SEC)
        return cancelled

    async def _record_exit_rules(self, today: date, positions: List[Any], managed: Set[str]) -> None:
        """Record what the loss, profit and fading-signal rules would close today, with the price at the time, so they can be judged before any
        of them sells. Changes nothing; the day's first reading stands; a failure is counted and the run goes on."""
        if self.raw is None:
            return
        try:
            from shared.utils.signal_store import FACTOR_BACKUP_KEY, factor_scores_key
            scores = _json(await self.raw.get(factor_scores_key(mp.HORIZON)), {}) or {}
            if not scores:
                scores = (_json(await self.raw.get(FACTOR_BACKUP_KEY), {}) or {}).get("scores") or {}
            pct = {str(t).upper(): float(v["percentile"]) for t, v in scores.items()
                   if isinstance(v, dict) and v.get("percentile") is not None}
            holdings = [(p.symbol.upper(), float(p.qty), float(p.avg_entry_price or 0.0), float(p.current_price or 0.0))
                        for p in positions if p.symbol.upper() in managed]
            record = {"day": today.isoformat(), "stop_loss": pl.SHADOW_STOP_LOSS, "take_profit": pl.SHADOW_TAKE_PROFIT,
                      **pl.shadow_exits(holdings, pct or None)}
            key = EXIT_SHADOW_KEY.format(portfolio=self.portfolio, day=today.isoformat())
            if await self.raw.set(key, json.dumps(record), nx=True, ex=EXIT_SHADOW_TTL_SEC):
                logger.info("Auto-trader exit rules, record only: of %s holdings, would close %s", record["held"], record["counts"])
        except Exception as exc:
            swallowed("agents.auto_trader.exit_rules_shadow", exc, logger)

    async def _venue_algo(self, plan: at.Plan, side: OrderSide, cid: str, limit: float) -> Optional[Any]:
        """The named algorithm where the venue runs it, else None so the ordinary limit order is sent. Alpaca takes these on its Elite router
        only, and its paper account accepts the request without simulating it (the order would not fill), so paper always declines."""
        submit = getattr(self.broker, "submit_algo_order", None)
        if self.broker.paper or submit is None:
            if not self._algo_declined_logged:
                logger.info("Auto-trader: %s is not simulated on this venue; sending limit orders", self.algo_name)
                self._algo_declined_logged = True
            return None
        try:
            return await submit(plan.symbol, plan.qty, side, self.algo_name, limit, cid)
        except RuntimeError as exc:
            if "advanced_instructions" not in str(exc):      # only the venue's refusal of the algorithm falls back; anything else may have sent
                raise
            dropped("agents.auto_trader.algo_refused", "the venue refused the algorithm; a limit order is sent instead", logger,
                    detail=plan.symbol)
            return None

    async def record_net_equity(self, now: Optional[datetime] = None) -> int:
        """Once a day after the close: the paper equity record less borrow, market impact and regulatory fees, plus dividends the paper account
        does not book. Rebuilt whole from the stored orders and prices. Record only: nothing sizes or halts on it. Returns rows written."""
        now = now or datetime.now(NY)
        if now.time() < FILLS_AFTER or self.raw is None:
            return 0
        key = NET_EQUITY_KEY.format(portfolio=self.portfolio, day=now.date().isoformat())
        if await self.raw.get(key):
            return 0
        equity = [(r["day"], float(r["equity"])) for r in await self.db.query(_NET_EQUITY_HISTORY_SQL, self.portfolio) or []]
        if not equity:
            return 0
        orders = [{"day": r["day"], "symbol": str(r["symbol"]).upper(), "side": str(r["side"]), "qty": float(r["qty"]),
                   "price": float(r["price"])} for r in await self.db.query(_NET_ORDERS_SQL, self.portfolio) or []]
        symbols = sorted({o["symbol"] for o in orders})
        first = min([equity[0][0]] + [o["day"] for o in orders])
        bars: Dict[str, List[Any]] = {}
        for r in await self.db.query(_NET_BARS_SQL, symbols, first - timedelta(days=60)) or []:
            bars.setdefault(str(r["ticker"]).upper(), []).append(
                (r["day"], float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]), float(r["volume"] or 0.0)))
        fees: Dict[str, List[Any]] = {}
        for r in await self.db.query(_NET_FEES_SQL, symbols, first - timedelta(days=10)) or []:
            if r["fee_rate"] is not None:
                fees.setdefault(str(r["ticker"]).upper(), []).append((r["day"], float(r["fee_rate"])))
        dividends: Optional[List[Any]] = None
        lister = getattr(self.broker, "cash_dividends", None)
        if lister is not None:
            try:
                dividends = await lister(symbols, first, now.date())
            except Exception as exc:                        # unmeasured, and the rows say so; never "no dividends"
                swallowed("agents.auto_trader.dividends_read", exc, logger)
        splits: Optional[Dict[str, List[Tuple[date, float]]]] = None
        split_lister = getattr(self.broker, "stock_splits", None)
        if split_lister is not None and symbols:
            try:
                got_splits = await split_lister(symbols, first, now.date())
                if isinstance(got_splits, Mapping):
                    splits = got_splits
            except Exception as exc:
                swallowed("agents.auto_trader.splits_read", exc, logger)
        elif split_lister is not None:
            splits = {}
        series = nr.net_series(nr.build_days(equity, orders, bars, fees, dividends, splits=splits))
        for r in series:
            await self.db.execute(_NET_UPSERT_SQL, r["day"], self.portfolio, r["equity"], r["net_equity"], r["borrow"], r["impact"], r["fees"],
                                  r["dividends"], r["cum_drag"], r["cum_dividends"], r["complete"], r["unmeasured"], r["shorts_without_fee"],
                                  r["orders_without_impact"])
        # A day whose dividend or split feed could not be read is tried again on the next cycle.
        if dividends is not None and (split_lister is None or splits is not None):
            await self.raw.set(key, "1", ex=2 * 86400)
        return len(series)

    async def _urgent_record(self, today: date) -> Optional[int]:
        """How many orders the day's early window sent, or None when it has not run."""
        if self.raw is None:
            return None
        try:
            v = await self.raw.get(DONE_URGENT_KEY.format(portfolio=self.portfolio, day=today.isoformat()))
        except Exception as exc:
            swallowed("agents.auto_trader.urgent_record_read", exc, logger)
            return 0
        if v is None:
            return None
        try:
            return int(v)
        except (TypeError, ValueError):
            return 0

    async def _quoted_spreads(self, symbols: List[str]) -> Dict[str, float]:
        """Median quoted spread in bps over recent regular hours, for the names the free one-venue feed quotes. {} on failure: the flat offset
        then applies."""
        if not symbols:
            return {}
        try:
            return {str(r["ticker"]).upper(): float(r["med"])
                    for r in await self.db.query(_SHADOW_QUOTES_SQL, sorted(set(symbols))) or [] if r["med"] is not None}
        except Exception as exc:
            swallowed("agents.auto_trader.quoted_spreads", exc, logger)
            return {}

    async def _send_sliced(self, today: date, plan: at.Plan, ref: Optional[float], five_min_usd: Optional[float], urgent: bool) -> bool:
        """One plan, as one order or as unequal lots with random waits when it is large against five minutes' dollar volume. Urgent orders are
        never split. A lot that fails stops the rest: the next run plans from what is then held."""
        n = 1 if urgent else ex.slice_count(plan.qty * float(ref or 0.0), five_min_usd)
        if n == 1:
            return await self._send(today, plan, ref)
        lots = ex.slice_quantities(plan.qty, n, self.rng, whole=float(plan.qty).is_integer())
        waits = ex.inter_arrival_seconds(len(lots), _setting("AUTO_TRADE_SLICE_MEAN_SEC", SLICE_MEAN_SEC), self.rng)
        for k, qty in enumerate(lots):
            if k:
                await asyncio.sleep(waits[k - 1] if k - 1 < len(waits) else 0.0)
                ref = (await self._live_prices([plan.symbol])).get(plan.symbol) or ref
            if not await self._send(today, replace(plan, qty=qty), ref, part=f"-s{k + 1}" if len(lots) > 1 else ""):
                return False
        return True

    async def _clear_open_orders(self) -> Optional[str]:
        """Cancels this trader's own working orders before a plan is made, so the plan is read from positions nothing is still changing. Orders
        without this book's client id are left alone. Returns why planning must wait, or None. A broker with no such list is left as before.
        `self._own_cancelled` holds how many were working: above 0, anything read before this call is out of date."""
        self._own_cancelled = 0
        lister = getattr(self.broker, "list_open_orders", None)
        if lister is None:
            return None
        prefix = f"{self.portfolio}-"
        try:
            mine = [o for o in await lister() if o["client_order_id"].startswith(prefix)]
            if not mine:
                return None
            self._own_cancelled = len(mine)
            logger.warning("Auto-trader: cancelling %s open orders of its own before planning", len(mine))
            for o in mine:
                await self.broker.cancel_order(str(o["order_id"]))
                await asyncio.sleep(ORDER_GAP_SEC)
            for _ in range(FLIP_WAIT_SEC):
                if not [o for o in await lister() if o["client_order_id"].startswith(prefix)]:
                    return None
                await asyncio.sleep(1)
        except Exception as exc:
            swallowed("agents.auto_trader.open_orders", exc, logger)
            return "the venue's open orders could not be read or cancelled"
        return "own orders are still open after cancelling"

    async def cancel_growth_orders(self, why: str) -> int:
        """While trading is stopped, cancels this trader's working orders that would open or enlarge a position (Option D4a). Orders that reduce
        one stay, and so does an own order whose purpose cannot be read from its id, which is counted. A cancel that fails is counted and tried
        again next cycle. Returns how many were cancelled."""
        lister = getattr(self.broker, "list_open_orders", None)
        if lister is None:
            return 0
        cancelled = 0
        for o in await lister():
            cid = str(o["client_order_id"])
            if not cid.startswith(f"{self.portfolio}-"):
                continue
            reason = at.order_reason(cid)
            if reason is None:
                dropped("agents.auto_trader.halt_order_unread", "an own order was left working under a halt: its id does not say what it is for",
                        logger, detail=cid)
                continue
            if reason not in at.GROWTH_REASONS:
                continue
            try:
                done = await self.broker.cancel_order(str(o["order_id"]))
            except Exception as exc:                # one failed cancel must not leave the rest working
                swallowed("agents.auto_trader.halt_cancel", exc, logger, detail=cid)
                continue
            if done:
                cancelled += 1
            else:
                dropped("agents.auto_trader.halt_cancel_failed", "the venue did not cancel an order that adds exposure under a halt", logger,
                        detail=cid)
            await asyncio.sleep(ORDER_GAP_SEC)
        if cancelled:
            logger.warning("Auto-trader: trading is stopped (%s); cancelled %s working orders that would add exposure", why, cancelled)
        return cancelled

    async def _live_prices(self, symbols: List[str]) -> Dict[str, float]:
        try:
            return await self.broker.latest_prices(symbols)
        except Exception as exc:
            swallowed("agents.auto_trader.latest_prices", exc, logger)
            return {}

    async def _waiting_for_open_scan(self, now: datetime) -> bool:
        """True while the day's post-open scan is not yet on record and WATCH_WAIT_UNTIL has not passed. With vetoes off there is nothing to wait
        for. Past the time, trading goes on and the missing scan is counted; an unreadable store is counted and does not hold the book."""
        if self.raw is None or veto_scale() >= 1.0:
            return False
        try:
            from shared.utils.signal_store import DIVERGENCE_OPEN_SCAN_KEY
            if await self.raw.get(DIVERGENCE_OPEN_SCAN_KEY.format(day=now.date().isoformat())):
                return False
        except Exception as exc:
            swallowed("agents.auto_trader.open_scan_read", exc, logger)
            return False
        if now.time() < WATCH_WAIT_UNTIL:
            return True
        dropped("agents.auto_trader.open_scan_missing", "no post-open divergence scan on record; trading on the vetoes already stored", logger)
        return False

    async def _engine_stale(self) -> Optional[str]:
        """Why the factor engine is considered silent, or None. Reads the watchdog's flag and, as a second check, the beat
        itself (the beat task could die while this loop lives). Fails closed when Redis is absent or unreadable (Option D5a)."""
        if self.raw is None:
            return "factor engine liveness unreadable (no Redis)"
        try:
            flag = await self.raw.get(el.HALT_KEY)
            if flag:
                return flag.decode() if isinstance(flag, bytes) else str(flag)
            if await self.raw.get(el.SEEN_KEY):
                state, why = el.verdict(el.heartbeat_age(await self.raw.get(f"sentinel:heartbeat:{el.COMPONENT}")))
                if state != "ok":
                    return why
        except Exception as exc:
            swallowed("agents.auto_trader.engine_stale_read", exc, logger)
            return "factor engine liveness unreadable (Redis error)"
        return None

    async def _scores_sessions_behind(self) -> Optional[int]:
        """Completed sessions after the model report's as-of date, or None when it cannot be read."""
        if self.raw is None:
            return None
        from shared.utils.signal_store import FACTOR_BACKUP_KEY, FACTOR_REPORT_KEY
        try:
            report = _json(await self.raw.get(FACTOR_REPORT_KEY) or await self.raw.get(FACTOR_BACKUP_KEY), {})
            return await self._sessions_after(date.fromisoformat(str((report or {}).get("as_of"))[:10]))
        except Exception as exc:
            swallowed("agents.auto_trader.scores_age_read", exc, logger)
            return None

    async def _sessions_after(self, as_of: date) -> int:
        row = await self.db.query_one(_SESSIONS_AFTER_SQL, as_of)
        # The larger of the bars table's count and the calendar's: a stalled bar feed must not make old scores look fresh (review F12).
        return max(int((row or {}).get("n") or 0), at.weekdays_between(as_of, datetime.now(NY).date()))

    async def _backup_scores(self) -> Tuple[Dict[str, Any], Optional[str]]:
        """The stored monthly scores and their date, only while that date itself passes the age limit; the guard that ran on the live
        report says nothing about an older copy."""
        from shared.utils.signal_store import FACTOR_BACKUP_KEY
        copy = _json(await self.raw.get(FACTOR_BACKUP_KEY), {}) or {}
        try:
            as_of = date.fromisoformat(str(copy.get("as_of"))[:10])
            if at.scores_too_old(await self._sessions_after(as_of)):
                return {}, None
        except Exception as exc:
            swallowed("agents.auto_trader.backup_scores", exc, logger)
            return {}, None
        return copy.get("scores") or {}, as_of.isoformat()

    async def _done(self, today: date) -> bool:
        if self.raw is None:
            return False
        try:
            return bool(await self.raw.get(DONE_KEY.format(portfolio=self.portfolio, day=today.isoformat())))
        except Exception as exc:
            swallowed("agents.auto_trader.done_read", exc, logger)
            return True

    async def _mark_done(self, today: date) -> None:
        if self.raw is not None:
            try:
                await self.raw.set(DONE_KEY.format(portfolio=self.portfolio, day=today.isoformat()), "1", ex=2 * 86400)
            except Exception as exc:
                swallowed("agents.auto_trader.mark_done_write", exc, logger)

    async def run_once(self, now: Optional[datetime] = None, *, _replanning: bool = False) -> Dict[str, Any]:
        if getattr(self.broker, "paper", True) is False:
            raise RuntimeError("Auto-trader refuses a live venue")
        lock = getattr(self, "_state_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._state_lock = lock
        # A second pass runs inside the first one's lock (see _own_cancelled below).
        async with (nullcontext() if _replanning else lock):
            now = now or datetime.now(NY)
            today = now.date()
            if now.time() < TRADE_AFTER or await self._done(today):
                return {}
            rebalance_at = ex.rebalance_after(os.getenv("AUTO_TRADE_REBALANCE_AFTER"))
            urgent_only = now.time() < rebalance_at
            earlier = await self._urgent_record(today)
            if urgent_only and earlier is not None:
                return {}
            if not await self.broker.is_market_open():
                return {}
            if await self._waiting_for_open_scan(now):
                return {"day": today.isoformat(), "skipped": "waiting for the post-open divergence scan"}
            book = await self._book(today)
            if not book or not (book["long"] or book["short"]):
                return {}
            # Picks only, checked daily so a stored book drops funds too: a fund
            # held from an earlier book gets a target of zero and is closed.
            stocks = await self._stocks()
            # Companies of $1bn and up only (30 Oct 2026; the calls floor is $10bn since 11 Nov, the book's is not); a name that falls out is
            # closed like any other dropped from the book. Without the table there
            # is no trading today: unknown size is not a pass.
            large = await mc.large_caps(self.raw, mc.MODEL_MIN_MARKET_CAP_USD)
            if not large:
                dropped("agents.auto_trader.no_market_caps", "no market-cap table; nothing traded today", logger)
                return {"day": str(today), "orders": 0, "skipped": "no market-cap table"}
            allowed = (stocks & large) if stocks is not None else large
            # Book stocks with no entry in the size table at all (left out as implausible or not computed): not known to be small.
            size_unknown = await self._size_unknown(book, stocks)
            full_book = book
            book = {**book, "long": at.picks_only(book["long"], allowed), "short": at.picks_only(book["short"], allowed)}
            # Alert-based weights are set once, when the book is rebuilt, and held (shared/utils/auto_trade.py): re-deriving
            # them each session was drift churn. A hard risk-off veto may still cut a name between rebuilds.
            book = await self._freeze_alert_weights(book, today)
            alert_weights = at.active_risk_weights(book, today)
            long_size, short_size = side_fractions()
            weights = at.target_weights(book["long"], book["short"], long_size, short_tilt=short_size / long_size, weights=alert_weights or None)
            # The size-unknown names are checked for vetoes too: a veto must still close a name that would otherwise be kept.
            vetoes = await self._vetoes({**book, **{leg: list(book[leg]) + [n for n in full_book[leg] if str(n).upper() in size_unknown]
                                                    for leg in ("long", "short")}})
            if vetoes:
                logger.warning("B1 risk-off veto: %s", "; ".join(f"{t} ({why})" for t, why in sorted(vetoes.items())[:10]))
                weights = at.apply_vetoes(weights, vetoes, veto_scale())
            try:
                account = await self.broker.get_account()
            except Exception as exc:
                swallowed("agents.auto_trader.account", exc, logger)
                dropped("agents.auto_trader.account_unavailable", "orders skipped: the venue's account could not be read", logger)
                return {"day": today.isoformat(), "halted": "account unavailable"}
            try:
                positions = await self.broker.get_positions()
            except Exception as exc:
                # An unreadable position list is not an empty one: planning against {} would open the whole book again (review F1).
                # Transient, nothing is sold, retried on the next cycle.
                swallowed("agents.auto_trader.positions", exc, logger)
                dropped("agents.auto_trader.positions_unavailable", "orders skipped: the venue's position list could not be read", logger)
                return {"day": today.isoformat(), "halted": "positions unavailable"}
            held = {p.symbol.upper(): float(p.qty) for p in positions}
            managed: Set[str] = {str(r["symbol"]) for r in await self.db.query(_MANAGED_SQL) or []}
            # An empty position list while the record says positions are open would plan the whole book again on top of them (owner, 27 Nov 2026).
            # Transient: nothing is sent or sold and the next cycle retries. After a deliberate account reset, AUTO_TRADE_ALLOW_EMPTY=1.
            if not (set(held) & managed) and (os.getenv("AUTO_TRADE_ALLOW_EMPTY") or "") != "1":
                fill_rows = await self.db.query(_NET_FILLED_SQL, self.portfolio) or []
                fill_splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None
                split_lister = getattr(self.broker, "stock_splits", None)
                if split_lister is not None and fill_rows:
                    fill_syms = sorted({str(r["symbol"]).upper() for r in fill_rows if r.get("symbol")})
                    fill_days = [r["day"] for r in fill_rows if isinstance(r.get("day"), date)]
                    if fill_syms and fill_days:
                        try:
                            got_splits = await split_lister(fill_syms, min(fill_days), today)
                            if isinstance(got_splits, Mapping):
                                fill_splits = got_splits
                        except Exception as exc:
                            swallowed("agents.auto_trader.splits_read", exc, logger)
                open_on_record = _open_from_fills(fill_rows, splits=fill_splits, through=today)
                if open_on_record:
                    why = f"the venue lists no positions but filled orders leave {len(open_on_record)} names open"
                    dropped("agents.auto_trader.positions_empty_with_fills", f"orders skipped: {why}", logger)
                    return {"day": today.isoformat(), "halted": why}
            # Surface same-day splits (especially reverse splits) on held managed names so operators can spot paper-account adjustment lag (Option D3a).
            held_managed_syms = sorted(set(held) & managed)
            split_lister = getattr(self.broker, "stock_splits", None)
            if split_lister is not None and held_managed_syms:
                try:
                    recent_splits = await split_lister(held_managed_syms, today - timedelta(days=3), today)
                    if isinstance(recent_splits, Mapping):
                        for sym, events in recent_splits.items():
                            for ex_d, ratio in events:
                                if ex_d == today:
                                    kind = "reverse split" if ratio < 1.0 else "split"
                                    logger.warning("Auto-trader: %s %s on %s (ratio %.6g); verify paper position share count",
                                                   sym, kind, today.isoformat(), ratio)
                                    dropped("agents.auto_trader.split_reconciliation_notice",
                                            f"held name has a same-day {kind}; verify venue share adjustment",
                                            logger, detail=f"{sym}:{ratio:.6g}")
                except Exception as exc:
                    swallowed("agents.auto_trader.splits_read", exc, logger)
            await self._record_exit_rules(today, positions, managed)
            kept = await self._keep_size_unknown(today, size_unknown, held, vetoes, full_book)
            if kept:
                # Weigh the book with the kept names in their legs; they leave the targets below, after the drift beta has counted them.
                weighed = at.with_kept(book, full_book, kept)
                weights = at.target_weights(weighed["long"], weighed["short"], long_size, short_tilt=short_size / long_size,
                                            weights=alert_weights or None)
                if vetoes:
                    weights = at.apply_vetoes(weights, vetoes, veto_scale())
            names = sorted(set(weights) | (set(held) & managed))
            prices = {str(r["ticker"]).upper(): float(r["close"])
                      for r in await self.db.query(_PRICES_SQL, names) or []}
            for p in positions:                         # the venue's own mark, where it has one
                if p.current_price > 0:
                    prices[p.symbol.upper()] = p.current_price
            unpriced_held = {
                t for t in (set(held) & managed & set(weights))
                if weights.get(t) and not (prices.get(t) and prices[t] > 0)
            }
            if unpriced_held:
                dropped("agents.auto_trader.unpriced_held_kept",
                        "held book names lack a price; kept as-is instead of market-closing",
                        logger, detail=",".join(sorted(unpriced_held)[:10]))
                kept = set(kept) | unpriced_held
            # Before it is sized from or recorded: an unusable value would be written as equity 0 and size every target at nothing.
            if not at.usable_account_value(account.portfolio_value):
                why = f"the venue's account value is not usable ({account.portfolio_value})"
                dropped("agents.auto_trader.account_value_unusable", f"orders skipped: {why}", logger)
                return {"day": today.isoformat(), "halted": why}
            # Size from what this trader holds plus the account's free value, so a
            # stranger's position in the same account is neither sold nor counted. Only what a stranger HOLDS comes out. A short has a
            # negative value, and the account value already nets it against the cash its sale brought in; taking the negative out added
            # that cash back, and the book was sized on money owed (owner's approval, 29 Nov 2026).
            foreign = sum(max(0.0, p.market_value) for p in positions if p.symbol.upper() not in managed | set(weights))
            equity = max(0.0, float(account.portfolio_value) - foreign)
            if not at.usable_account_value(equity):
                why = f"usable book equity is zero after excluding foreign positions ({equity:.2f})"
                dropped("agents.auto_trader.book_equity_unusable", f"orders skipped: {why}", logger)
                return {"day": today.isoformat(), "halted": why}
            # Recorded first, halted or not, so a resumed book is compared with
            # yesterday rather than with the day it halted. The drift benchmark is
            # the book's net exposure times SPY (about 0 with equal legs, about +0.6 at 100/40).
            # The exposure the past sessions' returns were earned with is what is held, after every cap and filter of earlier runs; the planned
            # weights stand in only before the first position.
            held_usd = [p.market_value for p in positions if p.symbol.upper() in managed and p.market_value]
            net_beta = sum(held_usd) / equity if held_usd and equity > 0 else sum(weights.values())
            reasons = await self._check_and_record(today, equity, beta=net_beta)
            await self._shadow_expected_beta(today, positions, managed, equity, net_beta)
            # The kill switch, before any order: a manual or tripped halt stops new
            # orders; nothing already held is sold to "make safe".
            halted = await self._halted()
            if halted:
                return {"day": today.isoformat(), "halted": halted}
            # A silent factor engine means betas and scores may be stale (watchdog: services/agents/factor_watchdog.py). Transient:
            # no persistent halt is written, so trading resumes by itself on the next fresh beat; nothing held is sold.
            stale = await self._engine_stale()
            if stale:
                dropped("agents.auto_trader.engine_stale", f"orders skipped, factor engine silent: {stale}", logger)
                return {"day": today.isoformat(), "halted": f"factor engine: {stale}"}
            # Scores that miss completed sessions are as stale as a silent engine: transient, nothing held is sold, retried on the
            # next cycle, and it resolves by itself once the model's as-of date catches up. Stated as intended (13 Nov 2026, owner's
            # 'close'): it also skips risk-off exits for the day, exactly as the silent-engine guard above and every halt do (a halt sells
            # nothing to 'make safe'); the book is monthly and its exits come from the rebuild, which needs fresh scores.
            old = at.scores_too_old(await self._scores_sessions_behind())
            if old:
                dropped("agents.auto_trader.scores_stale", f"orders skipped: {old}", logger)
                return {"day": today.isoformat(), "halted": old}
            if reasons is None:
                why = "the safety record could not be read"
                dropped("agents.auto_trader.safety_unread", f"orders skipped: {why}", logger)
                return {"day": today.isoformat(), "halted": why}
            if reasons:
                await self._halt("; ".join(reasons))
                return {"day": today.isoformat(), "halted": "; ".join(reasons)}
            # Clear resting orders ONLY after every halt/stale/safety guard has passed (Option D4a), so resting exits are never cancelled on halted or stale days.
            waiting = await self._clear_open_orders()
            if waiting:
                dropped("agents.auto_trader.open_orders_uncleared", f"orders skipped: {waiting}", logger)
                return {"day": today.isoformat(), "halted": waiting}
            if getattr(self, "_own_cancelled", 0):
                # A cancelled order may have filled, wholly or in part, after the positions above were read: planned from them, the same shares
                # would be bought again. Every figure (positions, equity, weights, halts) is read once more; no order is working this time.
                if _replanning:
                    why = "own orders were working again while the plan was being remade"
                    dropped("agents.auto_trader.open_orders_uncleared", f"orders skipped: {why}", logger)
                    return {"day": today.isoformat(), "halted": why}
                return await self.run_once(now, _replanning=True)
            await self._commit_book()                 # every check has passed
            cap = capital_cap()
            if cap is not None:
                equity = min(equity, cap)
            # Per-name ceiling on the book's weights (AUTO_TRADE_MAX_NAME_WEIGHT).
            weights = at.cap_weights(weights, _setting("AUTO_TRADE_MAX_NAME_WEIGHT", 0.03))
            # Shares for the whole weighed book first, then the kept names leave: whole-share rounding of the short leg then matches the design.
            target = {t: q for t, q in at.target_shares(weights, equity, prices, _setting("AUTO_TRADE_MAX_NAME_WEIGHT", 0.03)).items() if t not in kept}
            weights = {t: w for t, w in weights.items() if t not in kept}
            unshortable = await self._unshortable(today=today)
            adv = {str(r["ticker"]).upper(): float(r["adv"] or 0.0)
                   for r in await self.db.query(_ADV_SQL, sorted(set(target) | (set(held) & managed))) or []}
            participation = _setting("AUTO_TRADE_MAX_ADV_SHARE", 0.01)
            # What today can reach after the unshortable names and the volume cap, then the leg over the designed ratio cut back, so neither filter
            # moves the book's net exposure away from the design.
            target, balance = at.balance_legs(target, held, kept, prices, unshortable, adv, participation, short_per_long=short_size / long_size)
            for symbol in balance["blocked_unshortable"]:
                dropped("agents.auto_trader.unshortable", "a short was not opened: the venue marks the name unshortable", logger, detail=symbol)
            if balance["capped"]:
                dropped("agents.auto_trader.legs_unbalanced", "the legs differ by more than one run may cut; the rest of the gap stays", logger,
                        detail=f"net {balance['net_usd_after']:.0f} USD after cutting {balance['cut_fraction']:.0%} of the {balance['cut_side']} leg")
            if getattr(self, "_borrow_stale", False):
                # After the legs are balanced, on purpose. Blocking the shorts first made the balance step sell up to 25% of the long leg to match,
                # because a feed was late. Neither leg grows until the rates are back; closes, vetoes and trims go on as usual.
                target, waiting_names = at.without_growth(target, held)
                if waiting_names:
                    dropped("agents.auto_trader.growth_waits_for_borrow", "no position was opened or added to while borrow rates are out of date",
                            logger, detail=",".join(waiting_names[:10]))
            plans = at.plan_orders(target, {t: q for t, q in held.items() if t not in kept}, managed - kept, prices)
            plans, _ = at.without_unshortable(plans, unshortable)         # a second guard; the targets already respect it
            plans = [at.liquidity_capped(p, prices.get(p.symbol, 0.0), adv.get(p.symbol), participation) for p in plans]
            plans = [p for p in plans if p.qty > 0]       # a short capped under one whole share is not sent
            cut = vetoes if veto_scale() < 1.0 else {}     # with vetoes off, no exit is a veto's
            self._exits = {}
            for p in plans:
                why = pl.exit_reason(p.reason, cut.get(p.symbol))
                self._exits[(p.symbol, p.reason)] = None if why is None else why.value
            urgent, routine = ex.split_by_urgency(plans, list(cut))
            waiting_routine = len(routine) if urgent_only else 0
            if urgent_only:
                plans = urgent                  # otherwise the plan keeps its own order: exits and trims already come before buys
            self._spreads = await self._quoted_spreads([p.symbol for p in plans])
            # Limit prices from a live reference: the latest IEX trade, else the
            # venue's own mark. `prices` is yesterday's close for any name not
            # held, so a band around it missed every stock that gapped at the open.
            marks = {p.symbol.upper(): p.current_price for p in positions if p.current_price > 0}
            live: Dict[str, float] = {}
            sent = failed = 0
            self._unfilled_closes = set()
            try:
                waited = False
                for i, plan in enumerate(plans):
                    if i % PRICE_BATCH == 0 or waited:
                        live = await self._live_prices([p.symbol for p in plans[i:i + PRICE_BATCH]])
                        waited = False
                    if plan.reason == "flip-open" and plan.symbol in self._unfilled_closes:
                        dropped("agents.auto_trader.flip_open_skipped", "the close had not filled, so the opposite position was not opened",
                                logger, detail=plan.symbol)
                        continue
                    early = ex.urgency(plan.reason, plan.symbol in cut) == ex.URGENT
                    five_min = adv[plan.symbol] / 78.0 if adv.get(plan.symbol) else None      # 78 five-minute bars in a regular session
                    ref = live.get(plan.symbol) or marks.get(plan.symbol)
                    ok = await self._send_sliced(today, plan, ref, five_min, early)
                    waited = plan.reason == "flip-close" or ex.slice_count(plan.qty * float(ref or 0.0), five_min) > 1      # time has passed
                    sent += ok
                    failed += not ok
                    if not ok and plan.reason == "flip-close":
                        self._unfilled_closes.add(plan.symbol)
                    await asyncio.sleep(ORDER_GAP_SEC)
            finally:
                # After the orders, so it never delays them (owner, 27 Nov 2026), and also when the loop raised. Record only.
                await self._record_shortfall_shadow(today, plans, prices, adv)
            broken = at.execution_halt(sent, failed, _setting("AUTO_TRADE_MAX_FAIL_SHARE", 0.25))
            if broken:
                await self._halt(f"execution: {broken}")
            out = {"day": today.isoformat(), "equity": round(equity, 2), "orders": sent + (earlier or 0), "failed": failed,
                   "names": len(target), "unplaced": len(at.unplaced(weights, target))}
            if urgent_only:
                if self.raw is not None:
                    try:
                        await self.raw.set(DONE_URGENT_KEY.format(portfolio=self.portfolio, day=today.isoformat()), str(sent), ex=2 * 86400)
                    except Exception as exc:
                        swallowed("agents.auto_trader.urgent_done_write", exc, logger)
                return {**out, "window": "urgent", "skipped": f"{waiting_routine} routine orders wait until {rebalance_at:%H:%M} New York"}
            await self._mark_done(today)
            return out

    async def _shadow_expected_beta(
        self,
        today: date,
        positions: Sequence[Any],
        managed: Set[str],
        equity: float,
        net_beta: float,
    ) -> None:
        """Record-only shadow of yardstick.expected_beta beside net_beta (Option D9a). Never changes safety halts or sizing."""
        if self.raw is None or equity <= 0:
            return
        try:
            from shared.utils import yardstick as yd
            held_managed = {
                p.symbol.upper(): float(p.qty)
                for p in positions
                if p.symbol.upper() in managed and abs(float(p.qty)) > 1e-6
            }
            if not held_managed:
                res = {"beta": 0.0, "names": 0, "measured": 0}
            else:
                tickers = sorted(set(held_managed) | {"SPY"})
                start = today - timedelta(days=yd.BETA_WINDOW_DAYS)
                closes: Dict[str, Dict[date, float]] = {}
                for r in await self.db.query(yd.CLOSES_SQL, tickers, start) or []:
                    t = str(r["ticker"]).upper()
                    d = r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10])
                    closes.setdefault(t, {})[d] = float(r["close"])
                res = yd.expected_beta(held_managed, closes, equity, today)
            key = EXPECTED_BETA_SHADOW_KEY.format(portfolio=self.portfolio, day=today.isoformat())
            payload = {
                "day": today.isoformat(),
                "net_beta": round(float(net_beta), 4),
                "expected_beta": res.get("beta"),
                "names": res.get("names", 0),
                "measured": res.get("measured", 0),
            }
            await self.raw.set(key, json.dumps(payload), nx=True, ex=90 * 86400)
        except Exception as exc:
            swallowed("agents.auto_trader.expected_beta_shadow", exc, logger)

    async def _record_shortfall_shadow(self, today: date, plans: List[Any], prices: Dict[str, float], adv: Dict[str, float]) -> None:
        """Record what the shortfall gate would decide for each planned order. Changes no plan; a failure is counted and the run goes on."""
        if self.raw is None or not plans:
            return
        try:
            from shared.utils import shortfall_shadow as ss
            names = sorted({p.symbol for p in plans} | set(prices))       # the day's orders, targets and holdings, not the whole quote table
            quotes = {str(r["ticker"]).upper(): float(r["med"])
                      for r in await self.db.query(_SHADOW_QUOTES_SQL, names) or [] if r["med"] is not None}
            bars: Dict[str, List[Any]] = {}
            for r in await self.db.query(_SHADOW_BARS_SQL, sorted({p.symbol for p in plans} | set(quotes))) or []:
                bars.setdefault(str(r["ticker"]).upper(), []).append(
                    (float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]), float(r["volume"] or 0.0)))
            overlap = {t: (q, ss.bar_spread_bps(bars[t])) for t, q in quotes.items() if bars.get(t) and ss.bar_spread_bps(bars[t])}
            scale = ss.bars_scale(overlap)
            rows = ss.shadow_verdicts(plans, prices, bars, adv, ss.REFERENCE_EDGE_BPS, quote_spread_bps=quotes, bars_scale=scale)
            key = SHORTFALL_SHADOW_KEY.format(portfolio=self.portfolio, day=today.isoformat())
            new = {(r["symbol"], r["plan_reason"]) for r in rows}
            kept_rows = [r for r in (_json(await self.raw.get(key), {}) or {}).get("rows") or []
                         if (r.get("symbol"), r.get("plan_reason")) not in new]       # the day's earlier window
            rows = rows + kept_rows
            await self.raw.set(key, json.dumps({"day": today.isoformat(), "edge_bps": ss.REFERENCE_EDGE_BPS, "bars_scale": scale, "quoted_names": len(quotes), **ss.summarise(rows),
                                                "rows": sorted(rows, key=lambda r: (r["would_pass"], -(r["cost_bps"] or 0)))}), ex=90 * 86400)
        except Exception as exc:
            swallowed("agents.auto_trader.shortfall_shadow", exc, logger)

    async def _halted(self) -> Optional[str]:
        """Why trading is stopped, or None: AUTO_TRADE_HALT set, the platform's
        master kill switch on or unreadable, local durable halt latch active,
        or HALT_KEY written by a tripped check. Fails closed if Redis is
        unreadable (Option D5a). Nothing held is sold."""
        if (os.getenv("AUTO_TRADE_HALT") or "").strip().lower() in ("1", "true", "yes", "on"):
            return "AUTO_TRADE_HALT is set"
        # Owner, 29 Nov 2026: the platform's "stop everything" switch did not reach the trader.
        stopped = await master_stop(self.raw)
        if stopped:
            return stopped
        local = await asyncio.to_thread(self._read_local_latch, await self._halt_cleared_at())
        if local:
            if self.raw is not None:
                try:            # back where scripts/check_account.py and the halt command look, after a Redis that lost it
                    await self.raw.set(HALT_KEY.format(portfolio=self.portfolio), local, nx=True)
                except Exception as exc:
                    swallowed("agents.auto_trader.halt_write", exc, logger)
            return local
        if self.raw is None:
            return None
        try:
            v = await self.raw.get(HALT_KEY.format(portfolio=self.portfolio))
        except Exception as exc:
            swallowed("agents.auto_trader.halt_read", exc, logger)
            return "halt state unreadable (Redis error)"
        return (v.decode() if isinstance(v, bytes) else str(v)) if v else None

    async def _halt_cleared_at(self) -> Optional[datetime]:
        """When a person last cleared a halt, or None. Unread or unreadable is None: the halt holds."""
        if self.raw is None:
            return None
        try:
            v = await self.raw.get(HALT_CLEARED_KEY.format(portfolio=self.portfolio))
            return utc_stamp(v.decode() if isinstance(v, bytes) else str(v)) if v else None
        except Exception as exc:
            swallowed("agents.auto_trader.halt_cleared_read", exc, logger)
            return None

    async def _halt(self, reason: str) -> None:
        logger.error("Auto-trader HALTED (%s): %s. No new orders until a person clears it: %s", self.portfolio, reason, CLEAR_COMMAND)
        await asyncio.to_thread(self._write_local_latch, reason)
        if self.raw is not None:
            try:
                await self.raw.set(HALT_KEY.format(portfolio=self.portfolio), reason)
            except Exception as exc:
                swallowed("agents.auto_trader.halt_write", exc, logger)

    async def _check_and_record(self, today: date, equity: float, beta: float = 1.0) -> Optional[List[str]]:
        """Today's equity against the book's record (day loss, drawdown, drift
        against SPY), then today's row. None when the record cannot be read: the
        check did not pass, so this run sends nothing (no halt is written, and the
        next cycle tries again). A failed write of today's row is counted and the
        verdict stands."""
        try:
            rows = list(await self.db.query(_EQUITY_HISTORY_SQL, self.portfolio, today) or [])[::-1]
            spy_row = await self.db.query_one(_SPY_SQL)
            spy_close = float(spy_row["close"]) if spy_row else None
            spy_now = (await self._live_prices(["SPY"])).get("SPY")     # a reference only: SPY is never traded
            if not spy_now:
                dropped("agents.auto_trader.spy_quote", "no fresh SPY trade at the account read", logger)
            hist, spy = at.benchmark_series(rows, spy_close, spy_now)
            reasons = at.safety_halts(hist, equity, spy, _setting("AUTO_TRADE_MAX_DAY_LOSS", 0.05),
                                      _setting("AUTO_TRADE_MAX_DRAWDOWN", 0.15),
                                      _setting("AUTO_TRADE_MAX_UNDERPERF_21", 0.08), beta=beta)
            since = drawdown_since()
            if since is not None:
                # Only the peak moves: the day-loss and 21-session checks read the latest sessions of the whole record.
                recent = [h for h, r in zip(hist, rows) if str(r["day"])[:10] >= since.isoformat()]
                reasons = [x for x in reasons if not x.startswith("drawdown")]
                reasons += [x for x in at.safety_halts(recent, equity, spy, _setting("AUTO_TRADE_MAX_DAY_LOSS", 0.05),
                                                       _setting("AUTO_TRADE_MAX_DRAWDOWN", 0.15),
                                                       _setting("AUTO_TRADE_MAX_UNDERPERF_21", 0.08), beta=beta)
                            if x.startswith("drawdown")]
        except Exception as exc:
            swallowed("agents.auto_trader.safety_check", exc, logger)
            return None
        try:
            await self.db.execute(_EQUITY_UPSERT_SQL, today, self.portfolio, equity, spy_close, spy_now)
        except Exception as exc:
            swallowed("agents.auto_trader.equity_record", exc, logger)
        return reasons

    async def _size_unknown(self, book: Dict[str, Any], stocks: Optional[Set[str]]) -> Set[str]:
        """The book's stocks that have no entry in the size table. Empty when it cannot be read (then nothing is kept)."""
        if stocks is None:
            return set()        # funds have no size entry either, and without the asset list they cannot be told apart
        names = {str(n).upper() for n in list(book["long"]) + list(book["short"])} & stocks
        try:
            return await mc.names_without_cap(self.raw, names)
        except Exception as exc:
            swallowed("agents.auto_trader.size_unknown", exc, logger)
            return set()

    async def _keep_size_unknown(self, today: date, unknown: Set[str], held: Dict[str, float], vetoes: Dict[str, str],
                                 book: Dict[str, Any]) -> Set[str]:
        """Held names to leave exactly as they are: missing from the size table for fewer than SIZE_UNKNOWN_SESSIONS and not vetoed
        (owner, 27 Nov 2026). A name known to be under the floor is not here and closes as before; so does one missing too long."""
        if self.raw is None:
            return set()
        key = SIZE_UNKNOWN_KEY.format(portfolio=self.portfolio)
        try:
            first_seen = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
                          for k, v in (await self.raw.hgetall(key) or {}).items()}
            back = [t for t in first_seen if t not in unknown]
            if back:
                await self.raw.hdel(key, *back)
            kept: Set[str] = set()
            side = {**{str(n).upper(): 1 for n in book["long"]}, **{str(n).upper(): -1 for n in book["short"]}}
            # A position on the other side from its leg (a rebuild flipped the name) is not kept: it closes.
            for t in sorted(t for t in unknown if held.get(t, 0.0) * side.get(t, 0) > 0 and t not in vetoes):
                since = first_seen.get(t)
                if since is None:
                    since = today.isoformat()
                    await self.raw.hset(key, t, since)
                if at.weekdays_between(date.fromisoformat(since), today) < at.SIZE_UNKNOWN_SESSIONS:
                    kept.add(t)
        except Exception as exc:
            swallowed("agents.auto_trader.size_unknown_keep", exc, logger)
            return set()
        if kept:
            logger.warning("B1: %s held names kept unchanged while missing from the size table: %s", len(kept), ", ".join(sorted(kept)[:10]))
        return kept

    async def _stocks(self) -> Optional[Set[str]]:
        """Symbols the venue's asset list classifies as common stock, or None
        when the list is unavailable (then only INDEX_FUNDS are excluded)."""
        if self.raw is None:
            return None
        try:
            from shared.utils.asset_universe import load_asset_meta
            meta = await load_asset_meta(self.raw)
        except Exception as exc:
            swallowed("agents.auto_trader.asset_meta", exc, logger)
            return None
        return {t.upper() for t, m in meta.items() if m and m[0] == "stock"} or None

    async def _unshortable(self, today: Optional[date] = None) -> Set[str]:
        """Symbols marked not shortable or not easy-to-borrow in the venue's asset list, plus names whose latest borrow fee exceeds HARD_TO_BORROW_FEE.

        Sets `self._borrow_stale = True` when `borrow_rates` is empty, older than 7 days, or unreadable, so `run_once` lets neither leg grow
        and covers no short because of it. A monthly rebuild is already refused on such a day (`_book`)."""
        self._borrow_stale = False
        ref_day = today or datetime.now(NY).date()
        out: Set[str] = set()
        if self.raw is not None:
            try:
                from shared.utils.asset_universe import load_asset_meta
                meta = await load_asset_meta(self.raw)
                out |= {
                    t.upper()
                    for t, m in meta.items()
                    if (len(m) > 1 and not m[1]) or (len(m) > 2 and not m[2])
                }
            except Exception as exc:
                swallowed("agents.auto_trader.asset_meta", exc, logger)
        try:
            from shared.utils import short_data as sd
            fee_rows = await self.db.query(_FEES_WITH_DAY_SQL) or []
            if not fee_rows:
                self._borrow_stale = True
                dropped("agents.auto_trader.borrow_rates_stale", "no borrow rates available; no position grows", logger)
            else:
                has_day_col = any("day" in r and r.get("day") is not None for r in fee_rows)
                if has_day_col:
                    fee_days: List[date] = []
                    for r in fee_rows:
                        raw_day = r.get("day")
                        if isinstance(raw_day, datetime):
                            fee_days.append(raw_day.date())
                        elif isinstance(raw_day, date):
                            fee_days.append(raw_day)
                        elif raw_day is not None:
                            try:
                                fee_days.append(date.fromisoformat(str(raw_day)[:10]))
                            except ValueError:
                                continue
                    if not fee_days or (ref_day - max(fee_days)).days > 7:
                        self._borrow_stale = True
                        dropped("agents.auto_trader.borrow_rates_stale", "borrow rates older than 7 days; no position grows",
                                logger, detail=str(max(fee_days)) if fee_days else "no valid day")
            out |= {
                str(r["ticker"]).upper()
                for r in fee_rows
                if r.get("fee_rate") is not None and float(r["fee_rate"]) > sd.HARD_TO_BORROW_FEE
            }
        except Exception as exc:
            self._borrow_stale = True
            swallowed("agents.auto_trader.unshortable_fees", exc, logger)
        return out

    async def _freeze_alert_weights(self, book: Dict[str, Any], today: Optional[date] = None) -> Dict[str, Any]:
        """The book with its alert-based weights fixed at the rebuild. A book without them (new, or stored before this
        rule) gets them now, once; they apply for at.ALERT_WEIGHT_SESSIONS sessions (at.active_risk_weights) and are not re-derived before the
        next rebuild. A lookup that fails freezes equal weights, and is
        counted by _risk_weights."""
        if "risk_weights" in book:
            return book
        names = [str(n).upper() for n in list(book["long"]) + list(book["short"])]
        rw = await self._risk_weights(names)
        frozen = {**book, "risk_weights": {t: w for t, w in (rw or {}).items() if w != 1.0}, "vetoes": book.get("vetoes") or {},
                  "risk_weights_set_on": (today or datetime.now(NY).date()).isoformat()}
        if self.raw is not None:
            # Only the new keys go into the stored book: `book` here may be the day's filtered copy (picks, large caps).
            stored = await self._kept_book()
            if isinstance(stored, dict):
                stored["risk_weights"], stored["vetoes"] = frozen["risk_weights"], frozen["vetoes"]
                stored["risk_weights_set_on"] = frozen["risk_weights_set_on"]
                await self._keep_book(stored)
        logger.info("B1 alert weights set for %s sessions: %s names scaled", at.ALERT_WEIGHT_SESSIONS, len(frozen["risk_weights"]))
        return frozen

    async def _vetoes(self, book: Dict[str, Any]) -> Dict[str, str]:
        """Hard risk-off vetoes in force: the ones recorded in the book since its rebuild, plus any found now. New ones are
        saved to the book so they hold until the next rebuild. A lookup that fails adds none and is counted."""
        held = {str(k).upper(): str(v) for k, v in (book.get("vetoes") or {}).items()}
        names = [str(n).upper() for n in list(book["long"]) + list(book["short"])]
        try:
            eight = [{"ticker": r["ticker"], "items": _EIGHT_K_ITEM.findall(str(r["summary"] or ""))}
                     for r in await self.db.query(_VETO_8K_SQL, names) or []]
            divs = [{"ticker": r["ticker"], "ret": r["ret"], "z": r["z"]}
                    for r in await self.db.query(_VETO_DIVERGENCE_SQL, names) or []]
            if veto_reads_every_item():
                eight += await self._recorded_8k(names)
            found = at.veto_names(book["long"], book["short"], eight, divs)
        except Exception as exc:
            swallowed("agents.auto_trader.vetoes", exc, logger)
            return held
        new = {t: why for t, why in found.items() if t not in held}
        if new and self.raw is not None:
            stored = await self._kept_book()
            if isinstance(stored, dict):
                stored["vetoes"] = {**(stored.get("vetoes") or {}), **new}
                await self._keep_book(stored)
        return {**held, **new}

    async def _recorded_8k(self, names: List[str]) -> List[Dict[str, Any]]:
        """The filing record's rows with a veto item. A read that fails adds none and is counted; the vetoes found without it still hold."""
        try:
            rows = await self.db.query(_VETO_8K_RECORD_SQL, names, sorted(at.VETO_8K_ITEMS)) or []
        except Exception as exc:
            swallowed("agents.auto_trader.veto_filing_record", exc, logger)
            return []
        return [{"ticker": r["ticker"], "items": list(r["items"] or [])} for r in rows]

    async def _risk_weights(self, names: List[str]) -> Optional[Dict[str, float]]:
        """Smaller weights for names with a recent alert from a family graded to
        precede bigger-than-usual moves, on both bars (producer_grades.
        strong_move_families). None -- equal weight -- when the scale is 1,
        there are no grades, or the lookup fails: a missing risk input must not
        stop the book trading."""
        scale = alert_risk_scale()
        if scale >= 1.0 or self.raw is None or not names:
            return None
        try:
            from shared.utils import producer_grades as pg
            from shared.utils.signal_store import PRODUCER_GRADES_KEY
            blob = await self.raw.get(PRODUCER_GRADES_KEY)
            # Only the families with a strong graded lift (producer_grades.
            # strong_move_families): every flagging family put 91 of 179 names at half weight.
            families = pg.strong_move_families(json.loads(blob) if blob else None)
            if not families:
                return None
            rows = await self.db.query(_RECENT_ALERTS_SQL, [str(n).upper() for n in names]) or []
            flagged = {str(r["ticker"]).upper() for r in rows if pg.rule_family(pg.graded_name(r.get("rule_id"), r["rule_name"])) in families}
        except Exception as exc:
            swallowed("agents.auto_trader.risk_weights", exc, logger)
            return None
        if flagged:
            logger.info("B1 alert risk: %s of %s names at %.2f weight (%s)", len(flagged), len(names), scale,
                        ", ".join(sorted(flagged)[:10]))
        return at.alert_risk_weights(names, flagged, scale)

    async def _book(self, today: date) -> Optional[Dict[str, Any]]:
        """The book to hold: the stored one until REBALANCE_SESSIONS have passed,
        then a new one from the model's latest monthly scores."""
        self._pending_book = None
        stored = _json(await self.raw.get(BOOK_KEY), None) if self.raw is not None else None
        since = None
        if stored and stored.get("rebalanced_on"):
            row = await self.db.query_one(_SESSIONS_SINCE_SQL, date.fromisoformat(stored["rebalanced_on"]), today)
            since = int((row or {}).get("n") or 0)
        if stored and not at.rebalance_due(since):
            return stored
        # A rebuild is written only from fresh scores on a day that can trade. Stored before these guards (review F2), a rebuild from stale
        # scores froze B1 on stale picks for a month, because the next day's rebalance_due read the new date. The stored book stays; the
        # guards in run_once report why nothing trades today.
        if await self._halted() or await self._engine_stale() or at.scores_too_old(await self._scores_sessions_behind()):
            return stored
        from shared.utils import short_data as sd
        from shared.utils.asset_universe import load_asset_meta
        from shared.utils.signal_store import FACTOR_REPORT_KEY, factor_scores_key

        report = _json(await self.raw.get(FACTOR_REPORT_KEY), {}) if self.raw is not None else {}
        report = report or {}
        support = ((report.get("horizons") or {}).get(mp.HORIZON) or {}).get("support")
        if not support:
            dropped("agents.auto_trader.monthly_unsupported", "monthly horizon has no support in factor report; book kept", logger)
            return stored
        scores = _json(await self.raw.get(factor_scores_key(mp.HORIZON)), {}) if self.raw is not None else {}
        copy_as_of: Optional[str] = None
        if not scores and self.raw is not None:
            scores, copy_as_of = await self._backup_scores()
        pct = {str(t).upper(): float(v["percentile"]) for t, v in (scores or {}).items()
               if isinstance(v, dict) and v.get("percentile") is not None}
        if not pct:
            return stored
        if len(pct) < at.MIN_SCORES_TO_REBUILD:
            dropped("agents.auto_trader.thin_scores", "too few model scores to rebuild the book; book kept", logger,
                    detail=f"{len(pct)} of at least {at.MIN_SCORES_TO_REBUILD}")
            return stored
        meta = await load_asset_meta(self.raw)
        if not meta:
            dropped("agents.auto_trader.no_asset_meta", "asset metadata missing; book kept", logger)
            return stored
        fee_rows = await self.db.query(_FEES_WITH_DAY_SQL) or []
        if not fee_rows:
            dropped("agents.auto_trader.borrow_rates_stale", "no borrow rates available; book kept", logger)
            return stored
        fee_days = []
        for r in fee_rows:
            raw_day = r.get("day")
            if isinstance(raw_day, datetime):
                fee_days.append(raw_day.date())
            elif isinstance(raw_day, date):
                fee_days.append(raw_day)
            elif raw_day is not None:
                try:
                    fee_days.append(date.fromisoformat(str(raw_day)[:10]))
                except ValueError:
                    continue
        if not fee_days or (today - max(fee_days)).days > 7:
            dropped("agents.auto_trader.borrow_rates_stale", "borrow rates older than 7 days; book kept", logger,
                    detail=str(max(fee_days)) if fee_days else "no valid day")
            return stored
        borrowable = {t for t, m in meta.items() if len(m) > 2 and m[1] and m[2]}
        borrowable -= {str(r["ticker"]).upper() for r in fee_rows
                       if r.get("fee_rate") is not None and float(r["fee_rate"]) > sd.HARD_TO_BORROW_FEE}
        long, short = at.b1_book(pct, borrowable)
        as_of = copy_as_of or str(report.get("as_of") or "")[:10] or None
        book = {"rebalanced_on": today.isoformat(), "long": long, "short": short, "scores_as_of": as_of}
        # Not saved here: run_once still has checks to pass (account, positions, safety record, kill switch). Saved before them, a
        # rebuild on a day that then refused to trade counted as done, and the book waited a month (owner's approval, 29 Nov 2026).
        self._pending_book = dict(book)
        logger.info("Auto-trader: new B1 book chosen, %s long and %s short; saved once the checks pass", len(long), len(short))
        return book

    async def _kept_book(self) -> Optional[Dict[str, Any]]:
        """The book that later steps add to: this run's unsaved rebuild when there is one, else the saved book."""
        if self._pending_book is not None:
            return self._pending_book
        return _json(await self.raw.get(BOOK_KEY), None)

    async def _keep_book(self, book: Dict[str, Any]) -> None:
        if self._pending_book is not None:
            self._pending_book = book
            return
        await self.raw.set(BOOK_KEY, json.dumps(book))

    async def _commit_book(self) -> None:
        """Saves this run's rebuild. Called once nothing is left that can refuse the day."""
        if self._pending_book is None:
            return
        if self.raw is not None:
            await self.raw.set(BOOK_KEY, json.dumps(self._pending_book))
            logger.info("Auto-trader: new B1 book saved, %s long and %s short",
                        len(self._pending_book.get("long") or []), len(self._pending_book.get("short") or []))
        self._pending_book = None

    async def _send(self, today: date, plan: at.Plan, ref: Optional[float] = None, part: str = "") -> bool:
        side = OrderSide.BUY if plan.side == "buy" else OrderSide.SELL
        # Stable per day and purpose: a re-run after a crash cannot send it twice,
        # and an order whose response was lost can be found again.
        base = at.client_order_id(self.portfolio, today, plan.symbol, plan.side, plan.reason) + part
        # The limit's distance: tighter than AUTO_TRADE_LIMIT_OFFSET when the quoted spread is narrow, never wider.
        widest = _setting("AUTO_TRADE_LIMIT_OFFSET", 0.005)
        adapt = (os.getenv("AUTO_TRADE_ADAPTIVE_OFFSET") or "1").strip() != "0"
        offset = min(widest, ex.adaptive_offset(self._spreads.get(plan.symbol))) if adapt else widest
        for suffix in RESEND_SUFFIXES:
            cid = base + suffix
            outcome = await self._submit(today, plan, side, cid, ref, offset)
            if outcome is not None:
                try:
                    limited = bool(ref and ref > 0 and plan.reason != "flip-close")
                    await self.db.execute(_ORDER_NOTE_SQL, cid, self._exits.get((plan.symbol, plan.reason)),
                                          offset * 1e4 if limited else None)
                except Exception as exc:
                    swallowed("agents.auto_trader.order_note", exc, logger)
                return outcome
        dropped("agents.auto_trader.order_failed", "every client id for this order is held by a cancelled or rejected order", logger,
                detail=plan.symbol)
        if plan.reason == "flip-close":
            self._unfilled_closes.add(plan.symbol)
        return False

    async def _submit(self, today: date, plan: at.Plan, side: OrderSide, cid: str, ref: Optional[float],
                      offset: float = 0.005) -> Optional[bool]:
        """One send under one client id. None: the venue holds this id on a cancelled or wholly rejected order, so try the next id."""
        try:
            # A marketable limit no worse than AUTO_TRADE_LIMIT_OFFSET from the
            # live price, so a thin book cannot fill an order anywhere. A
            # flip's close stays a market order: the open waits on it, and an
            # exit that does not complete is the larger risk. With no live
            # reference the order goes at market, bounded by the liquidity cap,
            # rather than at a limit around a stale close.
            order = None
            limit = at.limit_price(plan.side, ref, offset) if ref and ref > 0 and plan.reason != "flip-close" else None
            vetoed = str(self._exits.get((plan.symbol, plan.reason)) or "").startswith("VETO")
            if self.algo_adapter is not None and limit is not None and not vetoed:      # routine orders only
                order = await self.algo_adapter(plan, side, cid, limit)
            if order is not None:
                pass
            elif limit is not None:
                order = await self.broker.submit_order(
                    plan.symbol, plan.qty, side, order_type=OrderType.LIMIT, limit_price=limit, client_order_id=cid)
            else:
                order = await self.broker.submit_order(plan.symbol, plan.qty, side, client_order_id=cid)
        except Exception as exc:
            # Only the venue's own refusal is a rejection. A timeout or dropped
            # connection says nothing about whether the order is live.
            status = at.order_failure_status(exc)
            if status == "duplicate":
                earlier = await self._find_order(cid)
                if earlier is not None and earlier.status == OrderStatus.CANCELLED:
                    return None
                # 3 Dec 2026: two closes the venue had rejected read as "already sent", and both positions stayed open.
                if earlier is not None and earlier.status == OrderStatus.REJECTED and not earlier.filled_qty:
                    dropped("agents.auto_trader.order_rejected_by_venue", "an order taken earlier today was rejected by the venue",
                            logger, detail=f"{plan.symbol} {cid}")
                    return None
                # Option D2a: never insert a duplicate row into auto_trade_orders (migration 0169 partial unique
                # indexes prevent double-counting), while upgrading any prior status='unknown' timeout row and
                # idempotently healing the record if an earlier run crashed between Alpaca HTTP 200 and DB insert.
                if earlier is not None and earlier.order_id:
                    try:
                        await self.db.execute(_UPGRADE_UNKNOWN_DUPLICATE_SQL, cid, earlier.order_id)
                        await self.db.execute(
                            _HEAL_DUPLICATE_SQL,
                            today, self.portfolio, plan.symbol, plan.side, plan.qty, plan.reason,
                            earlier.order_id, ref, cid,
                        )
                    except Exception as exc:
                        swallowed("agents.auto_trader.order_duplicate_heal", exc, logger)
                dropped("agents.auto_trader.order_duplicate_skipped",
                        "duplicate client_order_id already on record at venue; skipped duplicate DB insert",
                        logger, detail=f"{plan.symbol} {cid} order_id={earlier.order_id if earlier is not None else 'none'}")
                if plan.reason == "flip-close":
                    if earlier is None or not await self._await_fill(earlier.order_id):
                        self._unfilled_closes.add(plan.symbol)
                return True         # already sent earlier today, and already on record
            order = None
            if status == "unknown":
                order = await self._find_order(cid)
            if order is None:
                dropped("agents.auto_trader.order_failed", "an order was not confirmed", logger,
                        detail=f"{plan.symbol} {status}")
                await self.db.execute(_LOG_SQL, today, self.portfolio, plan.symbol, plan.side, plan.qty, plan.reason,
                                      None, status, str(exc)[:500], ref, cid)
                return False
        await self.db.execute(_LOG_SQL, today, self.portfolio, plan.symbol, plan.side, plan.qty, plan.reason,
                              order.order_id, "submitted", None, ref, cid)
        req_id = getattr(order, "request_id", None)
        if req_id:
            try:
                await self.db.execute(_REQUEST_ID_SQL, cid, str(req_id))
            except Exception as exc:
                swallowed("agents.auto_trader.request_id_note", exc, logger)
        if plan.reason == "flip-close" and not await self._await_fill(order.order_id):
            self._unfilled_closes.add(plan.symbol)
        return True

    async def _find_order(self, cid: str) -> Any:
        """The venue's order for a client id, or None if absent or unreadable."""
        try:
            return await self.broker.get_order_by_client_id(cid)
        except Exception as exc:
            swallowed("agents.auto_trader.find_order", exc, logger, detail=cid)
            return None

    async def _resolve_unknown(self, last_day: date) -> None:
        """Orders whose response was lost: on record if the venue has them; parked
        after FILL_MAX_CHECKS, once the session is over and none can still arrive."""
        for r in await self.db.query(_UNKNOWN_ORDERS_SQL, last_day, FILLS_PER_PASS) or []:
            try:
                order = await self.broker.get_order_by_client_id(str(r["client_order_id"]))
            except Exception as exc:
                swallowed("agents.auto_trader.unknown_order_read", exc, logger)
                continue
            if order is not None:
                await self.db.execute(_RESOLVE_UNKNOWN_SQL, r["id"], order.order_id)
            else:
                await self.db.execute(_FILL_MISS_SQL, r["id"], at.FILL_MAX_CHECKS)
            await asyncio.sleep(FILL_GAP_SEC)

    async def _await_fill(self, order_id: str) -> bool:
        """True only once the venue says the order filled completely. A side change opens only then (owner, 27 Nov 2026): a close that is
        cancelled, rejected, partly filled, unreadable or still working after FLIP_WAIT_SEC leaves its open unsent; the next run plans
        from what is then held."""
        for _ in range(FLIP_WAIT_SEC):
            try:
                got = await self.broker.get_order_status(order_id)
            except Exception as exc:
                swallowed("agents.auto_trader.await_fill_read", exc, logger)
                return False
            if got is None or got.status in (OrderStatus.CANCELLED, OrderStatus.REJECTED):
                return False
            if got.status == OrderStatus.FILLED:
                return True
            await asyncio.sleep(1)
        return False


__all__ = ["AutoTrader", "BOOK_KEY", "DEFAULT_LEG", "DONE_KEY", "HALT_KEY", "PORTFOLIO", "capital_cap", "enabled",
           "leg_fraction", "side_fractions"]
