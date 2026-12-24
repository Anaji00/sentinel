"""
services/collector-tradfi/alpaca_surface.py

One end-of-day option summary per stock from Alpaca's free INDICATIVE feed, into option_surface_indicative (owner, 27 Nov 2026:
"go ahead and add to database"). The stored Cboe history stops at 19 Nov; this is a different source and lives in its own table, so
nothing that reads option_chain_daily sees it. Nothing reads this table yet: no score, shadow term, alert, order or size.

  trigger   once per completed session, from 16:30 New York (or at start-up when that session is not stored)
  names     the stored B1 book plus SPY, QQQ and IWM (about 190)
  cap       expiries to 45 days; one request every REQUEST_GAP_SEC, shared fair-use with the rest of this collector
  admission OPTION_SURFACE_INDICATIVE=0 turns it off; 429 backs off; REFUSAL_STREAK 403s end the pass
  consumer  none yet (history for a later registered test)

Estimates, not quotes: see shared/utils/option_surface_alpaca.py. Volumes and open interest cover the 45-day window only, so they are
not comparable with the Cboe rows' whole-chain totals.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional
from zoneinfo import ZoneInfo

import aiohttp

from shared.db import get_redis, get_timescale
from shared.utils import api_pace
from shared.utils import option_chain as oc
from shared.utils import option_iv as oiv
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.market_session import _is_market_holiday
from shared.utils.option_surface_alpaca import build_chain
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY

logger = logging.getLogger("collector.tradfi.alpaca_surface")

TRADING_URL = "https://paper-api.alpaca.markets/v2"
DATA_URL = "https://data.alpaca.markets"
INDEXES = ("SPY", "QQQ", "IWM")
MAX_DAYS = 45
REQUEST_GAP_SEC = float(os.getenv("OPTION_SURFACE_GAP_SEC", "0.7"))
REFUSAL_STREAK = 20
MAX_PAGES = 40
CHECK_EVERY_SEC = 1800
FIRST_DELAY_SEC = 8 * 60                 # after the collector's start-up backfills have had their turn
RUN_AFTER = time(16, 30)
MIN_WRITTEN_SHARE = 0.5
MAX_ATTEMPTS = 3
DONE_KEY = "sentinel:option_surface:day"
_NY = ZoneInfo("America/New_York")

COLUMNS = ("call_volume", "put_volume", "call_oi", "put_oi", "pcr_volume", "pcr_oi", "iv30", "atm_iv", "skew_25d", "expiry_days",
           "contracts", "spot", "net_gex", "gamma_flip", "risk_reversal_25d", "butterfly_25d", "net_charm", "vrp",
           "otm_call_iv", "otm_call_contracts", "oi_delta", "oi_gamma", "iv_term_30_60", "net_vanna")
COVERAGE = ("with_open_interest", "with_usable_quote", "with_iv")
_ALL = ("ticker", "day") + COLUMNS + COVERAGE
UPSERT_SQL = (f"INSERT INTO option_surface_indicative ({', '.join(_ALL)}, fetched_at) VALUES "
              f"({', '.join(f'${i + 1}' for i in range(len(_ALL)))}, NOW()) ON CONFLICT (ticker, day) DO UPDATE SET "
              + ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS + COVERAGE) + ", fetched_at = NOW()")
STORED_SQL = "SELECT ticker FROM option_surface_indicative WHERE day = $1::date"
CLOSES_SQL = "SELECT day, close FROM daily_bars WHERE ticker = $1 AND day <= $2::date ORDER BY day DESC LIMIT 21"


class Refused(Exception):
    """REFUSAL_STREAK 403s in a row: the vendor is refusing us, not one name."""


def enabled() -> bool:
    return os.environ.get("OPTION_SURFACE_INDICATIVE", "1") != "0"


def completed_session(now: datetime) -> date:
    """The newest session whose close, plus half an hour, has passed (New York)."""
    local = now.astimezone(_NY)
    day = local.date() if local.time() >= RUN_AFTER else local.date() - timedelta(days=1)
    while day.weekday() >= 5 or _is_market_holiday(day):
        day -= timedelta(days=1)
    return day


async def names_to_store(raw: Any) -> List[str]:
    """The stored B1 book plus the indexes. An unreadable book is counted and leaves the indexes only."""
    book: List[str] = []
    try:
        value = await raw.get(AUTO_TRADE_BOOK_KEY)
        stored = json.loads(value) if value else {}
        book = [str(n).upper() for leg in ("long", "short") for n in stored.get(leg, [])]
    except Exception as exc:
        swallowed("collector.tradfi.alpaca_surface.book", exc, logger)
    if not book:
        dropped("collector.tradfi.alpaca_surface.no_book", "no stored book: only the indexes are summarised", logger)
    return list(dict.fromkeys(list(INDEXES) + sorted(book)))


class Client:
    """Paced GETs with the refusal streak. `session` is anything with aiohttp's get()."""

    def __init__(self, session: Any, gap: float = REQUEST_GAP_SEC) -> None:
        self.session, self.gap, self.refused = session, gap, 0

    async def get(self, url: str, params: Mapping[str, str]) -> Optional[Dict[str, Any]]:
        for _ in range(3):
            await asyncio.sleep(self.gap)
            await api_pace.slot(api_pace.ALPACA_OPTIONS if "/options/" in url else api_pace.ALPACA_STOCKS)
            async with self.session.get(url, params=dict(params), timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status == 429:
                    _collector_metrics("collector-tradfi").upstream_error("alpaca_surface_429")
                    await asyncio.sleep(30)
                    continue
                self.refused = self.refused + 1 if resp.status == 403 else 0
                if self.refused >= REFUSAL_STREAK:
                    raise Refused(f"{REFUSAL_STREAK} refusals in a row")
                if resp.status != 200:
                    dropped("collector.tradfi.alpaca_surface.http", f"request answered {resp.status}", logger, variant=str(resp.status))
                    return None
                return await resp.json()
        dropped("collector.tradfi.alpaca_surface.http", "rate limited three times", logger, variant="429")
        return None

    async def pages(self, url: str, params: Mapping[str, str], key: str) -> Optional[list]:
        """Every page's `key`, or None if any page failed: a partial chain would give a wrong total, so it is not used."""
        out, token = [], None
        for _ in range(MAX_PAGES):
            body = await self.get(url, dict(params, **({"page_token": token} if token else {})))
            if body is None:
                return None
            out.append(body.get(key))
            token = body.get("next_page_token")
            if not token:
                return out
        dropped("collector.tradfi.alpaca_surface.pages", "a chain had more pages than the limit", logger)
        return None


async def one_name(client: Client, db: Any, ticker: str, day: date, now: datetime) -> Optional[tuple]:
    """The row for one name, or None (counted) when it cannot be built."""
    until = (day + timedelta(days=MAX_DAYS)).isoformat()
    contract_pages = await client.pages(f"{TRADING_URL}/options/contracts",
                                        {"underlying_symbols": ticker, "expiration_date_gte": (day + timedelta(days=1)).isoformat(),
                                         "expiration_date_lte": until, "limit": "1000"}, "option_contracts")
    if contract_pages is None:
        return None
    contracts = [c for page in contract_pages for c in (page or [])]
    if not contracts:
        dropped("collector.tradfi.alpaca_surface.no_options", "no listed contracts inside the window", logger, detail=ticker)
        _collector_metrics("collector-tradfi").rejected("alpaca_surface_no_options")
        return None
    snapshot_pages = await client.pages(f"{DATA_URL}/v1beta1/options/snapshots/{ticker}",
                                        {"feed": "indicative", "expiration_date_lte": until, "limit": "1000"}, "snapshots")
    if snapshot_pages is None:
        return None
    snapshots: Dict[str, Any] = {}
    for page in snapshot_pages:
        snapshots.update(page or {})
    bars = list(reversed(await db.query(CLOSES_SQL, ticker, day) or []))
    # The session's own close matches closing option quotes; without that bar the name waits rather than use another day's price.
    if not bars or str(bars[-1]["day"])[:10] != day.isoformat():
        dropped("collector.tradfi.alpaca_surface.no_close", "no stored close for the session", logger, detail=ticker)
        _collector_metrics("collector-tradfi").rejected("alpaca_surface_no_close")
        return None
    chain, counts = build_chain(contracts, snapshots, float(bars[-1]["close"]), day, now=now)
    summary = oc.summarize(chain, day, rv20=oiv.realized_vol([b["close"] for b in bars])) if chain else None
    if not summary:
        dropped("collector.tradfi.alpaca_surface.empty", "no usable chain", logger, detail=ticker)
        _collector_metrics("collector-tradfi").rejected("alpaca_surface_empty_chain")
        return None
    return (ticker, day) + tuple(summary.get(c) for c in COLUMNS) + tuple(counts[c] for c in COVERAGE)


async def run_once(client: Client, db: Any, raw: Any, day: date, now: Optional[datetime] = None) -> Dict[str, int]:
    """Summarises every wanted name not yet stored for `day`. One name's failure never ends the pass; a refusal does."""
    wanted = await names_to_store(raw)
    stored = {r["ticker"] for r in await db.query(STORED_SQL, day) or []}
    written = failed = 0
    for ticker in wanted:
        if ticker in stored:
            continue
        try:
            row = await one_name(client, db, ticker, day, now or datetime.now(timezone.utc))
            if row is None:
                failed += 1
                continue
            await db.execute(UPSERT_SQL, *row)
            written += 1
            _collector_metrics("collector-tradfi").ingested()
        except Refused:
            raise
        except Exception as exc:
            failed += 1
            swallowed("collector.tradfi.alpaca_surface.name", exc, logger, detail=ticker)
    return {"wanted": len(wanted), "stored_before": len(stored), "written": written, "failed": failed}


async def run_forever() -> None:
    if not enabled():
        logger.info("Alpaca option surface is switched off (OPTION_SURFACE_INDICATIVE=0).")
        return
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("APCA_API_SECRET_KEY")
    if not key or not secret:
        logger.warning("Alpaca credentials missing. The option surface job is disabled.")
        return
    await asyncio.sleep(FIRST_DELAY_SEC)
    attempts: Dict[str, int] = {}
    while True:
        try:
            day = completed_session(datetime.now(timezone.utc))
            raw = (await get_redis()).raw
            done = await raw.get(DONE_KEY)
            done = done.decode() if isinstance(done, bytes) else done
            if done != day.isoformat():
                attempts[day.isoformat()] = attempts.get(day.isoformat(), 0) + 1
                headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret, "Accept": "application/json"}
                async with aiohttp.ClientSession(headers=headers) as session:
                    try:
                        out = await run_once(Client(session), await get_timescale(), raw, day)
                    except Refused as exc:
                        swallowed("collector.tradfi.alpaca_surface.refused", exc, logger)
                        await raw.set(DONE_KEY, day.isoformat(), ex=14 * 86400)      # asking again only sends more refusals
                    else:
                        have = out["stored_before"] + out["written"]
                        logger.info("Alpaca option surface for %s: %s", day, out)
                        # Done when most names are stored, or after the attempt limit (logged, and the next session starts fresh).
                        if have >= MIN_WRITTEN_SHARE * out["wanted"] or attempts[day.isoformat()] >= MAX_ATTEMPTS:
                            await raw.set(DONE_KEY, day.isoformat(), ex=14 * 86400)
        except Exception as exc:
            swallowed("collector.tradfi.alpaca_surface.pass", exc, logger)
        await asyncio.sleep(CHECK_EVERY_SEC)
