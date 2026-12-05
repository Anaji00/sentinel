"""
services/collector-tradfi/cboe_chains.py

Each weekday evening, every listed contract for the option universe from
Cboe's free delayed quotes (about fifteen minutes late; taken well after the
close, so the day is complete), summarised per stock into option_chain_daily
(shared/utils/option_chain.py). One request a name at about one a second:
the 600 names of the IV history plus the live focus take ten to fifteen
minutes. Cboe asks for nothing but a polite pace; there is no key.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime
from typing import Any, List, Optional, Tuple
from zoneinfo import ZoneInfo

import aiohttp

from shared.db import get_redis, get_timescale
from shared.utils import live_focus as lf
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils import option_chain as oc
from shared.utils import option_iv as oiv
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.source_refusal import clear_refusal, record_refusal

from option_history import DONE_KEY as UNIVERSE_KEY   # option_history's 600 names

logger = logging.getLogger("collector.tradfi.cboe_chains")

CHAIN_URL = os.getenv("CBOE_CHAIN_URL", "https://cdn.cboe.com/api/global/delayed_quotes/options/{symbol}.json")
NY = ZoneInfo("America/New_York")
RUN_AFTER_NY_HOUR = 17           # an hour after the close: the delayed day is complete
REQUEST_GAP_SEC = 1.0
DONE_KEY = "sentinel:cboe_chains:day"
GEX_KEY = "sentinel:gex:history:{ticker}"          # hash: day -> {net_gex, gamma_flip, spot}
GEX_HISTORY = ("SPY", "QQQ", "IWM")
UPSERT_SQL = """
    INSERT INTO option_chain_daily (ticker, day, call_volume, put_volume, call_oi, put_oi, pcr_volume, pcr_oi,
        iv30, atm_iv, skew_25d, expiry_days, contracts, spot, net_gex, gamma_flip, risk_reversal_25d, butterfly_25d, net_charm, vrp,
        otm_call_iv, otm_call_contracts, oi_delta, oi_gamma, iv_term_30_60, net_vanna, source, fetched_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
        'cboe_delayed', NOW())
    ON CONFLICT (ticker, day) DO UPDATE SET call_volume = EXCLUDED.call_volume, put_volume = EXCLUDED.put_volume,
        call_oi = EXCLUDED.call_oi, put_oi = EXCLUDED.put_oi, pcr_volume = EXCLUDED.pcr_volume,
        pcr_oi = EXCLUDED.pcr_oi, iv30 = EXCLUDED.iv30, atm_iv = EXCLUDED.atm_iv, skew_25d = EXCLUDED.skew_25d,
        expiry_days = EXCLUDED.expiry_days, contracts = EXCLUDED.contracts, spot = EXCLUDED.spot,
        net_gex = EXCLUDED.net_gex, gamma_flip = EXCLUDED.gamma_flip, risk_reversal_25d = EXCLUDED.risk_reversal_25d,
        butterfly_25d = EXCLUDED.butterfly_25d, net_charm = EXCLUDED.net_charm, vrp = EXCLUDED.vrp,
        otm_call_iv = EXCLUDED.otm_call_iv, otm_call_contracts = EXCLUDED.otm_call_contracts, oi_delta = EXCLUDED.oi_delta,
        oi_gamma = EXCLUDED.oi_gamma, iv_term_30_60 = EXCLUDED.iv_term_30_60, net_vanna = EXCLUDED.net_vanna,
        fetched_at = NOW()
"""


def row(ticker: str, s: dict) -> tuple:
    return (ticker, s["day"], s["call_volume"], s["put_volume"], s["call_oi"], s["put_oi"], s["pcr_volume"],
            s["pcr_oi"], s["iv30"], s["atm_iv"], s["skew_25d"], s["expiry_days"], s["contracts"], s["spot"],
            s.get("net_gex"), s.get("gamma_flip"), s.get("risk_reversal_25d"), s.get("butterfly_25d"), s.get("net_charm"),
            s.get("vrp"), s.get("otm_call_iv"), s.get("otm_call_contracts"), s.get("oi_delta"), s.get("oi_gamma"),
            s.get("iv_term_30_60"), s.get("net_vanna"))


async def _names(raw: Any) -> List[str]:
    universe = {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                for m in (await raw.smembers(UNIVERSE_KEY) or [])}
    focus = [(m.decode() if isinstance(m, bytes) else str(m)).upper()
             for m in (await raw.zrevrange(lf.LIVE_FOCUS_KEY, 0, 199) or [])]
    return list(dict.fromkeys(focus + sorted(universe)))


CLOSES_SQL = "SELECT close FROM daily_bars WHERE ticker = $1 AND day <= $2::date ORDER BY day DESC LIMIT 21"


async def rv20(db: Any, ticker: str, day) -> Optional[float]:
    """20-day annualised realised volatility as a fraction from the stored daily closes, or None when too few."""
    rows = await db.query(CLOSES_SQL, ticker, day) or []
    return oiv.realized_vol([r["close"] for r in reversed(rows)])


MIN_WRITTEN_SHARE = 0.5      # a pass that wrote fewer than this share of the names is not a finished day
MAX_ATTEMPTS = 3             # passes tried for one day before it is closed as it stands


REFUSAL_STREAK = 20          # this many 403s in a row is the source refusing us, not a name it does not list


class SourceRefused(Exception):
    """The source answered 403 to REFUSAL_STREAK requests running: stop asking for the day."""

    def __init__(self, written: int, total: int):
        super().__init__(f"{REFUSAL_STREAK} refusals in a row; {written} of {total} names written")
        self.written, self.total = written, total


def day_is_done(written: int, total: int, attempt: int) -> bool:
    """Whether a day's pass may be marked done: at least half the names written, or the attempt cap reached.
    The cap closes a day the source keeps refusing; it is logged by the caller, not hidden."""
    return (total > 0 and written >= MIN_WRITTEN_SHARE * total) or attempt >= MAX_ATTEMPTS


async def run_once(session: aiohttp.ClientSession, raw: Any, day) -> Tuple[int, int]:
    """One pass over the names. Returns (rows written, names tried). Every refused or failed request is counted."""
    db = await get_timescale()
    written = 0
    names = await _names(raw)
    refused = 0
    for t in names:
        try:
            async with session.get(CHAIN_URL.format(symbol=t), timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status == 429:
                    dropped("collector.tradfi.cboe_chains.http", "chain request refused (429); backing off", logger,
                            detail=t, variant="429")
                    _collector_metrics("collector-tradfi").upstream_error("cboe_http_429")
                    await asyncio.sleep(60)
                    continue
                refused = refused + 1 if resp.status == 403 else 0
                if resp.status != 200:
                    dropped("collector.tradfi.cboe_chains.http", f"chain request answered {resp.status}", logger,
                            detail=t, variant=str(resp.status))
                    _collector_metrics("collector-tradfi").upstream_error(f"cboe_http_{resp.status}")
                    if refused >= REFUSAL_STREAK:
                        raise SourceRefused(written, len(names))
                    await asyncio.sleep(REQUEST_GAP_SEC)
                    continue
                body = await resp.json(content_type=None)
            try:
                vol20 = await rv20(db, t, day)
            except Exception as e:
                swallowed("collector.tradfi.cboe_chains.rv20", e, logger, detail=t)
                vol20 = None
            s = oc.summarize(body, day, rv20=vol20)
            if not s:
                _collector_metrics("collector-tradfi").rejected("cboe_empty_chain")
            if s:
                await db.execute(UPSERT_SQL, *row(t, s))
                written += 1
                if t in GEX_HISTORY and s.get("net_gex") is not None:
                    # A history to test against: the daily table keeps totals only, so net gamma and the flip are
                    # kept here until a test says they belong in a column (shared/utils/gex.py).
                    key = GEX_KEY.format(ticker=t)
                    await raw.hset(key, str(day), json.dumps({"net_gex": s["net_gex"], "gamma_flip": s["gamma_flip"], "spot": s["spot"]}))
                    await raw.expire(key, 450 * 86400)
        except SourceRefused:
            raise
        except Exception as e:
            swallowed("collector.tradfi.cboe_chains.fetch", e, logger, detail=t)
        await asyncio.sleep(REQUEST_GAP_SEC)
    return written, len(names)


async def run_forever() -> None:
    raw = getattr(await get_redis(), "raw", None)
    if raw is None:
        logger.warning("Cboe chains off: no Redis")
        return
    if os.getenv("CBOE_CHAINS", "0").strip() != "1":
        # Retired 4 Dec 2026 (source_refusal.RETIRED_JOBS): the source refuses us. Stored rows are kept; CBOE_CHAINS=1 asks again.
        await clear_refusal(raw, "cboe_chains")
        logger.info("Cboe chains: retired, not requested (CBOE_CHAINS=1 turns it on).")
        return
    attempts: dict = {}
    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0 (sentinel research)"}) as session:
        while True:
            try:
                now = datetime.now(NY)
                day = now.date()
                last = await raw.get(DONE_KEY)
                last_s = last.decode() if isinstance(last, bytes) else last
                if now.weekday() < 5 and now.hour >= RUN_AFTER_NY_HOUR and last_s != day.isoformat():
                    try:
                        n, total = await run_once(session, raw, day)
                    except SourceRefused as refusal:
                        # A refusal is not a transient failure: retrying it only sends more refused requests. The day is
                        # closed; the next weekday's pass asks again (and stops after the same few if still refused).
                        await raw.set(DONE_KEY, day.isoformat(), ex=7 * 86400)
                        # Shown in source health (layer-audit R10): a log line alone left the refusal invisible.
                        await record_refusal(raw, "cboe_chains", day=day.isoformat(), status=403, written=refusal.written, total=refusal.total)
                        logger.warning("Cboe chains: the source is refusing requests (403); %s closed with %s of %s names. %s",
                                       day, refusal.written, refusal.total, refusal)
                        await asyncio.sleep(600)
                        continue
                    if n > 0:
                        await clear_refusal(raw, "cboe_chains")      # the source answered again
                    attempts[day] = attempts.get(day, 0) + 1
                    if day_is_done(n, total, attempts[day]):
                        await raw.set(DONE_KEY, day.isoformat(), ex=7 * 86400)
                        attempts = {d: a for d, a in attempts.items() if d == day}
                        if n < MIN_WRITTEN_SHARE * total:
                            logger.warning("Cboe chains: closed %s after %s attempts with only %s of %s names written.",
                                           day, attempts[day], n, total)
                    else:
                        logger.warning("Cboe chains: %s of %s names written for %s (attempt %s of %s); retrying.",
                                       n, total, day, attempts[day], MAX_ATTEMPTS)
                    logger.info("Cboe chains: %s stocks summarised for %s.", n, day)
            except Exception as e:
                swallowed("collector.tradfi.cboe_chains", e, logger)
            await asyncio.sleep(600)


__all__ = ["row", "run_forever", "run_once"]
