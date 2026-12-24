"""
services/collector-radar/cap_fallback.py

Dollar caps for names the six-hourly best-cap table lacks (shared/utils/market_cap.py, FALLBACK_CAPS_KEY).

On 16 and 17 Dec 2026 SK hynix's ADR moved 9% on $2.2B and raised nothing: the vendor's figure was in won, stored only as
"not in USD", and shares times price had no share count for it. This keeps the vendor's local figure, converts it with the
European Central Bank's daily reference rates (free, no key; Source: ECB), and writes a fallback table the day-move watches
read after the best-cap table. Names the day-move watch found past every bar but the cap's are looked up first.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Dict, List, Set

import aiohttp

from shared.utils import fx_rates
from shared.utils.day_moves import NEEDS_CAP_KEY
from shared.utils.market_cap import (
    FALLBACK_CAPS_KEY, FALLBACK_CAPS_TTL_SEC, MARKET_CAP_PREFIX, NOT_IN_USD, fallback_cap, local_cap_key,
)
from shared.utils.collector_metrics import for_service as _collector_metrics, parser_skip
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.radar.cap_fallback")

FX_REFRESH_SEC = 6 * 3600
SWEEP_SEC = 3600
# Never run yet. Not 0: the clock counts from the host's boot, so 0 skipped the exchange rates for six hours after one.
_state: Dict[str, float] = {"fx_at": float("-inf"), "sweep_at": float("-inf")}


def _text(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


async def refresh_fx(session: aiohttp.ClientSession, raw: Any) -> None:
    """Fetch the ECB's rates every six hours into FX_KEY; on failure the stored copy (five days' TTL) stays in use."""
    if time.monotonic() - _state["fx_at"] < FX_REFRESH_SEC:
        return
    _state["fx_at"] = time.monotonic()
    try:
        async with session.get(fx_rates.ECB_DAILY_URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status}")
            text = await resp.text()
    except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError) as exc:
        swallowed("collector_radar.ecb_rates_fetch", exc, logger)
        return
    rates = fx_rates.parse_ecb_daily(text)
    if not rates:
        dropped("collector_radar.ecb_rates_unreadable", "the ECB file had no USD rate", logger)
        _collector_metrics("collector-radar").rejected("ecb_rates_unreadable")
        return
    mapping: Dict[str, str] = {k: repr(v) for k, v in rates.items()}
    mapping[fx_rates.DATE_FIELD] = fx_rates.rates_date(text) or ""
    await raw.delete(fx_rates.FX_KEY)
    await raw.hset(fx_rates.FX_KEY, mapping=mapping)
    await raw.expire(fx_rates.FX_KEY, fx_rates.FX_TTL_SEC)


async def stored_rates(raw: Any) -> Dict[str, float]:
    """{currency: units per euro} from Redis; empty when absent."""
    out: Dict[str, float] = {}
    for k, v in (await raw.hgetall(fx_rates.FX_KEY) or {}).items():
        key = _text(k)
        if key == fx_rates.DATE_FIELD:
            continue
        try:
            out[key] = float(_text(v))
        except ValueError:
            parser_skip("collector-radar", "ecb_rate_unreadable")
            continue
    return out


async def needs_cap(raw: Any) -> List[str]:
    """Companies the day-move watch found past every bar but the cap's, queued for a lookup first."""
    return sorted(_text(m) for m in (await raw.smembers(NEEDS_CAP_KEY) or set()))


def sweep_due() -> bool:
    """True once an hour: the whole-cache passes below run then, not every minute."""
    if time.monotonic() - _state["sweep_at"] < SWEEP_SEC:
        return False
    _state["sweep_at"] = time.monotonic()
    return True


async def lacking_local(raw: Any, tickers: List[str]) -> Set[str]:
    """Of `tickers`, those stored as "not in USD" with no local figure kept."""
    if not tickers:
        return set()
    values = await raw.mget([f"{MARKET_CAP_PREFIX}{t}" for t in tickers])
    marked = [t for t, v in zip(tickers, values) if v is not None and _text(v) == NOT_IN_USD]
    if not marked:
        return set()
    locals_ = await raw.mget([local_cap_key(t) for t in marked])
    return {t for t, loc in zip(marked, locals_) if loc is None}


async def non_usd_without_local(raw: Any) -> List[str]:
    """Names stored as "not in USD" before the local figure was kept: they are asked again so it can be converted."""
    found: List[str] = []
    cursor = 0
    while True:
        cursor, keys = await raw.scan(cursor, match=f"{MARKET_CAP_PREFIX}*", count=2000)
        if keys:
            values = await raw.mget(keys)
            tickers = [_text(k)[len(MARKET_CAP_PREFIX):] for k, v in zip(keys, values) if v is not None and _text(v) == NOT_IN_USD]
            if tickers:
                locals_ = await raw.mget([local_cap_key(t) for t in tickers])
                found.extend(t for t, loc in zip(tickers, locals_) if loc is None)
        if cursor == 0:
            break
    return sorted(found)


async def update_fallback(raw: Any, tickers: Set[str]) -> int:
    """Write dollar caps for `tickers` into the fallback table from the per-ticker cache; returns how many were written."""
    if not tickers:
        return 0
    ordered = sorted(tickers)
    per_ticker = await raw.mget([f"{MARKET_CAP_PREFIX}{t}" for t in ordered])
    local = await raw.mget([local_cap_key(t) for t in ordered])
    rates = await stored_rates(raw)
    mapping: Dict[str, str] = {}
    for t, p, loc in zip(ordered, per_ticker, local):
        cap = fallback_cap(p, loc, rates)
        if cap is not None:
            mapping[t] = repr(cap)
        elif loc is not None:
            dropped("collector_radar.cap_not_convertible", "local figure in a currency the ECB does not publish", logger, detail=t)
            _collector_metrics("collector-radar").rejected("cap_not_convertible")
    if mapping:
        await raw.hset(FALLBACK_CAPS_KEY, mapping=mapping)
        await raw.expire(FALLBACK_CAPS_KEY, FALLBACK_CAPS_TTL_SEC)
    return len(mapping)


async def local_cap_tickers(raw: Any) -> Set[str]:
    """Every symbol with a stored local figure; small (about 200)."""
    out: Set[str] = set()
    cursor = 0
    prefix = local_cap_key("")
    while True:
        cursor, keys = await raw.scan(cursor, match=f"{prefix}*", count=2000)
        out.update(_text(k)[len(prefix):] for k in keys)
        if cursor == 0:
            break
    return out


__all__ = ["lacking_local", "needs_cap", "sweep_due", "non_usd_without_local", "refresh_fx", "stored_rates", "update_fallback", "local_cap_tickers"]
