"""
shared/utils/asset_universe.py

What each listed symbol is: an operating company's stock, a fund, or something
else (warrants, units, rights, preferreds, notes), and whether it can be
shorted -- from Alpaca's asset list, cached in Redis for a day.

The cross-sectional model ranks stocks. Run across every liquid listed symbol
on 8 October it put leveraged and inverse ETFs (MUU, GDXD, QBTX) at both ends
of its rankings: a 2x fund's decay and leverage look like momentum and
volatility to a model built for companies. And its short side filled with
distressed microcaps that Alpaca marks unshortable. Both are screened here.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from typing import Any, Dict, Optional

import aiohttp

from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("shared.asset_universe")

ASSET_META_KEY = "sentinel:equities:asset_meta"
ASSET_META_TTL_SEC = 14 * 86400         # a listing changes slowly; a stopped platform must not lose it
ALPACA_ASSET_URLS = (
    "https://paper-api.alpaca.markets/v2/assets?status=active&asset_class=us_equity",
)

_FUND = re.compile(
    r"\b(ETFs?|ETNs?|Exchange[- ]Traded|Fund|Funds|Leveraged|Inverse|Index|[1-5]X|-[1-5]x)\b|\bShares Trust\b"
    r"|\bPhysical\b.*\b(Shares|Trust)\b|\bDaily\b.*\b(Bull|Bear)\b"
    # Fund families whose names carry none of the words above. Measured 8 Oct:
    # 103 ProShares funds (QLD, SDS, SSO, SDOW...) and Invesco's QQQ Trust were
    # classed as companies and entered the stock-only model.
    r"|\b(ProShares|iShares|SPDR|CurrencyShares)\b|\bQQQ Trust\b|\b(Gold|Silver) Trust\b"
    # Closed-end funds: municipal, term, floating-rate and senior-loan trusts.
    r"|\b(Municipal|Muni)\b|\bTerm Trust\b|\bBond Trust\b|\bFloating[- ]Rate Income\b"
    r"|\bSenior Income\b|\bInvestment Grade\b|\bDuration Income\b|\bDividend Trust\b",
    re.IGNORECASE,
)
# A company's own share class, stated outright, outranks fund words in its name.
_STOCK = re.compile(r"\b(Common Stock|Ordinary Shares|American Depositary)\b", re.IGNORECASE)
_OTHER = re.compile(
    r"\b(Warrants?|Units?|Rights?|Preferred|Notes?|Debentures?|Subordinated|Perpetual|Depositary Shares,? Each"
    r"|STRATS|Synthetic Fixed[- ]Income)\b",
    re.IGNORECASE,
)


def classify(name: str) -> str:
    """"stock", "fund" or "other" from an Alpaca asset name."""
    n = str(name or "")
    if not n:
        return "other"
    if _OTHER.search(n):
        return "other"
    if _STOCK.search(n):
        return "stock"
    if _FUND.search(n):
        return "fund"
    return "stock"


def priceable_now(symbol: str, meta: Optional[Dict[str, list]]) -> bool:
    """Can the free feed be expected to serve this instrument today? Alpaca lists it as an active stock or fund. Names it does
    not list (delisted, foreign OTC lines, placeholders, joined fields) and warrants, units and rights are not: asking for their
    bars only inflates the gap. With no listing to read (meta None or empty) nothing is ruled out."""
    if not meta:
        return True
    row = meta.get(str(symbol).upper())
    return bool(row) and row[0] in ("stock", "fund")


def exchange_of(symbol: str, meta: Optional[Dict[str, list]]) -> Optional[str]:
    """The venue Alpaca lists a symbol on ('OTC', 'NASDAQ', ...), or None if unlisted or cached without it."""
    row = (meta or {}).get(str(symbol).upper())
    return (row[4] or None) if row and len(row) > 4 else None


def compact(assets: Any) -> Dict[str, list]:
    """Alpaca asset records -> {symbol: [kind, shortable, easy_to_borrow, name, exchange, overnight]}. `overnight` lists the venue's own
    overnight flags (overnight_tradable, overnight_halted). They describe the overnight session only; nothing here trades it, and no code clears
    them at the pre-market open: they are whatever the venue last listed. A list cached before an element was added is shorter, and the missing
    element reads as unknown."""
    out: Dict[str, list] = {}
    for a in assets or []:
        sym = str(a.get("symbol") or "").upper()
        if not sym:
            continue
        name = str(a.get("name") or "")
        overnight = sorted(str(x) for x in (a.get("attributes") or []) if str(x).startswith("overnight_"))
        out[sym] = [classify(name), bool(a.get("shortable")), bool(a.get("easy_to_borrow")), name[:80], str(a.get("exchange") or ""), overnight]
    return out


def _decode_meta(blob: Any) -> Dict[str, list]:
    if not blob:
        return {}
    try:
        return json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
    except (ValueError, AttributeError):
        return {}


async def load_asset_meta(raw: Any) -> Dict[str, list]:
    """The cached asset list, fetched if the cache has lapsed.

    An empty list means "no filter" to every reader: funds pass the model's mask
    and the auto-trader's stock check. Only the recommendation engine refreshed
    it, and only with a model report in hand, so after a stop longer than the
    cache's life (4 Nov 2026) the model loaded 11,201 columns and ranked funds."""
    meta = _decode_meta(await raw.get(ASSET_META_KEY))
    if meta:
        return meta
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not key or not secret:
        return {}
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as session:
            await refresh_asset_meta(raw, session, {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    except Exception as e:
        swallowed("utils.asset_universe.refresh", e, logger)
    return _decode_meta(await raw.get(ASSET_META_KEY))


KINDS_REFRESH_SEC = 3600
_kinds_cache: Dict[str, Any] = {"at": 0.0, "kinds": {}}


async def load_asset_kinds(raw: Any) -> Dict[str, str]:
    """{symbol: "stock" | "fund" | "other"} from the cached asset list, kept in memory for an hour. Empty when the list is not
    stored; a caller must then not skip anything by kind (18 Dec 2026, the day-move watches)."""
    if _kinds_cache["kinds"] and time.monotonic() - _kinds_cache["at"] < KINDS_REFRESH_SEC:
        return _kinds_cache["kinds"]
    try:
        meta = await asyncio.to_thread(_decode_meta, await raw.get(ASSET_META_KEY))      # 1.5 MB of JSON, off the loop
    except Exception as e:
        swallowed("utils.asset_universe.kinds", e, logger)
        meta = {}
    kinds = {str(sym): str(row[0]) for sym, row in meta.items() if isinstance(row, list) and row}
    if not kinds:
        dropped("utils.asset_universe.kinds_missing", "no asset list stored; nothing is skipped by kind", logger)
    _kinds_cache.update(at=time.monotonic(), kinds=kinds)
    return kinds


async def refresh_asset_meta(raw: Any, session: Any, headers: Optional[Dict[str, str]]) -> int:
    """Fetch the asset list and cache it; returns symbols cached (0 on failure)."""
    if not headers:
        return 0
    for url in ALPACA_ASSET_URLS:
        async with session.get(url, headers=headers) as resp:
            if resp.status != 200:
                continue
            meta = compact(await resp.json())
        if len(meta) > 1000:
            await raw.set(ASSET_META_KEY, json.dumps(meta), ex=ASSET_META_TTL_SEC)
            return len(meta)
    return 0


LISTED_EXCHANGES = ("NYSE", "NASDAQ", "AMEX", "ARCA", "BATS")


def delisted_stocks(inactive: Any, active_symbols: set) -> list:
    """Delisted common stocks from listed exchanges, by plain ticker, excluding any
    symbol trading again today: a reused ticker would splice two companies."""
    out = []
    for a in inactive or []:
        sym = str(a.get("symbol") or "").upper()
        if not sym or sym in active_symbols or len(sym) > 5 or not sym.replace(".", "").isalpha():
            continue
        if a.get("exchange") in LISTED_EXCHANGES and classify(str(a.get("name") or "")) == "stock":
            out.append(sym)
    return sorted(set(out))


def bankrupt_roots(assets: Any, active_symbols: set) -> list:
    """The exchange tickers of companies now quoted over the counter in
    bankruptcy: an OTC common stock whose symbol ends in Q (SIVBQ, NKLAQ) was
    listed under the symbol without it, and the venue still serves that
    history (SIVB to 9 Mar 2023). delisted_stocks misses them -- the asset
    list carries only the Q symbol, on OTC, often still active -- so the worst
    outcomes, the ones survivorship hides, were the ones left out. A root that
    trades today is skipped: a reused ticker would splice two companies; a
    root the venue has no bars for costs one empty request."""
    out = set()
    for a in assets or []:
        sym = str(a.get("symbol") or "").upper()
        if a.get("exchange") != "OTC" or len(sym) != 5 or not sym.endswith("Q") or not sym.isalpha():
            continue
        if classify(str(a.get("name") or "")) != "stock":
            continue
        root = sym[:-1]
        if root not in active_symbols:
            out.add(root)
    return sorted(out)


async def fetch_assets(session: Any, headers: Optional[Dict[str, str]], status: str) -> list:
    if not headers:
        return []
    for url in ALPACA_ASSET_URLS:
        async with session.get(url.replace("status=active", f"status={status}"), headers=headers) as resp:
            if resp.status == 200:
                data = await resp.json()
                if isinstance(data, list) and data:
                    return data
    return []


def reset_caches() -> None:
    """Forget what was read from Redis. For tests.

    The hour-long kinds memo is right in a service -- one process, one Redis -- and
    wrong in a suite, where every test brings its own fake store and the first one to
    fill this decides what the rest see.
    """
    _kinds_cache.update(at=0.0, kinds={})


__all__ = [
    "bankrupt_roots",
    "ASSET_META_KEY", "LISTED_EXCHANGES", "classify", "compact", "exchange_of", "delisted_stocks", "fetch_assets",
    "load_asset_meta", "refresh_asset_meta", "reset_caches",
]
