"""
services/reasoning/shadow_settle.py

Two shadow records of scenario signals that scenario_claims cannot settle (24 Dec 2026). Neither changes a scenario, its confidence, an
alert or a trade, and neither is counted with claims version 2.

  scenario_macro_claims     futures, Treasury yields, the dollar, VIX and coins, on their daily closes (shared/utils/macro_claims.py). No model.
  scenario_signal_readings  an expired signal about a stock, against later headlines (shared/utils/headline_settle.py). One hosted call a
                            signal, off unless SCENARIO_HEADLINE_SETTLE_DAILY_CAP is above 0, and only in quota the writer does not need.

Read by scripts/scenario_shadow_report.py.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import aiohttp

from shared.utils import headline_settle as hs
from shared.utils import macro_bars, macro_claims as mc
from shared.utils import scenario_claims as sc
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("reasoning.shadow_settle")

HISTORY_DAYS = 480              # a year of windows, the longest claim and the sessions before the first of them
COIN_BACKFILL_BELOW = 300
COIN_GAP_SEC = 1.0
READING_DAYS = 30
CAP_ENV = "SCENARIO_HEADLINE_SETTLE_DAILY_CAP"
_TIMEOUT = aiohttp.ClientTimeout(total=30)

_CLOSES_SQL = """
    SELECT symbol, day, close FROM macro_daily_bars WHERE symbol = ANY($1::text[]) AND day >= $2::date AND close > 0
    UNION ALL
    SELECT symbol, day, close FROM claim_daily_closes WHERE symbol = ANY($1::text[]) AND day >= $2::date AND close > 0
    ORDER BY symbol, day
"""
_INSERT_SQL = """
    INSERT INTO scenario_macro_claims (scenario_id, n, hypothesis, polarity, named, symbol, text, kind, threshold, bound, threshold_from, negated,
        sessions, unmeasurable, version, base_day, status)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::date, $17)
    ON CONFLICT (scenario_id, n) DO NOTHING
"""
_OPEN_SQL = ("SELECT scenario_id::text AS scenario_id, n, symbol, kind, threshold, bound, negated, sessions, base_day FROM scenario_macro_claims "
             "WHERE status = 'open' ORDER BY base_day LIMIT 2000")
_SETTLE_SQL = ("UPDATE scenario_macro_claims SET status = $3, observed = $4, decided_on = $5::date, base_close = $6, move_chance = $7, move_chance_plain = $8, "
               "move_chance_windows = $9, checked_at = NOW() WHERE scenario_id = $1::uuid AND n = $2 AND status = 'open'")
_COIN_COUNTS_SQL = "SELECT symbol, count(*) AS n FROM claim_daily_closes GROUP BY symbol"
_COIN_UPSERT_SQL = """
    INSERT INTO claim_daily_closes (symbol, day, close, source) SELECT * FROM unnest($1::text[], $2::date[], $3::float8[], $4::text[])
    ON CONFLICT (symbol, day) DO UPDATE SET close = EXCLUDED.close, source = EXCLUDED.source
"""
_EXPIRED_SQL = """
    SELECT c.scenario_id::text AS scenario_id, c.n, c.ticker, c.text, c.sessions, s.created_at FROM scenario_claims c
    JOIN scenarios s ON s.scenario_id = c.scenario_id
    WHERE c.version = ANY($1::int[]) AND c.status = 'unmeasurable' AND c.ticker IS NOT NULL AND c.unmeasurable IS DISTINCT FROM $2
      AND c.base_day + c.sessions * 7 / 5 + 2 < CURRENT_DATE AND c.created_at > NOW() - make_interval(days => $3)
      AND NOT EXISTS (SELECT 1 FROM scenario_signal_readings r WHERE r.scenario_id = c.scenario_id AND r.n = c.n)
    ORDER BY c.base_day, c.scenario_id, c.n LIMIT $4
"""
_HEADLINES_SQL = ("SELECT headline, created_at FROM stock_news WHERE $1 = ANY(symbols) AND created_at > $2::timestamptz AND created_at < $3::timestamptz "
                  "ORDER BY cardinality(symbols), created_at DESC LIMIT $4")
_READING_SQL = """
    INSERT INTO scenario_signal_readings (scenario_id, n, version, reading, model, headline, quote, headlines_read)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (scenario_id, n) DO NOTHING
"""


def _day(value: Any) -> date:
    return value.date() if isinstance(value, datetime) else value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def _time(value: Any) -> datetime:
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


async def _final_closes(db: Any, symbols: Sequence[str], since: date) -> Dict[str, List[Tuple[date, float]]]:
    out: Dict[str, List[Tuple[date, float]]] = {}
    for r in await db.query(_CLOSES_SQL, sorted(set(symbols)), since) or []:
        out.setdefault(r["symbol"], []).append((_day(r["day"]), float(r["close"])))
    return {symbol: mc.final(closes) for symbol, closes in out.items()}


async def record_macro_claims(db: Any, scenario: Any, claims: Sequence[Mapping[str, Any]], now: datetime) -> int:
    """Stores a row for each signal the stock rules refused because it names no stock, when it names a series with stored closes."""
    items = sc.signals_of([h if isinstance(h, Mapping) else h.model_dump() for h in scenario.hypotheses])
    refused = {c["n"] for c in claims if c.get("unmeasurable") == sc.NO_STOCK}
    named = [(i, symbol) for i in items if i["n"] in refused and (symbol := mc.symbol_of(i["signal"].get("entity")))]
    if not named:
        return 0
    closes = await _final_closes(db, [s for _, s in named], now.date() - timedelta(days=60))
    for item, symbol in named:
        c = mc.compile_claim(item, symbol, closes.get(symbol, []))
        await db.execute(_INSERT_SQL, str(scenario.scenario_id), c["n"], c["hypothesis"], c["polarity"], c["named"], symbol, c["text"], c["kind"],
                         c["threshold"], c["bound"], c["threshold_from"], bool(c["negated"]), c["sessions"], c["unmeasurable"], c["version"],
                         mc.start_day(symbol, now), "open" if c["kind"] else "unmeasurable")
    return len(named)


async def check_macro_claims(db: Any, today: Optional[date] = None) -> Dict[str, int]:
    """Settles every open one the stored closes can now settle, with how often the instrument makes that move by itself."""
    today = today or datetime.now(timezone.utc).date()
    rows = await db.query(_OPEN_SQL) or []
    counts: Dict[str, int] = {}
    if not rows:
        return counts
    closes = await _final_closes(db, [r["symbol"] for r in rows], min(_day(r["base_day"]) for r in rows) - timedelta(days=HISTORY_DAYS))

    def settled() -> List[Tuple[Mapping[str, Any], Dict[str, Any], Dict[str, Any]]]:
        out = []
        for r in rows:
            series, start = closes.get(r["symbol"], []), _day(r["base_day"])
            got = mc.judge(r, start, series, today)
            out.append((r, got, mc.chance(r, start, series) if got["status"] in ("met", "not_met") else {"share": None, "plain": None, "windows": None}))
        return out

    for r, got, rate in await asyncio.to_thread(settled):
        counts[got["status"]] = counts.get(got["status"], 0) + 1
        if got["status"] != "open":
            await db.execute(_SETTLE_SQL, r["scenario_id"], r["n"], got["status"], got["observed"], got["decided_on"], got["base_close"],
                             rate["share"], rate["plain"], rate["windows"])
    return counts


async def refresh_coins(db: Any) -> int:
    """Daily closes of the coins in macro_claims.COINS, from the endpoint the futures closes already use. One coin's failure stops no other."""
    counts = {str(r["symbol"]): int(r["n"]) for r in await db.query(_COIN_COUNTS_SQL) or []}
    stored = 0
    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}, timeout=_TIMEOUT) as session:
        for coin, name in mc.COINS.items():
            span = "2y" if counts.get(coin, 0) < COIN_BACKFILL_BELOW else "1mo"
            try:
                async with session.get(macro_bars.YAHOO_DAILY.format(symbol=name, range=span)) as resp:
                    resp.raise_for_status()
                    rows = macro_bars.yahoo_rows(coin, await resp.json(content_type=None))
                if rows:
                    symbols, days, closes, sources = (list(x) for x in zip(*rows))
                    await db.execute(_COIN_UPSERT_SQL, symbols, days, closes, sources)
                    stored += len(rows)
            except Exception as exc:
                swallowed("reasoning.shadow_settle.coin_closes", exc, logger, detail=coin)
            await asyncio.sleep(COIN_GAP_SEC)
    return stored


async def read_headlines(db: Any, redis: Any, may_call: Callable[..., Awaitable[Optional[str]]], ask: Callable[..., Awaitable[Any]]) -> Dict[str, int]:
    """Looks up expired signals no stored measure settles in later headlines, up to the day's cap. A signal with no headlines costs no call."""
    cap = int(os.getenv(CAP_ENV, "0"))
    counts: Dict[str, int] = {}
    if cap <= 0 or redis is None:
        return counts
    async with aiohttp.ClientSession(timeout=_TIMEOUT) as session:
        for r in await db.query(_EXPIRED_SQL, list(sc.VERSIONS), sc.NO_STOCK, READING_DAYS, cap) or []:
            written = _time(r["created_at"])
            until = written + timedelta(days=int(r["sessions"]) * 7 // 5 + 2)
            headlines = await db.query(_HEADLINES_SQL, r["ticker"], written, until, hs.MAX_HEADLINES) or []
            model, got = None, {"reading": hs.NO_HEADLINES, "headline": None, "quote": None}
            if headlines:
                model = await may_call(redis, "headline_settle")
                if not model:
                    break
                try:
                    answer = await ask(redis, session, model, hs.SYSTEM, hs.prompt(r["ticker"], r["text"], headlines), hs.Reading, 600)
                except Exception as exc:
                    # Not stored, so it is looked at again on a later day, until READING_DAYS have passed.
                    swallowed("reasoning.shadow_settle.headline_reading", exc, logger, detail=str(r["ticker"]))
                    continue
                got = hs.checked(answer, headlines)
                if got["reading"] == hs.REJECTED:
                    dropped("reasoning.shadow_settle.quote_not_found", "the quoted words are not in the headline named", logger, detail=str(r["ticker"]))
            await db.execute(_READING_SQL, r["scenario_id"], r["n"], hs.VERSION, got["reading"], model, got["headline"], got["quote"], len(headlines))
            counts[got["reading"]] = counts.get(got["reading"], 0) + 1
    return counts


__all__ = ["CAP_ENV", "check_macro_claims", "read_headlines", "record_macro_claims", "refresh_coins"]
