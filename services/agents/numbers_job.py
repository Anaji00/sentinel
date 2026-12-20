"""
services/agents/numbers_job.py

The trader numbers view's nightly job (16 December 2026, reports/Trader numbers view - proposal - 16 Dec.md). For every company
worth at least MODEL_MIN_MARKET_CAP_USD it writes one card to stock_numbers_daily: business figures and multiples from SEC filings,
where each multiple sits in the company's own last five years, price action, the next report's estimate revisions, and a
five-part scorecard ranked against all stocks and within its sector. Each sector's medians go to stock_numbers_sectors.

The calculations are in shared/utils/valuation.py. No model is called, nothing is published, and nothing trades on the result:
the stock page and the screener read it. Runs once each weekday after RUN_HOUR_UTC, outside the factor model's nightly window,
and once at start if the latest session has no rows. Companies are read in chunks so the run stays well inside memory; one
chunk's failure is counted and the rest go on.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import sector_wave, stock_context
from shared.utils import valuation as val
from shared.utils.edgar_fundamentals import FINANCIAL_SIC
from shared.utils.fundamentals_pit import Fact
from shared.utils.market_cap import CAPS_KEY, MODEL_MIN_MARKET_CAP_USD
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sectors import sector_of

logger = logging.getLogger("agent.numbers")

RUN_HOUR_UTC = 11                # 5 am US Central: after the nightly filings pass, before the open
START_DELAY_SEC = 600
LOOP_SEC = 900
CHUNK = 100
BARS_YEARS = 6                   # five years of history and a year of warm-up for the 200-day average
FACTS_YEARS = 7
ESTIMATE_DAYS = 100
SPLIT_RATIOS = (2.0, 3.0, 4.0, 5.0, 10.0, 20.0, 1 / 2, 1 / 3, 1 / 4, 1 / 5, 1 / 10, 1 / 20)
SECTOR_MEDIANS = ("pe", "ev_ebitda", "ev_sales", "p_fcf", "fcf_yield", "gross_margin", "operating_margin", "roic", "revenue_growth")

_SESSION_SQL = "SELECT max(day) AS d FROM daily_bars WHERE ticker = 'SPY'"
_DONE_SQL = "SELECT max(day) AS d FROM stock_numbers_daily"
_LAST_UNIVERSE_SQL = "SELECT ticker FROM stock_numbers_daily WHERE day = (SELECT max(day) FROM stock_numbers_daily)"
# A warrant, unit or right (RVMDW beside RVMD) shares its company's filer and figures but not its price: left out.
_ISSUERS_SQL = """
    SELECT DISTINCT i.ticker FROM issuer_ticker i WHERE i.ticker = ANY($1::text[])
      AND NOT (length(i.ticker) = 5 AND right(i.ticker, 1) IN ('W', 'U', 'R')
               AND EXISTS (SELECT 1 FROM issuer_ticker r WHERE r.cik = i.cik AND r.ticker = left(i.ticker, 4)))
"""
_FACTS_SQL = """
    WITH i AS (SELECT DISTINCT ON (ticker) ticker, cik FROM issuer_ticker WHERE ticker = ANY($1::text[])
               ORDER BY ticker, last_filed DESC NULLS LAST, fetched_at DESC)       -- one filer per ticker, the latest
    SELECT i.ticker, f.concept, f.period_start, f.period_end, f.value, f.filed, f.accn
    FROM fundamental_facts f JOIN i ON i.cik = f.cik
    WHERE f.concept = ANY($2::text[]) AND f.unit IN ('USD', 'shares') AND f.filed > $3::date
"""
_BARS_SQL = """
    SELECT ticker, day, high, low, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0 ORDER BY ticker, day
"""
_SPY_SQL = "SELECT day, close FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date AND close > 0"
_ESTIMATES_SQL = """
    SELECT ticker, snap_day, report_date, eps_estimate, fiscal_year, fiscal_quarter FROM earnings_estimates
    WHERE ticker = ANY($1::text[]) AND snap_day >= $2::date
"""
_SIC_SQL = "SELECT ticker, sic FROM company_profile WHERE ticker = ANY($1::text[])"
# The wider card's market-side context (17 Dec 2026, shared/utils/stock_context.py): each read is bounded by date and by the
# chunk's tickers, and aggregated in the database where the card needs only a total.
CONTEXT_DAYS = 120
_CONTEXT_SQL: Dict[str, str] = {
    "short_interest": """SELECT ticker, settlement_date, short_qty, days_to_cover, change_pct FROM short_interest
                         WHERE ticker = ANY($1::text[]) AND settlement_date > $2::date - 120 AND settlement_date <= $2::date""",
    "borrow": """SELECT ticker, day, fee_rate, available FROM borrow_rates
                 WHERE ticker = ANY($1::text[]) AND day > $2::date - 35 AND day <= $2::date""",
    "short_volume": """SELECT ticker, day, short_volume, total_volume FROM finra_short_volume
                       WHERE ticker = ANY($1::text[]) AND day > $2::date - 95 AND day <= $2::date""",
    "ftd": """SELECT ticker, settle_day, quantity, price FROM fails_to_deliver
              WHERE ticker = ANY($1::text[]) AND settle_day > $2::date - 45 AND settle_day <= $2::date""",
    "regsho": """SELECT DISTINCT symbol AS ticker, list_date FROM reg_sho_threshold
                 WHERE symbol = ANY($1::text[]) AND list_date > $2::date - 31 AND list_date <= $2::date""",
    "thirteen_f": """SELECT ticker, period, holders, shares, public_day FROM inst_holdings_13f
                     WHERE ticker = ANY($1::text[]) AND period > $2::date - 400 AND public_day <= $2::date""",
    "funds": """SELECT ticker, report_month, positions, shares, first_public FROM fund_holdings_monthly
                WHERE ticker = ANY($1::text[]) AND report_month > $2::date - 400 AND first_public <= $2::date""",
    "insider": """SELECT ticker, max(filed) AS through,
                         sum(shares * price) FILTER (WHERE code = 'P') AS buy_value, sum(shares * price) FILTER (WHERE code = 'S') AS sell_value,
                         count(DISTINCT owner_cik) FILTER (WHERE code = 'P') AS buyers, count(DISTINCT owner_cik) FILTER (WHERE code = 'S') AS sellers
                  FROM insider_transactions WHERE ticker = ANY($1::text[]) AND filed > $2::date - 365 AND filed <= $2::date
                    AND code IN ('P', 'S') AND shares > 0 AND price > 0 GROUP BY ticker""",
    "form144": """SELECT ticker, count(*) AS notices, sum(market_value) AS value, count(DISTINCT seller) AS sellers FROM form144_notices
                  WHERE ticker = ANY($1::text[]) AND notice_date > $2::date - 90 AND notice_date <= $2::date GROUP BY ticker""",
    "surprises": """SELECT ticker, period, eps_actual, eps_estimate, surprise_pct, first_seen::date AS first_seen FROM earnings_surprises
                    WHERE ticker = ANY($1::text[]) AND period > $2::date - 1100 AND first_seen::date <= $2::date""",
    "iv": """SELECT ticker, day, atm_iv, iv_skew, put_call_ratio, call_volume, put_volume FROM option_iv_history
             WHERE ticker = ANY($1::text[]) AND day > $2::date - 370 AND day <= $2::date""",
    "wiki": """SELECT ticker, day, views FROM wiki_pageviews_daily
               WHERE ticker = ANY($1::text[]) AND day > $2::date - 90 AND day <= $2::date""",
    # Retail posts (the retail attention table) are record-only by the owner's 26 Nov 2026 yes until a pre-registered test passes
    # (tests/test_retail_attention.py), so the card does not read them; stock_context.attention() takes them if that changes.
    "news": """SELECT t AS ticker, count(*) FILTER (WHERE n.created_at > $2::date - 6) AS n7, count(*) AS n90
               FROM stock_news n, unnest(n.symbols) t
               WHERE n.created_at > $2::date - 89 AND n.created_at < $2::date + 1 AND t = ANY($1::text[]) GROUP BY t""",
}
_CONTEXT_ONE_ROW = frozenset({"insider", "form144", "news"})
_WRITE_SQL = """
    INSERT INTO stock_numbers_daily (day, ticker, sector, card, score, sector_score) VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (day, ticker) DO UPDATE SET sector = EXCLUDED.sector, card = EXCLUDED.card, score = EXCLUDED.score,
        sector_score = EXCLUDED.sector_score, updated_at = NOW()
"""
# A session's cards are the run's whole output: a stock that left the universe does not keep an old card for that day.
_PRUNE_SQL = "DELETE FROM stock_numbers_daily WHERE day = $1 AND NOT (ticker = ANY($2::text[]))"
_SECTOR_SQL = """
    INSERT INTO stock_numbers_sectors (day, sector, members, medians) VALUES ($1, $2, $3, $4)
    ON CONFLICT (day, sector) DO UPDATE SET members = EXCLUDED.members, medians = EXCLUDED.medians
"""


def share_scale(vendor_cap: Optional[float], close: float, shares: Optional[float]) -> float:
    """1, unless the best-known market cap differs from close x filed shares by a split ratio: then that ratio, for a split after
    the last filing. A difference that is not a split ratio is left alone."""
    if not vendor_cap or not shares or close <= 0:
        return 1.0
    r = vendor_cap / (close * shares)
    near = min(SPLIT_RATIOS, key=lambda x: abs(r / x - 1))
    return near if abs(r / near - 1) < 0.08 else 1.0


def sector_medians(cards: Mapping[str, Mapping[str, Any]], sectors: Mapping[str, str]) -> Dict[str, Tuple[int, Dict[str, Optional[float]]]]:
    """{sector: (members, {measure: median})} over each sector's stocks, in the card's own form (margins, returns and yields as
    percentages), so a stock's figure and its sector's read side by side. A measure fewer than five members report is None."""
    out: Dict[str, Tuple[int, Dict[str, Optional[float]]]] = {}
    for s in sorted(set(sectors.values())):
        members = [t for t in cards if sectors.get(t) == s]
        meds: Dict[str, Optional[float]] = {}
        for k in SECTOR_MEDIANS:
            xs = [cards[t]["flat"].get(k) for t in members]
            xs = [x for x in xs if x is not None]
            meds[k] = median(xs) if len(xs) >= 5 else None
        out[s] = (len(members), val.rounded(meds, val.PCT_KEYS))
    return out


def group_context(reads: Mapping[str, Sequence[Mapping[str, Any]]]) -> Dict[str, Dict[str, Any]]:
    """{read name: rows} -> {ticker: {read name: rows, or the one aggregate row}}; Reg SHO keeps only its list dates."""
    out: Dict[str, Dict[str, Any]] = {}
    for name, rows in reads.items():
        for r in rows:
            ctx = out.setdefault(str(r["ticker"]).upper(), {})
            if name in _CONTEXT_ONE_ROW:
                ctx[name] = r
            elif name == "regsho":
                ctx.setdefault(name, []).append(r["list_date"])
            else:
                ctx.setdefault(name, []).append(r)
    return out


def build_cards(facts: Sequence[Mapping[str, Any]], bars: Sequence[Mapping[str, Any]], spy: Mapping[date, float],
                estimates: Sequence[Mapping[str, Any]], caps: Mapping[str, float], session: date,
                sics: Optional[Mapping[str, Optional[int]]] = None,
                context: Optional[Mapping[str, Mapping[str, Any]]] = None) -> Dict[str, Dict[str, Any]]:
    """One chunk's rows -> {ticker: card}. A stock whose last bar is not the latest session is left out (stale price).
    `context` (group_context's output) adds the wider card's market-side blocks; without it they are absent."""
    by_facts: Dict[str, List[Fact]] = {}
    for r in facts:
        by_facts.setdefault(str(r["ticker"]).upper(), []).append(
            Fact(str(r["concept"]), r["period_start"], r["period_end"], float(r["value"]), r["filed"], str(r["accn"])))
    by_bars: Dict[str, List[Mapping[str, Any]]] = {}
    for r in bars:
        by_bars.setdefault(str(r["ticker"]).upper(), []).append(r)
    snaps: Dict[str, List[val.Snap]] = {}
    for r in estimates:
        e, fy, fq = r["eps_estimate"], r.get("fiscal_year"), r.get("fiscal_quarter")
        snaps.setdefault(str(r["ticker"]).upper(), []).append(
            (r["snap_day"], r["report_date"], None if e is None else float(e), (int(fy), int(fq)) if fy and fq else None))
    out: Dict[str, Dict[str, Any]] = {}
    for t, rows in by_bars.items():
        if rows[-1]["day"] != session or t not in by_facts:
            continue
        try:
            prepared = val.prepare(by_facts[t])
            days = [r["day"] for r in rows]
            closes = [float(r["close"]) for r in rows]
            highs = [float(r["high"] if r["high"] is not None else r["close"]) for r in rows]
            lows = [float(r["low"] if r["low"] is not None else r["close"]) for r in rows]
            vols = [float(r["volume"] or 0.0) for r in rows]
            shares = val.figures_at(prepared, session).shares
            scale = share_scale(caps.get(t), closes[-1], shares)
            card = val.assemble(prepared, days, closes, highs, lows, vols, spy, snaps.get(t, []), scale,
                                financial=isinstance((sics or {}).get(t), int) and (sics or {})[t] in FINANCIAL_SIC)
            if card is not None and context is not None:
                vol = (card.get("price") or {}).get("vol_3m")
                card.update(stock_context.blocks(context.get(t, {}), shares * scale if shares else None,
                                                 float(vol) if isinstance(vol, (int, float)) else None, session))
        except Exception as exc:
            swallowed("agents.numbers.card", exc, logger, detail=t)
            continue
        if card is not None:
            out[t] = card
    return out


class NumbersJob:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis) if redis is not None else None

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                now = datetime.now(timezone.utc)
                session = (await self.db.query_one(_SESSION_SQL) or {}).get("d")
                done = (await self.db.query_one(_DONE_SQL) or {}).get("d")
                due = session is not None and done != session and (done is None or (now.weekday() < 5 and now.hour >= RUN_HOUR_UTC))
                if due:
                    await self.run_once(session)
            except Exception as exc:
                swallowed("agents.numbers.run", exc, logger)
            await asyncio.sleep(LOOP_SEC)

    async def _universe(self) -> Tuple[List[str], Dict[str, float]]:
        """Companies worth at least the model's floor by the best-known caps. When the caps are missing, the last stored universe,
        never "every company"."""
        caps: Dict[str, float] = {}
        if self.raw is not None:
            try:
                for k, v in (await self.raw.hgetall(CAPS_KEY) or {}).items():
                    t = (k.decode() if isinstance(k, bytes) else str(k)).upper()
                    try:
                        caps[t] = float(v.decode() if isinstance(v, bytes) else v)
                    except (TypeError, ValueError):
                        continue
            except Exception as exc:
                swallowed("agents.numbers.caps", exc, logger)
        wanted = sorted(t for t, c in caps.items() if c >= MODEL_MIN_MARKET_CAP_USD)
        if not wanted:
            wanted = sorted(str(r["ticker"]) for r in await self.db.query(_LAST_UNIVERSE_SQL) or [])
            if wanted:
                dropped("agents.numbers.caps_missing", "market caps unavailable; using the last stored universe", logger)
        if not wanted:
            return [], caps
        issuers = [str(r["ticker"]).upper() for r in await self.db.query(_ISSUERS_SQL, wanted) or []]
        return sorted(issuers), caps

    async def run_once(self, session: date) -> int:
        tickers, caps = await self._universe()
        if not tickers:
            dropped("agents.numbers.no_universe", "no market caps and no stored universe", logger)
            return 0
        bars_from = session - timedelta(days=365 * BARS_YEARS)
        spy = {r["day"]: float(r["close"]) for r in await self.db.query(_SPY_SQL, bars_from) or []}
        cards: Dict[str, Dict[str, Any]] = {}
        sectors: Dict[str, str] = {}
        for k in range(0, len(tickers), CHUNK):
            chunk = tickers[k:k + CHUNK]
            try:
                facts = await self.db.query(_FACTS_SQL, chunk, list(val.VALUATION_TAGS), session - timedelta(days=365 * FACTS_YEARS)) or []
                bars = await self.db.query(_BARS_SQL, chunk, bars_from, session) or []
                est = await self.db.query(_ESTIMATES_SQL, chunk, session - timedelta(days=ESTIMATE_DAYS)) or []
                sics = {str(r["ticker"]).upper(): r["sic"] for r in await self.db.query(_SIC_SQL, chunk) or []}
                sectors.update({t: sector_of(sic) for t, sic in sics.items()})
                context = await self._context(chunk, session)
                got = await asyncio.to_thread(build_cards, facts, bars, spy, est, caps, session, sics, context)
                cards.update(got)
            except Exception as exc:
                swallowed("agents.numbers.chunk", exc, logger, detail=f"{chunk[0]}..{chunk[-1]}")
            await asyncio.sleep(0)
        if not cards:
            dropped("agents.numbers.empty", "no stock produced a card", logger, detail=session.isoformat())
            return 0
        for t in cards:
            sectors.setdefault(t, "Other")
        flat = {t: c["flat"] for t, c in cards.items()}
        overall = val.scorecard(flat)
        within = val.scorecard(flat, {t: sectors[t] for t in cards})
        rows = [(session, t, sectors[t], {k: v for k, v in c.items() if k != "flat"}, overall.get(t), within.get(t))
                for t, c in cards.items()]
        await self.db.execute_many(_WRITE_SQL, rows)
        await self.db.execute(_PRUNE_SQL, session, sorted(cards))
        meds = sector_medians(cards, sectors)
        await self.db.execute_many(_SECTOR_SQL, [(session, s, n, m) for s, (n, m) in meds.items()])
        await self._publish_sectors(sectors)
        logger.info("Numbers: %d cards for %s across %d sectors (%d companies asked)", len(rows), session, len(meds), len(tickers))
        return len(rows)

    async def _context(self, chunk: Sequence[str], session: date) -> Dict[str, Dict[str, Any]]:
        """The wider card's market-side reads for one chunk. One read's failure is counted and leaves only its block empty; its
        name goes on every stock in the chunk, so a block built from the reads that did succeed does not show it as zero."""
        reads: Dict[str, Sequence[Mapping[str, Any]]] = {}
        failed: List[str] = []
        for name, sql in _CONTEXT_SQL.items():
            try:
                reads[name] = await self.db.query(sql, list(chunk), session) or []
            except Exception as exc:
                swallowed("agents.numbers.context", exc, logger, variant=name)
                failed.append(name)
        out = group_context(reads)
        if failed:
            for t in chunk:
                out.setdefault(str(t).upper(), {})[stock_context.FAILED] = tuple(failed)
        return out

    async def _publish_sectors(self, sectors: Mapping[str, str]) -> None:
        """Each covered stock's sector for the radar's sector-wave check (16 Dec 2026). Replaced whole each run; kept 8 days."""
        if self.raw is None or not sectors:
            return
        try:
            tmp = sector_wave.SECTORS_KEY + ":next"
            await self.raw.delete(tmp)
            await self.raw.hset(tmp, mapping=dict(sectors))
            await self.raw.rename(tmp, sector_wave.SECTORS_KEY)
            await self.raw.expire(sector_wave.SECTORS_KEY, 8 * 86400)
        except Exception as exc:
            swallowed("agents.numbers.sectors", exc, logger)


__all__ = ["NumbersJob", "build_cards", "group_context", "sector_medians", "share_scale"]
