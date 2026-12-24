"""
services/agents/price_features_job.py

Writes the price, borrow, flow, insider, 13F and peer features into stock_features_daily for the model's walk-forward trials
(shared/utils/stock_features.TRIAL_REGISTRY). No model, score or trade reads them; the stock page shows inst_days_adv_13f as a risk warning.

Only companies worth at least MIN_CAP_USD on the day, by that day's close and the share count filed before it: today's size is never applied to
the past. Weekly (the last session of each week) plus the latest session. Nightly after the close it writes the last few weeks; history is a
separate one-off run (scripts/backfill_trial_features.py), in its own container so it cannot take memory from the trader.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from services.agents.factor_engine import facts_arrays, facts_points
from shared.utils import etf_flows as etf
from shared.utils import fundamentals_pit as fpit
from shared.utils import price_features as pf
from shared.utils import schema_peers as sp
from shared.utils import structural_flows as flows
from shared.utils.market_cap import MODEL_MIN_MARKET_CAP_USD
from shared.utils.quiet_failures import swallowed
from shared.utils.sectors import sector_of

logger = logging.getLogger("agent.price_features")

MIN_CAP_USD = MODEL_MIN_MARKET_CAP_USD
SPY = "SPY"
RUN_HOUR_UTC = 21
BACKFILL_FROM = date(2017, 1, 1)
INCREMENTAL_DAYS = 15
WARMUP_DAYS = 400                # calendar days of bars before the first written day: 253 sessions and a margin
TICKER_CHUNK = 150
WRITE_BATCH = 5000
MINUTE_FROM = date(2026, 8, 1)
DONE_KEY = "sentinel:price_features:day"
SOURCE = "price_features"

_SESSIONS_SQL = "SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date AND day <= $2::date ORDER BY day"
_ISSUERS_SQL = "SELECT DISTINCT ticker FROM issuer_ticker ORDER BY ticker"
_SHARES_SQL = """
    SELECT i.ticker, f.concept, f.period_start, f.period_end, f.value, f.filed, f.accn
    FROM fundamental_facts f JOIN issuer_ticker i ON i.cik = f.cik
    WHERE i.ticker = ANY($1::text[]) AND f.filed > $2::date
      AND f.concept IN ('EntityCommonStockSharesOutstanding', 'WeightedAverageNumberOfDilutedSharesOutstanding')
"""
_BARS_SQL = """
    SELECT ticker, day, open, high, low, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0
"""
_SIC_SQL = "SELECT ticker, sic FROM company_profile WHERE sic IS NOT NULL"
_BORROW_SQL = "SELECT ticker, day, fee_rate FROM borrow_rates WHERE ticker = ANY($1::text[]) AND fee_rate IS NOT NULL ORDER BY ticker, day"
_CALENDAR_SQL = "SELECT snap_day, ticker, report_date FROM earnings_estimates WHERE ticker = ANY($1::text[])"
_INSIDER_SQL = """
    SELECT upper(ticker) AS ticker, filed, code, shares * price AS usd FROM insider_transactions
    WHERE code IN ('P', 'S') AND NOT planned AND shares > 0 AND price > 0 AND filed >= $1::date AND filed < $2::date
"""
_13F_SQL = "SELECT period, ticker, holders, shares, filers, public_day FROM inst_holdings_13f WHERE public_day >= $1::date"
_ETF_REPORTS_SQL = "SELECT etf, accession, report_date, filed, net_assets FROM etf_reports"
_ETF_WEIGHTS_SQL = "SELECT etf, accession, ticker, weight FROM etf_holdings"
_ETF_BARS_SQL = "SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0"
_CUSTOMERS_SQL = "SELECT supplier AS ticker, filed, customer_ticker AS value FROM customer_links WHERE customer_ticker IS NOT NULL"
_SCHEMA_SQL = "SELECT ticker, filed, value FROM filing_schema WHERE field = $1"
# First open and last close inside each window of the session, from minute bars; a window with too few bars is left out.
_SESSION_SQL = """
    SELECT ticker, d, w, o, c FROM (
        SELECT ticker, (time AT TIME ZONE 'America/New_York')::date AS d,
               CASE WHEN (time AT TIME ZONE 'America/New_York')::time < TIME '10:00' THEN 'open30'
                    WHEN (time AT TIME ZONE 'America/New_York')::time < TIME '15:30' THEN 'core' ELSE 'moc' END AS w,
               (array_agg(open ORDER BY time))[1] AS o, (array_agg(close ORDER BY time DESC))[1] AS c, count(*) AS n
        FROM tradfi_bars
        WHERE ticker = ANY($1::text[]) AND time >= $2::date AND close > 0 AND open > 0
          AND (time AT TIME ZONE 'America/New_York')::time >= TIME '09:30' AND (time AT TIME ZONE 'America/New_York')::time < TIME '16:00'
        GROUP BY 1, 2, 3
    ) x WHERE n >= CASE WHEN w = 'core' THEN 60 ELSE 5 END
"""
_UPSERT = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO UPDATE SET value = EXCLUDED.value, source = EXCLUDED.source
"""

Row = Tuple[str, date, str, float]


@dataclass
class Universe:
    """Adjusted daily bars for every company that was ever large enough on a written day, and the mask of the days it was."""
    dates: List[date]
    tickers: List[str]                     # includes SPY, never eligible itself unless it passes the same size test
    panels: Dict[str, np.ndarray]          # open, high, low, close, volume: [T, N]
    caps: np.ndarray                       # [T, N] market value in dollars, NaN where unknown
    eligible: np.ndarray                   # [T, N]
    grid: List[int]                        # indices of the written sessions
    shares_filed: Dict[str, List[Tuple[date, float]]]     # reported (unadjusted) share counts by filing day


def weekly_sessions(dates: Sequence[date], since: date) -> List[int]:
    """The index of the last session of each week from `since`, and of the latest session."""
    out = [i for i, d in enumerate(dates) if d >= since and (i + 1 == len(dates) or dates[i + 1].isocalendar()[:2] != d.isocalendar()[:2])]
    return out


async def load_universe(db: Any, write_from: date, write_to: date = date.max) -> Optional[Universe]:
    start = write_from - timedelta(days=WARMUP_DAYS)
    dates = [r["day"] for r in await db.query(_SESSIONS_SQL, start, write_to) or []]
    grid = weekly_sessions(dates, write_from)
    if not grid:
        return None
    at = {d: i for i, d in enumerate(dates)}
    issuers = [str(r["ticker"]).upper() for r in await db.query(_ISSUERS_SQL) or []]
    keep: Dict[str, Dict[str, np.ndarray]] = {}
    shares_filed: Dict[str, List[Tuple[date, float]]] = {}
    for k in range(0, len(issuers) + 1, TICKER_CHUNK):
        chunk = issuers[k:k + TICKER_CHUNK] + ([SPY] if k == 0 else [])
        if not chunk:
            continue
        facts = await db.query(_SHARES_SQL, chunk, start - timedelta(days=800)) or []
        bars = await db.query(_BARS_SQL, chunk, start, dates[-1]) or []
        names = sorted({str(r["ticker"]).upper() for r in bars})
        col = {t: j for j, t in enumerate(names)}
        block = {f: np.full((len(dates), len(names)), np.nan) for f in ("open", "high", "low", "close", "volume")}
        for r in bars:
            i = at.get(r["day"])
            if i is not None:
                j = col[str(r["ticker"]).upper()]
                for f in block:
                    if r[f] is not None:
                        block[f][i, j] = float(r[f])
        points = await asyncio.to_thread(facts_points, facts)
        adjusted = await asyncio.to_thread(facts_arrays, dates, names, {"shares_adj": points.get("shares_adj") or []})
        counts = adjusted.get("shares_adj")
        by_company: Dict[str, List[fpit.Fact]] = {}
        for r in facts:
            by_company.setdefault(str(r["ticker"]).upper(), []).append(
                fpit.Fact(str(r["concept"]), r["period_start"], r["period_end"], float(r["value"]), r["filed"], str(r["accn"])))
        for t, own in by_company.items():
            got = fpit.series(own)
            shares_filed[t] = got.get("shares_out") or got.get("shares_dil") or []
        for t, j in col.items():
            cap = np.full(len(dates), np.nan) if counts is None else block["close"][:, j] * counts[:, j]
            if t == SPY or np.any(cap[grid] >= MIN_CAP_USD):
                keep[t] = {**{f: block[f][:, j].copy() for f in block}, "cap": cap}
        await asyncio.sleep(0)
    if SPY not in keep:
        return None
    tickers = sorted(keep)
    panels = {f: np.column_stack([keep[t][f] for t in tickers]) for f in ("open", "high", "low", "close", "volume")}
    caps = np.column_stack([keep[t]["cap"] for t in tickers])
    with np.errstate(invalid="ignore"):
        eligible = caps >= MIN_CAP_USD
    return Universe(dates, tickers, panels, caps, eligible, grid, shares_filed)


def _eligible_on(u: Universe, i: int) -> Dict[str, int]:
    return {u.tickers[j]: j for j in np.flatnonzero(u.eligible[i] & np.isfinite(u.panels["close"][i]))}


class PriceFeaturesJob:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(420)
        while True:
            try:
                now = datetime.now(timezone.utc)
                last = await self.raw.get(DONE_KEY) if self.raw is not None else None
                last_s = last.decode() if isinstance(last, bytes) else last
                if now.weekday() < 5 and now.hour >= RUN_HOUR_UTC and last_s != now.date().isoformat():
                    out = await self.run_once(now.date() - timedelta(days=INCREMENTAL_DAYS))
                    if self.raw is not None:
                        await self.raw.set(DONE_KEY, now.date().isoformat())
                    logger.info("Price and flow features written: %s", out)
            except Exception as e:
                swallowed("agents.price_features", e, logger)
            await asyncio.sleep(900)

    async def run_once(self, write_from: date) -> Dict[str, int]:
        """Every feature this job owns, for the weekly sessions from `write_from`. One family failing is counted and the others still run."""
        u = await load_universe(self.db, write_from)
        if u is None:
            return {}
        out = {"names": len(u.tickers), "sessions": len(u.grid)}
        for family, build in (("price", self._price), ("borrow", self._borrow), ("blackout", self._blackout), ("session_windows", self._sessions),
                              ("insider", self._insider), ("13f", self._thirteen_f), ("etf", self._etf), ("schema_peers", self._schema_peers)):
            try:
                out[family] = await build(u)
            except Exception as e:
                swallowed(f"agents.price_features.{family}", e, logger)
                out[family] = -1                       # failed, which is not "no rows"
        return out

    async def _write(self, rows: Sequence[Row]) -> int:
        batch = [(t, d, f, v, SOURCE) for t, d, f, v in rows]
        for k in range(0, len(batch), WRITE_BATCH):
            await self.db.execute_many(_UPSERT, batch[k:k + WRITE_BATCH])
        return len(batch)

    async def _price(self, u: Universe) -> int:
        sic = {str(r["ticker"]).upper(): int(r["sic"]) for r in await self.db.query(_SIC_SQL) or []}
        groups = [None if t not in sic else sic[t] // 100 for t in u.tickers]
        written = 0
        for k in range(0, len(u.grid), 26):            # half a year at a time, so rows are written as they are computed
            rows = await asyncio.to_thread(pf.feature_rows, u.dates, u.tickers, u.grid[k:k + 26], u.panels, u.eligible, SPY, groups)
            written += await self._write(rows)
        return written

    async def _borrow(self, u: Universe) -> int:
        history: Dict[str, Tuple[List[date], List[float]]] = {}
        for k in range(0, len(u.tickers), TICKER_CHUNK):
            for r in await self.db.query(_BORROW_SQL, u.tickers[k:k + TICKER_CHUNK]) or []:
                days, fees = history.setdefault(str(r["ticker"]).upper(), ([], []))
                days.append(r["day"])
                fees.append(float(r["fee_rate"]))
        rows = [(t, u.dates[i], name, round(value, 6))
                for i in u.grid for t in _eligible_on(u, i) if t in history
                for name, value in pf.borrow_features(history[t][0], history[t][1], u.dates[i]).items()]
        return await self._write(rows)

    async def _blackout(self, u: Universe) -> int:
        calendar = [(r["snap_day"], str(r["ticker"]).upper(), r["report_date"])
                    for r in await self.db.query(_CALENDAR_SQL, u.tickers) or []]
        if not calendar:
            return 0
        first = min(snap for snap, _, _ in calendar)
        rows: List[Row] = []
        for i in u.grid:
            if u.dates[i] < first:
                continue
            large = _eligible_on(u, i)
            flags = await asyncio.to_thread(flows.blackout_asof, u.dates[i], calendar)
            rows.extend((t, u.dates[i], "buyback_blackout", 1.0 if flag else 0.0) for t, flag in flags.items() if t in large)
        return await self._write(rows)

    async def _sessions(self, u: Universe) -> int:
        grid = [i for i in u.grid if u.dates[i] >= MINUTE_FROM]
        if not grid:
            return 0
        since = max(MINUTE_FROM, u.dates[max(0, grid[0] - 21)])
        daily: Dict[str, Dict[str, Dict[date, float]]] = {}
        for k in range(0, len(u.tickers), TICKER_CHUNK):
            for r in await self.db.query(_SESSION_SQL, u.tickers[k:k + TICKER_CHUNK], since) or []:
                daily.setdefault(str(r["ticker"]).upper(), {}).setdefault(str(r["w"]), {})[r["d"]] = float(np.log(r["c"] / r["o"]))
        rows: List[Row] = []
        for i in grid:
            window = u.dates[max(0, i - 20):i + 1]
            for t in _eligible_on(u, i):
                for w, values in (daily.get(t) or {}).items():
                    got = [values[d] for d in window if d in values]
                    if len(got) >= flows.MIN_SESSION_DAYS:
                        rows.append((t, u.dates[i], f"ret_{w}_21", round(sum(got), 8)))
        return await self._write(rows)

    async def _insider(self, u: Universe) -> int:
        trades = [(str(r["ticker"]), r["filed"], str(r["code"]), float(r["usd"]))
                  for r in await self.db.query(_INSIDER_SQL, u.dates[u.grid[0]] - timedelta(days=flows.NPR_WINDOW_DAYS), u.dates[-1]) or []]
        found = await asyncio.to_thread(flows.winsorized_npr, trades, [u.dates[i] for i in u.grid])
        large = {u.dates[i]: _eligible_on(u, i) for i in u.grid}
        return await self._write([(t, d, "ins_npr_w_182", v) for t, d, v in found if t in large[d]])

    async def _thirteen_f(self, u: Universe) -> int:
        stored = [(r["period"], str(r["ticker"]).upper(), int(r["holders"]), float(r["shares"]), int(r["filers"]), r["public_day"])
                  for r in await self.db.query(_13F_SQL, u.dates[u.grid[0]] - timedelta(days=250)) or []]      # a quarter and the one before it
        levels: Dict[str, List[Tuple[date, float]]] = {}
        for t, public, level in flows.ownership_levels(stored, u.shares_filed):
            levels.setdefault(t, []).append((public, level))
        dollars = u.panels["close"] * u.panels["volume"]
        by: Dict[str, List[Tuple[date, Optional[float], Optional[float]]]] = {}
        for t, public, own, breadth in flows.ownership_changes(stored, u.shares_filed):
            by.setdefault(t, []).append((public, own, breadth))
        rows: List[Row] = []
        for i in u.grid:
            day = u.dates[i]
            window = dollars[max(0, i - 19):i + 1]
            for t, j in _eligible_on(u, i).items():
                held = [x for x in levels.get(t) or [] if x[0] <= day and (day - x[0]).days <= 100]
                traded = window[:, j][np.isfinite(window[:, j])]
                # The part held times today's market value, over dollars traded: split-proof, which shares over volume is not.
                if held and len(traded) >= 15 and traded.mean() > 0:
                    rows.append((t, day, "inst_days_adv_13f", round(float(max(held)[1] * u.caps[i, j] / traded.mean()), 4)))
                known = [x for x in by.get(t) or [] if x[0] <= day and (day - x[0]).days <= 100]
                if not known:
                    continue
                _, own, breadth = max(known, key=lambda x: x[0])
                rows.extend((t, day, name, round(v, 8)) for name, v in (("inst_own_chg_13f", own), ("inst_breadth_chg_13f", breadth))
                            if v is not None)
        return await self._write(rows)

    async def _etf(self, u: Universe) -> int:
        """Leveraged-fund rebalance pressure and ETF-against-constituent gaps, from the fund reports known on each day. Stock rows for large
        companies held; one row per ETF for its own gap, lead-lag and forced flow."""
        weights: Dict[Tuple[str, str], Dict[str, float]] = {}
        for r in await self.db.query(_ETF_WEIGHTS_SQL) or []:
            weights.setdefault((str(r["etf"]), str(r["accession"])), {})[str(r["ticker"]).upper()] = float(r["weight"])
        reports: Dict[str, List[etf.Stored]] = {}
        for r in await self.db.query(_ETF_REPORTS_SQL) or []:
            reports.setdefault(str(r["etf"]), []).append(etf.Stored(r["filed"], r["report_date"], float(r["net_assets"]),
                                                                    weights.get((str(r["etf"]), str(r["accession"])), {})))
        if not reports:
            return 0
        first_filed = min(s.filed for rows in reports.values() for s in rows)
        grid = [i for i in u.grid if u.dates[i] > first_filed]
        if not grid:
            return 0
        names = sorted(set(etf.HOLDING_ETFS) | {t for w in weights.values() for t in w})
        at = {d: i for i, d in enumerate(u.dates)}
        close = {t: np.full(len(u.dates), np.nan) for t in names}
        dollars = {t: np.full(len(u.dates), np.nan) for t in names}
        for k in range(0, len(names), TICKER_CHUNK):
            for r in await self.db.query(_ETF_BARS_SQL, names[k:k + TICKER_CHUNK], u.dates[0], u.dates[-1]) or []:
                i = at.get(r["day"])
                if i is not None:
                    t = str(r["ticker"]).upper()
                    close[t][i], dollars[t][i] = float(r["close"]), float(r["close"]) * float(r["volume"] or 0.0)

        def returns(i: int, back: int) -> Dict[str, float]:
            return {t: float(c[i] / c[i - back] - 1.0) for t, c in close.items() if i >= back and c[i] > 0 and c[i - back] > 0}

        rows: List[Row] = []
        history: Dict[str, Dict[int, Tuple[float, float]]] = {}     # ETF -> session -> (its day return, its constituents')
        for i in grid:
            day, large = u.dates[i], _eligible_on(u, i)
            adv = {t: float(np.nanmean(d[max(0, i - 19):i + 1])) for t, d in dollars.items() if np.isfinite(d[max(0, i - 19):i + 1]).sum() >= 15}
            forced = etf.rebalance_by_underlying(day, reports, returns(i, 1))
            pressure = etf.stock_pressure(day, reports, forced, adv)
            rows.extend((t, day, "lev_rebalance_pressure", round(v, 10)) for t, v in pressure.items() if t in large)
            rows.extend((t, day, "lev_rebalance_pressure", round(v, 10))
                        for t, flow in forced.items() if (v := flows.rebalance_pressure(flow, adv.get(t))) is not None)
            gaps = etf.nav_gaps(day, reports, returns(i, etf.NAV_WINDOW))
            rows.extend((t, day, "etf_nav_gap_5", round(v, 10)) for t, v in gaps.items())
            rows.extend((t, day, "etf_nav_gap_5", round(v, 10)) for t, v in etf.stock_nav_gaps(day, reports, gaps).items() if t in large)
            for fund in etf.HOLDING_ETFS:
                report = etf.known_report(reports.get(fund) or [], day)
                if report is None:
                    continue
                series = history.setdefault(fund, {})
                for k in range(max(1, i - etf.LEAD_LAG_SESSIONS + 1), i + 1):
                    if k not in series:
                        one = returns(k, 1)
                        nav = flows.nav_return(report.weights, one)
                        if nav is not None and fund in one:
                            series[k] = (one[fund], nav)
                window = [series[k] for k in range(max(1, i - etf.LEAD_LAG_SESSIONS + 1), i + 1) if k in series]
                found = flows.lead_lag([a for a, _ in window], [b for _, b in window])
                if found is not None:
                    rows.append((fund, day, "etf_lead_lag_days", float(found[0])))
            await asyncio.sleep(0)
        return await self._write(rows)

    async def _schema_peers(self, u: Universe) -> int:
        def triples(found: Any) -> List[Tuple[str, date, str]]:
            return [(str(r["ticker"]).upper(), r["filed"], str(r["value"])) for r in found or []]

        customers = triples(await self.db.query(_CUSTOMERS_SQL))
        competitors = triples(await self.db.query(_SCHEMA_SQL, "competitor"))
        # A supplier named in a filing is the same tie as a customer, read from the other side.
        customers = customers + [(s, filed, company) for company, filed, s in triples(await self.db.query(_SCHEMA_SQL, "supplier"))]
        customers = customers + triples(await self.db.query(_SCHEMA_SQL, "customer"))
        tech = triples(await self.db.query(_SCHEMA_SQL, "technology"))
        if not (customers or competitors or tech):
            return 0
        sectors = {str(r["ticker"]).upper(): sector_of(r["sic"]) for r in await self.db.query(_SIC_SQL) or []}
        col = {t: j for j, t in enumerate(u.tickers)}
        close = u.panels["close"]
        rows: List[Row] = []
        for i in u.grid:
            if i < 21:
                continue
            with np.errstate(divide="ignore", invalid="ignore"):
                month = close[i] / close[i - 21] - 1.0
            returns = {t: float(month[j]) for t, j in col.items() if np.isfinite(month[j])}
            large = _eligible_on(u, i)
            peers = await asyncio.to_thread(sp.peers_asof, u.dates[i], customers, competitors, tech)
            raw = {t: v for t, v in sp.peer_momentum(peers, returns).items() if t in large}
            sizes = sp.size_terciles({t: float(u.caps[i, j]) for t, j in large.items()})
            buckets: Mapping[str, Optional[Tuple[str, int]]] = {
                t: (sectors[t], sizes[t]) if sectors.get(t, "Other") != "Other" and t in sizes else None for t in raw}
            rows.extend((t, u.dates[i], "schema_peer_mom_21", round(v, 8)) for t, v in sp.neutralize(raw, buckets).items())
        return await self._write(rows)


async def backfill_span(job: PriceFeaturesJob, first: date, last: date, only: Optional[str] = None) -> Dict[str, int]:
    """One calendar year or part of one: its universe is loaded, written and released before the next. `only` writes a single family."""
    u = await load_universe(job.db, first, last)
    if u is None:
        return {}
    out = {"names": len(u.tickers), "sessions": len(u.grid)}
    for family, build in (("price", job._price), ("borrow", job._borrow), ("blackout", job._blackout), ("session_windows", job._sessions),
                          ("insider", job._insider), ("13f", job._thirteen_f), ("etf", job._etf), ("schema_peers", job._schema_peers)):
        if only is None or family == only:
            out[family] = await build(u)                # a backfill stops on a failure rather than leaving a quiet hole
    return out


__all__ = ["BACKFILL_FROM", "PriceFeaturesJob", "Universe", "backfill_span", "load_universe", "weekly_sessions"]
