"""
services/agents/phase4_shadow.py

Record-only daily rows in `book_shadow_ledger` for the Phase 4 challengers (reports/Phase 4 pre-registration - 30 Nov.md): 'turnover_challengers',
'nco_weights', 'regime_risk' and 'fair_combined' (shared/utils/phase4_ledger.py; the last is the fair repeat's combined version, judged by
reports/Phase 4 fair repeat pre-registration - 30 Nov.md). Keyed by the last completed session, once each. The trader reads none of it: no
order, size, cap, kill switch or execution is touched. A failed read or write is counted and never reported as recorded.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import numpy as np

from services.agents.shadow_ledger import BOOK_KEY, _loads, last_session
from shared.utils import auto_trade as at
from shared.utils import conformal_risk as cr
from shared.utils import crowding
from shared.utils import equity_regime as er
from shared.utils import market_cap as mc
from shared.utils import model_portfolio as mp
from shared.utils import phase4_ledger as p4
from shared.utils import price_features as pf
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sectors import sector_of
from shared.utils.signal_store import FACTOR_REPORT_KEY, factor_scores_key

logger = logging.getLogger("agent.phase4_shadow")

KINDS = ("turnover_challengers", "nco_weights", "regime_risk", "fair_combined")
INTERVAL_SEC = 3600
START_DELAY_SEC = 600
HISTORY_DAYS = 1500              # calendar days: the jump model needs more than a year, the market-state flag two
TICKER_CHUNK = 150
_HAVE_SQL = "SELECT kind FROM book_shadow_ledger WHERE day = $1::date AND kind = ANY($2::text[])"
_PREVIOUS_SQL = "SELECT day, payload FROM book_shadow_ledger WHERE kind = $1 AND day < $2::date ORDER BY day DESC LIMIT 1"
_FIRST_SQL = "SELECT min(day) AS d FROM book_shadow_ledger WHERE kind = $1"
_SINCE_SQL = "SELECT count(*) AS n FROM daily_bars WHERE ticker = 'SPY' AND day > $1::date AND day <= $2::date"
_INSERT_SQL = "INSERT INTO book_shadow_ledger (day, kind, payload) VALUES ($1::date, $2, $3::jsonb) ON CONFLICT (day, kind) DO NOTHING"
_CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > $2::date AND day <= $3::date AND close > 0"
_SIC_SQL = "SELECT ticker, sic FROM company_profile WHERE ticker = ANY($1::text[]) AND sic IS NOT NULL"
_DTC_SQL = """
    SELECT DISTINCT ON (ticker) ticker, days_to_cover FROM short_interest
    WHERE ticker = ANY($1::text[]) AND days_to_cover IS NOT NULL AND settlement_date <= $2::date AND settlement_date > $2::date - 60
    ORDER BY ticker, settlement_date DESC
"""
_BORROW_SQL = """
    SELECT ticker, day, fee_rate FROM borrow_rates
    WHERE ticker = ANY($1::text[]) AND day > $2::date - 60 AND day <= $2::date AND fee_rate IS NOT NULL ORDER BY ticker, day
"""
_IC_SQL = "SELECT ic FROM factor_ic WHERE horizon = 'monthly' ORDER BY as_of"


def _payload(value: Any) -> Dict[str, Any]:
    return json.loads(value) if isinstance(value, (str, bytes)) else dict(value or {})


class Phase4Shadow:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                logger.info("Phase 4 shadow: %s", await self.run_once())
            except Exception as exc:
                swallowed("agents.phase4_shadow.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _closes(self, names: List[str], start: date, end: date) -> List[Tuple[str, date, float]]:
        out: List[Tuple[str, date, float]] = []
        for k in range(0, len(names), TICKER_CHUNK):
            out += [(str(r["ticker"]).upper(), r["day"], float(r["close"]))
                    for r in await self.db.query(_CLOSES_SQL, names[k:k + TICKER_CHUNK], start, end) or []]
        return out

    async def _inputs(self) -> Optional[Tuple[Dict[str, Any], Dict[str, float], Set[str], Set[str]]]:
        """(stored book, today's monthly percentiles, borrowable names, names the trader may hold), or None when any is missing."""
        from shared.utils.asset_universe import load_asset_meta

        stored = _loads(await self.raw.get(BOOK_KEY)) if self.raw is not None else None
        if not stored or not (stored.get("long") and stored.get("short")):
            return None
        scores = _loads(await self.raw.get(factor_scores_key(mp.HORIZON))) or {}
        pct = {str(t).upper(): float(v["percentile"]) for t, v in scores.items() if isinstance(v, dict) and v.get("percentile") is not None}
        meta = await load_asset_meta(self.raw)
        large = await mc.large_caps(self.raw, mc.MODEL_MIN_MARKET_CAP_USD)
        stocks = {t.upper() for t, m in (meta or {}).items() if m and m[0] == "stock"}
        borrowable = {t.upper() for t, m in (meta or {}).items() if len(m) > 2 and m[1] and m[2]}
        if len(pct) < at.MIN_SCORES_TO_REBUILD or not large or not stocks:
            dropped("agents.phase4_shadow.inputs_missing", "scores, market caps or the asset list are missing; no row written", logger)
            return None
        return stored, pct, borrowable, stocks & large

    async def run_once(self, today: Optional[date] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {"recorded": 0, "failed": 0}
        try:
            day = await last_session(self.db, today or datetime.now(timezone.utc).date())
            if day is None:
                return {**out, "failed": 1, "why": "no completed session"}
            have = {str(r["kind"]) for r in await self.db.query(_HAVE_SQL, day, list(KINDS)) or []}
            if have >= set(KINDS):
                return {**out, "why": "already recorded", "day": day.isoformat()}
            inputs = await self._inputs()
            if inputs is None:
                return {**out, "why": "no stored book or missing inputs", "day": day.isoformat()}
        except Exception as exc:
            swallowed("agents.phase4_shadow.inputs", exc, logger)
            return {**out, "failed": 1}
        stored, pct, borrowable, allowed = inputs
        longs = sorted({str(t).upper() for t in stored["long"]} & allowed)
        shorts = sorted({str(t).upper() for t in stored["short"]} & allowed)
        for kind, build in (("turnover_challengers", self._turnover), ("nco_weights", self._nco), ("regime_risk", self._regime),
                            ("fair_combined", self._fair)):
            if kind in have:
                continue
            try:
                payload = await build(day, stored, longs, shorts, pct, borrowable, allowed)
                if payload is None:
                    continue
                payload["rebalanced_on"] = stored.get("rebalanced_on")
                await self.db.execute(_INSERT_SQL, day, kind, payload)                # a dict: the pool's jsonb codec encodes it
                out["recorded"] += 1
            except Exception as exc:
                swallowed(f"agents.phase4_shadow.{kind}", exc, logger)
                out["failed"] += 1
        return {**out, "day": day.isoformat()}

    async def _windows(self, names: List[str], day: date) -> Tuple[Dict[str, Any], List[date], Dict[str, Dict[date, float]]]:
        closes = p4.pairs_to_closes(await self._closes(sorted(set(names) | {"SPY"}), day - timedelta(days=230), day))
        calendar = sorted(closes.get("SPY") or {})
        return p4.returns_window(names + ["SPY"], calendar, closes), calendar, closes

    async def _report_is_for_day(self, day: date) -> bool:
        report = _loads(await self.raw.get(FACTOR_REPORT_KEY)) if self.raw is not None else None
        return str((report or {}).get("as_of") or "")[:10] == day.isoformat()

    async def _fair(self, day: date, stored: Dict[str, Any], longs: List[str], shorts: List[str], pct: Dict[str, float],
                    borrowable: Set[str], allowed: Set[str]) -> Optional[Dict[str, Any]]:
        """Its own state and its own session count, from its own first row, so it does not depend on the other challengers' rows. The row is
        written only once the model's scores are those of the session being recorded: scores for a day arrive with the nightly run, hours after
        that day's bars, and a row built before then would carry the day before's picks. None until then; the next hourly pass tries again."""
        if not await self._report_is_for_day(day):
            return None
        previous_row = await self.db.query_one(_PREVIOUS_SQL, "fair_combined", day)
        previous = _payload(previous_row["payload"]) if previous_row else None
        first = await self.db.query_one(_FIRST_SQL, "fair_combined")
        number = 0
        if first and first.get("d") and previous is not None:
            number = int(((await self.db.query_one(_SINCE_SQL, first["d"], day)) or {}).get("n") or 0)
        b1 = at.target_weights(longs, shorts, p4.LEG)
        candidates = {n for n, p in pct.items() if (p >= 0.80 or p <= 0.20) and n in allowed}
        held = set(((previous or {}).get("weights") or {}).get("F5") or {})
        held |= {n for book in ((previous or {}).get("cohorts") or {}).values() for n in book}
        windows, _, _ = await self._windows(sorted(candidates | held | set(b1)), day)
        return await asyncio.to_thread(p4.fair_record, number, previous, b1, pct, borrowable, allowed, windows)

    async def _turnover(self, day: date, stored: Dict[str, Any], longs: List[str], shorts: List[str], pct: Dict[str, float],
                        borrowable: Set[str], allowed: Set[str]) -> Optional[Dict[str, Any]]:
        if not await self._report_is_for_day(day):
            return None
        previous_row = await self.db.query_one(_PREVIOUS_SQL, "turnover_challengers", day)
        previous = _payload(previous_row["payload"]) if previous_row else None
        first = await self.db.query_one(_FIRST_SQL, "turnover_challengers")
        number = 0
        if first and first.get("d"):
            number = int(((await self.db.query_one(_SINCE_SQL, first["d"], day)) or {}).get("n") or 0)
        b0 = at.target_weights(longs, shorts, p4.LEG)
        candidates = {n for n, p in pct.items() if (p >= 0.80 or p <= 0.20) and n in allowed}
        held = {n for w in ((previous or {}).get("weights") or {}).values() for n in w}
        windows, _, _ = await self._windows(sorted(candidates | held | set(b0)), day)
        changed = previous is None or previous.get("rebalanced_on") != stored.get("rebalanced_on")
        return await asyncio.to_thread(p4.turnover_record, number, changed, previous, b0, pct, borrowable, allowed, windows)

    async def _nco(self, day: date, stored: Dict[str, Any], longs: List[str], shorts: List[str], pct: Dict[str, float], borrowable: Set[str],
                   allowed: Set[str]) -> Optional[Dict[str, Any]]:
        windows, _, _ = await self._windows(longs + shorts, day)
        sectors = {str(r["ticker"]).upper(): sector_of(r["sic"]) for r in await self.db.query(_SIC_SQL, longs + shorts) or []}
        return await asyncio.to_thread(p4.nco_record, longs, shorts, windows, windows["SPY"], sectors)

    async def _regime(self, day: date, stored: Dict[str, Any], longs: List[str], shorts: List[str], pct: Dict[str, float], borrowable: Set[str],
                      allowed: Set[str]) -> Optional[Dict[str, Any]]:
        if not await self._report_is_for_day(day):
            return None
        book = at.target_weights(longs, shorts, p4.LEG)
        universe = sorted(set(pct) & allowed)
        rows = await self._closes(sorted(set(universe) | set(book) | {"SPY", "HYG", "LQD"}), day - timedelta(days=HISTORY_DAYS), day)
        closes = p4.pairs_to_closes(rows)
        calendar = sorted(closes.get("SPY") or {})
        dtc = {str(r["ticker"]).upper(): float(r["days_to_cover"]) for r in await self.db.query(
            _DTC_SQL, universe, day - timedelta(days=crowding.SHORT_INTEREST_LAG_DAYS)) or []}
        history: Dict[str, Tuple[List[date], List[float]]] = {}
        for r in await self.db.query(_BORROW_SQL, sorted(book), day) or []:
            days_, fees = history.setdefault(str(r["ticker"]).upper(), ([], []))
            days_.append(r["day"])
            fees.append(float(r["fee_rate"]))
        velocity = {t: z for t, (d_, f) in history.items() if (z := pf.borrow_features(d_, f, day).get("borrow_fee_vel_z_21")) is not None}
        ics = [float(r["ic"]) for r in await self.db.query(_IC_SQL) or [] if r["ic"] is not None]

        def build() -> Dict[str, Any]:
            column = {t: np.array([closes.get(t, {}).get(d, np.nan) for d in calendar]) for t in ("SPY", "HYG", "LQD")}
            features = er.regime_features(column["SPY"], column["HYG"], column["LQD"])
            panel = np.array([[closes.get(t, {}).get(d, np.nan) for t in universe] for d in calendar])
            states = cr.market_state(panel) if len(universe) >= 20 else np.empty((0, 6))
            month: Dict[str, float] = {}
            if len(calendar) > 21:
                spy = column["SPY"][-1] / column["SPY"][-22] - 1.0
                for t in book:
                    a, b = closes.get(t, {}).get(calendar[-22]), closes.get(t, {}).get(calendar[-1])
                    if a and b:
                        month[t] = b / a - 1.0 - spy
            return p4.regime_record(book, p4.book_returns_series(book, calendar, closes), features, states, dtc, dtc, month, ics,
                                    velocity, pct)

        return await asyncio.to_thread(build)


__all__: List[str] = ["Phase4Shadow"]
