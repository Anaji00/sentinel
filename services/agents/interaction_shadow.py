"""
services/agents/interaction_shadow.py

Record-only daily rows in `book_shadow_ledger` for the four regime_alpha interaction terms, for the stored B1 book's names:

  'interaction_terms'  per name, per term, the value the term would have had on the last completed session (None where an input
                       is missing), plus how many names had each input;
  'interaction_ic'     for a signal day FORWARD_SESSIONS sessions old, each term's rank IC against the names' forward returns.

Requested 22 Nov 2026 (tier 1, Q3). Nothing is emitted: no Kafka message, no alert, no order, and no gate, trader or scorer reads
either row. A term is not used for anything until it clears the bar pre-registered in
reports/Interaction terms pre-registration - 22 Nov.md. A failed read or write is counted with swallowed(), never reported as recorded.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from services.agents.shadow_ledger import BOOK_KEY, _loads, last_session
from shared.utils import interaction_shadow as ish
from shared.utils import regime_alpha as ra
from shared.utils import triple_barrier as tb
from shared.utils import structural_flows as sf
from shared.utils.excess_return import SESSION_CLOSE
from shared.utils.market_session import _HALF_DAY_CLOSE, _eastern_tz, _is_half_day
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agent.interaction_shadow")

KIND_TERMS = "interaction_terms"
KIND_IC = "interaction_ic"
MARKET = "SPY"
INTERVAL_SEC = 3600
START_DELAY_SEC = 420
GRADE_LOOKBACK_DAYS = 45
_COUNT_SQL = "SELECT count(*) AS n FROM book_shadow_ledger WHERE day = $1::date AND kind = $2"
_INSERT_SQL = "INSERT INTO book_shadow_ledger (day, kind, payload) VALUES ($1::date, $2, $3::jsonb) ON CONFLICT (day, kind) DO NOTHING"
_DIVERGENCE_SQL = """
    SELECT DISTINCT ON (primary_entity_id) primary_entity_id AS ticker, rule_id,
           (metrics_summary->>'return')::float AS ret, (metrics_summary->>'z')::float AS z
    FROM correlations
    WHERE rule_id IN ('DIVERGENCE_NEWS', 'DIVERGENCE_UNEXPLAINED') AND detected_at > $2::timestamptz - INTERVAL '3 days' AND detected_at <= $2::timestamptz
      AND primary_entity_id = ANY($1::text[])
    ORDER BY primary_entity_id, detected_at DESC
"""
_CHAIN_SQL = """
    SELECT DISTINCT ON (ticker) ticker, net_gex FROM option_chain_daily
    WHERE ticker = ANY($1::text[]) AND day <= $2::date AND day > $2::date - 4 ORDER BY ticker, day DESC
"""
_EARNINGS_SQL = """
    SELECT ticker, report_date FROM earnings_estimates
    WHERE ticker = ANY($1::text[]) AND snap_day = (SELECT max(snap_day) FROM earnings_estimates WHERE snap_day <= $2::date)
"""
_FEATURES_SQL = """
    SELECT DISTINCT ON (ticker, feature) ticker, feature, value FROM stock_features_daily
    WHERE ticker = ANY($1::text[]) AND feature IN ('ins_npr_182', 'fil_change') AND day <= $2::date AND day > $2::date - 10
    ORDER BY ticker, feature, day DESC
"""
_BARS_SQL = """
    SELECT ticker, day, open, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day <= $2::date AND day > $2::date - 14 ORDER BY ticker, day
"""
_FORWARD_SQL = """
    SELECT ticker, day, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day > $2::date AND day <= $2::date + 21 ORDER BY ticker, day
"""
_UNGRADED_SQL = """
    SELECT t.day, t.payload FROM book_shadow_ledger t
    WHERE t.kind = 'interaction_terms' AND t.day > $1::date - $2::int
      AND NOT EXISTS (SELECT 1 FROM book_shadow_ledger g WHERE g.day = t.day AND g.kind = 'interaction_ic')
    ORDER BY t.day
"""
_WEIGHTS_SQL = """
    SELECT payload->'family_weights' AS w FROM book_shadow_ledger
    WHERE kind = $1 AND day < $2::date AND jsonb_typeof(payload->'family_weights') = 'object' ORDER BY day DESC LIMIT 1
"""
_SHOCK_SQL = "SELECT payload FROM book_shadow_ledger WHERE day = $1::date AND kind = 'shock_catch_up'"


# A term may use only what was known at the close its forward return starts from. Until 24 Dec 2026 a row written the next day also saw divergences found
# after that close, which are made of the very move it is graded on. Rows without this mark are exploratory.
KNOWN_BY = "session_close"


def session_close(day: date) -> datetime:
    return datetime.combine(day, _HALF_DAY_CLOSE if _is_half_day(day) else SESSION_CLOSE, tzinfo=_eastern_tz())


class InteractionShadow:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                logger.info("Interaction shadow: %s", await self.run_once())
            except Exception as exc:
                swallowed("agents.interaction_shadow.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def _inputs(self, names: List[str], day: date) -> Dict[str, Any]:
        """Each source read on its own: a failed one leaves its inputs missing (None), and is counted."""
        out: Dict[str, Any] = {"div": {}, "gex": {}, "earn": [], "feat": defaultdict(dict), "bars": defaultdict(list), "gap": {},
                               "failed": []}
        for key, sql, args in (("div", _DIVERGENCE_SQL, (names, session_close(day))), ("gex", _CHAIN_SQL, (names, day)),
                               ("earn", _EARNINGS_SQL, (names, day)), ("feat", _FEATURES_SQL, (names, day)),
                               ("bars", _BARS_SQL, (names, day))):
            try:
                rows = await self.db.query(sql, *args) or []
            except Exception as exc:
                swallowed("agents.interaction_shadow.read", exc, logger, detail=key)
                out["failed"].append(key)
                continue
            for r in rows:
                if key == "div":
                    out["div"][r["ticker"]] = r
                elif key == "gex":
                    out["gex"][r["ticker"]] = r["net_gex"]
                elif key == "earn":
                    out["earn"].append((r["ticker"], r["report_date"]))
                elif key == "feat":
                    out["feat"][r["ticker"]][r["feature"]] = r["value"]
                else:
                    out["bars"][r["ticker"]].append((r["day"], r["open"], float(r["close"])))
        try:
            row = await self.db.query_one(_SHOCK_SQL, day)
            for s in ((row or {}).get("payload") or {}).get("signals") or []:
                out["gap"][str(s.get("ticker"))] = s.get("gap")
        except Exception as exc:
            swallowed("agents.interaction_shadow.read", exc, logger, detail="shock_catch_up")
            out["failed"].append("shock_catch_up")
        return out

    def _terms(self, names: Dict[str, int], inputs: Dict[str, Any], day: date) -> Dict[str, Any]:
        blackout = sf.blackout_symbols(day, inputs["earn"])
        terms: Dict[str, Dict[str, Optional[float]]] = {}
        for t in names:
            d = inputs["div"].get(t)
            # No divergence flagged is a small residual, not an unknown one; its catalyst state is "none flagged".
            residual = ish.signed_residual(d["ret"], d["z"]) if d else 0.0
            catalyst = bool(d and d["rule_id"] == "DIVERGENCE_NEWS") or inputs["feat"][t].get("fil_change") is not None
            on, multi = ish.overnight_and_multiday(inputs["bars"].get(t, []))
            terms[t] = ish.term_row(
                residual_z=residual, has_catalyst=catalyst, net_gex=inputs["gex"].get(t), in_blackout=blackout.get(t),
                overnight=on, multiday=multi, filing_change=inputs["feat"][t].get("fil_change"),
                insider_npr=inputs["feat"][t].get("ins_npr_182"), supply_gap=inputs["gap"].get(t))
        return terms

    async def _record(self, day: date, kind: str, payload: Dict[str, Any]) -> bool:
        try:
            done = await self.db.query_one(_COUNT_SQL, day, kind)
            if done and int(done.get("n") or 0) >= 1:
                return False
            await self.db.execute(_INSERT_SQL, day, kind, payload)
            return True
        except Exception as exc:
            swallowed("agents.interaction_shadow.write", exc, logger, detail=kind)
            return False

    async def grade_due(self, day: date) -> int:
        """Grade every stored signal day that now has FORWARD_SESSIONS sessions after it. Returns rows written."""
        try:
            pending = await self.db.query(_UNGRADED_SQL, day, GRADE_LOOKBACK_DAYS) or []
        except Exception as exc:
            swallowed("agents.interaction_shadow.read", exc, logger, detail="ungraded")
            return 0
        written = 0
        for row in pending:
            sig_day, terms = row["day"], (row["payload"] or {}).get("terms") or {}
            names = sorted(terms)
            try:
                with_market = names + [MARKET]
                base = {r["ticker"]: float(r["close"]) for r in await self.db.query(_BARS_SQL, with_market, sig_day) or []
                        if r["day"] == sig_day}
                after: Dict[str, List[float]] = defaultdict(list)
                for r in await self.db.query(_FORWARD_SQL, with_market, sig_day) or []:
                    after[r["ticker"]].append(float(r["close"]))
            except Exception as exc:
                swallowed("agents.interaction_shadow.read", exc, logger, detail="forward")
                continue
            if sum(1 for t in names if len(after.get(t, [])) >= ish.FORWARD_SESSIONS) < ish.MIN_NAMES_FOR_IC:
                continue                                              # not enough sessions have passed yet
            market = ish.forward_return(after.get(MARKET, []), base[MARKET]) if MARKET in base else None
            if market is None:
                swallowed("agents.interaction_shadow.grade", ValueError("no SPY forward window"), logger, detail=str(sig_day))
                continue                                              # an unadjusted grade would be the wrong grade
            raw_fwd = {t: ish.forward_return(after.get(t, []), base[t]) if t in base else None for t in names}
            fwd = {t: (r - market) if r is not None else None for t, r in raw_fwd.items()}
            ic = ish.grade(terms, fwd, (row["payload"] or {}).get("sides") or {})
            # Strategy-family weights on realised net-of-cost returns (shared/utils/regime_alpha.StrategyWeights), carried from the last
            # graded day. Recorded beside the IC; nothing reads them to size or gate anything.
            family_returns = tb.family_net_returns(terms, fwd, ra.FAMILIES)
            weights = await self._family_weights(sig_day, family_returns)
            if await self._record(sig_day, KIND_IC, {"forward_sessions": ish.FORWARD_SESSIONS, "market": MARKET, "known_by": (row["payload"] or {}).get("known_by"),
                                                     "adjusted_for_market": True, "within_side": True, "ic": ic,
                                                     "family_net_returns": {k: round(v, 6) for k, v in family_returns.items()},
                                                     "family_weights": weights}):
                written += 1
        return written

    async def _family_weights(self, sig_day: date, net_returns: Dict[str, float]) -> Optional[Dict[str, float]]:
        """The weights after this signal day's outcomes. None when the earlier state cannot be read: it is not restarted from equal weights."""
        try:
            previous = await self.db.query_one(_WEIGHTS_SQL, KIND_IC, sig_day)
        except Exception as exc:
            swallowed("agents.interaction_shadow.read", exc, logger, detail="family weights")
            return None
        stored = (previous or {}).get("w")
        stored = json.loads(stored) if isinstance(stored, str) else stored
        book = ra.StrategyWeights(weights=dict(stored)) if stored else ra.StrategyWeights()
        return {k: round(v, 6) for k, v in book.update(net_returns).items()}

    async def run_once(self, today: Optional[date] = None) -> Dict[str, Any]:
        stored = _loads(await self.raw.get(BOOK_KEY)) if self.raw is not None else None
        if not stored or not (stored.get("long") or stored.get("short")):
            return {"recorded": 0, "failed": 0, "why": "no stored book"}
        try:
            day = await last_session(self.db, today or datetime.now(timezone.utc).date())
        except Exception as exc:
            swallowed("agents.interaction_shadow.session", exc, logger)
            return {"recorded": 0, "failed": 1, "why": "session unreadable"}
        if day is None:
            return {"recorded": 0, "failed": 1, "why": "no completed session"}
        side: Dict[str, int] = {str(t).upper(): 1 for t in stored.get("long") or []}
        side.update({str(t).upper(): -1 for t in stored.get("short") or []})
        inputs = await self._inputs(sorted(side), day)
        graded = await self.grade_due(day)
        if inputs["failed"]:
            # The day's row is written once (ON CONFLICT DO NOTHING), so a row built on a failed read would stay wrong for
            # good. Not recorded; the next hourly pass tries again.
            return {"recorded": 0, "graded": graded, "failed": len(inputs["failed"]), "why": f"read failed: {inputs['failed']}",
                    "day": day.isoformat()}
        terms = await asyncio.to_thread(self._terms, side, inputs, day)
        coverage = {k: sum(1 for r in terms.values() if r.get(k) is not None) for k in ish.TERMS}
        # A name with no dealer gamma still gets its terms, without the gamma boost: the row says how many had one.
        gex_known = sum(1 for t in side if inputs["gex"].get(t) is not None)
        recorded = int(await self._record(day, KIND_TERMS, {
            "as_of": day.isoformat(), "known_by": KNOWN_BY, "emitted": False, "rebalanced_on": stored.get("rebalanced_on"),
            "sides": side, "terms": terms, "coverage": coverage, "gex_known": gex_known, "names": len(side)}))
        return {"recorded": recorded, "graded": graded, "day": day.isoformat(), "coverage": coverage}


__all__: List[str] = ["InteractionShadow"]
