"""The daily reading of the rule trials (24 Dec 2026; shared/utils/trial_register.py has the marks).

  trigger    the grader's daily pass (services/agents/grader.py)
  reads      alerts, nightly match counts, market days and releases since each trial's count began
  writes     the readings, kept with the producer grades, and one trial_results row when a trial is decided; never changed afterwards
  consumers  the rule scorecard page; nothing switches a rule off and nothing that trades reads it

No model call."""
from __future__ import annotations

import json
import logging
from collections import defaultdict
from datetime import datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import trial_progress as tp
from shared.utils.quiet_failures import swallowed
from shared.utils.trial_reader import read_trials
from shared.utils.trial_register import CAP_SESSIONS, TRIALS, Trial

logger = logging.getLogger("agents.trials")

Ratio = Callable[[str, Any], Optional[float]]

# One alert per stock, rule and day, as the producer grades count them.
PRICE_ALERTS_SQL = """
    SELECT c.rule_id, upper(c.primary_entity_id) AS ticker, min(c.detected_at) AS at
    FROM correlations c JOIN unnest($1::text[], $2::timestamptz[]) AS t(rule_id, since) ON c.rule_id = t.rule_id AND c.detected_at >= t.since
    WHERE c.primary_entity_id ~ $3
    GROUP BY 1, 2, date(c.detected_at)
"""
_TIMING_SQL = """
    SELECT day, rule_id, rule_name, triggers, matched, matched_placebo, matched_both, unread FROM rule_placebo_daily
    WHERE rule_id = ANY($1::text[]) AND day >= $2::date ORDER BY day
"""
_MARKET_DAYS_SQL = """
    SELECT occurred_at AS at FROM events
    WHERE type = 'market_anomaly' AND occurred_at >= $1::timestamptz AND tags @> ARRAY['market_day']
"""
_RELEASES_SQL = "SELECT DISTINCT occurred_at AS at FROM events WHERE type = 'macro_release' AND occurred_at >= $1::timestamptz - INTERVAL '1 day'"
_RESULT_SQL = """
    INSERT INTO trial_results (rule_id, counts_from, status, why, detail) VALUES ($1, $2::timestamptz, $3, $4, $5::jsonb)
    ON CONFLICT (rule_id, counts_from) DO NOTHING
"""


def of_kind(kind: str) -> List[Trial]:
    return [t for t in TRIALS if t.kind == kind]


async def price_alerts(db: Any, ticker_re: str) -> List[Mapping[str, Any]]:
    trials = of_kind("price")
    return await db.query(PRICE_ALERTS_SQL, [t.rule_id for t in trials], [t.counts_from for t in trials], ticker_re) or []


async def readings(db: Any, prices: Sequence[Mapping[str, Any]], baseline: Sequence[Tuple[str, Optional[float]]], ratio: Ratio,
                   now: datetime) -> Dict[str, Dict[str, Any]]:
    """The price, timing and release readings by rule id. Each kind is contained, so one failure leaves the others."""
    out: Dict[str, Dict[str, Any]] = {}
    try:
        by_rule: Dict[str, List[Tuple[str, datetime, Optional[float]]]] = defaultdict(list)
        for r in prices:
            by_rule[str(r["rule_id"])].append((str(r["ticker"]), tp.when(r["at"]), ratio(str(r["ticker"]), r["at"])))
        out.update({t.rule_id: tp.price_reading(by_rule[t.rule_id], baseline, need_days=t.days, paired_by_day=t.paired_by_day)
                    for t in of_kind("price")})
    except Exception as exc:
        swallowed("agents.trials.price", exc, logger)
    try:
        timing = of_kind("timing")
        rows = await db.query(_TIMING_SQL, [t.rule_id for t in timing], min(tp.ny_day(t.counts_from) for t in timing)) or []
        out.update({t.rule_id: tp.timing_reading(t, rows) for t in timing})
    except Exception as exc:
        swallowed("agents.trials.timing", exc, logger)
    try:
        for t in of_kind("release"):
            days = [r["at"] for r in await db.query(_MARKET_DAYS_SQL, t.counts_from) or []]
            releases = [r["at"] for r in await db.query(_RELEASES_SQL, t.counts_from) or []]
            out[t.rule_id] = tp.release_reading(days, releases, tp.sessions_since(t.counts_from, now)[:CAP_SESSIONS])
    except Exception as exc:
        swallowed("agents.trials.release", exc, logger)
    return out


async def store_results(db: Any, got: Mapping[str, Any], now: datetime) -> int:
    """One row for each trial decided today. A row already there is kept: a trial is read once."""
    decided = [p for p in await read_trials(db, got, now) if p["status"] in tp.FINAL]
    stored = 0
    for p in decided:
        try:
            await db.execute(_RESULT_SQL, p["rule_id"], tp.when(p["counts_from"]), p["status"], p["why"], json.loads(json.dumps(p, default=str)))
            stored += 1
        except Exception as exc:                 # read again tomorrow; the other trials' results are kept today
            swallowed("agents.trials.store_result", exc, logger, detail=p["rule_id"])
    return stored


__all__ = ["PRICE_ALERTS_SQL", "of_kind", "price_alerts", "readings", "store_results"]
