"""The database and Redis side of judging a model-written rule once (shared/utils/rule_trial.py, RULES_JUDGED_ONCE).

  trigger    the daily producer grades (grader.py)
  reads      the stored rules, their stock alerts, the results already given
  writes     rule_trial_alerts, because correlations keeps 90 days, and one trial_results row for each rule decided, never changed afterwards
  read by    everything that reads the producer grades; rule_agent.py removes the rules that failed or fire too rarely"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import producer_grades as pg, rule_trial as rt, trial_progress as tp
from shared.utils.quiet_failures import swallowed
from shared.utils.signal_store import PRODUCER_GRADES_KEY

logger = logging.getLogger("agents.rule_trials")

RULES_KEY = "sentinel:correlation:dynamic_rules"
_RECENT = f"""
    SELECT rule_id, primary_entity_id AS ticker, (detected_at AT TIME ZONE 'UTC')::date AS day, min(detected_at) AS at FROM correlations
    WHERE starts_with(rule_id, '{pg.SYNTH_PREFIX}') AND primary_entity_id ~ $1 GROUP BY 1, 2, 3
"""
COPY_SQL = f"INSERT INTO rule_trial_alerts (rule_id, ticker, day, at) {_RECENT} ON CONFLICT (rule_id, ticker, day) DO NOTHING"
# Both, so a reading that stores nothing sees the same alerts.
ALERTS_SQL = f"""
    SELECT rule_id, ticker, min(at) AS at FROM (SELECT rule_id, ticker, day, at FROM rule_trial_alerts UNION ALL {_RECENT}) a
    WHERE rule_id = ANY($2::text[]) GROUP BY rule_id, ticker, day
"""
# On any subject, stock or not.
FIRED_SQL = "SELECT DISTINCT rule_id FROM correlations WHERE rule_id = ANY($1::text[])"
DECIDED_SQL = f"SELECT rule_id, status, detail FROM trial_results WHERE starts_with(rule_id, '{pg.SYNTH_PREFIX}')"
_RESULT_SQL = """
    INSERT INTO trial_results (rule_id, counts_from, status, why, detail) VALUES ($1, $2::timestamptz, $3, $4, $5::jsonb)
    ON CONFLICT (rule_id, counts_from) DO NOTHING
"""
Moves = Callable[[str, Any, int], Optional[float]]


@dataclass
class Trials:
    rules: Dict[str, Mapping[str, Any]]                                     # every stored rule
    alerts: List[Mapping[str, Any]] = field(default_factory=list)           # of the undecided ones
    decided: Dict[str, Dict[str, Any]] = field(default_factory=dict)        # {rule id: {state, rows, days}}
    fired: frozenset = frozenset()                                          # the undecided ones that raised any alert


def _text(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


def _obj(v: Any) -> Dict[str, Any]:
    got = json.loads(v) if isinstance(v, (str, bytes)) else v
    return got if isinstance(got, dict) else {}


async def load(db: Any, raw: Any, ticker_re: str, store: bool = True) -> Trials:
    """`store` False reads the same and writes nothing (scripts/rule_judging_positions.py)."""
    rules: Dict[str, Mapping[str, Any]] = {}
    for rid, body in (await raw.hgetall(RULES_KEY) or {}).items():
        try:
            rules[_text(rid)] = _obj(body)
        except ValueError as exc:
            swallowed("agents.rule_trials.unparseable_rule", exc, logger, detail=_text(rid))
    if store:
        await db.execute(COPY_SQL, ticker_re)
    decided = {}
    for r in await db.query(DECIDED_SQL) or []:
        detail = _obj(r["detail"])
        decided[str(r["rule_id"])] = {"state": str(r["status"]), "rows": detail.get("rows") or {}, "days": int(detail.get("days") or 0)}
    waiting = sorted(set(rt.on_trial_rules(rules)) - set(decided))
    alerts = await db.query(ALERTS_SQL, ticker_re, waiting) or [] if waiting else []
    fired = await db.query(FIRED_SQL, waiting) or [] if waiting else []
    return Trials(rules, list(alerts), decided, frozenset(str(r["rule_id"]) for r in fired))


async def _keep(db: Any, trials: Trials, rid: str, state: str, why: str, rows: Mapping[str, Any], days: int, store: bool) -> None:
    """The result is stored before anything can read it. A write that fails stops the day's grades, and yesterday's stay."""
    detail = json.loads(json.dumps({"rows": rows, "days": days}, default=str))
    if store:
        await db.execute(_RESULT_SQL, rid, rt.born(trials.rules[rid]), state, why, detail)
    trials.decided[rid] = {"state": state, "rows": detail["rows"], "days": days}
    logger.info("Model-written rule %s: %s, %s", rid, state, why)


async def judge(db: Any, raw: Any, grades: Mapping[str, Any], trials: Trials, corr: Sequence[Mapping[str, Any]],
                headline_days: Mapping[int, Sequence[Tuple[str, Optional[float]]]], move: Moves, days: Sequence[date], store: bool = True) -> Dict[str, Any]:
    """The day's grades with each model-written rule judged at most once. `corr`: the alerts graded today, by the name they are graded under."""
    blob = await raw.get(PRODUCER_GRADES_KEY)
    shipped = {str(r["rule_name"]) for r in corr if not str(r["rule_name"]).startswith(pg.SYNTH_PREFIX)}
    for rid, (state, rows, n) in rt.kept_verdicts(trials.rules, _obj(blob) if blob else None, shipped).items():
        if rid not in trials.decided:
            await _keep(db, trials, rid, state, "read daily before 40 alert days counted; kept", rows, n, store)
    headlines: Dict[str, int] = {}
    for ticker, r in headline_days[5]:
        headlines[ticker] = headlines.get(ticker, 0) + (r is not None)
    by_rule: Dict[str, List[rt.Alert]] = {}
    for r in trials.alerts:
        t = str(r["ticker"]).upper()
        by_rule.setdefault(str(r["rule_id"]), []).append(
            rt.Alert(t, tp.when(r["at"]), (move(t, r["at"], 1), move(t, r["at"], 5)), headlines.get(t, 0) >= 3))
    live = rt.live_sessions(days, [tp.when(r["at"]) for r in list(corr) + trials.alerts])
    others: Dict[int, List[Tuple[str, str, str, Optional[float]]]] = {}
    progress: Dict[str, Dict[str, Any]] = {}
    for rid, rule in rt.on_trial_rules(trials.rules).items():
        if rid not in trials.decided:
            if rt.names_no_stock(rule, by_rule.get(rid, []), rid in trials.fired):
                progress[rid] = {"state": rt.NO_STOCK}
                continue
            at = rt.standing(rt.born(rule), by_rule.get(rid, []), days, live)
            progress[rid] = {"sessions": at.sessions, "days": at.days, "of": rt.JUDGE_DAYS}
            if at.state == rt.TOO_RARE:
                await _keep(db, trials, rid, rt.TOO_RARE, f"{at.days} alert days with known prices in {at.sessions} sessions", {}, at.days, store)
            elif at.state == "due":
                others = others or {k: [(str(r["rule_name"]), str(r["ticker"]).upper(), str(r["at"])[:10], move(str(r["ticker"]), r["at"], k))
                                         for r in corr] for k in (1, 5)}
                state, rows = rt.verdict(rid, at.judged_on, others, headline_days)
                await _keep(db, trials, rid, state, f"judged once on {at.days} alert days and {len(at.judged_on)} alerts", rows, at.days, store)
        state = trials.decided.get(rid, {}).get("state", rt.ON_TRIAL)
        if state == rt.PASSED and rid not in (grades.get("family_days") or {}):
            state = rt.QUIET
        progress[rid] = {**progress.get(rid, {}), "state": state}
    return {**rt.hold(grades, trials.decided), "rule_trials": progress}


async def decided_before(db: Any, rule_id: str) -> Optional[str]:
    """How this same rule was judged, or None."""
    rows = await db.query("SELECT status FROM trial_results WHERE rule_id = $1 LIMIT 1", rule_id) or []
    return str(rows[0]["status"]) if rows else None


__all__ = ["ALERTS_SQL", "COPY_SQL", "Trials", "decided_before", "judge", "load"]
