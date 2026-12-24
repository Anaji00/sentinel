"""Reads what the rule trials need from the database (24 Dec 2026). The arithmetic is in shared/utils/trial_progress.py.

Read by the daily grader, which stores a result once, by the rule scorecard page and by scripts/trial_checks.py."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional

from shared.utils import trial_progress as tp
from shared.utils.trial_register import TRIALS

ALERTS_SQL = """
    SELECT c.correlation_id::text AS correlation_id, c.rule_id, c.detected_at, c.primary_entity_id, c.code_version, c.code_settings
    FROM correlations c JOIN unnest($1::text[], $2::timestamptz[]) AS t(rule_id, since) ON c.rule_id = t.rule_id AND c.detected_at >= t.since
"""
CHECKS_SQL = """
    SELECT correlation_id::text AS correlation_id, rule_id, detected_at, primary_entity_id, code_version, code_settings, verdict FROM trial_checks
"""
RESULTS_SQL = "SELECT rule_id, counts_from, status, why FROM trial_results"


async def alerts_and_checks(db: Any) -> tuple[Dict[str, List[Mapping[str, Any]]], Dict[str, Mapping[str, Any]]]:
    """Alerts by rule since each count began, and the hand checks by alert id. A checked alert older than the 90 days the alerts table keeps
    is read from its check, so the sample does not move as rows expire."""
    rows = await db.query(ALERTS_SQL, [t.rule_id for t in TRIALS], [t.counts_from for t in TRIALS]) or []
    checks = {str(r["correlation_id"]): r for r in await db.query(CHECKS_SQL) or []}
    by_id = {**checks, **{str(r["correlation_id"]): r for r in rows}}
    by_rule: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for r in by_id.values():
        by_rule[str(r["rule_id"])].append(r)
    return by_rule, checks


async def read_trials(db: Any, readings: Optional[Mapping[str, Any]], now: datetime) -> List[Dict[str, Any]]:
    """Every trial's row, in register order. `readings`: the grader's last price, timing and release readings, by rule id."""
    by_rule, checks = await alerts_and_checks(db)
    stored: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for r in await db.query(RESULTS_SQL) or []:
        stored[str(r["rule_id"])].append(r)
    return [tp.progress(t, by_rule, checks, now, (readings or {}).get(t.rule_id), stored[t.rule_id]) for t in TRIALS]


__all__ = ["ALERTS_SQL", "CHECKS_SQL", "RESULTS_SQL", "alerts_and_checks", "read_trials"]
