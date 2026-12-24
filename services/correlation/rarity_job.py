"""Whether each rule alert was unusual for its stock (shared/utils/rule_rarity.py; table correlation_rarity, 24 Dec 2026).

  trigger    every INTERVAL_SEC, stored rule alerts of the last day that have no row yet, newest first, MAX_PER_PASS at a time
  reads      the engine's own evaluator on the events table (services/correlation/placebo_job.py ReplayStore): once at the alert's own time, to
             confirm that a replay finds the match, then once for each earlier week whose feeds were up
  writes     one row per alert, with a shadow ranking score that nothing ranks by (shared/utils/alert_shadow_rank.py),
             and metrics_summary.evidence.rule_rarity on the alert when at least one week could be judged
  consumers  the scenario prompt and the dashboard, as context; no tier, confidence, gate or order reads it

No model call, no alert and no key claimed. RULE_RARITY=0 turns it off."""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence

from services.correlation.placebo_job import EVENT_COLUMNS, replay_matches, to_event
from shared.models import NormalizedEvent
from shared.utils import alert_shadow_rank, code_version, correlation_switches, feed_lateness, rule_placebo, rule_rarity
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("correlation.rarity")

START_DELAY_SEC = 300
INTERVAL_SEC = 60
MAX_PER_PASS = 20
PAUSE_SEC = 0.05                   # between reads: the engine's own come first
MAX_TRIES = 3
CHECKS_EVERY_SEC = 3600
CHECK_DAYS = 14

# Three minutes old, so that the enrichment writer has stored the evidence the engine read from memory.
_PENDING_SQL = """
    SELECT c.correlation_id::text AS correlation_id, c.rule_id, c.rule_name, c.primary_entity_id, c.detected_at, c.trigger_event_id::text AS trigger_event_id,
           c.confidence_score, c.metrics_summary->'evidence' AS evidence
    FROM correlations c
    WHERE c.detected_at > NOW() - INTERVAL '24 hours' AND c.detected_at < NOW() - INTERVAL '3 minutes'
      AND c.rule_id = ANY($1::text[]) AND c.trigger_event_id IS NOT NULL
      AND c.metrics_summary ? 'evidence'
      AND NOT EXISTS (SELECT 1 FROM correlation_rarity r WHERE r.correlation_id = c.correlation_id)
      AND NOT (c.correlation_id::text = ANY($2::text[]))
    ORDER BY c.detected_at DESC LIMIT $3
"""
_TRIGGER_SQL = f"""
    SELECT {EVENT_COLUMNS} FROM events
    WHERE event_id = $1::uuid AND occurred_at > $2::timestamptz - INTERVAL '2 days' AND occurred_at < $2::timestamptz + INTERVAL '1 hour' LIMIT 1
"""
# One index probe an hour, not a count of the rows.
_HOURS_SQL = """
    SELECT count(*) AS hours FROM generate_series($2::timestamptz, $3::timestamptz - INTERVAL '1 hour', INTERVAL '1 hour') h
    WHERE EXISTS (SELECT 1 FROM events WHERE type = ANY($1::text[]) AND occurred_at >= h AND occurred_at < h + INTERVAL '1 hour')
"""
_INSERT_SQL = """
    INSERT INTO correlation_rarity (correlation_id, rule_id, rule_name, primary_entity_id, detected_at, replayed, weeks_matched, weeks_checked, settings,
                                    confidence, shadow_score, shadow_version, code_version)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) ON CONFLICT (correlation_id) DO NOTHING
"""
# Only this one field, so a reading that another service adds to the alert meanwhile is kept.
_ATTACH_SQL = """
    UPDATE correlations SET metrics_summary = jsonb_set(metrics_summary, '{evidence,rule_rarity}',
           jsonb_build_object('weeks_matched', $2::int, 'weeks_checked', $3::int))
    WHERE correlation_id = $1::uuid AND jsonb_typeof(metrics_summary->'evidence') = 'object'
"""
_CHECKS_SQL = """
    SELECT rule_id, rule_name, triggers, matched, matched_placebo, matched_both, unread FROM rule_placebo_daily
    WHERE day > CURRENT_DATE - $1::int AND day >= $2::date AND settings = $3
"""


def settings_now() -> str:
    return ",".join(n for n in correlation_switches.ALL if correlation_switches.on(n)) or "none"


def _when(value: Any) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))      # the store returns times as text


class RarityJob:
    def __init__(self, db: Any, evaluate: Callable[..., Awaitable[Any]], rules: Callable[[], Sequence[Mapping[str, Any]]],
                 max_age_sec: int = 900) -> None:
        self.db, self.evaluate, self.rules, self.max_age_sec = db, evaluate, rules, max_age_sec
        code_version.matching_code()                          # read now: after a pull the files are newer than the running code
        self._tries: Dict[str, int] = {}
        self._hours: Dict[tuple, int] = {}
        self._vs_earlier: Dict[str, Dict[str, Any]] = {}

    def vs_earlier(self, rule_id: str) -> Optional[Dict[str, Any]]:
        """How often the rule matches at all, against earlier evidence, from the daily counts. None until enough triggers were checked."""
        return self._vs_earlier.get(rule_id)

    async def run(self) -> None:
        checked_at = float("-inf")
        clock = asyncio.get_running_loop().time
        started = clock()
        while True:
            try:
                if clock() - checked_at >= CHECKS_EVERY_SEC:
                    checked_at = clock()
                    await self.read_checks()
                if os.getenv("RULE_RARITY", "1").strip() != "0" and clock() - started >= START_DELAY_SEC:
                    out = await self.run_once()
                    if out["alerts"]:
                        logger.info("Rule rarity: %s", out)
            except Exception as exc:
                swallowed("correlation.rarity.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def read_checks(self) -> None:
        rows = await self.db.query(_CHECKS_SQL, CHECK_DAYS, rule_rarity.SERIES_START.date(), settings_now()) or []
        self._vs_earlier = {
            t["rule_id"]: {"matched_pct": round(100.0 * t["matched"] / t["triggers"], 1),
                           "earlier_pct": round(100.0 * t["matched_placebo"] / t["triggers"], 1), "triggers": t["triggers"], "days": t["days"]}
            for t in rule_placebo.summary(rows) if t["triggers"] >= rule_placebo.MIN_DISAGREE}

    async def run_once(self) -> Dict[str, int]:
        rules = {str(r["rule_id"]): r for r in self.rules() if r.get("rule_id") and r.get("correlations")}
        parked = [c for c, n in self._tries.items() if n >= MAX_TRIES]
        rows = await self.db.query(_PENDING_SQL, sorted(rules), parked, MAX_PER_PASS) or []
        done = judged = 0
        for row in rows:
            key = str(row["correlation_id"])
            try:
                judged += await self._check(row, rules[str(row["rule_id"])])
                self._tries.pop(key, None)
                done += 1
            except Exception as exc:
                self._tries[key] = self._tries.get(key, 0) + 1
                swallowed("correlation.rarity.alert", exc, logger, detail=f"{row['rule_id']} {key}")
                if self._tries[key] >= MAX_TRIES:
                    dropped("correlation.rarity.parked", "an alert's rarity could not be read", logger, detail=f"{row['rule_id']} {key}")
        if len(self._tries) > 1000:          # a day's alerts leave the query on their own
            self._tries = dict(list(self._tries.items())[-500:])
        if len(self._hours) > 2000:
            self._hours.clear()
        return {"alerts": len(rows), "stored": done, "judged": judged}

    async def _check(self, row: Mapping[str, Any], rule: Mapping[str, Any]) -> bool:
        detected_at = _when(row["detected_at"])
        found = await self.db.query(_TRIGGER_SQL, str(row["trigger_event_id"]), detected_at) or []
        if not found:
            raise LookupError("the trigger event is not stored")
        event = to_event(found[0])
        weeks: List[Optional[bool]] = []
        # A replay that misses its own match cannot say that an earlier week would not have matched.
        replayed = await self._matches(event, rule, 0)
        if replayed:
            for days in rule_rarity.earlier_shifts(rule):
                weeks.append(await self._matches(event, rule, days) if await self._feeds_were_up(event, rule, days) else None)
                await asyncio.sleep(PAUSE_SEC)
        got = rule_rarity.result(weeks)
        evidence = row.get("evidence")
        ranked = alert_shadow_rank.score(got["weeks_matched"], got["weeks_checked"], json.loads(evidence) if isinstance(evidence, str) else evidence)
        await self.db.execute(_INSERT_SQL, str(row["correlation_id"]), str(row["rule_id"]), str(row.get("rule_name") or row["rule_id"]),
                              row.get("primary_entity_id"), detected_at, replayed, got["weeks_matched"], got["weeks_checked"], settings_now(),
                              row.get("confidence_score"), ranked, None if ranked is None else alert_shadow_rank.VERSION, code_version.of_rule(rule))
        if got["weeks_checked"]:
            await self.db.execute(_ATTACH_SQL, str(row["correlation_id"]), got["weeks_matched"], got["weeks_checked"])
        return bool(got["weeks_checked"])

    async def _matches(self, event: NormalizedEvent, rule: Mapping[str, Any], days: int) -> bool:
        admitted = feed_lateness.admitted_sql(self.max_age_sec, correlation_switches.on(correlation_switches.LATE_FEEDS),
                                              correlation_switches.on(correlation_switches.LATE_RADAR))
        got = await replay_matches(self.db, self.evaluate, event, rule, days * 86400.0, admitted)
        if got is None:
            raise ConnectionError("a read failed or timed out")
        return got

    async def _feeds_were_up(self, event: NormalizedEvent, rule: Mapping[str, Any], days: int) -> bool:
        """Whether every clause's feeds were storing events in the earlier window: a week the host was off is not a week without a match."""
        end = event.occurred_at.replace(minute=0, second=0, microsecond=0)
        for clause in rule.get("correlations") or []:
            hours = max(1, int(float(clause.get("hours") or 48)))
            then = end - timedelta(days=days)
            if then - timedelta(hours=hours) < rule_rarity.SERIES_START:
                return False
            kinds = tuple(sorted(clause.get("event_types") or []))
            if kinds and not rule_rarity.covered(await self._hours_up(kinds, hours, end), await self._hours_up(kinds, hours, then)):
                return False
        return True

    async def _hours_up(self, kinds: tuple, hours: int, end: datetime) -> int:
        key = (kinds, hours, end)
        if key not in self._hours:
            rows = await self.db.query(_HOURS_SQL, list(kinds), end - timedelta(hours=hours), end) or []
            self._hours[key] = int(rows[0]["hours"]) if rows else 0
        return self._hours[key]


__all__ = ["RarityJob", "settings_now"]
