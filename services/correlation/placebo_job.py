"""Once a day: how often each correlation rule matches, and how often the same triggers match the evidence of a week or more earlier
(shared/utils/rule_placebo.py; table rule_placebo_daily).

Both sides are read from the events table by the engine's own rule evaluator, over events that arrived in time to be correlated live, so
they differ only in when the evidence happened. Record only: no alert, no model call, no key claimed. One trigger per stock, up to
MAX_TRIGGERS a rule. News added from the Alpaca stream is judged by when it was stored, like any other event.
PLACEBO_COUNTS=0 turns it off."""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence

from services.correlation.event_store import DEEP_WINDOW_JOIN_FACTOR, DEEP_WINDOW_MAX_ROWS, EventStore, _select_diverse_evidence
from shared.models import NormalizedEvent
from shared.models.events import move_pct_sql
from shared.utils import code_version, correlation_switches, feed_lateness, rule_placebo
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("correlation.placebo")

START_DELAY_SEC = 1800
INTERVAL_SEC = 3600
READY_HOUR_UTC = 2                 # yesterday's late events have arrived by then
MAX_TRIGGERS = 60
PAUSE_SEC = 0.05                   # between triggers: the engine's own reads come first
MAX_TRIES = 3
_PAYLOADS = ("financial_data", "crypto_data")

EVENT_COLUMNS = ("event_id::text AS event_id, type, occurred_at, collected_at, source, primary_entity_id, primary_entity_name, primary_entity_type, "
                 "headline, summary, region, latitude, longitude, tags, named_entities, anomaly_score, " + ", ".join(_PAYLOADS))

_DONE_SQL = "SELECT rule_id FROM rule_placebo_daily WHERE day = $1::date"
_INSERT_SQL = """
    INSERT INTO rule_placebo_daily (day, rule_id, rule_name, shift_days, triggers, matched, matched_placebo, matched_both, unread, settings, code_version)
    VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (day, rule_id) DO NOTHING
"""


class _CountingDb:
    """The store answers a failed read with no rows, which here would count as "did not match"; this remembers that one failed."""

    def __init__(self, db: Any) -> None:
        self._db, self.failed = db, 0

    async def query(self, *args: Any) -> Any:
        try:
            return await self._db.query(*args)
        except BaseException:              # a timeout reaches here as a cancellation
            self.failed += 1
            raise


class ReplayStore(EventStore):
    """Reads a clause's evidence as it stood at `at`, or `shift` seconds earlier and dated as if it were then."""

    def __init__(self, db: Any, at: float, shift: float, admitted: str) -> None:
        super().__init__(None, db)
        self._at, self._shift, self._admitted = at, shift, admitted

    async def get_recent(self, event_types: List[str], exclude_event_id: Optional[str] = None, hours: float = 48, limit: int = 50,
                         after_epoch: Optional[float] = None, before_epoch: Optional[float] = None,
                         keep: Optional[Callable[[Dict], bool]] = None, keep_before_cut: bool = False, **filters: Any) -> List[Dict]:
        joined = keep is not None and keep_before_cut
        rows = await self._deep_window(
            event_types, exclude_event_id=exclude_event_id, only_where=self._admitted,
            older_than=self._at - self._shift, newer_than=self._at - self._shift - hours * 3600,
            after_epoch=None if after_epoch is None else after_epoch - self._shift,
            before_epoch=None if before_epoch is None else before_epoch - self._shift,
            max_rows=DEEP_WINDOW_MAX_ROWS * (DEEP_WINDOW_JOIN_FACTOR if joined else 1), **filters)
        for r in rows:
            r["occurred_at_epoch"] += self._shift
        return _select_diverse_evidence([r for r in rows if keep(r)] if joined else rows, limit)


def triggers_query(rule: Mapping[str, Any], day: date, admitted: str) -> tuple:
    """(sql, parameters) for one random trigger per subject that this rule would have looked at on `day`."""
    cond = rule.get("conditions") or {}
    kinds = rule.get("trigger_event_type")
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    params: List[Any] = [[kinds] if isinstance(kinds, str) else list(kinds or []), start, start + timedelta(days=1),
                         float(cond.get("min_anomaly") or 0.0)]
    where = ["type = ANY($1::text[])", "occurred_at >= $2", "occurred_at < $3", "COALESCE(anomaly_score, 0) >= $4", admitted]
    for key, sql in (("tags_all", "tags @> {}::text[]"), ("tags_none", "NOT (COALESCE(tags, '{{}}') && {}::text[])"),
                     ("region", "region = ANY({}::text[])")):
        if cond.get(key):
            params.append([cond[key]] if isinstance(cond[key], str) else list(cond[key]))
            where.append(sql.format(f"${len(params)}"))
    if cond.get("min_abs_move_pct"):
        params.append(float(cond["min_abs_move_pct"]))
        where.append(f"ABS({move_pct_sql()}) >= ${len(params)}")
    subject = "COALESCE(primary_entity_id, event_id::text)"
    return f"""
        SELECT * FROM (
            SELECT DISTINCT ON ({subject}) {EVENT_COLUMNS}
            FROM events WHERE {" AND ".join(where)}
            ORDER BY {subject}, md5(event_id::text)
        ) one ORDER BY md5(event_id) LIMIT {MAX_TRIGGERS}
    """, params


def to_event(row: Mapping[str, Any]) -> NormalizedEvent:
    data = {k: v for k, v in dict(row).items() if v is not None and not k.startswith("primary_entity_")}
    for name in _PAYLOADS:
        if isinstance(data.get(name), str):
            data[name] = json.loads(data[name])
    if row.get("primary_entity_id"):
        data["primary_entity"] = {"id": row["primary_entity_id"], "name": row.get("primary_entity_name") or row["primary_entity_id"],
                                  "type": row.get("primary_entity_type") or "unknown"}
    return NormalizedEvent.model_validate(data)


async def replay_matches(db: Any, evaluate: Callable[..., Awaitable[Any]], event: NormalizedEvent, rule: Mapping[str, Any], shift: float,
                         admitted: str) -> Optional[bool]:
    """Whether the rule matches; None when a read failed, so a slow database is not counted as "did not match"."""
    counting = _CountingDb(db)
    matched: List[str] = []
    await evaluate(event, ReplayStore(counting, event.occurred_at.timestamp(), shift, admitted), rules=[rule], matched=matched)
    return None if counting.failed else bool(matched)


class PlaceboJob:
    def __init__(self, db: Any, evaluate: Callable[..., Awaitable[Any]], rules: Callable[[], Sequence[Mapping[str, Any]]],
                 max_age_sec: int = 900) -> None:
        self.db, self.evaluate, self.rules, self.max_age_sec = db, evaluate, rules, max_age_sec
        code_version.matching_code()                          # read now: after a pull the files are newer than the running code
        self._tries: Dict[tuple, int] = {}

    async def run(self) -> None:
        if os.getenv("PLACEBO_COUNTS", "1").strip() == "0":
            return
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                now = datetime.now(timezone.utc)
                if now.hour >= READY_HOUR_UTC:
                    out = await self.run_once(now.date() - timedelta(days=1))
                    if out["rules"]:
                        logger.info("Rule placebo counts: %s", out)
            except Exception as exc:
                swallowed("correlation.placebo.pass", exc, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def run_once(self, day: date) -> Dict[str, Any]:
        """Counts every rule that has no row for the day yet, so a restart carries on and a finished day costs one read."""
        self._tries = {k: n for k, n in self._tries.items() if k[0] == day}
        done = {str(r["rule_id"]) for r in await self.db.query(_DONE_SQL, day) or []}
        counted = 0
        for rule in self.rules():
            rule_id = str(rule.get("rule_id") or "")
            if not rule_id or rule_id in done or not rule.get("correlations") or self._tries.get((day, rule_id), 0) >= MAX_TRIES:
                continue
            try:
                await self._count(rule_id, rule, day)
                counted += 1
            except Exception as exc:
                self._tries[(day, rule_id)] = self._tries.get((day, rule_id), 0) + 1
                swallowed("correlation.placebo.rule", exc, logger, detail=rule_id)
                if self._tries[(day, rule_id)] >= MAX_TRIES:
                    dropped("correlation.placebo.parked", "a rule could not be counted for this day", logger, detail=f"{day} {rule_id}")
        return {"day": day.isoformat(), "rules": counted}

    async def _count(self, rule_id: str, rule: Mapping[str, Any], day: date) -> None:
        late = correlation_switches.on(correlation_switches.LATE_FEEDS)
        admitted = feed_lateness.admitted_sql(self.max_age_sec, late, correlation_switches.on(correlation_switches.LATE_RADAR))
        sql, params = triggers_query(rule, day, admitted)
        rows = await self.db.query(sql, *params) or []
        weeks = rule_placebo.shift_days(rule)
        # The row says which switches it was counted under: a change of switch starts a new series.
        settings = ",".join(n for n in correlation_switches.ALL if correlation_switches.on(n)) or "none"
        real = placebo = both = unread = 0
        for row in rows:
            try:
                event = to_event(row)
            except ValueError as exc:
                swallowed("correlation.placebo.trigger", exc, logger, detail=rule_id)
                unread += 1
                continue
            sides = [await replay_matches(self.db, self.evaluate, event, rule, shift, admitted) for shift in (0.0, weeks * 86400.0)]
            if None in sides:
                unread += 1
                continue
            real += bool(sides[0])
            placebo += bool(sides[1])
            both += bool(sides[0] and sides[1])
            await asyncio.sleep(PAUSE_SEC)
        if unread * 2 > len(rows):
            raise RuntimeError(f"{unread} of {len(rows)} triggers could not be read")          # tried again, not recorded as a quiet day
        await self.db.execute(_INSERT_SQL, day, rule_id, str(rule.get("rule_name") or rule_id), weeks, len(rows) - unread, real, placebo,
                              both, unread, settings, code_version.of_rule(rule))


__all__ = ["EVENT_COLUMNS", "PlaceboJob", "ReplayStore", "replay_matches", "to_event", "triggers_query"]
