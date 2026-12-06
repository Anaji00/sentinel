"""Alerts resting on the same evidence: three or more rule families alert on one subject within an hour and share a source event.

Version 2 (5 Dec 2026): two families made 50 findings a day against a cap of 10; three or more made 11.
They are one observation, so their agreement is not a second opinion. One finding per subject and day. Pure; no I/O."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Set, Tuple
from zoneinfo import ZoneInfo

from shared.patterns.base import Finding, Inputs, Pattern, Query, rows_of
from shared.utils.producer_grades import rule_family

NY = ZoneInfo("America/New_York")
WITHIN = timedelta(minutes=60)
MIN_FAMILIES = 3
PER_SUBJECT = 200                # the newest alerts of one subject compared; keeps a flooded subject cheap

_ALERTS_SQL = """
    SELECT rule_name, primary_entity_id AS t, detected_at AS at, trigger_event_id::text AS trigger, supporting_event_ids::text[] AS supporting
    FROM correlations
    WHERE detected_at > $1 AND alert_tier >= 2 AND primary_entity_id IS NOT NULL
      AND rule_id NOT LIKE 'PATTERN\\_%' AND rule_id <> 'THEME_FOLLOWUP'
"""


def _at(x: Any) -> datetime:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def _evidence(r: Mapping[str, Any]) -> Set[str]:
    return {str(i) for i in [r.get("trigger"), *(r.get("supporting") or [])] if i}


def detect(inputs: Inputs) -> List[Finding]:
    by_subject: Dict[str, List[Tuple[datetime, str, Set[str]]]] = {}
    for r in rows_of(inputs, "alerts"):
        by_subject.setdefault(str(r["t"]), []).append((_at(r["at"]), rule_family(str(r["rule_name"])), _evidence(r)))
    found: Dict[Tuple[str, date], Tuple[Set[str], Set[str]]] = {}
    for subject, alerts in by_subject.items():
        alerts.sort(key=lambda a: a[0])
        alerts = alerts[-PER_SUBJECT:]
        for i, (at, family, ids) in enumerate(alerts):
            for later_at, other, other_ids in alerts[i + 1:]:
                if later_at - at > WITHIN:
                    break
                shared = ids & other_ids
                if other != family and shared:
                    families, events = found.setdefault((subject, later_at.astimezone(NY).date()), (set(), set()))
                    families.update((family, other))
                    events.update(shared)
    found = {k: v for k, v in found.items() if len(v[0]) >= MIN_FAMILIES}
    ranked = sorted(found.items(), key=lambda kv: (-len(kv[1][0]), -len(kv[1][1]), kv[0]))
    return [Finding(
        subject=subject, session=day, headline=f"Alerts resting on the same evidence: {len(families)} rule families on {subject} are one observation",
        cause=["Families: " + "; ".join(sorted(families)) + ".", f"They share {len(events)} source event(s) within an hour of each other."],
        numbers={"families": sorted(families), "shared_events": len(events)}, evidence_ids=sorted(events),
    ) for (subject, day), (families, events) in ranked]


PATTERN = Pattern(
    id="sys_echo", version=2, title="Alerts resting on the same evidence", claim="operational", daily_cap=10, detect=detect, every_minutes=180,
    queries=(Query("alerts", _ALERTS_SQL, 2),),
)
