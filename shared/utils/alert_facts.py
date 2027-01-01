"""
shared/utils/alert_facts.py

The facts behind a rule alert as fields: what was quoted, what came first and by how long, and how many separate observations there are.
Stored and sent as metrics_summary["evidence"]. Pure; no I/O.

Built 24 December 2026, because the scenario writer and the dashboard had only sentences to read. Consumers: services/reasoning and the
API gateway. Nothing here decides whether an alert fires or its tier. Two fields come from elsewhere: `rule_vs_earlier` from the daily rule
counts, and `rule_rarity`, added to the stored row minutes later (services/correlation/rarity_job.py).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence
from zoneinfo import ZoneInfo

from shared.utils import one_story
from shared.utils.feed_lateness import DATE_ONLY_TAG

KEY = "evidence"
VERSION = 1
_NY = ZoneInfo("America/New_York")


def _date_only(epoch: float) -> bool:
    """A time that is exactly midnight in UTC or New York is a date: filings and daily figures carry no hour."""
    at = datetime.fromtimestamp(epoch, tz=timezone.utc)
    return any((t.hour, t.minute, t.second, t.microsecond) == (0, 0, 0, 0) for t in (at, at.astimezone(_NY)))


def _epoch(event: Any) -> Optional[float]:
    if isinstance(event, Mapping):
        value = event.get("occurred_at_epoch")
        value = None if value is None else float(value)
    else:
        at = getattr(event, "occurred_at", None)
        value = None if at is None else (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).timestamp()
    if DATE_ONLY_TAG in ((event.get("tags") if isinstance(event, Mapping) else getattr(event, "tags", None)) or ()):
        return None                        # its time is when it arrived, not when it happened
    return None if value is None or _date_only(value) else value


epoch_of = _epoch          # also read by alert_titles.py


def _order(gaps: Sequence[float]) -> Optional[str]:
    if not gaps or all(g == 0 for g in gaps):
        return None
    if all(g <= 0 for g in gaps):
        return "evidence_first"
    return "trigger_first" if all(g >= 0 for g in gaps) else "mixed"


def build(trigger: Any, quoted: Sequence[Mapping[str, Any]], found: Sequence[one_story.Story], confidence_one_story: float,
          rule_vs_earlier: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
    """`quoted` are the events the alert's lines come from, in order; `found` is one_story.apart_from(trigger, all its evidence)."""
    start = _epoch(trigger)
    known = one_story.by_event(found)
    items: List[Dict[str, Any]] = []
    for event in quoted:
        story = known.get(str(event.get("event_id")))
        reports = story.reports if story else [event]
        times = [t for t in map(_epoch, reports) if t is not None]
        # A story began with its first report, whichever copy is quoted.
        gap = None if start is None or not times else round((min(times) - start) / 60.0, 1)
        items.append({"event_id": str(event.get("event_id")), "type": one_story.kind(event), "source": event.get("source"),
                      "story_id": next((i for i in map(one_story.story_id, [event, *reports]) if i), None), "copies": len(reports),
                      "minutes_from_trigger": gap})
    gaps = [i["minutes_from_trigger"] for i in items if i["minutes_from_trigger"] is not None]
    return {"v": VERSION, "items": items, "order": _order(gaps), "gap_minutes": min(map(abs, gaps)) if gaps else None,
            "distinct_events": len(found), "independent_sources": len({s.best.get("source") for s in found if s.best.get("source")}),
            "confidence_one_story": confidence_one_story, "rule_vs_earlier": dict(rule_vs_earlier) if rule_vs_earlier else None}


__all__ = ["KEY", "VERSION", "build", "epoch_of"]
