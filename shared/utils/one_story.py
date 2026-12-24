"""
shared/utils/one_story.py

Which of an alert's events are copies of one story. Pure; no I/O.

Built 24 December 2026: one report carried by three feeds counted as three independent sources, and could fill three of the four lines an
alert quotes. Two reports are one story when enrichment gave them the same `story_id`. Where either has none, near-identical titles with
the same figures are; the limit is the one enrichment uses for copied wire text (shared/utils/corroboration.py).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional

from shared.utils.corroboration import SYNDICATION_THRESHOLD, similarity, tokenize

RED_FLAGS = "sec_red_flags"
STORY_TYPES = frozenset({"headline", "social_signal"})
_FIGURES = re.compile(r"\d+(?:[.,]\d+)*")


def _get(event: Any, name: str) -> Any:
    return event.get(name) if isinstance(event, Mapping) else getattr(event, name, None)


def kind(event: Any) -> str:
    value = _get(event, "type") or _get(event, "event_type")
    return str(getattr(value, "value", value) or "")


def story_id(event: Any) -> Optional[str]:
    return str(_get(event, "story_id") or "").strip() or None


def _score(event: Any) -> float:
    value = _get(event, "anomaly_score")
    value = _get(event, "score") if value is None else value
    return float(value) if isinstance(value, (int, float)) else 0.0


@dataclass
class Story:
    """One observation: its strongest report, and every report of it."""
    best: Any
    reports: List[Any]
    title: frozenset
    figures: tuple
    ids: set

    def has(self, event: Any, title: frozenset, figures: tuple) -> bool:
        own = story_id(event)
        if own and self.ids:
            return own in self.ids          # enrichment looked at both: near-identical titles may still say opposite things
        return figures == self.figures and similarity(title, self.title) >= SYNDICATION_THRESHOLD


def _new(event: Any) -> Story:
    text = str(_get(event, "headline") or "")
    own = story_id(event)
    return Story(event, [event], tokenize(text), tuple(sorted(_FIGURES.findall(text))), {own} if own else set())


def _filing(event: Any) -> Optional[tuple]:
    """(company, second it was accepted) of a filing; None for anything else."""
    if kind(event) != "filing":
        return None
    entity, at = _get(event, "entity_id"), _get(event, "occurred_at_epoch")
    if not isinstance(event, Mapping):
        subject, when = _get(event, "primary_entity"), _get(event, "occurred_at")
        entity, at = getattr(subject, "id", None), when.timestamp() if when else None
    return (str(entity).upper(), int(at)) if entity and at is not None else None


def one_filing(events: Iterable[Any]) -> List[Any]:
    """The events without a red flag that repeats a filing also listed: a flagged 8-K arrives as the filing and as the flag, from two sources
    and with the same acceptance time, and is one observation (24 Dec 2026)."""
    listed = list(events)
    filings = {_filing(e) for e in listed if _get(e, "source") != RED_FLAGS} - {None}
    return [e for e in listed if _get(e, "source") != RED_FLAGS or _filing(e) not in filings]


def stories(events: Iterable[Any]) -> List[Story]:
    """The events with copies of one story merged, in the order each was first met. Anything but a story stands for itself, and an event
    listed twice (two clauses found it) is listed once."""
    out: List[Story] = []
    seen: set = set()
    for event in one_filing(events):
        event_id = _get(event, "event_id")
        if event_id is not None and event_id in seen:
            continue
        seen.add(event_id)
        fresh = _new(event)
        same = None
        if kind(event) in STORY_TYPES:
            same = next((s for s in out if kind(s.best) in STORY_TYPES and s.has(event, fresh.title, fresh.figures)), None)
        if same is None:
            out.append(fresh)
            continue
        same.reports.append(event)
        same.ids |= fresh.ids
        if _score(event) > _score(same.best):
            same.best = event
    return out


def apart_from(trigger: Any, events: Iterable[Any]) -> List[Story]:
    """`stories`, without the trigger's own: another feed's copy of the headline that raised the alert is not evidence for it."""
    own = kind(trigger) in STORY_TYPES
    merged = stories([trigger, *events] if own else events)
    return merged[1:] if own else merged


def quotable(trigger: Any, events: Iterable[Any]) -> List[Any]:
    """One report of each story. When every event is a copy of the trigger there is nothing else to quote, so one copy is kept."""
    listed = list(events)
    return [s.best for s in apart_from(trigger, listed)] or [s.best for s in stories(listed)]


def by_event(found: Iterable[Story]) -> Dict[str, Story]:
    return {str(_get(s.best, "event_id")): s for s in found}


__all__ = ["STORY_TYPES", "Story", "apart_from", "by_event", "kind", "one_filing", "quotable", "stories", "story_id"]
