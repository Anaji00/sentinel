"""One event per subject and type from a batch, for the work that is done once, and the events the rules should see."""
from __future__ import annotations

import logging
from typing import Dict, Iterable, List

from shared.models import NormalizedEvent
from shared.utils.metrics import MetricsCollector
from shared.utils.quiet_failures import dropped

logger = logging.getLogger("correlation.batch")

# A batch rarely holds more than a few label sets for one stock and type; each one costs a pass over the rules.
MAX_LABEL_SETS = 8
_EACH_IS_A_SUBJECT = ("headline", "social_signal", "macro_release")


def key_of(event: NormalizedEvent) -> str:
    if event.primary_entity is None or event.type.value in _EACH_IS_A_SUBJECT:
        return f"{event.type.value}_{event.event_id}"
    return f"{event.primary_entity.id}_{event.type.value}"


def _score(event: NormalizedEvent) -> float:
    return float(event.anomaly_score or 0.0)


def merge(events: Iterable[NormalizedEvent]) -> Dict[str, NormalizedEvent]:
    """The strongest event of each subject and type, carrying the labels and names of all of them."""
    out: Dict[str, NormalizedEvent] = {}
    for event in events:
        key = key_of(event)
        existing = out.get(key)
        if existing is None:
            out[key] = event
            continue
        winner, loser = (event, existing) if _score(event) > _score(existing) else (existing, event)
        updates = {}
        for field in ("tags", "named_entities"):
            kept = list(getattr(winner, field, None) or ())
            union = list(dict.fromkeys([*kept, *(getattr(loser, field, None) or ())]))
            if len(union) > len(kept):
                updates[field] = union
        if "tags" in updates:
            # The merged event claims labels no single event had: an insider's planned sale and another's unplanned one read as one sale
            # that is both.
            MetricsCollector.increment("correlation_labels_pooled_total")
        out[key] = winner.model_copy(update=updates) if updates else winner
    return out


def by_labels(events: Iterable[NormalizedEvent]) -> Dict[str, List[NormalizedEvent]]:
    """For each subject and type, the strongest event of each distinct set of labels, strongest first. No event gains a label."""
    best: Dict[str, Dict[frozenset, NormalizedEvent]] = {}
    for event in events:
        sets = best.setdefault(key_of(event), {})
        labels = frozenset(event.tags or ())
        if labels not in sets or _score(event) > _score(sets[labels]):
            sets[labels] = event
    out: Dict[str, List[NormalizedEvent]] = {}
    for key, sets in best.items():
        ranked = sorted(sets.values(), key=_score, reverse=True)
        if len(ranked) > MAX_LABEL_SETS:
            dropped("correlation.batch.label_sets", "one subject had more label sets in a batch than are run through the rules", logger,
                    detail=f"{key}: {len(ranked)}")
        out[key] = ranked[:MAX_LABEL_SETS]
    return out
