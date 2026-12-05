"""Which stored relationships a reader gets when there are more than it can show. Pure: no I/O.

Both readers used to cut first and rank afterwards. On 4 Dec 2026 NVDA's page showed 54 of 217 links, every one SYMPATHY_MOVER, and the
quant advisory's twelve held about nine not updated in a month, one pair three times.
"""
import math
from typing import Any, Dict, List, Mapping, Sequence

from shared.utils.graph_lookup import edge_epoch_seconds

HALF_LIFE_DAYS = 30.0
ADVICE_MAX_AGE_DAYS = 90.0
ADVICE_LINKS = 12
# Stored with each advisory's graph context, so calls made before and after a change of selection are never pooled unknowingly.
ADVICE_LINK_RULE = "2026-12-04 one per name, age-decayed confidence, 90-day limit"


def cypher_recency(value: str) -> str:
    """A Cypher expression for an edge's update time in epoch seconds, 0 when it has none: writers store milliseconds, seconds and DateTimes."""
    return (f"CASE WHEN valueType({value}) STARTS WITH 'INTEGER' OR valueType({value}) STARTS WITH 'FLOAT' "
            f"THEN CASE WHEN {value} > 100000000000 THEN {value} / 1000.0 ELSE {value} * 1.0 END "
            f"WHEN valueType({value}) STARTS WITH 'ZONED DATETIME' THEN {value}.epochSeconds * 1.0 ELSE 0.0 END")


def _unit(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return 0.0
    return min(1.0, max(0.0, float(value)))


def _age_days(updated: object, now_s: float) -> float | None:
    seconds = edge_epoch_seconds(updated)
    return max(0.0, (now_s - seconds) / 86400.0) if seconds > 0 else None


def share_by_type(links: Sequence[Mapping[str, Any]], limit: int) -> List[Mapping[str, Any]]:
    """At most `limit` links, dealt one relationship type at a time so a crowded type cannot push the others out.

    `links` must already be in order of preference; that order is kept inside each type and decides which type is dealt first.
    """
    queues: Dict[str, List[int]] = {}
    for i, link in enumerate(links):
        queues.setdefault(str(link.get("relationship")), []).append(i)
    chosen: List[int] = []
    depth = 0
    while len(chosen) < limit:
        dealt = [q[depth] for q in queues.values() if depth < len(q)]
        if not dealt:
            break
        chosen.extend(dealt[:limit - len(chosen)])
        depth += 1
    return [links[i] for i in sorted(chosen)]


def select_advice_links(rows: Sequence[Mapping[str, Any]], now_s: float, limit: int = ADVICE_LINKS,
                        max_age_days: float = ADVICE_MAX_AGE_DAYS) -> List[Mapping[str, Any]]:
    """The links worth putting in a prompt: one per related name, strongest first after allowing for age.

    Each row needs `correlated_entity`, `confidence`, `rated` (false when the edge stores no confidence) and `updated`. A link older than
    `max_age_days` is left out. One with no confidence or no update time ranks after every link that has both.
    """
    ranked = []
    for i, row in enumerate(rows):
        name = str(row.get("correlated_entity") or "").strip()
        if not name:
            continue
        age = _age_days(row.get("updated"), now_s)
        if age is not None and age > max_age_days:
            continue
        incomplete = age is None or not row.get("rated")
        score = _unit(row.get("confidence")) * 0.5 ** ((age if age is not None else max_age_days) / HALF_LIFE_DAYS)
        ranked.append((incomplete, -score, name.upper(), i, row))
    ranked.sort(key=lambda item: item[:4])
    picked: Dict[str, Mapping[str, Any]] = {}
    for _, _, key, _, row in ranked:
        picked.setdefault(key, row)
    return list(picked.values())[:limit]


__all__ = ["ADVICE_LINKS", "ADVICE_LINK_RULE", "ADVICE_MAX_AGE_DAYS", "HALF_LIFE_DAYS", "cypher_recency", "select_advice_links",
           "share_by_type"]
