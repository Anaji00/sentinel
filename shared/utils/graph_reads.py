"""How a reader should treat links the graph stores twice or both ways. Pure: no I/O.

15 Dec 2026: 4,283 COMPETES_WITH pairs are stored in both directions, so a directed read spends two of its slots on one fact. 742
GRANGER_CAUSES pairs exist both ways, and a lead-lag link in both directions says nothing about which name leads.
"""
from typing import Any, Dict, List, Mapping, Sequence, Tuple

COMPETES = "COMPETES_WITH"
LEAD_LAG = "GRANGER_CAUSES"


def _pair(row: Mapping[str, Any], source_key: str, target_key: str) -> Tuple[str, str] | None:
    a, b = row.get(source_key), row.get(target_key)
    if a is None or b is None:
        return None
    return str(a), str(b)


def _confidence(row: Mapping[str, Any]) -> float:
    try:
        return float(row.get("confidence") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def mirrored_once(rows: Sequence[Mapping[str, Any]], source_key: str = "source", target_key: str = "target",
                  predicate_key: str = "predicate", predicate: str = COMPETES) -> List[Mapping[str, Any]]:
    """The rows with each `predicate` pair kept once, whichever way it was stored; the first row seen wins and order is kept.

    Rows of other predicates, and rows missing an end, pass through unchanged.
    """
    seen: set = set()
    kept: List[Mapping[str, Any]] = []
    for row in rows:
        ends = _pair(row, source_key, target_key)
        if row.get(predicate_key) != predicate or ends is None:
            kept.append(row)
            continue
        key = frozenset(ends)
        if key in seen:
            continue
        seen.add(key)
        kept.append(row)
    return kept


def flag_two_way(rows: Sequence[Mapping[str, Any]], source_key: str = "source", target_key: str = "target",
                 predicate_key: str = "predicate", predicate: str = LEAD_LAG) -> List[Dict[str, Any]]:
    """Copies of the rows, each with `direction_ambiguous`: true for a `predicate` link whose reverse is also in the rows."""
    present = {pair for r in rows if r.get(predicate_key) == predicate and (pair := _pair(r, source_key, target_key))}
    out: List[Dict[str, Any]] = []
    for row in rows:
        ends = _pair(row, source_key, target_key)
        two_way = (row.get(predicate_key) == predicate and ends is not None and (ends[1], ends[0]) in present)
        out.append({**row, "direction_ambiguous": two_way})
    return out


def undirect_lead_lag(rows: Sequence[Mapping[str, Any]], entity_key: str = "correlated_entity", predicate_key: str = "predicate",
                      direction_key: str = "toward_ticker", predicate: str = LEAD_LAG) -> List[Dict[str, Any]]:
    """For rows of one ticker matched in both directions: a `predicate` link seen both toward and away from the ticker becomes one row.

    That row has `direction_ambiguous` true and the direction key None; every other row passes through with `direction_ambiguous` false.
    """
    directions: Dict[Tuple[str, str], set] = {}
    for r in rows:
        if r.get(predicate_key) == predicate and r.get(entity_key):
            directions.setdefault((str(r[entity_key]), predicate), set()).add(bool(r.get(direction_key)))
    # The merged row carries the stronger direction's figures, whichever order the query returned them in (16 Dec 2026).
    strongest: Dict[Tuple[str, str], Mapping[str, Any]] = {}
    for r in rows:
        key = (str(r.get(entity_key)), r.get(predicate_key))
        if r.get(predicate_key) == predicate and len(directions.get(key, ())) == 2:
            if key not in strongest or _confidence(r) > _confidence(strongest[key]):
                strongest[key] = r
    out: List[Dict[str, Any]] = []
    emitted: set = set()
    for r in rows:
        key = (str(r.get(entity_key)), r.get(predicate_key))
        if key in strongest:
            if key in emitted:
                continue
            emitted.add(key)
            out.append({**strongest[key], direction_key: None, "direction_ambiguous": True})
        else:
            out.append({**r, "direction_ambiguous": False})
    return out


__all__ = ["COMPETES", "LEAD_LAG", "flag_two_way", "mirrored_once", "undirect_lead_lag"]
