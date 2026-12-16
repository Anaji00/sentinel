"""Words the graph's price relationships for a prompt or a stored record. Pure: no I/O."""
from typing import Any, Dict, List, Mapping, Sequence


def relationship_lines(rows: Sequence[Mapping[str, Any]], ticker: str) -> List[str]:
    """One line per link, pointing the way it is stored: a query that matches both directions must not word every link toward the ticker.

    Each row needs `correlated_entity`, `predicate`, `confidence` and `toward_ticker` (true when the link runs from the entity to the ticker).
    """
    lines = []
    for r in rows:
        other = r.get("correlated_entity")
        if not other:
            continue
        if r.get("direction_ambiguous"):
            # A lead-lag link stored both ways says nothing about which name leads (15 Dec 2026: 742 such pairs).
            lines.append(f"{ticker} -[{r['predicate']}, both ways]- {other} (confidence: {r['confidence']:.2f})")
            continue
        source, target = (other, ticker) if r.get("toward_ticker") else (ticker, other)
        lines.append(f"{source} -[{r['predicate']}]-> {target} (confidence: {r['confidence']:.2f})")
    return lines


def related_names(rows: Sequence[Mapping[str, Any]]) -> Dict[str, str]:
    """Each related name once, with the kind of its highest-ranked link, in the rows' order."""
    names: Dict[str, str] = {}
    for r in rows:
        if r.get("correlated_entity") and r.get("predicate"):
            names.setdefault(r["correlated_entity"], r["predicate"])
    return names
