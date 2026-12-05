"""Which of two aircraft nodes that differ only in the case of their id may be merged, and the Cypher that does it. Pure: no I/O.

On 4 Dec 2026 7,912 aircraft were stored twice. The upper-case copies had not been updated since late August; the lower-case ones were current.
"""
from typing import Any, Mapping, Sequence, Tuple

from shared.utils.graph_links import cypher_recency
from shared.utils.graph_lookup import edge_epoch_seconds

# The link types the stale copies were seen to hold. A pair with anything else is left for a person to look at.
MOVABLE_TYPES = ("LOCATED_IN", "REGISTERED_IN", "OPERATED_BY")


def merge_pair(nodes: Sequence[Mapping[str, Any]]) -> Tuple[Mapping[str, Any] | None, Mapping[str, Any] | None, str]:
    """(node to keep, node to fold into it, "") when the pair is safe to merge, else (None, None, why not).

    Each node needs `id`, `updated` and `links`, a list of {"type", "outbound"}.
    """
    if len(nodes) != 2:
        return None, None, "not exactly two nodes"
    ids = [str(n.get("id") or "") for n in nodes]
    if ids[0] == ids[1] or ids[0].lower() != ids[1].lower():
        return None, None, "ids do not differ in case alone"
    keep = next((n for n, i in zip(nodes, ids) if i == i.lower()), None)
    old = next((n for n, i in zip(nodes, ids) if i == i.upper()), None)
    if keep is None or old is None:
        return None, None, "not one lower-case and one upper-case id"
    kept_at, old_at = edge_epoch_seconds(keep.get("updated")), edge_epoch_seconds(old.get("updated"))
    if kept_at <= 0 or old_at <= 0 or old_at >= kept_at:
        return None, None, "upper-case copy is not clearly the older one"
    if any(not link.get("outbound") or link.get("type") not in MOVABLE_TYPES for link in old.get("links") or []):
        return None, None, "upper-case copy holds a link this script does not move"
    return keep, old, ""


def merge_query() -> str:
    """One statement per batch of {"keep", "old"} element ids, so a batch is merged whole or not at all.

    A link the kept node already has takes the old one's properties only when the old one is newer. The kept node's own properties win;
    it gains those it lacks.
    """
    moves = "\n".join(
        f"CALL {{ WITH old, keep MATCH (old)-[r:{t}]->(x) MERGE (keep)-[k:{t}]->(x)\n"
        f"  ON CREATE SET k = properties(r)\n"
        f"  ON MATCH SET k += CASE WHEN {cypher_recency('coalesce(r.last_updated, r.updated_at)')}\n"
        f"      > {cypher_recency('coalesce(k.last_updated, k.updated_at)')} THEN properties(r) ELSE {{}} END }}"
        for t in MOVABLE_TYPES)
    return ("UNWIND $pairs AS p\n"
            "MATCH (old:Aircraft) WHERE elementId(old) = p.old\n"
            "MATCH (keep:Aircraft) WHERE elementId(keep) = p.keep\n"
            f"{moves}\n"
            "WITH old, keep, properties(keep) AS mine, properties(old) AS theirs\n"
            "SET keep += apoc.map.removeKeys(theirs, keys(mine))\n"
            "SET keep.created_at = CASE WHEN theirs.created_at < mine.created_at THEN theirs.created_at ELSE keep.created_at END\n"
            "DETACH DELETE old\n"
            "RETURN count(*) AS merged")


PAIRS_QUERY = (
    "MATCH (a:Aircraft) WHERE a.id IS NOT NULL WITH toLower(a.id) AS key, collect(a) AS found WHERE size(found) > 1\n"
    "RETURN key, [a IN found | {element: elementId(a), id: a.id, updated: coalesce(a.last_updated, a.updated_at), props: properties(a),\n"
    "  links: [(a)-[r]-(x) | {type: type(r), outbound: startNode(r) = a, props: properties(r), other: elementId(x),\n"
    "                         other_labels: labels(x), other_name: x.name}]}] AS nodes\n"
    "ORDER BY key SKIP $skip LIMIT $page")


__all__ = ["MOVABLE_TYPES", "PAIRS_QUERY", "merge_pair", "merge_query"]
