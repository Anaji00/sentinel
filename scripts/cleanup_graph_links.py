"""Graph cleanup of duplicate and junk links (owner-approved deletion class, 27 Nov 2026). Edges only: no node is ever deleted.

Dry run unless --apply. Every edge that would be deleted is first written to a JSON-lines backup (end nodes with their labels, type and all properties),
and --apply deletes exactly the ids in that backup and nothing else. Classes:
  duplicate_same_direction  the same two nodes joined more than once by one relationship type in one direction: the earliest edge is kept
  self_loop                 an edge from a node to itself
  junk_endpoint             an edge on a Company or Entity node whose name is not a thing: a price, an event or source word, or a "... @ $1.00" text
  peer_index                a PEER_OF edge to a broad-market index (the market factor, not a link between companies)
  mirrored_symmetric        COMPETES_WITH or STATISTICALLY_CORRELATED_WITH stored in both directions: the later edge is deleted (readers match
                            these without a direction). NOT in the default set: the producers can write the mirror again. Ask for it with --include.
  congress_not_purchase     a HOLDS_STAKE_IN edge from a congressional trade report that was not a purchase: until 23 Dec 2026 a member's sale was
                            stored as a holding. NOT in the default set: ask for it with --include, or --only to run it without the default classes
  jet_not_the_companys      an OPERATED_BY edge from a tail number that was tracked as a company's jet and is not. NOT in the default set either.
Run: docker exec -i -w /app sentinel-api_gateway python - --backup /tmp/graph_cleanup_backup.jsonl [--include mirrored_symmetric] [--apply] < scripts/cleanup_graph_links.py
"""
import argparse
import asyncio
import json
import os
import sys
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

sys.path.insert(0, "/app")

from shared.utils.public_cyber_health_infra import KNOWN_CORPORATE_TAILS  # noqa: E402

ANCHORS = ("SPY", "QQQ", "IWM", "DIA", "VOO", "IVV", "ES=F", "NQ=F", "YM=F", "RTY=F")
JUNK_WORDS = ("market_anomaly", "finnhub_equities", "crypto_transfer", "watched_wallet_transfer", "headline", "network", "global")
PRICE_NAME = "^[$][0-9][0-9.,]*$"
QUOTE_TEXT = "(?i).*@ [$][0-9].*"

_ENDS = ("elementId(r) AS id, type(r) AS t, labels(a)[0] AS la, a.name AS a, labels(b)[0] AS lb, b.name AS b, properties(r) AS p, "
         # Both ends in full, so a deleted edge can be matched back even to an unnamed or same-named node (code review).
         "elementId(a) AS a_element_id, labels(a) AS a_labels, properties(a) AS a_props, "
         "elementId(b) AS b_element_id, labels(b) AS b_labels, properties(b) AS b_props")
_END_KEYS = ("a_element_id", "a_labels", "a_props", "b_element_id", "b_labels", "b_props")
_JUNK = ("(({n}:Company OR {n}:Entity) AND ({n}.name =~ $price OR toLower(toString({n}.name)) IN $words OR {n}.name =~ $quote))")

QUERIES: Dict[str, Tuple[str, Dict[str, Any]]] = {
    "duplicate_same_direction": (
        "MATCH (x)-[e]->(y) WITH x, y, type(e) AS rel, e ORDER BY coalesce(e.created_at, 0) ASC "
        "WITH x, y, rel, collect(e) AS es WHERE size(es) > 1 UNWIND es[1..] AS r "
        "WITH r, startNode(r) AS a, endNode(r) AS b RETURN " + _ENDS, {}),
    "self_loop": ("MATCH (a)-[r]->(a) WITH a, r, a AS b RETURN " + _ENDS, {}),
    "junk_endpoint": ("MATCH (a)-[r]->(b) WHERE " + _JUNK.format(n="a") + " OR " + _JUNK.format(n="b") + " RETURN " + _ENDS,
                      {"price": PRICE_NAME, "words": list(JUNK_WORDS), "quote": QUOTE_TEXT}),
    "peer_index": ("MATCH (a)-[r:PEER_OF]->(b) WHERE toUpper(toString(a.name)) IN $anchors OR toUpper(toString(b.name)) IN $anchors RETURN " + _ENDS,
                   {"anchors": list(ANCHORS)}),
    "mirrored_symmetric": (
        "MATCH (a)-[r:COMPETES_WITH|STATISTICALLY_CORRELATED_WITH]->(b) MATCH (b)-[m]->(a) WHERE type(m) = type(r) AND elementId(a) <> elementId(b) "
        "AND (coalesce(r.created_at, 0) > coalesce(m.created_at, 0) "
        "     OR (coalesce(r.created_at, 0) = coalesce(m.created_at, 0) AND elementId(r) > elementId(m))) "
        "WITH DISTINCT a, r, b RETURN " + _ENDS, {}),
    "congress_not_purchase": (
        "MATCH (a:Person)-[r:HOLDS_STAKE_IN]->(b) WHERE (r.source = $feed OR r.provenance = $feed) AND toLower(toString(coalesce(r.side, ''))) <> 'buy' "
        "RETURN " + _ENDS, {"feed": "stock_act_ptr"}),
    "jet_not_the_companys": (
        "MATCH (a:Aircraft)-[r:OPERATED_BY]->(b:Company) WHERE (r.source = $feed OR r.provenance = $feed) AND NOT a.name IN $tails "
        "RETURN " + _ENDS, {"feed": "faa_airplanes_live", "tails": list(KNOWN_CORPORATE_TAILS)}),
}
DEFAULT_CLASSES = ("duplicate_same_direction", "self_loop", "junk_endpoint", "peer_index")
_DELETE = "MATCH ()-[r]->() WHERE elementId(r) IN $ids DELETE r RETURN count(*) AS n"


def selected(include: Sequence[str], only: bool = False) -> List[str]:
    unknown = [c for c in include if c not in QUERIES]
    if unknown:
        raise ValueError(f"unknown class {unknown}")
    return [c for c in QUERIES if c in include or (c in DEFAULT_CLASSES and not only)]


def merge_rows(found: Mapping[str, Sequence[Mapping[str, Any]]]) -> List[Dict[str, Any]]:
    """One row per edge id, with every class that matched it, in class order: an edge in two classes is backed up and deleted once."""
    rows: Dict[str, Dict[str, Any]] = {}
    for cls, matched in found.items():
        for r in matched:
            row = rows.setdefault(r["id"], {**{k: r[k] for k in ("id", "t", "la", "a", "lb", "b", "p")},
                                            **{k: r[k] for k in _END_KEYS if k in r}, "classes": []})
            if cls not in row["classes"]:
                row["classes"].append(cls)
    return list(rows.values())


def write_backup(rows: Iterable[Mapping[str, Any]], path: str, keep: bool = False) -> int:
    """`keep` (an apply) refuses to replace a file: it may be the only copy of edges already deleted."""
    n = 0
    with open(path, "x" if keep else "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, default=str) + "\n")
            n += 1
        fh.flush()
        os.fsync(fh.fileno())
    return n


async def run(graph: Any, classes: Sequence[str], backup: str, apply: bool, out: Any = print) -> List[Dict[str, Any]]:
    found = {}
    for cls in classes:
        cypher, params = QUERIES[cls]
        found[cls] = await graph.query(cypher, params) or []
        by_type: Dict[str, int] = {}
        for r in found[cls]:
            by_type[r["t"]] = by_type.get(r["t"], 0) + 1
        out(f"{cls}: {len(found[cls])} edges {dict(sorted(by_type.items(), key=lambda x: -x[1]))}")
        for r in found[cls][:4]:
            out(f"    e.g. ({r['la']} {r['a']}) -[{r['t']}]-> ({r['lb']} {r['b']})  source={r['p'].get('source')!r}")
    rows = merge_rows(found)
    if not apply:
        backup = backup + ".dryrun"         # a preview never touches an apply's backup
    written = write_backup(rows, backup, keep=apply)
    out(f"distinct edges to delete: {len(rows)} | backed up: {written} | backup file: {backup}")
    if not apply:
        out("dry run: nothing deleted (pass --apply to delete)")
        return rows
    if written != len(rows):
        raise RuntimeError("backup is incomplete; nothing deleted")
    ids = [r["id"] for r in rows]
    deleted = 0
    for i in range(0, len(ids), 200):
        got = await graph.query(_DELETE, {"ids": ids[i:i + 200]})
        deleted += int((got or [{}])[0].get("n", 0))
    out(f"deleted {deleted} of {len(ids)}")
    return rows


async def main(a: argparse.Namespace) -> None:
    from shared.db import get_neo4j

    graph = await get_neo4j()
    try:
        await run(graph, selected(a.only or a.include, only=bool(a.only)), a.backup, a.apply)
    finally:
        await graph.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--include", action="append", default=[])
    ap.add_argument("--only", action="append", default=[])
    ap.add_argument("--backup", default="/tmp/graph_cleanup_backup.jsonl")
    asyncio.run(main(ap.parse_args()))
