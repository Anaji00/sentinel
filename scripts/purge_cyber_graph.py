"""Remove the withdrawn cyber domain's data from Neo4j (owner, 29 Nov 2026). DRY RUN unless --apply, and --apply needs the owner's confirmation.

Selected, and nothing else:
  nodes          `Entity` nodes whose whole name is a cyber artefact (shared/utils/edge_proposals.is_cyber_artefact: a CVE id, a BGP hijack
                 record, the retired cyber correlation rule)
  relationships  every one attached to a selected node, and any whose `relationship` text is itself a cyber artefact
Companies, filers, tokens and people whose names merely mention "cyber" or "hacker" are not selected; nor are links whose reasoning text only
mentions the cybersecurity sector. Neighbouring nodes are never deleted.

Before anything is deleted every selected node and relationship, with all properties and both ends, is written to --backup (JSON lines); an apply
refuses to replace an existing file. Deletion is by the backed-up element ids, relationships first, and a node is deleted only once nothing is
attached to it.

    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - [--apply] [--backup /tmp/cyber_graph.jsonl] < scripts/purge_cyber_graph.py
"""
import argparse
import asyncio
import json
import re
import sys

sys.path.insert(0, "/app")
from shared.db import get_neo4j  # noqa: E402

# The same rule as the graph's refusal (kept here too so the script runs against a service started before that code).
ARTEFACT = re.compile(r"^\s*(CVE-\d{4}-\d{3,}|BGP hijack\b.*|(rule\s+')?cyber aviation chokepoint disruption('| rule)?)\s*$", re.I)

_CANDIDATE_NODES = """
    MATCH (n:Entity) WHERE toLower(coalesce(n.name, '')) CONTAINS 'cve-' OR toLower(coalesce(n.name, '')) CONTAINS 'bgp hijack'
          OR toLower(coalesce(n.name, '')) CONTAINS 'cyber aviation chokepoint'
    RETURN elementId(n) AS id, labels(n) AS labels, properties(n) AS props
"""
_ENDS = ("RETURN elementId(r) AS id, type(r) AS type, properties(r) AS props, elementId(a) AS a_id, labels(a) AS a_labels, properties(a) AS a_props, "
         "elementId(b) AS b_id, labels(b) AS b_labels, properties(b) AS b_props")
_ATTACHED = "MATCH (a)-[r]->(b) WHERE elementId(a) IN $ids OR elementId(b) IN $ids " + _ENDS
_DESCRIBED = "MATCH (a)-[r]->(b) WHERE toLower(toString(coalesce(r.relationship, ''))) STARTS WITH 'bgp hijack' " + _ENDS
_DELETE_RELS = "MATCH ()-[r]->() WHERE elementId(r) IN $ids DELETE r RETURN count(*) AS n"
_DELETE_NODES = "MATCH (n:Entity) WHERE elementId(n) IN $ids AND NOT (n)--() DELETE n RETURN count(*) AS n"


async def select(graph):
    nodes = [dict(r) for r in await graph.query(_CANDIDATE_NODES, {}) if ARTEFACT.match(str((r["props"] or {}).get("name") or ""))]
    ids = [n["id"] for n in nodes]
    rels = {r["id"]: dict(r) for r in await graph.query(_ATTACHED, {"ids": ids})} if ids else {}
    for r in await graph.query(_DESCRIBED, {}):
        rels.setdefault(r["id"], dict(r))
    return nodes, list(rels.values())


async def run(graph, apply: bool, backup: str, out=print):
    nodes, rels = await select(graph)
    path = backup if apply else backup + ".dryrun"
    with open(path, "x" if apply else "w", encoding="utf-8") as fh:
        for n in nodes:
            fh.write(json.dumps({"kind": "node", **n}, default=str) + "\n")
        for r in rels:
            fh.write(json.dumps({"kind": "relationship", **r}, default=str) + "\n")
    out(f"selected {len(nodes)} nodes and {len(rels)} relationships; written to {path}")
    for r in rels:
        out(f"  link: {r['a_props'].get('name')} -[{r['type']}]-> {r['b_props'].get('name')}"
            + (f"  ({str(r['props'].get('relationship'))[:70]})" if r["props"].get("relationship") else ""))
    for n in sorted(nodes, key=lambda x: str(x["props"].get("name"))):
        out(f"  node: {n['props'].get('name')}")
    if not apply:
        out("dry run: nothing deleted")
        return nodes, rels
    gone_rels = (await graph.query(_DELETE_RELS, {"ids": [r["id"] for r in rels]}))[0]["n"] if rels else 0
    gone_nodes = (await graph.query(_DELETE_NODES, {"ids": [n["id"] for n in nodes]}))[0]["n"] if nodes else 0
    out(f"deleted {gone_rels} of {len(rels)} relationships and {gone_nodes} of {len(nodes)} nodes")
    return nodes, rels


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--backup", default="/tmp/cyber_graph.jsonl")
    args = parser.parse_args()
    await run(await get_neo4j(), args.apply, args.backup)


if __name__ == "__main__":
    asyncio.run(main())
