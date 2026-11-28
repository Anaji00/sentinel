"""Removes duplicate REGISTERED_IN edges: the same node pair joined twice by the same relationship type (22 Vessel-to-Flag pairs on 22 Nov, both edges source 'ais', created about five hours apart on 17-18 Sep 2026).

For each duplicated (start, end, type) the edge with the earliest `created_at` is kept and the others are deleted, after every edge to be deleted is written to a JSON-lines backup.
Dry run unless --apply. Backup: --backup PATH (default /tmp/registered_in_duplicates_backup.jsonl; copy it out of the container). Only REGISTERED_IN is touched.
Run: docker exec -i -w /app sentinel-api_gateway python - --apply --backup /tmp/b.jsonl < scripts/purge_registered_in_duplicates.py
"""
import argparse
import asyncio
import json
import sys

sys.path.insert(0, "/app")
from shared.db import get_neo4j  # noqa: E402

FIND = (
    "MATCH (a)-[r:REGISTERED_IN]->(b) WITH a, b, r ORDER BY coalesce(r.created_at, 0) ASC "
    "WITH a, b, collect(r) AS rs WHERE size(rs) > 1 "
    "UNWIND rs[1..] AS d "
    "RETURN elementId(d) AS id, labels(a)[0] AS la, a.name AS a, labels(b)[0] AS lb, b.name AS b, properties(d) AS p, elementId(rs[0]) AS kept"
)


async def main(apply: bool, backup: str) -> None:
    g = await get_neo4j()
    rows = await g.query(FIND) or []
    print(f"duplicate REGISTERED_IN edges to delete: {len(rows)}; sample {[(r['a'], r['b']) for r in rows[:5]]}")
    with open(backup, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, default=str) + "\n")
    print("backup:", backup)
    if not apply:
        print("dry run: nothing deleted (pass --apply to delete)")
        return
    ids = [r["id"] for r in rows]
    for i in range(0, len(ids), 50):
        await g.query("MATCH ()-[r:REGISTERED_IN]->() WHERE elementId(r) IN $ids DELETE r", {"ids": ids[i:i + 50]})
    left = await g.query("MATCH (a)-[r:REGISTERED_IN]->(b) WITH a, b, count(*) AS c WHERE c > 1 RETURN count(*) AS pairs")
    print("deleted", len(ids), "| duplicated pairs left:", left[0]["pairs"] if left else None)


ap = argparse.ArgumentParser()
ap.add_argument("--apply", action="store_true")
ap.add_argument("--backup", default="/tmp/registered_in_duplicates_backup.jsonl")
a = ap.parse_args()
asyncio.run(main(a.apply, a.backup))
