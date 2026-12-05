"""Merges aircraft stored twice because their id differs only in case. DELETES NODES: run --apply only with the owner's approval.

Dry run unless --apply. Both nodes of every mergeable pair, with all their links, are written to a JSON-lines export first; --apply merges
exactly the pairs in that export. The upper-case copy's links move to the lower-case node, then the copy is deleted.
Run: docker exec -i -w /app sentinel-api_gateway python - --export /tmp/aircraft_merge_export.jsonl [--apply] < scripts/merge_aircraft_case_duplicates.py
then copy the export out of the container with docker cp.
"""
import argparse
import asyncio
import json
import os
import sys
from collections import Counter
from typing import Any, Dict, List

sys.path.insert(0, "/app")

PAGE = 500


async def main(export: str, apply: bool) -> int:
    from shared.db import get_neo4j
    from shared.utils.aircraft_merge import PAIRS_QUERY, merge_pair, merge_query

    if os.path.exists(export):
        print(f"{export} exists; give a new file so an earlier export is never overwritten")
        return 2
    graph = await get_neo4j()
    pairs: List[Dict[str, str]] = []
    skipped: Counter = Counter()
    links = 0
    skip = 0
    with open(export, "x", encoding="utf-8") as out:
        while True:
            page = await graph.query(PAIRS_QUERY, {"skip": skip, "page": PAGE}) or []
            for row in page:
                nodes: List[Dict[str, Any]] = row["nodes"]
                keep, old, why = merge_pair(nodes)
                if keep is None or old is None:
                    skipped[why] += 1
                    continue
                out.write(json.dumps({"key": row["key"], "keep": keep, "old": old}, default=str) + "\n")
                pairs.append({"keep": keep["element"], "old": old["element"]})
                links += len(old.get("links") or [])
            if len(page) < PAGE:
                break
            skip += PAGE
        out.flush()
        os.fsync(out.fileno())
    print(f"mergeable pairs: {len(pairs)}; links on the copies: {links}; exported to {export}")
    for why, count in skipped.most_common():
        print(f"left alone: {count} ({why})")
    if not apply:
        print("dry run: nothing changed")
        return 0
    # Pairs are collected before the first merge: deleting while paging would shift the pages.
    merged = 0
    statement = merge_query()
    for start in range(0, len(pairs), PAGE):
        rows = await graph.query(statement, {"pairs": pairs[start:start + PAGE]}) or []
        merged += int(rows[0]["merged"]) if rows else 0
        print(f"merged {merged} of {len(pairs)}", flush=True)
    if merged != len(pairs):
        print(f"{len(pairs) - merged} exported pairs were not merged: look before running again")
        return 1
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export", required=True, help="new JSON-lines file for both nodes of every pair")
    parser.add_argument("--apply", action="store_true", help="merge and delete (owner approval needed)")
    args = parser.parse_args()
    sys.exit(asyncio.run(main(args.export, args.apply)))
