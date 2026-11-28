"""Stamp existing correlation and Granger edges with their latest re-test verdict: r.replicated and r.last_survival_check. Stamping only.

Reads the verdicts the correlation service keeps (sentinel:edges:verdicts, plus the older replicated hash), MATCHes edges that already exist and sets two
properties. It never creates, deletes or re-weights anything. Verdicts for edges that are not in the graph are counted as unmatched. Dry run unless
--apply. Only edges re-tested after the verdicts hash started being written get a failed stamp; older failures were never kept per edge.
Run: docker exec -i -w /app sentinel-api_gateway python - [--apply] < scripts/stamp_edge_survival.py
"""
import argparse
import asyncio
import sys

sys.path.insert(0, "/app")

from shared.utils import edge_stamping as es  # noqa: E402

REPLICATED_KEY = "sentinel:edges:replicated"
VERDICTS_KEY = "sentinel:edges:verdicts"


async def main(apply: bool) -> None:
    from shared.db import get_neo4j, get_redis

    redis = await get_redis()
    raw = getattr(redis, "raw", redis)
    rows = {}
    for key, default_survived in ((REPLICATED_KEY, True), (VERDICTS_KEY, None)):
        for edge_id, blob in (await raw.hgetall(key) or {}).items():
            eid = edge_id.decode() if isinstance(edge_id, bytes) else edge_id
            payload = blob
            if default_survived is not None:
                import json

                try:
                    data = json.loads(blob.decode() if isinstance(blob, bytes) else blob)
                    payload = {"survived": True, "at": data["at"]}
                except (ValueError, KeyError, AttributeError):
                    continue
            row = es.stamp_row(eid, payload)
            if row:                                       # the verdicts hash is read second, so its newer answer wins
                rows[eid] = row
    grouped = es.by_relation(list(rows.values()))
    print("verdicts to stamp:", {k: (len(v), sum(r["replicated"] for r in v)) for k, v in grouped.items()}, "(count, replicated)")
    if not apply:
        print("dry run: nothing written (pass --apply)")
        return
    graph = await get_neo4j()
    for relation, batch in grouped.items():
        done = 0
        for i in range(0, len(batch), 200):
            got = await graph.query(es.STAMP_CYPHER % relation, {"rows": batch[i:i + 200]})
            done += int((got or [{}])[0].get("stamped", 0))
        print(relation, "edges stamped:", done, "of", len(batch), "verdicts (the rest have no edge in the graph)")
    await graph.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    asyncio.run(main(ap.parse_args().apply))
