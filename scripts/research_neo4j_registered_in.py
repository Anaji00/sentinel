"""Read-only: the 22 pairs that hold REGISTERED_IN twice, and what kind of nodes they join (resolves the 'REGISTERED_IN flag choice' reading)."""
import asyncio
import json
import re
import sys

sys.path.insert(0, "/app")
from shared.db import get_neo4j  # noqa: E402

QUERIES = [
    ("dup_pairs", "MATCH (a)-[r:REGISTERED_IN]->(b) WITH a, b, count(*) AS c WHERE c > 1 RETURN labels(a)[0] AS la, a.name AS a, labels(b)[0] AS lb, b.name AS b, c LIMIT 30"),
    ("dup_edge_props", "MATCH (a)-[r:REGISTERED_IN]->(b) WITH a, b, collect(r) AS rs WHERE size(rs) > 1 RETURN a.name AS a, b.name AS b, [x IN rs | {source: x.source, created: x.created_at, updated: x.updated_at}] AS edges LIMIT 8"),
    ("flag_vs_country_names", "MATCH (f:Flag) OPTIONAL MATCH (c:Country {name: f.name}) RETURN count(f) AS flags, count(c) AS flags_with_same_name_country"),
    ("vessels_two_flags", "MATCH (v:Vessel)-[:REGISTERED_IN]->(f:Flag) WITH v, count(DISTINCT f) AS n WHERE n > 1 RETURN count(*) AS vessels_with_two_flags"),
    ("company_registered", "MATCH (c:Company)-[:REGISTERED_IN]->(x) RETURN labels(x)[0] AS target, count(*) AS n"),
]
WRITE = re.compile(r"\b(CREATE|MERGE|DELETE|SET|REMOVE|DROP|LOAD)\b", re.I)


async def main() -> None:
    neo = await get_neo4j()
    for name, cy in QUERIES:
        assert not WRITE.search(re.sub(r"'[^']*'", "''", cy)), name
        rows = await asyncio.wait_for(neo.query(cy, {}), timeout=60)
        print(f"--- {name} ({len(rows)} rows)")
        for r in rows[:30]:
            print(json.dumps(r, default=str))
    await neo.close()


asyncio.run(main())
