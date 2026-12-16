"""Read-only: measures what would make graph links more trustworthy to readers (15 Dec)."""
import asyncio

from shared.db import get_neo4j

Q = {
    "predicate_counts": "MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS n ORDER BY n DESC LIMIT 14",
    "granger_q": "MATCH ()-[r:GRANGER_CAUSES]->() RETURN r.q_value IS NULL AS q_null, count(*) AS n",
    "granger_src": "MATCH ()-[r:GRANGER_CAUSES]->() WHERE r.q_value IS NULL RETURN coalesce(r.source,'<blank>') AS s, count(*) AS n ORDER BY n DESC LIMIT 6",
    "comp_src": "MATCH ()-[r:COMPETES_WITH]->() RETURN coalesce(r.source,'<blank>') AS s, count(*) AS n ORDER BY n DESC LIMIT 8",
    "comp_conf": "MATCH ()-[r:COMPETES_WITH]->() RETURN CASE WHEN r.confidence IS NULL THEN 'null' WHEN r.confidence<0.4 THEN '<0.4' WHEN r.confidence<0.6 THEN '0.4-0.6' ELSE '>=0.6' END AS b, count(*) AS n",
    "comp_mirror": "MATCH (a)-[r:COMPETES_WITH]->(b) WHERE elementId(a) < elementId(b) AND (b)-[:COMPETES_WITH]->(a) RETURN count(*) AS mirrored_pairs",
    "comp_degree": "MATCH (a)-[r:COMPETES_WITH]->() WITH a, count(*) AS d RETURN max(d) AS maxd, percentileCont(d,0.5) AS med, sum(CASE WHEN d>25 THEN 1 ELSE 0 END) AS over25",
    "comp_stale": "MATCH ()-[r:COMPETES_WITH]->() RETURN sum(CASE WHEN r.last_validated IS NULL THEN 1 ELSE 0 END) AS never_validated, count(*) AS n",
    "validated_all": "MATCH ()-[r]->() WHERE type(r) IN ['GRANGER_CAUSES','SYMPATHY_MOVER','PEER_OF','STATISTICALLY_CORRELATED_WITH','COMPETES_WITH','SUPPLIER_TO'] RETURN type(r) AS t, sum(CASE WHEN r.last_validated IS NULL THEN 1 ELSE 0 END) AS never, count(*) AS n",
    "no_time": "MATCH ()-[r]->() WHERE type(r) IN ['GRANGER_CAUSES','SYMPATHY_MOVER','COMPETES_WITH','SUPPLIER_TO','STATISTICALLY_CORRELATED_WITH'] AND r.last_updated IS NULL AND r.updated_at IS NULL AND r.created_at IS NULL RETURN type(r) AS t, count(*) AS n",
    "granger_dir": "MATCH (a)-[r:GRANGER_CAUSES]->(b) WHERE (b)-[:GRANGER_CAUSES]->(a) AND elementId(a)<elementId(b) RETURN count(*) AS bidirectional_pairs",
    "granger_lag": "MATCH ()-[r:GRANGER_CAUSES]->() RETURN sum(CASE WHEN r.lag IS NULL AND r.best_lag IS NULL THEN 1 ELSE 0 END) AS nolag, count(*) AS n",
}


async def main() -> None:
    c = await get_neo4j()
    for k, q in Q.items():
        try:
            rows = await c.query(q, {})
        except Exception as e:  # report, keep going
            rows = [f"ERR {e}"]
        print(k, rows)


asyncio.run(main())
