"""The entity graph's fallback when the graph holds no links (24 Dec 2026)."""
import asyncio

from services.api_gateway.routes.graph import get_entity_graph


def test_the_fallback_orders_by_something_postgres_allows_and_returns_links():
    seen: list = []

    class _Graph:
        async def query(self, *_a):
            return []

    class _Db:
        async def query(self, sql, *args):
            seen.append((" ".join(sql.split()), args))
            return [{"primary_entity_id": "V1", "primary_entity_name": "Vessel One", "relationship": "vessel_dark", "region": "hormuz"}]

    out = asyncio.run(get_entity_graph("Hormuz", graph=_Graph(), db=_Db()))
    sql, args = seen[0]
    # SELECT DISTINCT ordered by a column it does not select is refused, so this fallback had never returned a row.
    assert "DISTINCT" not in sql and "GROUP BY primary_entity_id, primary_entity_name, type, region ORDER BY max(occurred_at) DESC" in sql
    assert "INTERVAL '7 days'" in sql and args == ("%hormuz%",)
    assert [c["target_name"] for c in out["connections"]] == ["Vessel One"]
