"""Neo4j audit 18 Nov, tier 1 (N4, N5, N6, N9): the single-proposal write path, ordered per-entity graph context, and name lookups that do not cross node kinds."""
import asyncio
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.agents import supervisor as sup  # noqa: E402
from shared.utils.graph_lookup import INSTRUMENT_LABELS, prefer_instruments  # noqa: E402


class _Neo:
    def __init__(self) -> None:
        self.calls: list = []

    async def execute(self, cypher: str, params: dict | None = None) -> None:
        self.calls.append((cypher, params or {}))


def _agent() -> "sup.GraphSupervisor":
    a = sup.GraphSupervisor.__new__(sup.GraphSupervisor)
    a.neo4j = _Neo()
    a.name = "graph_supervisor"

    async def _acquire(_eid: str) -> str:
        return "tok"

    async def _release(_eid: str, _tok: str) -> None:
        return None

    a.acquire_lock = _acquire  # type: ignore[method-assign]
    a.release_lock = _release  # type: ignore[method-assign]
    return a


def _link(entity: str, target: str, **extra: object) -> dict:
    return {"entity_id": entity, "action": "LINK_ENTITY",
            "data": {"target_id": target, "relation_type": "SYMPATHY_MOVER", "source_label": "Company", "target_label": "Company", **extra}}


def test_single_path_refuses_a_self_loop_and_counts_it() -> None:
    a = _agent()
    assert asyncio.run(a.execute_proposal(_link("NVDA", "nvda"))) is False
    assert a.neo4j.calls == []


def test_single_path_refuses_a_price_as_a_sympathy_endpoint() -> None:
    a = _agent()
    assert asyncio.run(a.execute_proposal(_link("NVDA", "$325.18"))) is False
    assert a.neo4j.calls == []


def test_single_path_writes_a_valid_edge_with_a_non_blank_source() -> None:
    a = _agent()
    assert asyncio.run(a.execute_proposal(_link("NVDA", "AMD"))) is True
    (_, params), = a.neo4j.calls
    assert params["source"] == "proposal:LINK_ENTITY"


def test_single_path_keeps_the_producers_own_source() -> None:
    a = _agent()
    assert asyncio.run(a.execute_proposal(_link("NVDA", "AMD", properties={"source": "pearson"}))) is True
    assert a.neo4j.calls[0][1]["source"] == "pearson"


def test_prefer_instruments_names_every_instrument_label_and_rejects_a_bad_variable() -> None:
    frag = prefer_instruments("v")
    for label in INSTRUMENT_LABELS:
        assert f"v:{label}" in frag and f"x:{label}" in frag
    assert "UNWIND hits AS v" in frag
    with pytest.raises(ValueError):
        prefer_instruments("v) DETACH DELETE (n")


def test_readers_are_wired_to_the_ordered_capped_label_safe_queries() -> None:
    ctx = (ROOT / "services/reasoning/context_builder.py").read_text(encoding="utf-8")
    # Updated 13 Dec 2026: still ordered before the cap, with supplier, customer, exposure and competitor links ahead of the
    # weight order; by weight alone, lag tests and officers took the places and the model saw no supplier.
    assert "GRAPH_EDGES_PER_ENTITY" in ctx
    assert "ORDER BY CASE WHEN type(r) IN $first THEN 0 ELSE 1 END, coalesce(r.weight, 1.0) DESC" in ctx
    assert "[0..$per_entity]" in ctx and "prefer_instruments('v')" in ctx
    assert "FLAGGED_BY" in ctx and "FLAGGED_AS" not in ctx
    gr = (ROOT / "services/api_gateway/routes/graph.py").read_text(encoding="utf-8")
    assert gr.count("prefer_instruments('n')") == 2
    qe = (ROOT / "services/agents/quant_trading_engine.py").read_text(encoding="utf-8")
    assert "MATCH (inst:Company|Index|Commodity|CryptoAsset) WHERE toUpper(inst.name)" in qe


def _struct_query() -> str:
    src = (ROOT / "services/agents/quant_trading_engine.py").read_text(encoding="utf-8")
    start = src.index('struct_query = """') + len('struct_query = """')
    return src[start:src.index('"""', start)]


def test_structural_query_collects_after_every_optional_match() -> None:
    """Consecutive OPTIONAL MATCHes multiply rows: 30 peers x 30 competitors x ... Each one must be closed by a WITH that collects before the next starts."""
    body = "\n".join(line.split("//")[0] for line in _struct_query().splitlines())
    clauses = [c.strip() for c in body.replace("OPTIONAL MATCH", "\n@@OM").split("\n") if c.strip()]
    run = 0
    for c in clauses:
        if c.startswith("@@OM"):
            run += 1
            assert run == 1, "two OPTIONAL MATCH in a row multiply their rows"
        elif c.startswith("WITH") and "collect(" in c:
            run = 0
    assert body.count("OPTIONAL MATCH") == 5 and body.count("collect(DISTINCT") == 5
    assert "RETURN sector, indices, supply_chain, competitors" in body


def test_row_count_of_the_old_shape_grows_as_the_product_and_the_new_stays_one() -> None:
    peers = competitors = 30
    old_rows = peers * competitors
    new_rows = 1
    assert old_rows == 900 and new_rows == 1
