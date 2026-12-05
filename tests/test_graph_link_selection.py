"""Which links a reader gets when a name has more than can be shown (4 Dec 2026: NVDA's page showed 54 of 217, all one type)."""
import asyncio
from typing import Any, Dict, List

from services.api_gateway.routes import graph as route
from shared.utils.graph_links import ADVICE_MAX_AGE_DAYS, select_advice_links, share_by_type

NOW = 1_796_400_000.0
DAY = 86400.0


def _link(name: str, rel: str, i: int = 0) -> Dict[str, Any]:
    return {"relationship": rel, "target_name": name, "i": i}


def _row(name: str, age_days: float | None = 1.0, confidence: float = 0.9, rated: bool = True) -> Dict[str, Any]:
    updated = None if age_days is None else int((NOW - age_days * DAY) * 1000)
    return {"correlated_entity": name, "predicate": "GRANGER_CAUSES", "confidence": confidence, "rated": rated, "updated": updated}


def test_a_crowded_type_cannot_push_the_others_out() -> None:
    links = [_link(f"S{i}", "SYMPATHY_MOVER", i) for i in range(100)] + [_link("TSM", "SUPPLIER_TO"), _link("AMD", "PEER_OF")]
    shown = share_by_type(links, 60)
    assert len(shown) == 60
    assert {"TSM", "AMD"} <= {x["target_name"] for x in shown}
    crowd = [x["i"] for x in shown if x["relationship"] == "SYMPATHY_MOVER"]
    assert crowd == list(range(58))                       # the best of the crowded type, in their own order


def test_nothing_is_dropped_when_everything_fits_and_a_zero_limit_shows_nothing() -> None:
    links = [_link("A", "X"), _link("B", "Y"), _link("C", "X")]
    assert share_by_type(links, 60) == links and share_by_type(links, 0) == [] and share_by_type([], 5) == []


def test_advice_gets_each_name_once_with_its_strongest_fresh_link() -> None:
    rows = [_row("SI=F", 40), _row("SI=F", 2), _row("si=f", 20), _row("QQQ", 3)]
    picked = select_advice_links(rows, NOW)
    assert [r["correlated_entity"] for r in picked] == ["SI=F", "QQQ"] and picked[0]["updated"] == rows[1]["updated"]


def test_age_lowers_a_link_and_past_the_limit_removes_it() -> None:
    rows = [_row("OLD", 60, 1.0), _row("NEW", 1, 0.55), _row("GONE", ADVICE_MAX_AGE_DAYS + 1, 1.0)]
    assert [r["correlated_entity"] for r in select_advice_links(rows, NOW)] == ["NEW", "OLD"]


def test_missing_confidence_or_time_ranks_last_never_first() -> None:
    rows = [_row("UNDATED", None, 1.0), _row("UNRATED", 0, 0.99, rated=False), _row("WEAK", 80, 0.1), _row("", 1)]
    assert [r["correlated_entity"] for r in select_advice_links(rows, NOW)] == ["WEAK", "UNRATED", "UNDATED"]


def test_a_confidence_outside_zero_to_one_cannot_outrank_by_its_scale() -> None:
    rows = [_row("SCALED", 30, 90.0), _row("FRESH", 0, 0.9)]
    assert [r["correlated_entity"] for r in select_advice_links(rows, NOW)] == ["FRESH", "SCALED"]
    assert len(select_advice_links([_row(f"N{i}") for i in range(40)], NOW)) == 12


class _Graph:
    def __init__(self, first: List[Dict[str, Any]], second: List[Dict[str, Any]]) -> None:
        self.answers, self.calls = [first, second], []

    async def query(self, cypher: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        self.calls.append((cypher, params))
        return self.answers[len(self.calls) - 1]


def _record(source: str, rel: str, target: str, hop: int = 1, total: int | None = None, confidence: float = 0.9) -> Dict[str, Any]:
    r = {"source_name": source, "relationship": rel, "target_name": target, "target_id": target, "confidence": confidence,
         "weight": 1.0, "hop_level": hop}
    if total is not None:
        r["type_total"] = total
    return r


def test_the_route_shares_by_type_and_says_how_many_are_stored() -> None:
    first = [_record("NVDA", "SYMPATHY_MOVER", f"S{i}", total=61) for i in range(60)] + [_record("NVDA", "SUPPLIER_TO", "TSM", total=6,
                                                                                               confidence=0.2)]
    out = asyncio.run(route.get_entity_graph("NVDA", hops=1, graph=_Graph(first, []), db=None))
    assert len(out["connections"]) == route.FIRST_HOP_LINKS and "TSM" in {c["target_name"] for c in out["connections"]}
    assert out["link_totals"] == {"SYMPATHY_MOVER": 61, "SUPPLIER_TO": 6} and out["total_links"] == 67


def test_two_steps_keep_the_centre_first_and_ask_only_about_shown_neighbours() -> None:
    graph = _Graph([_record("NVDA", "PEER_OF", "AMD", total=1, confidence=0.1)],
                   [_record("COXE", "INSIDER_OF", "AMD", hop=2, confidence=1.0), _record("NVDA", "PEER_OF", "AMD", hop=2)])
    out = asyncio.run(route.get_entity_graph("NVDA", hops=2, graph=graph, db=None))
    assert graph.calls[1][1]["neighbours"] == ["AMD"]
    # The page takes its centre from the first row, so a stronger second-step link must not come before the first step.
    assert [(c["source_name"], c["hop_level"]) for c in out["connections"]] == [("NVDA", 1), ("COXE", 2)]


def test_both_explorer_queries_order_before_they_cut() -> None:
    for query in (route._FIRST_HOP_QUERY, route._SECOND_HOP_QUERY):
        assert query.index("ORDER BY") < query.index("[0..$per_") and "LIMIT" not in query
