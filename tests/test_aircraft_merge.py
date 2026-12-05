"""Aircraft stored twice by id case (4 Dec 2026): only a clearly stale upper-case copy with ordinary links may be folded away."""
from pathlib import Path
from typing import Any, Dict, List

from shared.utils.aircraft_merge import MOVABLE_TYPES, merge_pair, merge_query

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "merge_aircraft_case_duplicates.py"


def _node(node_id: str, updated: int, links: List[Dict[str, Any]] | None = None) -> Dict[str, Any]:
    return {"id": node_id, "updated": updated, "links": links if links is not None else [{"type": "LOCATED_IN", "outbound": True}]}


def test_the_lower_case_node_is_kept_whichever_comes_first() -> None:
    lower, upper = _node("4ca766", 1_796_000_000_000), _node("4CA766", 1_787_900_000_000)
    for nodes in ([lower, upper], [upper, lower]):
        assert merge_pair(nodes) == (lower, upper, "")


def test_anything_unusual_is_left_alone() -> None:
    lower, upper = _node("4ca766", 1_796_000_000_000), _node("4CA766", 1_787_900_000_000)
    cases = [
        [lower],
        [lower, upper, _node("4Ca766", 1)],
        [lower, _node("4ca767", 1_787_900_000_000)],
        [lower, _node("4Ca766", 1_787_900_000_000)],
        [lower, _node("4CA766", 1_797_000_000_000)],                       # the upper-case copy is the newer one
        [lower, _node("4CA766", 0)],                                       # no update time to judge by
        [lower, _node("4CA766", 1_787_900_000_000, [{"type": "OWNS", "outbound": True}])],
        [lower, _node("4CA766", 1_787_900_000_000, [{"type": "LOCATED_IN", "outbound": False}])],
    ]
    for nodes in cases:
        keep, old, why = merge_pair(nodes)
        assert keep is None and old is None and why, nodes


def test_every_movable_link_is_moved_before_the_copy_is_deleted() -> None:
    query = merge_query()
    for t in MOVABLE_TYPES:
        assert query.index(f"MERGE (keep)-[k:{t}]->(x)") < query.index("DETACH DELETE old")
    assert query.count("DETACH DELETE") == 1


def test_the_script_changes_nothing_without_apply_and_never_overwrites_an_export() -> None:
    src = SCRIPT.read_text(encoding="utf-8")
    assert src.index("if not apply:") < src.index("statement = merge_query()")
    assert 'open(export, "x"' in src
