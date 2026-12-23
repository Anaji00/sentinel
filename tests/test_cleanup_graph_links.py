"""Graph cleanup script (scripts/cleanup_graph_links.py): dry run by default, backup before delete, only the backed-up ids, edges only."""
import asyncio
import importlib.util
import json
import pathlib
import re

import pytest

spec = importlib.util.spec_from_file_location("cleanup_graph", pathlib.Path(__file__).resolve().parents[1] / "scripts" / "cleanup_graph_links.py")
cg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cg)


def _edge(i, t="PEER_OF"):
    return {"id": i, "t": t, "la": "Company", "a": "AAA", "lb": "Company", "b": "BBB", "p": {"source": "x"}}


class _Graph:
    def __init__(self, backup):
        self.calls, self.backup, self.backup_at_delete = [], backup, None

    async def query(self, cypher, params):
        self.calls.append((cypher, params))
        if cypher == cg._DELETE:
            self.backup_at_delete = pathlib.Path(self.backup).read_text(encoding="utf-8")
            return [{"n": len(params["ids"])}]
        if cypher == cg.QUERIES["self_loop"][0]:
            return [_edge("e1"), _edge("e2")]
        if cypher == cg.QUERIES["peer_index"][0]:
            return [_edge("e2"), _edge("e3")]                                     # e2 matches two classes
        return []


def test_dry_run_backs_up_and_deletes_nothing(tmp_path):
    path = str(tmp_path / "b.jsonl")
    g = _Graph(path)
    rows = asyncio.run(cg.run(g, cg.selected([]), path, apply=False, out=lambda *_: None))
    assert [r["id"] for r in rows] == ["e1", "e2", "e3"] and not any(c == cg._DELETE for c, _ in g.calls)
    # 27 Nov 2026 (code review): a preview writes beside the backup path, never to it, so it cannot replace an apply's only copy.
    assert not pathlib.Path(path).exists()
    lines = [json.loads(x) for x in pathlib.Path(path + ".dryrun").read_text(encoding="utf-8").splitlines()]
    assert [x["id"] for x in lines] == ["e1", "e2", "e3"] and lines[1]["classes"] == ["self_loop", "peer_index"] and lines[0]["p"] == {"source": "x"}


def test_an_apply_never_replaces_an_earlier_backup(tmp_path):
    path = tmp_path / "b.jsonl"
    path.write_text("the only copy of deleted edges", encoding="utf-8")
    g = _Graph(str(path))
    with pytest.raises(FileExistsError):
        asyncio.run(cg.run(g, cg.selected([]), str(path), apply=True, out=lambda *_: None))
    assert path.read_text(encoding="utf-8") == "the only copy of deleted edges" and not any(c == cg._DELETE for c, _ in g.calls)


def test_apply_deletes_only_the_backed_up_ids_and_after_the_backup(tmp_path):
    path = str(tmp_path / "b.jsonl")
    g = _Graph(path)
    asyncio.run(cg.run(g, cg.selected([]), path, apply=True, out=lambda *_: None))
    deletes = [p for c, p in g.calls if c == cg._DELETE]
    assert [i for p in deletes for i in p["ids"]] == ["e1", "e2", "e3"]
    assert len(g.backup_at_delete.splitlines()) == 3                              # the file was complete before the first delete


def test_no_query_writes_except_the_delete_by_id_and_no_node_is_deleted():
    for name, (cypher, _) in cg.QUERIES.items():
        assert not re.search(r"\b(DELETE|CREATE|MERGE|SET|REMOVE)\b", cypher), name
    assert re.fullmatch(r"MATCH \(\)-\[r\]->\(\) WHERE elementId\(r\) IN \$ids DELETE r RETURN count\(\*\) AS n", cg._DELETE)


def test_the_congress_class_is_opt_in_and_spares_purchases():
    assert "congress_not_purchase" not in cg.selected([]) and "congress_not_purchase" in cg.selected(["congress_not_purchase"])
    assert cg.selected(["congress_not_purchase"], only=True) == ["congress_not_purchase"]
    cypher, params = cg.QUERIES["congress_not_purchase"]
    assert "HOLDS_STAKE_IN" in cypher and "<> 'buy'" in cypher and params == {"feed": "stock_act_ptr"}


def test_the_mirror_class_is_opt_in():
    assert "mirrored_symmetric" not in cg.selected([]) and "mirrored_symmetric" in cg.selected(["mirrored_symmetric"])
    with pytest.raises(ValueError):
        cg.selected(["everything"])
