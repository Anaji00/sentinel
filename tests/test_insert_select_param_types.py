"""An INSERT ... SELECT that reads a parameter twice must cast it (24 Dec 2026)."""
import ast
import re
from pathlib import Path
from typing import List

ROOT = Path(__file__).resolve().parents[1]
_INSERT_SELECT = re.compile(r"INSERT\s+INTO\b.*?\bSELECT\b(?P<items>.*?)\b(?:FROM|WHERE)\b(?P<rest>.*)", re.S | re.I)


def _uncast_reused(sql: str) -> List[str]:
    """Parameters a SELECT list takes bare that the rest of the statement uses again."""
    found = _INSERT_SELECT.search(sql)
    if not found:
        return []
    bare = [p for p in re.findall(r"(\$\d+)\b(?!\s*::)", found["items"])]
    return [p for p in bare if re.search(re.escape(p) + r"\b", found["rest"])]


def test_the_check_sees_the_statement_that_stopped_agent_telemetry():
    # Postgres reads a bare $1 in a SELECT list as text and in `agent_name = $1` as varchar, and refuses the statement: no row was stored for hours.
    broken = "INSERT INTO t (a, b) SELECT $1, $2::int WHERE NOT EXISTS (SELECT 1 FROM t WHERE a = $1 AND b = $2)"
    assert _uncast_reused(broken) == ["$1"]
    assert _uncast_reused(broken.replace("SELECT $1,", "SELECT $1::varchar,")) == []


def test_no_insert_select_reuses_a_bare_parameter():
    bad = []
    for root in ("services", "shared"):
        for path in sorted((ROOT / root).rglob("*.py")):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and _uncast_reused(node.value):
                    bad.append(f"{path.relative_to(ROOT)}:{node.lineno} {_uncast_reused(node.value)}")
    assert bad == []
