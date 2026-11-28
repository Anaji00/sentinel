"""27 Nov 2026, live: an import removed from fred_releases as unused was still reached as `fred.FRED_CONTEXT_KEY`, so the FRED context was not
stored from the deploy on (counted every ten minutes, collector_macro.fred_context_store). The sibling modules are loaded by file path, so no
import check sees such a use; this one does."""
import ast
import importlib.util
import pathlib
import sys

MACRO = pathlib.Path(__file__).resolve().parents[1] / "services" / "collector-macro"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"attr_check_{name}", MACRO / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module            # a dataclass looks its module up here while it is being defined
    spec.loader.exec_module(module)
    return module


def test_every_attribute_the_calendar_reads_from_fred_exists():
    fred = _load("fred_releases")
    tree = ast.parse((MACRO / "economic_calendar.py").read_text(encoding="utf-8"))
    used = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == "fred"}
    assert used, "the calendar no longer reads the fred module: delete this test"
    assert sorted(a for a in used if not hasattr(fred, a)) == []


def test_the_context_key_the_calendar_writes_is_the_one_agents_read():
    from shared.utils.rates import FRED_CONTEXT_KEY

    assert _load("economic_calendar").FRED_CONTEXT_KEY == FRED_CONTEXT_KEY
