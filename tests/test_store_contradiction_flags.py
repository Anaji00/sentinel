"""Record-only contradiction flags (scripts/store_contradiction_flags.py, migration 0107)."""
import importlib.util
import pathlib
from datetime import datetime, timezone

spec = importlib.util.spec_from_file_location("store_flags", pathlib.Path(__file__).resolve().parents[1] / "scripts" / "store_contradiction_flags.py")
store = importlib.util.module_from_spec(spec)
spec.loader.exec_module(store)


def _row(i, agent, direction, at="2026-11-27T10:00:00+00:00", ticker="ABC"):
    return {"id": i, "agent_name": agent, "ticker": ticker, "direction": direction, "occurred_at": at}


def test_every_call_gets_a_value_and_a_clean_call_gets_an_empty_list():
    calls = store.calls_from_rows([_row(1, "a.baseline", "up"), _row(2, "a.sympathy", "down"), _row(3, "b", "up", ticker="XYZ")])
    updates, summary = store.updates_for(calls)
    got = dict(updates)
    assert set(got) == {1, 2, 3} and got[3] == []                       # computed, no flag: [] not NULL
    assert got[1] == ["sibling_contradiction"] and summary["flagged"] == 2


def test_string_timestamps_are_parsed_and_pre_fix_siblings_are_marked_as_artifacts():
    early = "2026-11-20T10:00:00+00:00"
    calls = store.calls_from_rows([_row(1, "a.baseline", "up", early), _row(2, "a.sympathy", "down", early)])
    assert isinstance(calls[0]["at"], datetime) and calls[0]["at"].tzinfo is not None
    got = dict(store.updates_for(calls)[0])
    assert got[1] == ["sibling_pre_fix_artifact"] and datetime(2026, 11, 20, tzinfo=timezone.utc) < calls[0]["at"]


def test_migration_adds_a_nullable_column_only():
    sql = (pathlib.Path(__file__).resolve().parents[1] / "shared" / "db" / "migrate.py").read_text(encoding="utf8")
    block = sql[sql.index('"version": "0107_agent_prediction_contradiction_flags"'):]
    block = block[:block.index('"transactional"')]
    assert "ADD COLUMN IF NOT EXISTS contradiction_flags TEXT[]" in block and "NOT NULL" not in block and "DEFAULT" not in block
