"""The signal engine reads new events only when a cell could use them, and by an index on created_at (31 Dec 2026)."""
import asyncio
from pathlib import Path

import pytest

from services.agents import signal_engine as se
from shared.db.migrate import MIGRATIONS

ROOT = Path(__file__).resolve().parents[1]


class _Raw:
    def __init__(self):
        self.kept = {}

    async def get(self, key):
        return self.kept.get(key)

    async def set(self, key, value, **_k):
        self.kept[key] = value


@pytest.mark.parametrize("proven, shadow, reads", [({}, {}, 0), ({("a", "1d"): {}}, {}, 1), ({}, {("a", "1d"): {}}, 1)])
def test_events_are_read_only_when_a_cell_could_use_them(monkeypatch, proven, shadow, reads):
    asked = []

    class Db:
        async def query(self, sql, *args):
            asked.append(sql)
            return []

    async def cells(which):
        return which

    engine = se.SignalEngine.__new__(se.SignalEngine)
    engine.redis, engine.db = type("R", (), {"raw": _Raw()})(), Db()
    monkeypatch.setattr(engine, "_proven", lambda: cells(proven), raising=False)
    monkeypatch.setattr(engine, "_shadow_cells", lambda: cells(shadow), raising=False)
    assert asyncio.run(engine.live_tick()) == 0
    assert asked == [se._EVENTS_SQL] * reads and se.CURSOR_KEY in engine.redis.raw.kept, "the place reached moves on either way"


def test_the_index_step_holds_up_no_insert():
    step = next(m for m in MIGRATIONS if m["version"] == "0170_events_created_at_index")
    assert "ON ONLY events (created_at)" in step["sql"] and step["transactional"] is False
    script = (ROOT / "scripts" / "build_events_created_at_index.py").read_text(encoding="utf-8")
    assert "CREATE INDEX CONCURRENTLY" in script and "DROP INDEX CONCURRENTLY" in script
