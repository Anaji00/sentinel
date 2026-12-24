"""A new, empty database takes every step (24 Dec 2026). It stopped at 0015, which alters a table that only a later service created."""
import asyncio
import re

import asyncpg
import pytest

from shared.db import migrate

_ALTERED = re.compile(r"\bALTER TABLE (?:IF EXISTS )?(?:ONLY )?(\w+)", re.I)
_CREATED = re.compile(r"\bCREATE (?:TABLE|MATERIALIZED VIEW) (?:IF NOT EXISTS )?(\w+)", re.I)


def test_no_step_alters_a_table_that_nothing_before_it_created() -> None:
    from pathlib import Path

    known = {t.lower() for t in _CREATED.findall((Path(migrate.__file__).parent / "init.sql").read_text(encoding="utf-8"))}
    missing = []
    for step in migrate.MIGRATIONS:
        sql = re.sub(r"--[^\n]*", "", step["sql"] or "")
        known |= {t.lower() for t in _CREATED.findall(sql)}
        missing += [(step["version"], t) for t in _ALTERED.findall(sql) if t.lower() not in known]
    assert not missing


def test_the_agent_tables_are_the_ones_the_telemetry_worker_makes() -> None:
    from pathlib import Path

    def columns(source: str, table: str) -> str:
        return re.sub(r"\s+", " ", re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\s*\);", source, re.S).group(1)).strip()

    step = next(m["sql"] for m in migrate.MIGRATIONS if m["version"] == "0160_agent_tables_before_0015")
    worker = (Path(migrate.__file__).parents[2] / "services/telemetry-worker/main.py").read_text(encoding="utf-8")
    for table in ("agent_telemetry", "agent_predictions"):
        assert columns(step, table) == columns(worker, table)


class _Busy:
    def __init__(self, times: int) -> None:
        self.left, self.calls = times, 0

    async def execute_without_transaction(self, sql, timeout=None):
        self.calls += 1
        if self.left:
            self.left -= 1
            raise asyncpg.exceptions.LockNotAvailableError("could not refresh continuous aggregate due to a concurrent refresh")


def test_a_step_waits_for_the_database_s_own_refresh_and_gives_up_in_the_end(monkeypatch) -> None:
    monkeypatch.setattr(migrate, "LOCK_RETRY_SEC", 0)
    db = _Busy(2)
    asyncio.run(migrate._run_outside_transaction(db, "x", "CALL y()", None))
    assert db.calls == 3
    db = _Busy(99)
    with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
        asyncio.run(migrate._run_outside_transaction(db, "x", "CALL y()", None))
    assert db.calls == migrate.LOCK_RETRIES
