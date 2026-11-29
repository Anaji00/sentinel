"""The dated asset-list copy (28 Nov 2026): a partial list is never stored as the day's, and a failure is never reported as recorded."""
import asyncio
from datetime import datetime, timezone

from services.agents import universe_snapshot_job as job
from shared.utils import universe_snapshot as us

NOW = datetime(2026, 11, 28, 5, tzinfo=timezone.utc)


def _assets(n):
    return [{"symbol": f"S{i}", "name": f"Company {i} Common Stock", "shortable": True, "easy_to_borrow": i % 2 == 0, "exchange": "NYSE"} for i in range(n)]


class _Db:
    def __init__(self, have=0, fail=False):
        self.have, self.fail, self.writes = have, fail, []

    async def query_one(self, sql, *args):
        return {"n": self.have}

    async def query(self, sql, *args):
        return [{"ticker": "S0", "sic": 3674}]

    async def execute(self, sql, *args):
        if self.fail:
            raise RuntimeError("write failed")
        self.writes.append(args)


def _run(db, assets):
    j = job.UniverseSnapshotJob(db)

    async def fetched():
        return assets

    j._assets = fetched
    return asyncio.run(j.run_once(NOW))


def test_a_whole_list_is_stored_once_with_its_flags_and_industry_codes():
    db = _Db()
    out = _run(db, _assets(us.MIN_SYMBOLS))
    assert out["recorded"] == 1 and out["with_sic"] == 1 and out["easy_to_borrow_stocks"] == us.MIN_SYMBOLS // 2
    day, taken_at, symbols, counts, rows = db.writes[0]
    assert day == NOW.date() and taken_at == NOW and symbols == counts["symbols"] == us.MIN_SYMBOLS
    # 29 Nov 2026: each row also keeps the venue's overnight flags (none listed here).
    assert rows["S0"] == ["stock", True, True, "NYSE", 3674, []] and rows["S1"] == ["stock", True, False, "NYSE", None, []]
    assert len(rows["S0"]) == len(us.FIELDS)


def test_a_short_or_missing_list_stores_nothing():
    for assets in ([], _assets(us.MIN_SYMBOLS - 1)):
        db = _Db()
        out = _run(db, assets)
        assert out["recorded"] == 0 and out["failed"] == 1 and db.writes == []


def test_a_day_already_stored_is_not_fetched_again():
    db = _Db(have=1)
    j = job.UniverseSnapshotJob(db)

    async def must_not_run():
        raise AssertionError("fetched again")

    j._assets = must_not_run
    assert asyncio.run(j.run_once(NOW))["why"] == "already recorded" and db.writes == []


def test_a_failed_write_is_not_reported_as_recorded():
    out = _run(_Db(fail=True), _assets(us.MIN_SYMBOLS))
    assert out["recorded"] == 0 and out["failed"] == 1
