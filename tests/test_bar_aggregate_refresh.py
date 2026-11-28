"""A backfill of bars older than a day must refresh the tradfi_bars_5m aggregate (swe-review R2, 22 Nov 2026): its own policy refreshes only the last
day, and one large refresh caused a Postgres out-of-memory kill at 07:29 UTC on 22 Nov, so the refresh is a day at a time, rate-limited and counted."""
import asyncio
import importlib.util
import pathlib
from datetime import date, datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _bf():
    spec = importlib.util.spec_from_file_location("historical_backfill_refresh_test", ROOT / "services" / "collector-tradfi" / "historical_backfill.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.reset_aggregate_refresh()
    return mod


class _Db:
    def __init__(self, fail_days=()):
        self.calls, self.fail_days = [], set(fail_days)

    async def execute_without_transaction(self, sql, *params, timeout=None):
        self.calls.append(sql)
        if any(f"'tradfi_bars_5m', '{d}'" in sql for d in self.fail_days):
            raise RuntimeError("out of memory")


NOW = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)


def test_only_days_older_than_the_policys_last_day_are_marked():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 11, 18, tzinfo=timezone.utc), NOW, now=NOW)
    assert bf.pending_refresh_days() == [date(2026, 11, 18), date(2026, 11, 19), date(2026, 11, 20), date(2026, 11, 21)]
    bf.reset_aggregate_refresh()
    bf.mark_refresh_window(datetime(2026, 11, 23, 9, tzinfo=timezone.utc), NOW, now=NOW)      # a live top-up window
    assert bf.pending_refresh_days() == []


def test_a_flush_refreshes_at_most_the_batch_size_one_day_at_a_time_oldest_first():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 31, tzinfo=timezone.utc), now=NOW)
    db = _Db()
    out = asyncio.run(bf.flush_aggregate_refresh(db, max_days=3, min_interval_sec=0, pause_sec=0, mono=1000.0))
    assert out["refreshed"] == 3 and len(db.calls) == 3
    assert "'2026-08-01', '2026-08-02'" in db.calls[0] and "'2026-08-03', '2026-08-04'" in db.calls[2]
    assert bf.pending_refresh_calls() == 31 * 4 - 3, "the rest stays pending for later flushes (27 Nov: four views a day)"


def test_flushes_are_rate_limited_so_a_chunked_backfill_cannot_repeat_a_heavy_refresh():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 10, tzinfo=timezone.utc), now=NOW)
    db = _Db()
    asyncio.run(bf.flush_aggregate_refresh(db, max_days=2, min_interval_sec=300, pause_sec=0, mono=1000.0))
    again = asyncio.run(bf.flush_aggregate_refresh(db, max_days=2, min_interval_sec=300, pause_sec=0, mono=1100.0))
    assert again["skipped"] == "rate_limited" and len(db.calls) == 2
    later = asyncio.run(bf.flush_aggregate_refresh(db, max_days=2, min_interval_sec=300, pause_sec=0, mono=1400.0))
    assert later["refreshed"] == 2


def test_a_failing_day_is_counted_retried_a_few_times_then_parked_without_stopping_the_rest():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 4, tzinfo=timezone.utc), now=NOW)
    db = _Db(fail_days=["2026-08-02"])
    total_failed = 0
    for i in range(7):
        out = asyncio.run(bf.flush_aggregate_refresh(db, max_days=5, min_interval_sec=0, pause_sec=0, mono=1000.0 + i))
        total_failed += out["failed"]
    assert total_failed == bf.REFRESH_MAX_ATTEMPTS, "bounded retries, then parked"
    assert date(2026, 8, 2) not in bf.pending_refresh_days() and date(2026, 8, 1) not in bf.pending_refresh_days()
    assert bf.parked_refresh_days() == [date(2026, 8, 2)]


def test_backfill_bars_marks_and_flushes_its_window():
    src = (ROOT / "services" / "collector-tradfi" / "historical_backfill.py").read_text(encoding="utf-8")
    body = src.split("async def backfill_bars(")[1].split("_DAILY_INSERT_SQL")[0]
    assert "mark_refresh_window(" in body and "flush_aggregate_refresh(" in body
    assert body.index("_write_rows(db_client, rows)") < body.index("mark_refresh_window(") < body.index("flush_aggregate_refresh(")


# 26 Nov: draining only on the next backfill_bars call left days pending for ever once backfills stopped, and success was silent.

def test_the_periodic_drain_empties_pending_days_without_another_backfill_and_logs_each_success(caplog):
    import logging

    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 7, tzinfo=timezone.utc), now=NOW)
    db = _Db()
    clock = [1000.0]
    ticks = []

    async def getter():
        return db

    async def sleep(sec):
        ticks.append(sec)
        clock[0] += sec
        if len(ticks) > 10:
            raise asyncio.CancelledError

    caplog.set_level(logging.INFO, logger="collector.tradfi.backfill")
    try:
        asyncio.run(bf.aggregate_refresh_loop(getter, sleep=sleep, clock=lambda: clock[0], pause_sec=0))
    except asyncio.CancelledError:
        pass
    assert bf.pending_refresh_days() == [] and len(db.calls) == 7 * 4          # 27 Nov: four views a day
    assert all(s >= bf.REFRESH_MIN_INTERVAL_SEC for s in ticks), "never faster than the bound"
    done = [r.getMessage() for r in caplog.records if "Aggregate refresh" in r.getMessage()]
    assert len(done) == 10 and "pending 0" in done[-1] and "5m 2026-08-01" in done[0]
    assert bf.REFRESH_BATCH_DAYS * 3600 / bf.REFRESH_MIN_INTERVAL_SEC <= 36


def test_the_drain_survives_a_database_that_cannot_be_reached():
    bf = _bf()
    n = []

    async def getter():
        raise ConnectionError("db down")

    async def sleep(sec):
        n.append(sec)
        if len(n) > 2:
            raise asyncio.CancelledError

    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 2, tzinfo=timezone.utc), now=NOW)
    try:
        asyncio.run(bf.aggregate_refresh_loop(getter, sleep=sleep, pause_sec=0))
    except asyncio.CancelledError:
        pass
    assert len(n) == 3 and bf.pending_refresh_days(), "still pending, the loop kept going"


def test_two_flushes_cannot_overlap():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 2, tzinfo=timezone.utc), now=NOW)

    class Slow(_Db):
        async def execute_without_transaction(self, sql, *p, timeout=None):
            await asyncio.sleep(0.02)
            self.calls.append(sql)

    db = Slow()

    async def both():
        return await asyncio.gather(bf.flush_aggregate_refresh(db, min_interval_sec=0, pause_sec=0, mono=1.0),
                                    bf.flush_aggregate_refresh(db, min_interval_sec=0, pause_sec=0, mono=2.0))

    a, b = asyncio.run(both())
    assert b["skipped"] == "in_progress" and len(db.calls) == 3          # one flush of REFRESH_BATCH_DAYS calls, not two


def test_the_tradfi_collector_starts_the_drain():
    src = (ROOT / "services" / "collector-tradfi" / "main.py").read_text(encoding="utf-8")
    assert "aggregate_refresh_loop(get_timescale, store=" in src


# 27 Nov (K2, K3)

def test_every_view_is_refreshed_5m_first_one_view_and_day_per_call():
    bf = _bf()
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 2, tzinfo=timezone.utc), now=NOW)
    db = _Db()
    for i in range(3):
        asyncio.run(bf.flush_aggregate_refresh(db, min_interval_sec=0, pause_sec=0, mono=float(i)))
    views = [c.split("'")[1] for c in db.calls]
    assert views == ["tradfi_bars_5m"] * 2 + ["tradfi_bars_15m"] * 2 + ["tradfi_bars_30m"] * 2 + ["tradfi_bars_1h"] * 2
    assert bf.pending_refresh_calls() == 0
    assert bf.REFRESH_BATCH_DAYS * 3600 / bf.REFRESH_MIN_INTERVAL_SEC <= 36, "the 26 Nov budget of 36 calls an hour holds"


class _Raw:
    def __init__(self, fail_reads=0):
        self.kv, self.fail_reads = {}, fail_reads

    async def get(self, k):
        if self.fail_reads:
            self.fail_reads -= 1
            raise ConnectionError("redis down")
        return self.kv.get(k)

    async def set(self, k, v, **kw):
        self.kv[k] = v


def test_pending_and_parked_days_survive_a_restart():
    raw = _Raw()
    first = _bf()
    first.bind_refresh_store(raw)
    first.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 3, tzinfo=timezone.utc), now=NOW)
    asyncio.run(first.save_refresh_state())
    asyncio.run(first.flush_aggregate_refresh(_Db(), min_interval_sec=0, pause_sec=0, mono=1.0))
    left = first.pending_refresh_calls()
    second = _bf()                                  # a recreated container
    second.bind_refresh_store(raw)
    asyncio.run(second.load_refresh_state())
    assert second.pending_refresh_calls() == left == 9


def test_an_unread_store_is_never_overwritten_with_a_partial_list():
    raw = _Raw()
    raw.kv["sentinel:bars:aggregate_refresh"] = '{"pending": [["tradfi_bars_5m", "2026-07-01"]], "parked": []}'
    raw.fail_reads = 1
    bf = _bf()
    bf.bind_refresh_store(raw)
    bf.mark_refresh_window(datetime(2026, 8, 1, tzinfo=timezone.utc), datetime(2026, 8, 1, tzinfo=timezone.utc), now=NOW)
    asyncio.run(bf.load_refresh_state())            # fails
    before = raw.kv["sentinel:bars:aggregate_refresh"]
    raw.fail_reads = 1
    asyncio.run(bf.save_refresh_state())            # the read fails again: nothing is written
    assert raw.kv["sentinel:bars:aggregate_refresh"] == before
    asyncio.run(bf.save_refresh_state())            # the read works: merged, then written
    assert "2026-07-01" in raw.kv["sentinel:bars:aggregate_refresh"] and "2026-08-01" in raw.kv["sentinel:bars:aggregate_refresh"]
