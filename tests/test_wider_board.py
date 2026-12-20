"""The wider subject board (17 Dec 2026): five one-figure kinds, its own table and key, and the main board left as registered."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone

from services.agents import subject_board as sb
from shared.utils import level_readings as lr
from shared.utils import subject_readings as sr

TODAY = date(2026, 12, 16)


def _days(n, value=lambda i: 1.0):
    return [(TODAY - timedelta(days=n - 1 - i), value(i)) for i in range(n)]


def test_rank_surprise_reaches_the_bar_only_with_enough_history():
    assert lr.rank_surprise(10, [1.0] * 49) >= sr.MIN_SURPRISE
    assert lr.rank_surprise(10, [1.0] * 30) < sr.MIN_SURPRISE


def test_a_fee_jump_bigger_than_any_in_60_days_is_unusual_and_a_fall_is_not():
    series = _days(62, lambda i: 1.0 + 0.01 * (i % 3)) + [(TODAY + timedelta(days=1), 3.0)]
    got = lr.rise_reading("stock:GME", "borrow_fee", series, TODAY + timedelta(days=1))
    assert got is not None and got.unusual
    falling = _days(62, lambda i: 1.0 + 0.01 * (i % 3)) + [(TODAY + timedelta(days=1), 0.5)]
    assert lr.rise_reading("stock:GME", "borrow_fee", falling, TODAY + timedelta(days=1)) is None


def test_a_stale_or_short_series_gives_no_reading():
    assert lr.rise_reading("stock:X", "implied_vol", _days(70), TODAY + timedelta(days=10)) is None
    assert lr.rise_reading("stock:X", "implied_vol", _days(20), TODAY) is None


def test_page_views_spike_is_a_level_not_a_step():
    series = _days(61, lambda i: 100.0 + (i % 5)) + [(TODAY + timedelta(days=1), 2000.0)]
    got = lr.level_reading("stock:NVDA", "page_views", series, TODAY + timedelta(days=1))
    assert got is not None and got.unusual and got.top_score == 1.0


def test_short_interest_is_ranked_across_the_report_and_needs_a_whole_report():
    rows = [(f"T{i}", 100.0 + i, 100.0, 1000.0) for i in range(300)] + [("SQZ", 50000.0, 100.0, 1000.0)]
    got = {r.subject: r for r in lr.short_interest_readings(rows)}
    assert got["stock:SQZ"].unusual and not got["stock:T1"].unusual
    assert lr.short_interest_readings(rows[:50]) == []


def test_reg_sho_counts_only_a_first_listing_after_a_quiet_spell():
    listed = {TODAY - timedelta(days=i): {"OLD"} for i in range(1, 61)}
    listed[TODAY] = {"OLD", "NEW"}
    got = {r.subject: r for r in lr.reg_sho_readings(listed, TODAY)}
    assert set(got) == {"stock:NEW"} and got["stock:NEW"].unusual


def test_main_board_groups_are_unchanged_and_wide_kinds_are_one_figure():
    assert not set(lr.LEVEL_GROUPS) & set(sr.GROUPS)
    assert set(lr.LEVEL_GROUPS) <= sr.ONE_FIGURE
    r1 = sr.Reading("stock:GME", "borrow_fee", 1, 1, 1.0, None, 2.1, 60)
    r2 = sr.Reading("stock:GME", "page_views", 1, 1, 1.0, None, 2.1, 60)
    entries = sr.board([r1, r2], groups_of=lr.WIDE_GROUPS)
    assert [e.subject for e in entries] == ["stock:GME"] and entries[0].groups == ("attention", "short")


def test_two_short_selling_kinds_are_one_group_and_not_enough():
    r1 = sr.Reading("stock:GME", "borrow_fee", 1, 1, 1.0, None, 2.1, 60)
    r2 = sr.Reading("stock:GME", "reg_sho", 1, 1, 1.0, None, 2.1, 60)
    assert sr.board([r1, r2], groups_of=lr.WIDE_GROUPS) == []


def test_sql_only_switches_between_the_two_board_tables():
    assert "subject_board_wide" in sb._sql(sb._SAVE_ENTRY, sb.WIDE_TABLE)
    assert sb._sql(sb._GRADED, "subject_board") == sb._GRADED
    try:
        sb._sql(sb._GRADED, "users; drop")
    except ValueError:
        pass
    else:
        raise AssertionError("an unknown table must be refused")


def test_level_reads_are_bounded():
    for name, sql in sb._LEVEL_SQL.items():
        assert "$1::date" in sql, name


class _Raw:
    def __init__(self):
        self.kv = {}

    async def set(self, k, v, ex=None, nx=False):
        if nx and k in self.kv:
            return None
        self.kv[k] = v
        return True

    async def get(self, k):
        return self.kv.get(k)


class _Db:
    def __init__(self):
        self.saved = []

    async def query(self, sql, *args):
        return []

    async def execute(self, sql, *args):
        self.saved.append((sql, args))


def test_wide_entries_skip_main_board_subjects_and_go_to_their_own_table_and_key():
    job = sb.SubjectBoardJob(_Db(), _Raw())
    now = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
    levels = [sr.Reading(s, k, 1, 1, 1.0, None, 2.1, 60) for s in ("stock:GME", "stock:ORCL")
              for k in ("borrow_fee", "page_views")]
    job._levels = (now, levels)
    got = asyncio.run(job.board_wide(now, [], {}, {"stock:ORCL"}, {"stock:GME", "stock:ORCL"}))
    assert [e.subject for e in got] == ["stock:GME"]
    assert all("subject_board_wide" in sql for sql, _ in job.db.saved)
    blob = json.loads(job.raw.kv[sb.WIDE_BOARD_KEY])
    assert [s["subject"] for s in blob["subjects"]] == ["stock:GME"] and sb.BOARD_KEY not in job.raw.kv


def test_a_wide_entry_also_waits_out_the_main_boards_reentry_window():
    # Code review, 17 Dec 2026: a stock that left the main board could enter the wider one and be graded twice for one move.
    sql = sb._SAVE_WIDE_ENTRY
    assert "INSERT INTO subject_board_wide" in sql and "FROM subject_board_wide WHERE" in sql and "FROM subject_board WHERE" in sql


def test_main_board_subjects_cannot_crowd_wide_subjects_out_of_the_limit():
    # Code review, 17 Dec 2026: the board was cut to its 30 before main-board subjects were removed.
    job = sb.SubjectBoardJob(_Db(), _Raw())
    now = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
    main = {f"stock:M{i:02d}" for i in range(30)}
    strong = [sr.Reading(s, k, 1, 1, 1.0, None, 5.0, 60) for s in sorted(main) for k in ("borrow_fee", "page_views")]
    weak = [sr.Reading("stock:WIDE", k, 1, 1, 1.0, None, 2.1, 60) for k in ("borrow_fee", "page_views")]
    job._levels = (now, strong + weak)
    got = asyncio.run(job.board_wide(now, [], {}, main, main | {"stock:WIDE"}))
    assert [e.subject for e in got] == ["stock:WIDE"]


def test_a_pass_with_a_failed_level_read_is_not_kept():
    class _Failing(_Db):
        async def query(self, sql, *args):
            if "borrow_rates" in sql:
                raise RuntimeError("timeout")
            return []
    job = sb.SubjectBoardJob(_Failing(), _Raw())
    now = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
    asyncio.run(job.level_readings(now))
    assert job._levels[0] is None
    job.db = _Db()
    asyncio.run(job.level_readings(now + timedelta(minutes=10)))
    assert job._levels[0] == now + timedelta(minutes=10)


def test_a_short_report_counts_only_while_it_is_news():
    job = sb.SubjectBoardJob(_Db(), _Raw())
    rows = [{"ticker": "A", "settlement_date": date(2026, 11, 30), "short_qty": 2, "prev_short_qty": 1, "avg_daily_volume": 1}]
    assert asyncio.run(job._short_report(rows, datetime(2026, 12, 17, tzinfo=timezone.utc))) == []
    fresh = [{**rows[0], "settlement_date": date(2026, 12, 15)}]
    first = datetime(2026, 12, 24, tzinfo=timezone.utc)
    assert len(asyncio.run(job._short_report(fresh, first))) == 1
    assert asyncio.run(job._short_report(fresh, first + timedelta(hours=25))) == []


def test_nothing_reads_the_wider_board_into_a_model_or_an_alert():
    import pathlib
    root = pathlib.Path(__file__).resolve().parents[1]
    readers = [str(p) for base in ("services", "shared") for p in (root / base).rglob("*.py")
               if "WIDE_BOARD_KEY" in p.read_text(encoding="utf-8", errors="replace")]
    assert sorted(pathlib.Path(r).name for r in readers) == ["subject_board.py", "system.py"]
