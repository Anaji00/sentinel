"""Layer audit R5 (built 27 Nov 2026): a daily-bar repair lists the stored grades it touched, and re-grades none."""
from __future__ import annotations

import asyncio
import importlib.util
import pathlib
from datetime import date, datetime, timezone

from shared.utils import bar_repair as br

ROOT = pathlib.Path(__file__).resolve().parents[1]
D = lambda d: date(2026, 11, d)  # noqa: E731


def _script():
    spec = importlib.util.spec_from_file_location("repair_daily_bars", ROOT / "scripts" / "repair_daily_bars.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _bar(close, volume=1.0):
    return {"open": close, "high": close, "low": close, "close": close, "volume": volume}


def test_new_and_repriced_bars_count_and_volume_alone_does_not():
    before = {("A", D(9)): _bar(10.0), ("A", D(10)): _bar(11.0), ("B", D(10)): _bar(5.0)}
    after = {("A", D(9)): _bar(10.0, volume=99.0), ("A", D(10)): _bar(11.5), ("B", D(10)): _bar(5.0 * (1 + 1e-9)), ("B", D(11)): _bar(6.0)}
    assert br.changed_bars(before, after) == {"A": {D(10)}, "B": {D(11)}}


def test_a_grade_is_touched_only_by_its_own_symbols_inside_its_window():
    row = br.Graded("t", "k", "w", ("A", "SPY"), D(10), D(12))
    assert br.touched([row], {"A": {D(13)}, "B": {D(11)}}) == []
    assert br.touched([row], {"SPY": {D(11)}}) == [(row, ["SPY 2026-11-11"])]       # SPY prices every grade that spans the day
    everyone = br.Graded("factor_ic", "k", "model IC", (), D(10), D(12))
    assert br.touched([everyone], {"B": {D(11)}, "C": {D(20)}}) == [(everyone, ["1 changed bars in the window"])]


def test_each_stored_grade_reads_the_right_window():
    stock, option = br.recommendation_grades([{"day": D(10), "horizon": "weekly", "ticker": "a", "direction": 1,
                                               "graded_at": "2026-11-18T00:00:00+00:00", "exit_day": D(17),
                                               "option_graded_at": "2026-11-20T01:00:00+00:00"}])
    assert (stock.symbols, stock.start, stock.end) == (("A", "SPY"), D(5), D(17))
    assert (option.what, option.symbols, option.end) == ("option grade", ("A",), D(20))
    excess, beta = br.prediction_grades([{"id": 7, "ticker": "A", "occurred_at": datetime(2026, 11, 16, 15, tzinfo=timezone.utc).isoformat(),
                                          "horizon_hours": 24, "sector_etf": "XLK", "excess_beta": 0.01}])
    assert excess.symbols == ("A", "SPY", "XLK") and excess.start == D(11) and excess.end == D(21)
    assert beta.end == D(15) and (D(16) - beta.start).days == br.BETA_PAD_DAYS
    unfilled = {"idea_day": D(10), "horizon": "weekly", "ticker": "A", "entry_day": None, "exit_day": None}
    open_trade = {**unfilled, "entry_day": D(11)}
    assert br.paper_grades([unfilled], D(20)) == []
    assert br.paper_grades([open_trade], D(20))[0].end == D(20)
    assert br.ic_grades([{"as_of": D(2), "horizon": "monthly", "end_day": None}]) == []


class _Db:
    """Answers the listing's reads and refuses anything that writes."""

    def __init__(self):
        self.sql = []

    async def query(self, sql, *args):
        self.sql.append(sql)
        assert sql.strip().upper().startswith("SELECT")
        if "FROM recommendation_log" in sql:
            return [{"day": D(10), "horizon": "weekly", "ticker": "A", "direction": 1, "graded_at": "x", "exit_day": D(17), "option_graded_at": None},
                    {"day": D(10), "horizon": "weekly", "ticker": "Z", "direction": 1, "graded_at": "x", "exit_day": D(12), "option_graded_at": None}]
        return []

    async def execute(self, *a):
        raise AssertionError("the listing must not write")


def test_the_listing_names_the_touched_rows_and_writes_nothing():
    mod, db, lines = _script(), _Db(), []
    assert asyncio.run(mod.list_touched(db, {"A": {D(16)}}, lines.append)) == 1
    text = "\n".join(lines)
    assert "recommendation_log | 2026-11-10 weekly A 1 | stock grade | A 2026-11-16" in text
    assert " Z " not in text and "None was re-graded." in text
    nothing: list = []
    assert asyncio.run(mod.list_touched(_Db(), {}, nothing.append)) == 0 and "none" in nothing[0]


def test_every_listing_query_is_a_read():
    mod = _script()
    for name in dir(mod):
        if name.endswith("_SQL"):
            assert getattr(mod, name).strip().upper().startswith("SELECT"), name
