"""A bank judged against its own earlier quarters, beside the fixed limits that the largest banks always exceed. Offline."""
from __future__ import annotations

import asyncio
from datetime import date
from typing import Any, Dict, List

from shared.utils import public_liquidity_credit as plc
from tests.collection_fakes import Resp, Session, load

wave4 = load("services/collector-filings/public_corp_wave4.py", "public_corp_wave4_bank_test")
ENDS = ((3, 31), (6, 30), (9, 30), (12, 31))


def _quarters(n: int, last: date = date(2026, 9, 30)) -> List[date]:
    """`n` quarter ends, newest first."""
    k = last.year * 4 + (last.month - 1) // 3
    return [date(q // 4, *ENDS[q % 4]) for q in range(k, k - n, -1)]


def _bank(n: int = 13, **newest: Any) -> List[Dict[str, Any]]:
    base = {"cert": "628", "uninsured_dep_pct": 55.0, "deposits_m": 1000.0, "cre_m": 100.0, "cre_to_equity_pct": 120.0}
    rows = [{**base, "report_date": d} for d in _quarters(n)]
    rows[0].update(newest)
    return rows


def _judged(rows: List[Dict[str, Any]]) -> tuple:
    return plc.bank_change(rows)[("628", rows[0]["report_date"])]


def test_a_large_bank_that_has_always_been_large_is_normal() -> None:
    assert _judged(_bank()) == ("normal", [])


def test_each_change_is_named() -> None:
    assert "15 points" in _judged(_bank(uninsured_dep_pct=70.0))[1][0]
    assert _judged(_bank(deposits_m=880.0)) == ("elevated", ["deposits fell 12% in a quarter"])
    assert "up 60%" in _judged(_bank(cre_m=160.0, cre_to_equity_pct=310.0))[1][0]
    assert _judged(_bank(cre_m=160.0, cre_to_equity_pct=290.0))[0] == "normal"        # growing, but under the limit
    assert _judged(_bank(cre_m=110.0, cre_to_equity_pct=310.0))[0] == "normal"        # over it, but not growing


def test_too_little_history_or_a_missing_quarter_is_no_verdict() -> None:
    assert plc.bank_change(_bank(4)) == {}
    rows = _bank(6)
    del rows[2]
    assert ("628", rows[0]["report_date"]) not in plc.bank_change(rows)


def test_a_figure_the_bank_did_not_report_is_not_a_change() -> None:
    assert _judged(_bank(uninsured_dep_pct=None, deposits_m=None, cre_m=None, cre_to_equity_pct=None)) == ("normal", [])


class _Db:
    def __init__(self) -> None:
        self.rows: List[tuple] = []

    async def execute_many(self, sql: str, rows: List[tuple]) -> None:
        assert sql.count("$") == len(rows[0])
        self.rows += rows


def _stored() -> List[tuple]:
    def answer(url: str, params: Any) -> Resp:
        if "failures" in url:
            return Resp(js={"data": []})
        assert params["limit"] == "300"
        return Resp(js={"data": [{"data": {"CERT": str(c), "NAME": "B", "REPDTE": d.strftime("%Y%m%d"), "DEP": 1e6, "DEPUNA": 5e5, "EQ": 1e5}}
                                 for d in _quarters(13) for c in range(21)]})
    db = _Db()
    asyncio.run(wave4.poll_fdic_bank_stress(db, Session(answer)))
    return db.rows


def test_the_switch_decides_which_flag_the_readers_see(monkeypatch) -> None:
    rows = _stored()
    assert len(rows) == 80                              # as many as before: the older quarters are only compared with
    assert {(r[9], r[10]) for r in rows} == {("elevated", "normal")}
    monkeypatch.setenv("FDIC_OWN_HISTORY", "1")
    assert {(r[9], r[10]) for r in _stored()} == {("normal", "normal")}
