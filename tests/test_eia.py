"""The EIA's weekly petroleum stocks, parsed from its history pages."""

import asyncio
import json
import pathlib
import sys
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import eia  # noqa: E402

PAGE = """<tr> <td class='B6'>&nbsp;&nbsp;2025-Dec</td> <td class='B5'>12/26&nbsp;</td> <td class='B3'>422,888&nbsp;&nbsp;&nbsp;</td>
 <td class='B5'>01/02&nbsp;</td> <td class='B3'>419,056&nbsp;&nbsp;&nbsp;</td> <td class='B5'>&nbsp;</td> <td class='B3'>&nbsp;</td> </tr>
<tr> <td class='B6'>&nbsp;&nbsp;2026-Jan</td> <td class='B5'>01/09&nbsp;</td> <td class='B3'>422,447&nbsp;&nbsp;&nbsp;</td> </tr>
<tr> <td height='5' colspan='13'></td> </tr>"""


def test_history_rows_become_dated_values_across_the_year_end() -> None:
    assert eia.parse_history(PAGE) == [(date(2025, 12, 26), 422888.0), (date(2026, 1, 2), 419056.0),
                                       (date(2026, 1, 9), 422447.0)]
    assert eia.parse_history("<html></html>") == []


def test_a_week_is_judged_against_its_own_record() -> None:
    start = date(2020, 1, 3)
    hist = [(start + timedelta(weeks=i), 400000.0 + (1000 if i % 2 else -1000)) for i in range(300)]
    hist.append((hist[-1][0] + timedelta(weeks=1), hist[-1][1] - 9000))       # a big draw
    rep = eia.week_report(hist)
    assert rep["change"] == -9000
    assert rep["change_z"] < -3
    assert rep["five_year_avg"] is not None and rep["week_ending"] == hist[-1][0].isoformat()
    assert eia.week_report(hist[:10]) is None


# -- the API and the refusal (25 Dec 2026) -----------------------------------

def _macro():
    import importlib.util
    spec = importlib.util.spec_from_file_location("macro_eia", ROOT / "services" / "collector-macro" / "main.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Db:
    def __init__(self) -> None:
        self.rows: list = []

    async def execute_many(self, sql, rows) -> None:
        self.rows += rows


class _Session:
    def __init__(self, status: int, body: str) -> None:
        self.status, self.body, self.asked = status, body, []

    def get(self, url, params=None, timeout=None):
        self.asked.append((url, params))
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def text(self) -> str:
        return self.body


def _refresh(monkeypatch, status: int, body: str, key: str = ""):
    mod, db, session = _macro(), _Db(), _Session(status, body)

    async def _no_wait(_seconds):
        return None

    monkeypatch.setattr(mod.asyncio, "sleep", _no_wait)
    monkeypatch.setenv("EIA_API_KEY", key)
    return *asyncio.run(mod.refresh_eia(db, session)), db, session


def test_a_refusal_is_reported_and_not_called_a_refresh(monkeypatch) -> None:
    stored, error, db, session = _refresh(monkeypatch, 403, "<h1>Access Denied</h1>")
    assert stored == [] and db.rows == []
    assert error == "HTTP 403: Access Denied (EIA_API_KEY is not set)"
    assert len(session.asked) == 1, "a site that refuses us is not asked four more times"


def test_with_a_key_all_five_series_come_from_the_api(monkeypatch) -> None:
    body = json.dumps({"response": {"total": "2", "data": [{"period": "2026-12-18", "value": "419056"}, {"period": "2026-12-11", "value": 422888},
                                                           {"period": "2026-12-04", "value": None}]}})
    stored, error, db, session = _refresh(monkeypatch, 200, body, key="k123")
    assert error is None and stored == [*eia.SERIES, *eia.PRICES]
    assert db.rows[:2] == [("crude_commercial", date(2026, 12, 11), 422888.0), ("crude_commercial", date(2026, 12, 18), 419056.0)]
    assert {(u.split("petroleum/")[1], p["facets[series][]"]) for u, p in session.asked} == {
        *(("stoc/wstk/data/", sid) for sid, _ in eia.SERIES.values()), ("pri/gnd/data/", "EMM_EPMR_PTE_NUS_DPG")}


def test_the_key_stays_out_of_the_reason_and_an_odd_answer_is_a_failure(monkeypatch) -> None:
    _, error, _, _ = _refresh(monkeypatch, 403, '{"error": {"code": "API_KEY_INVALID", "key": "k123"}}', key="k123")
    assert "API_KEY_INVALID" in error and "k123" not in error
    stored, error, _, session = _refresh(monkeypatch, 200, '{"response": {}}', key="k123")
    assert stored == [] and error == "request failed: ValueError" and len(session.asked) == 5
