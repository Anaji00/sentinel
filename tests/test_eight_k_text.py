"""8-Ks by company number, with what they say (services/collector-filings/eight_k_text.py). Offline."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from shared.utils import eight_k_text as ek
from tests.collection_fakes import Resp, Session, load

mod = load("services/collector-filings/eight_k_text.py", "eight_k_text_under_test")
NOW = datetime(2026, 12, 24, 15, tzinfo=timezone.utc)
ACC = "0001104659-26-140001"
INDEX = f"https://www.sec.gov/Archives/edgar/data/77/000110465926140001/{ACC}-index.htm"
BODY = """<html><body><p>FORM 8-K</p><p>Check the box if the filing satisfies an obligation under Item 5.02 rules</p>
<table><tr><td>Item&nbsp;5.02</td><td>Departure of Directors or Certain Officers.</td></tr></table>
<p>On December 23, 2026, the Chief Financial Officer resigned, effective immediately, after a disagreement over accounting policy.</p>
<p>Item 2.02. Results of Operations and Financial Condition.</p><p>The release is furnished as Exhibit 99.1. The information in Item 5.02 of this report
is not incorporated here.</p><p>Item 9.01 Financial Statements and Exhibits.</p><p>99.1 Press release dated December 23, 2026, and nothing more to say</p>
<p>SIGNATURES</p><p>Pursuant to the requirements</p></body></html>"""


@pytest.fixture(autouse=True)
def _no_wait(monkeypatch):
    async def free() -> None:
        return None
    monkeypatch.setattr(mod, "sec_slot", free)


def _record(accession=ACC, cik="77", name="ACME HOLDINGS CORP", form="8-K", items=("5.02", "9.01")):
    return {"accession_number": accession, "cik": cik, "company_name": name, "form": form, "items": list(items),
            "filed_at": "2026-12-23T16:31:00-05:00", "index_url": INDEX}


class Db:
    def __init__(self, rows=()):
        self.rows, self.many, self.ran, self.down = list(rows), [], [], False

    async def query(self, _sql, *_a):
        return self.rows

    async def execute_many(self, sql, rows):
        if self.down:
            raise ConnectionError("database down")
        self.many += rows

    async def execute(self, sql, *args):
        self.ran.append((sql, args))


def test_each_item_gets_its_own_words() -> None:
    got = ek.item_passages(BODY, ["5.02", "2.02", "9.01"])
    assert set(got) == {"5.02", "2.02"}                                  # the exhibit list says nothing
    assert "resigned, effective immediately" in got["5.02"] and "Exhibit 99.1" not in got["5.02"]
    assert "not incorporated here" in got["2.02"]                        # a mention of an item inside a sentence does not end the passage
    assert "Press release dated" not in got["2.02"]


def test_text_is_bounded_and_the_cut_is_said() -> None:
    text, cut = ek.release_text("<p>" + "Revenue rose. " * 5000 + "</p>")
    assert cut and len(text) <= ek.MAX_RELEASE_CHARS + 3
    assert ek.release_text("<p>x</p>") == (None, False)


def test_a_filing_the_name_matching_misses_is_recorded_as_missed() -> None:
    db = Db()

    async def database():
        return db
    rec = mod.FeedRecorder(database, lambda: {"77": "ACME", "88": "BETA"}, lambda name: "BETA" if "BETA" in name else None)
    records = [_record(), _record("0001104659-26-140002", "88", "BETA INC"), _record("0001104659-26-140003", "99", "PRIVATE FUND LP")]
    assert asyncio.run(rec(records)) == 2                                # an unlisted filer is not kept
    assert [(r[2], r[7]) for r in db.many] == [("ACME", None), ("BETA", "BETA")]
    assert db.many[0][6] == datetime(2026, 12, 23, 21, 31, tzinfo=timezone.utc)
    assert asyncio.run(rec(records)) == 0 and len(db.many) == 2


def test_records_are_offered_again_after_a_failed_write_or_an_unloaded_registry() -> None:
    db, registry = Db(), {}

    async def database():
        return db
    rec = mod.FeedRecorder(database, lambda: registry, lambda _n: None)
    assert asyncio.run(rec([_record()])) == 0
    registry["77"], db.down = "ACME", True
    assert asyncio.run(rec([_record()])) == 0
    db.down = False
    assert asyncio.run(rec([_record()])) == 1


def _row(attempts=0):
    return {"accession": ACC, "ticker": "ACME", "items": ["5.02", "2.02"], "index_url": INDEX, "attempts": attempts}


def _answer(url, _params):
    if url.endswith("index.json"):
        return Resp(js={"directory": {"item": [{"name": n} for n in ("tm1_8k.htm", "tm1_ex99-1.htm", f"{ACC}-index.htm", "R1.htm")]}})
    return Resp(text="<p>Acme today announced record quarterly revenue of $2 billion.</p>" if "ex99" in url else BODY)


def test_a_filing_is_read_with_its_release() -> None:
    db, session = Db([_row()]), Session(_answer)
    out = asyncio.run(mod.read_pending(db, session, {"User-Agent": "x", "Host": "data.sec.gov"}, NOW))
    assert out["stored"] == 1 and len(session.calls) == 3
    _, args = db.ran[0]
    assert args[:2] == (ACC, "stored") and "resigned" in args[2]["5.02"] and "record quarterly revenue" in args[3]
    assert args[5].endswith("tm1_ex99-1.htm") and args[6].endswith("tm1_8k.htm")


def test_a_failed_read_waits_longer_each_time_and_is_then_parked() -> None:
    assert ek.after_failure(1, NOW) == ("pending", NOW + timedelta(minutes=5))
    assert ek.after_failure(3, NOW) == ("pending", NOW + timedelta(minutes=45))
    db = Db([_row(attempts=ek.MAX_ATTEMPTS - 1)])
    out = asyncio.run(mod.read_pending(db, Session(lambda *_: Resp(status=404)), {}, NOW))
    assert out["failed"] == 1 and db.ran[0][1][1] == "parked"


def test_a_refusal_stops_the_pass_and_costs_no_attempt() -> None:
    db, session = Db([_row(), _row()]), Session(lambda *_: Resp(status=429))
    out = asyncio.run(mod.read_pending(db, session, {}, NOW))
    assert out["refused"] == 1 and len(session.calls) == 1 and not db.ran


def test_nothing_is_published_from_the_record() -> None:
    """The table is a shadow: until Alessio decides, only the name-matched path may reach the veto and the alerts."""
    source = open(mod.__file__, encoding="utf-8").read()
    assert "SentinelProducer" not in source and "Topics" not in source and "INSERT INTO events" not in source


def test_the_record_keeps_every_item_while_the_alerts_get_the_first() -> None:
    db = Db()

    async def database():
        return db
    asyncio.run(mod.FeedRecorder(database, lambda: {"77": "ACME"}, lambda _n: "ACME")([{**_record(items=("1.01",)), "all_items": ["1.01", "3.01", "9.01"]}]))
    assert db.many[0][5] == ["1.01", "3.01", "9.01"]


def test_the_repair_fills_only_what_the_sec_lists_and_the_record_lacks() -> None:
    script = load("scripts/repair_8k_items.py", "repair_8k_items_under_test")
    at_sec = script.listed_items({"filings": {"recent": {"accessionNumber": ["a", "b", "c"], "items": ["3.02,8.01,9.01", "2.02,9.01", ""]}}})
    rows = [{"accession": "a", "items": ["3.02"]}, {"accession": "b", "items": ["2.02", "9.01"]}, {"accession": "c", "items": ["7.01"]},
            {"accession": "d", "items": ["5.02"]}]
    assert [(r["accession"], full) for r, full in script.to_fix(rows, at_sec)] == [("a", ["3.02", "8.01", "9.01"])]
    assert script.undo_sql(rows[0]) == "UPDATE eight_k_filings SET items = '{3.02}' WHERE accession = '';"
    assert script.undo_sql({"accession": ACC, "items": ["1.01", "'; DROP"]}) == f"UPDATE eight_k_filings SET items = '{{1.01}}' WHERE accession = '{ACC}';"
