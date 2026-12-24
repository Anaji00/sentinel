"""24 Dec 2026: committees were guessed from a surname fragment, so Al Green carried Mark Green's and every Scott carried one Scott's."""
import asyncio
from datetime import date
from unittest.mock import AsyncMock

from shared.utils import congress_committees as cc
from shared.utils import public_accountability as pa
from tests.collection_fakes import Resp, Session, load

civic = load("services/collector-civic/public_expansion.py", "civic_expansion_congress_test")


def _person(bioguide, first, last, state, kind, **more):
    return {"id": {"bioguide": bioguide}, "name": {"first": first, "last": last, **more}, "terms": [{"type": "sen", "state": "XX"}, {"type": kind, "state": state}]}


LEGISLATORS = [
    _person("G1", "Al", "Green", "TX", "rep"), _person("S1", "Tim", "Scott", "SC", "sen"), _person("S2", "Rick", "Scott", "FL", "sen"),
    _person("C1", "Dan", "Crenshaw", "TX", "rep"), _person("L1", "Ben Ray", "Luján", "NM", "sen"),
]
COMMITTEES = [{"thomas_id": "HSAS", "name": "House Committee on Armed Services"}, {"thomas_id": "HSBA", "name": "House Committee on Financial Services"},
              {"thomas_id": "SSBK", "name": "Senate Committee on Banking, Housing, and Urban Affairs"}]
MEMBERSHIP = {"HSBA": [{"name": "Al Green", "bioguide": "G1"}], "HSAS": [{"name": "Dan Crenshaw", "bioguide": "C1"}],
              "HSAS02": [{"name": "Al Green", "bioguide": "G1"}], "SSBK": [{"name": "Tim Scott", "bioguide": "S1"}, {"bioguide": "L1"}]}
ROSTER = cc.build_roster(LEGISLATORS, COMMITTEES, MEMBERSHIP)


def test_the_name_state_and_chamber_together_pick_one_person():
    assert cc.committees_of(ROSTER, "Hon. Al Green", "TX", "House") == ("House Committee on Financial Services",)
    assert cc.committees_of(ROSTER, "Mark Green", "TN", "House") == ()
    assert cc.committees_of(ROSTER, "Mark Green", "TX", "House") == ()
    assert cc.committees_of(ROSTER, "Rick Scott", "FL", "Senate") == ()
    assert cc.committees_of(ROSTER, "Scott", "SC", "Senate") == ()
    assert cc.committees_of(ROSTER, "Daniel Crenshaw Jr.", "TX", "House") == ("House Committee on Armed Services",)
    assert cc.committees_of(ROSTER, "Ben Ray Lujan", None, "Senate") == ("Senate Committee on Banking, Housing, and Urban Affairs",)


def _label(rows, status=200):
    db = AsyncMock()
    db.query.return_value = rows
    answers = dict(zip(cc.FILES, (LEGISLATORS, COMMITTEES, MEMBERSHIP)))
    asyncio.run(civic.label_committee_conflicts(db, Session(lambda url, _p: Resp(status=status, js=answers[url.rsplit("/", 1)[1]]))))
    return db


def test_stored_labels_are_set_and_a_guessed_one_is_cleared():
    row = {"chamber": "House", "state": "TX", "ticker": "LMT"}
    db = _label([
        {**row, "doc_id": "a", "member": "Dan Crenshaw", "committee_conflict": None},
        {**row, "doc_id": "b", "member": "Al Green", "committee_conflict": "Homeland Security"},
        {**row, "doc_id": "c", "member": "Dan Crenshaw", "committee_conflict": "House Committee on Armed Services"},
    ])
    assert db.execute_many.await_args.args[1] == [("a", "House Committee on Armed Services"), ("b", None)]


def test_an_unread_roster_changes_nothing():
    db = _label([], status=503)
    db.query.assert_not_awaited()
    db.execute_many.assert_not_awaited()


def test_a_filing_row_split_over_lines_is_read_and_never_borrows_the_next_ticker():
    text = ("SP Apple Inc. - Common Stock (AAPL)\n[ST]\nS (partial)\n12/01/2026 12/05/2026 $1,001 -\n$15,000\n"
            "Mystery Fund (ABCD)\n[OT]\nLockheed Martin Corp (LMT)\n[ST]\nP 12/02/2026 12/05/2026 $15,001 - $50,000\n")
    rows = pa.parse_house_ptr_pdf_text(text, doc_id="d", member="X", state="TX", filed_date=date(2026, 12, 16))
    assert [(r["ticker"], r["side"], r["amount_range"]) for r in rows] == [("AAPL", "sell", "$1,001 - $15,000"), ("LMT", "buy", "$15,001 - $50,000")]
    assert all(r["committee_conflict"] is None for r in rows)
