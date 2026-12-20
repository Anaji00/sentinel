"""shared/utils/local_stakes.py: 13D/13G stakes placed by the issuer's EDGAR business address (reports/Everyday reader features -
16 Dec.md, F4)."""
from shared.utils import local_stakes as ls

# Shaped like STAKES_SQL rows from the sec_13d events stored on 17 Dec 2026.
EVENTS = [
    {"occurred_at": "2026-12-17T02:19:18+00:00", "cik": "0000912933", "ticker": "GF", "company_name": "NEW GERMANY FUND INC",
     "form_type": "SCHEDULE 13D/A", "filing_date": "2026-12-16", "accession_number": "000110465926130001",
     "primary_doc_url": "https://www.sec.gov/Archives/edgar/data/1510281/000110465926130001/index.htm",
     "headline": "Activist 13D amendment: Saba Capital Management, L.P. reports 28.93% of GF (from 26.69%)"},
    {"occurred_at": "2026-12-17T01:10:54+00:00", "cik": "1724521", "ticker": "RCUS", "company_name": "Arcus Biosciences, Inc.",
     "form_type": "SCHEDULE 13D/A", "filing_date": "2026-12-16", "accession_number": "000119312526400001", "primary_doc_url": None,
     "headline": "Activist 13D amendment: GILEAD SCIENCES, INC. reports 17.70% of RCUS"},
    {"occurred_at": "2026-12-16T21:00:00+00:00", "cik": "1724521", "ticker": "RCUS", "company_name": "Arcus Biosciences, Inc.",
     "form_type": "SCHEDULE 13G", "filing_date": "2026-12-16", "accession_number": "000090266426000002", "primary_doc_url": None,
     "headline": "Passive 13G: MILLENNIUM MANAGEMENT LLC reports 5.40% of RCUS"},
    {"occurred_at": "2026-12-16T20:00:00+00:00", "cik": "2026767", "ticker": "ALIS", "company_name": "Goodvision AI Holding Ltd",
     "form_type": "SCHEDULE 13D", "filing_date": "2026-12-16", "accession_number": "000149315226057097", "primary_doc_url": None,
     "headline": "Activist 13D: Wang David Yi reports 32.80% of ALIS"},
    {"occurred_at": "2026-12-16T19:00:00+00:00", "cik": "", "form_type": "SCHEDULE 13D", "headline": "Activist 13D: no issuer"},
    {"occurred_at": "2026-12-16T18:00:00+00:00", "cik": "1", "form_type": "10-K", "headline": "not a stake"},
]


def test_stake_row_reads_form_holder_stake_and_prior():
    rows = [ls.stake_row(e) for e in EVENTS]
    assert rows[4] is None and rows[5] is None                     # no issuer CIK; not a 13D or 13G
    gf = rows[0]
    assert (gf["cik"], gf["form"], gf["activist"], gf["amendment"], gf["pct"], gf["prior_pct"]) == ("912933", "13D/A", True, True, 28.93, 26.69)
    assert gf["holder"] == "Saba Capital Management, L.P." and gf["filed"] == "2026-12-16"
    assert (rows[2]["form"], rows[2]["activist"], rows[2]["pct"], rows[2]["prior_pct"]) == ("13G", False, 5.4, None)
    assert ls.stake_row({**EVENTS[3], "headline": "Activist 13D filed"})["pct"] is None          # no stake in the text: not guessed
    no_pct = ls.stake_row({**EVENTS[3], "headline": "Activist 13D amendment: A. Gile & Co. LLC reports a stake of MTR"})
    assert no_pct["pct"] is None and no_pct["holder"] == "A. Gile & Co. LLC"                    # as stored live on 17 Dec
    # Nested filing_data, as the events table stores it, reads the same.
    nested = {"occurred_at": EVENTS[3]["occurred_at"], "headline": EVENTS[3]["headline"],
              "filing_data": {k: v for k, v in EVENTS[3].items() if k not in ("occurred_at", "headline")}}
    assert ls.stake_row(nested) == rows[3]


def test_parse_address_keeps_us_states_and_never_places_a_foreign_one():
    us = ls.parse_address({"name": "Arcus Biosciences, Inc.", "addresses": {"business": {
        "street1": "3928 POINT EDEN WAY", "city": "HAYWARD", "stateOrCountry": "CA", "zipCode": "94545-1234"}}})
    assert us == {"name": "Arcus Biosciences, Inc.", "city": "Hayward", "state": "CA", "zip": "94545", "us": True}
    cayman = ls.parse_address({"name": "X", "addresses": {"business": {"city": "GEORGE TOWN", "stateOrCountry": "E9"}}})
    assert cayman["state"] is None and cayman["us"] is False
    flagged = ls.parse_address({"addresses": {"business": {"city": "TORONTO", "stateOrCountry": "CA", "isForeignLocation": 1}}})
    assert flagged["state"] is None                                 # "CA" here is Canada, not California
    assert ls.parse_address({"name": "No address"}) is None


def test_issuers_due_newest_first_without_repeats_capped():
    rows = [r for r in (ls.stake_row(e) for e in EVENTS) if r]
    assert ls.issuers_due(rows, [], 10) == ["912933", "1724521", "2026767"]
    assert ls.issuers_due(rows, ["912933"], 1) == ["1724521"]
    assert ls.issuers_due(rows, [], 0) == []


def test_stakes_for_state_places_by_address_and_counts_pending():
    rows = [r for r in (ls.stake_row(e) for e in EVENTS) if r]
    addresses = {"1724521": {"city": "Hayward", "state": "CA", "zip": "94545"}, "2026767": {"city": "New York", "state": "NY"}}
    ca, pending = ls.stakes_for_state(rows + rows[1:2], addresses, "CA")        # a repeated event is shown once
    assert [r["form"] for r in ca] == ["13D/A", "13G"] and ca[0]["city"] == "Hayward"
    assert pending == 1                                                         # GF's issuer address not read yet
    summary = ls.summarise_stakes(ca)
    assert summary == {"by_city": [{"city": "Hayward", "filings": 2, "activist": 1, "companies": 1}], "activist": 1, "passive": 1,
                       "companies": 1}
    assert ls.stakes_for_state(rows, addresses, "TX") == ([], 1)


def test_submissions_url_and_cik():
    assert ls.submissions_url("1724521") == "https://data.sec.gov/submissions/CIK0001724521.json"
    assert ls.cik_of("0000912933") == "912933" and ls.cik_of("abc") is None and ls.cik_of("") is None and ls.cik_of("0") is None
