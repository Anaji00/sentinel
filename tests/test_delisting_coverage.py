"""The departed-company coverage probe's rules, as registered in "Delisted coverage pre-registration - 4 Dec.md"."""
from __future__ import annotations

from datetime import date

from shared.utils import delisting_coverage as dc


def _m(year: int, month: int) -> int:
    return dc.month_index(date(year, month, 1))


def _run(first: int, last: int) -> set:
    return set(range(first, last + 1))


def test_names_reduce_to_one_key_and_keep_distinct_companies_apart():
    assert dc.name_key("Twitter, Inc. Common Stock") == dc.name_key("TWITTER, INC.") == "TWITTER"
    assert dc.name_key("ACME HOLDINGS CORP /DE/") == dc.name_key("Acme Holdings Corp. Class A Common Stock") == "ACME HOLDINGS"
    assert dc.name_key("Yandex N.V. Class A Ordinary Shares") == dc.name_key("YANDEX NV") == "YANDEX"
    assert dc.name_key("Smith & Co") == dc.name_key("SMITH AND COMPANY")
    assert dc.name_key("Acme Bancorp") != dc.name_key("Acme Corp")
    assert dc.name_key("Inc.") == ""


def test_the_index_parser_passes_over_the_header_and_bad_lines():
    lines = ["Description: Master Index", "CIK|Company Name|Form Type|Date Filed|Filename", "-----",
             "100|ACME INC|25-NSE|2019-05-06|edgar/data/100/a.txt", "101|BAD|10-K|not-a-date|x", "102|SHORT|10-K"]
    assert list(dc.parse_master(lines)) == [(100, "ACME INC", "25-NSE", date(2019, 5, 6))]


def test_a_departure_needs_a_form_25_in_the_window_and_a_recent_annual_report():
    book = dc.FilingBook()
    book.add([(1, "OLD NAME INC", "10-K", date(2018, 3, 1)), (1, "NEW NAME INC", "25", date(2019, 5, 1)),
              (1, "NEW NAME INC", "25-NSE", date(2019, 6, 1)),
              (2, "FUND TRUST", "25-NSE", date(2019, 5, 1)),                                   # never filed an annual report
              (3, "STALE CO", "10-K", date(2015, 3, 1)), (3, "STALE CO", "25", date(2019, 5, 1)),   # annual report too old
              (4, "EARLY CO", "10-K", date(2015, 3, 1)), (4, "EARLY CO", "25", date(2015, 5, 1)),   # before the window
              (5, "LATE CO", "10-K", date(2026, 3, 1)), (5, "LATE CO", "25", date(2026, 10, 1))])   # after it
    got = book.operating()
    assert [(d.cik, d.day) for d in got] == [(1, date(2019, 6, 1))]
    assert got[0].names == ("NEW NAME INC", "OLD NAME INC")


def test_companies_still_listed_are_read_from_the_exchange_column():
    payload = {"fields": ["cik", "name", "ticker", "exchange"],
               "data": [[1, "A", "A", "NYSE"], [2, "B", "B", "Nasdaq"], [3, "C", "C", "OTC"], [4, "D", "D", None]]}
    assert dc.listed_today(payload) == {1, 2}


def test_candidates_are_listed_common_stocks_and_bankrupt_roots():
    rows = [dc.AssetRow(symbol="ACME", name="Acme Inc. Common Stock", exchange="NYSE"),
            dc.AssetRow(symbol="ACMEQ", name="Bust Co Common Stock", exchange="OTC"),
            dc.AssetRow(symbol="OTCX", name="Quiet Co Common Stock", exchange="OTC"),
            dc.AssetRow(symbol="WRNT", name="Acme Inc. Warrant", exchange="NYSE"),
            dc.AssetRow(symbol="TOOLONG", name="Long Co Common Stock", exchange="NYSE")]
    got = dc.candidate_symbols(rows)
    assert got["ACME"] == {"ACME"} and got["BUST"] == {"ACMEQ", "ACME"} and "QUIET" not in got and "LONG" not in got


def test_a_series_covers_a_departure_only_when_it_ends_there():
    dep = _m(2020, 6)
    assert dc.covers(_run(_m(2018, 1), _m(2020, 6)), dep)
    assert dc.covers(_run(_m(2018, 1), _m(2020, 4)), dep)                      # stopped two months before
    assert dc.covers(_run(_m(2018, 1), _m(2020, 9)), dep)                      # three months of tail are allowed
    assert not dc.covers(_run(_m(2018, 1), _m(2020, 3)), dep)                  # stopped too early
    assert not dc.covers(_run(_m(2018, 1), _m(2021, 6)), dep)                  # carried on: not this departure
    assert not dc.covers(_run(_m(2019, 9), _m(2020, 6)), dep)                  # under 12 earlier months
    assert dc.covers(_run(_m(2018, 1), _m(2020, 6)) | _run(_m(2022, 1), _m(2023, 1)), dep)   # a later reuse does not undo it


def test_assessment_separates_stored_from_obtainable_and_runs_the_placebo():
    d = dc.Departure(7, date(2022, 6, 10), ("X",))
    series = _run(_m(2018, 1), _m(2022, 6))
    kept = dc.assess(d, {"X"}, {"X": series}, {})
    assert (kept.stored, kept.obtainable, kept.placebo) == ("X", None, False)
    new = dc.assess(d, {"X"}, {}, {("X", 7): series})
    assert (new.stored, new.obtainable) == (None, "X")
    other = dc.assess(d, {"X"}, {}, {("X", 8): series})                        # another company's as-of answer
    assert other.obtainable is None
    assert dc.assess(d, {"X"}, {"X": _run(_m(2017, 1), _m(2020, 6))}, {}).placebo


def _results(total: int, stored: int, new: int, placebo: int = 0) -> list:
    out = []
    for year in dc.YEARS:
        for i in range(total):
            d = dc.Departure(year * 1000 + i, date(year, 6, 1), ("N",))
            out.append(dc.Result(d, ("N",), "N" if i < stored else None, "N" if stored <= i < stored + new else None, i < placebo))
    return out


def test_the_registered_bars_give_each_verdict():
    assert dc.summarise(_results(100, 60, 20))["verdict"] == "the rerun may proceed"
    assert dc.summarise(_results(100, 40, 20))["verdict"] == "free data cannot repair this history"
    assert dc.summarise(_results(100, 78, 2))["verdict"] == "the stored history already holds what free data has"
    assert dc.summarise(_results(100, 60, 20, placebo=6))["verdict"].startswith("probe unreliable")
    assert dc.summarise([])["verdict"].startswith("probe unreliable")


def test_one_thin_year_fails_coverage_even_when_the_total_passes():
    rows = [r for r in _results(100, 70, 20) if r.departure.day.year != 2020]
    rows += [r for r in _results(100, 40, 10) if r.departure.day.year == 2020]
    got = dc.summarise(rows)
    assert got["coverage"] >= 0.70 and not got["bars"]["coverage"]


def test_symbols_are_read_from_periodic_report_names_inside_the_window():
    page = dc.FilingPage(form=["10-K", "10-Q", "10-K", "8-K", "10-K", "10-Q", "10-K"],
                         filingDate=["2022-02-16", "2022-07-26", "2018-02-01", "2022-08-01", "2021-02-17", "2022-04-02", "2022-01-05"],
                         primaryDocument=["twtr-20211231.htm", "twtr-10q_20220630.htm", "old-20171231.htm", "ev-20220801.htm",
                                          "d12345d10k.htm", "abc-20220331x10q.htm", "toolongname-20211231.htm"])
    found, seen = dc.filing_symbols(page, date(2022, 10, 28))
    assert found == {"TWTR", "ABC"} and seen
    assert dc.filing_symbols(page, date(2015, 1, 1)) == (set(), False)
    assert dc.listed_symbols(["twtr", None, "TOOLONGX", "BRK.B"]) == {"TWTR", "BRK.B"}
