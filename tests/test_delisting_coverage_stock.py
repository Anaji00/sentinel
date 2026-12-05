"""Probe 3's rules, as registered in "Delisted coverage pre-registration - 4 Dec.md"."""
from __future__ import annotations

from datetime import date

from shared.utils import delisting_coverage_stock as ds


def test_removal_rows_keep_their_file_path_and_only_removal_forms():
    lines = ["CIK|Company Name|Form Type|Date Filed|Filename", "1|ACME|25-NSE|2019-07-09|edgar/data/1/a.txt",
             "1|ACME|10-K|2019-02-01|edgar/data/1/b.txt", "1|ACME|25|bad|edgar/data/1/c.txt"]
    assert list(ds.parse_removals(lines)) == [(1, date(2019, 7, 9), "edgar/data/1/a.txt")]


def test_only_filings_in_the_thirty_days_up_to_the_departure_are_read():
    rows = {1: [(date(2019, 7, 9), "a"), (date(2019, 6, 9), "b"), (date(2019, 6, 8), "c"), (date(2019, 7, 10), "d")]}
    assert ds.removals_near(rows, 1, date(2019, 7, 9)) == ["a", "b"]
    assert ds.removals_near(rows, 2, date(2019, 7, 9)) == []


def test_class_descriptions_are_read_from_the_tag():
    text = "<x><descriptionClassSecurity>Common Stock &amp; Rights</descriptionClassSecurity></x>"
    assert ds.class_descriptions(text) == ["Common Stock & Rights"]
    assert ds.class_descriptions("<html>Form 25</html>") == []


def test_equity_is_judged_clause_by_clause():
    for yes in ("Common Stock", "Common stock and preferred stock", "Ordinary Shares, par value 0.01",
                "American Depositary Shares, each representing two ordinary shares", "Class A Common Stock, Warrants",
                "Common Units representing limited partner interests"):
        assert ds.has_equity_clause(yes), yes
    for no in ("5.00% Senior Notes due 2022", "Warrants to purchase Common Stock", "Depositary Shares each representing Preferred Stock",
               "Debentures convertible into common stock", "Rights to purchase common stock"):
        assert not ds.has_equity_clause(no), no


def test_unreadable_filings_stay_in_and_blank_checks_leave():
    assert ds.classify_departure([], None) == "unstated" and ds.is_stock("unstated")
    assert ds.classify_departure(["6% Notes"], "4911") == "not_equity" and not ds.is_stock("not_equity")
    assert ds.classify_departure(["6% Notes", "Common Stock"], "4911") == "equity"
    assert ds.classify_departure(["Common Stock"], "6770") == "blank_check"


def test_the_latest_annual_report_inside_the_window_is_chosen():
    page = ds.AnnualPage(form=["10-K", "10-K", "10-Q", "10-K"], filingDate=["2018-04-26", "2019-04-24", "2019-06-20", "2019-08-01"],
                         accessionNumber=["a", "b", "c", "d"], primaryDocument=["x.htm", "y.htm", "q.htm", "z.htm"])
    assert ds.latest_annual([page], date(2019, 7, 9)) == ("2019-04-24", "b", "y.htm")
    assert ds.latest_annual([page], date(2016, 1, 1)) is None


def test_symbols_come_from_the_listing_phrase_and_the_tagged_field():
    assert ds.document_symbols('<p>trades on the New York Stock Exchange under the symbol &#8220;RHT.&#8221;</p>') == ["RHT"]
    assert ds.document_symbols("listed under the ticker symbol BRK.B since") == ["BRK.B"]
    tagged = '<ix:nonNumeric name="dei:TradingSymbol" contextRef="c"><span>TWTR</span></ix:nonNumeric>'
    assert ds.document_symbols(tagged + " quoted Under the Symbols 'ABC'") == ["TWTR", "ABC"]
    assert ds.document_symbols("under the symbol on the exchange; under the symbol Acme") == []
    many = " ".join(f"under the symbol {s}" for s in ("AA", "BB", "CC", "DD"))
    assert ds.document_symbols(many) == ["AA", "BB", "CC"]
    assert ds.new_symbols(["AA", "BB"], {"AA"}) == {"BB"}
