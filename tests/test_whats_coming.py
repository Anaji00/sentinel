"""shared/utils/whats_coming.py: the 'what's coming' timeline (reports/Everyday reader features - 16 Dec.md, F1)."""
from datetime import date, datetime, timezone

from shared.utils import whats_coming as wc

START, END = date(2026, 12, 16), date(2026, 12, 29)

# Trimmed from bea.gov/news/schedule as served on 16 Dec 2026.
BEA_PAGE = """<table class="table table-hover table-striped" id="release-schedule-table">
<thead><tr><th id="view-field-scheduled-release-date-1-table-column" aria-sort="ascending" scope="col">Year 2026</th>
<th scope="col"></th><th scope="col">Release</th></tr></thead><tbody>
      <tr class="scheduled-releases-type-press">
        <td class="scheduled-date no-wrap" headers="x"><div class="release-date">December 18</div>
<small class="text-muted">8:30 AM</small>        </td>
        <td class="views-field"><div class="icon-letter"><span class="caps">N</span><span class="tail">ews</span></div>        </td>
        <td class="release-title views-field views-field-field-scheduled-releases-type" headers="y">U.S. International Transactions and Investment Position, 3rd Quarter 2026        </td>
      </tr>
      <tr class="scheduled-releases-type-press">
        <td class="scheduled-date no-wrap" headers="x"><div class="release-date">December 18</div>
<small class="text-muted">10:00 AM</small>        </td>
        <td class="views-field"><div class="icon-letter"><span class="caps">N</span><span class="tail">ews</span></div>        </td>
        <td class="release-title views-field views-field-field-scheduled-releases-type" headers="y">Experimental Quarterly Consumer Spending by State        </td>
      </tr>
      <tr class="scheduled-releases-type-press">
        <td class="scheduled-date no-wrap" headers="x"><div class="release-date">December 23</div>
<small class="text-muted">8:30 AM</small>        </td>
        <td class="views-field"><div class="icon-letter"><span class="caps">N</span><span class="tail">ews</span></div>        </td>
        <td class="release-title views-field views-field-field-scheduled-releases-type" headers="y">GDP (Third Estimate), Industries, Corporate Profits, State GDP, and State Personal Income, 3rd Quarter 2026        </td>
      </tr>
      <tr class="scheduled-releases-type-press">
        <td class="scheduled-date no-wrap" headers="x"><div class="release-date">December 23</div>
<small class="text-muted">8:30 AM</small>        </td>
        <td class="views-field"><div class="icon-letter"><span class="caps">N</span><span class="tail">ews</span></div>        </td>
        <td class="release-title views-field views-field-field-scheduled-releases-type" headers="y">Personal Income and Outlays, November 2026        </td>
      </tr>
      <tr class="scheduled-releases-type-press">
        <td class="scheduled-date no-wrap" headers="x"><div class="release-date">February 30</div>
<small class="text-muted">8:30 AM</small>        </td>
        <td class="views-field"><div class="icon-letter"><span class="caps">N</span><span class="tail">ews</span></div>        </td>
        <td class="release-title views-field views-field-field-scheduled-releases-type" headers="y">GDP (Advance Estimate)        </td>
      </tr>
</tbody></table>"""

# Trimmed from bls.gov/schedule/news_release/empsit.htm as served on 16 Dec 2026.
BLS_PAGE = """<h2>Schedule of Releases for the Employment Situation</h2>
<table class="release-list"><thead><tr><th>Reference Month</th><th>Release Date</th><th>Release Time</th></tr></thead><tbody>
<tr class="release-list-even-row">
<td>November 2026</td>
<td>Dec. 04, 2026</td>
<td>08:30 AM</td>
</tr>
<tr class="release-list-odd-row">
<td>December 2026</td>
<td>Jan. 08, 2027</td>
<td>08:30 AM</td>
</tr>
<tr class="release-list-even-row">
<td>August 2027</td>
<td>Sept. 03, 2027</td>
<td>08:30 AM</td>
</tr>
<tr class="release-list-odd-row">
<td>Bad</td>
<td>Feb. 30, 2027</td>
<td>08:30 AM</td>
</tr>
</tbody></table>"""

FED_PAGE = """
<h4><a id="1">2027 FOMC Meetings</a></h4>
<div class="fomc-meeting__month col-xs-5"><strong>January</strong></div>
<div class="fomc-meeting__date col-xs-4">26-27</div>
<div class="fomc-meeting__month col-xs-5"><strong>April/May</strong></div>
<div class="fomc-meeting__date col-xs-4">30-1*</div>
<h4><a id="2">2026 FOMC Meetings</a></h4>
<div class="fomc-meeting__month col-xs-5"><strong>December</strong></div>
<div class="fomc-meeting__date col-xs-4">8-9*</div>
<div class="fomc-meeting__month col-xs-5"><strong>December</strong></div>
<div class="fomc-meeting__date col-xs-4">22 (notation vote)</div>
<div class="fomc-meeting__month col-xs-5"><strong>January/February</strong></div>
<div class="fomc-meeting__date col-xs-4">31-1</div>
<div class="fomc-meeting__month col-xs-5"><strong>July</strong></div>
<div class="fomc-meeting__date col-xs-4">31-1</div>
"""


def test_window_clamps_days():
    assert wc.window(START, 14) == (START, date(2026, 12, 29))
    assert wc.window(START, 0) == (START, START)
    assert wc.window(START, 999)[1] == date(2027, 1, 14)


def test_parse_bea_schedule_reads_year_date_time_and_title():
    rows = wc.parse_bea_schedule(BEA_PAGE)
    assert [(r["date"], r["time"]) for r in rows] == [("2026-12-18", "8:30 AM"), ("2026-12-18", "10:00 AM"), ("2026-12-23", "8:30 AM"),
                                                      ("2026-12-23", "8:30 AM")]          # 30 February is skipped, not guessed
    assert rows[3]["title"] == "Personal Income and Outlays, November 2026"
    assert wc.parse_bea_schedule(BEA_PAGE.replace("Year 2026", "Upcoming")) == []          # no year heading: nothing
    assert wc.parse_bea_schedule("") == []


def test_parse_bls_schedule_and_entries():
    rows = wc.parse_bls_schedule(BLS_PAGE, "empsit")
    assert rows == [{"release": "empsit", "reference": "November 2026", "date": "2026-12-04", "time": "8:30 AM"},
                    {"release": "empsit", "reference": "December 2026", "date": "2027-01-08", "time": "8:30 AM"},
                    {"release": "empsit", "reference": "August 2027", "date": "2027-09-03", "time": "8:30 AM"}]   # Feb 30 skipped
    assert wc.parse_bls_schedule("<html>Access Denied</html>", "cpi") == []
    out = wc.bls_entries(rows + [{"release": "realer", "date": "2026-12-17"}, {"release": "empsit", "date": "2027-01-08"}],
                         date(2027, 1, 1), date(2027, 1, 14))
    assert [(e["title"], e["date"], e["time"], e["importance"]) for e in out] == [("Jobs report", "2027-01-08", "8:30 AM ET", "high")]
    assert out[0]["detail"].endswith("for December 2026")


def test_release_entries_keep_key_releases_once():
    rows = wc.parse_bea_schedule(BEA_PAGE) + [{"date": "2026-12-23", "time": "8:30 AM", "title": "Personal Income and Outlays, again"},
                                              {"date": "2027-02-01", "time": None, "title": "GDP (Advance Estimate)"}]
    out = wc.release_entries(rows, START, END)
    assert [(e["title"], e["date"], e["importance"], e["time"]) for e in out] == [
        ("Current account", "2026-12-18", "normal", "8:30 AM ET"), ("GDP", "2026-12-23", "high", "8:30 AM ET"),
        ("Personal income and spending (PCE)", "2026-12-23", "high", "8:30 AM ET")]


def test_parse_fomc_calendar_years_out_of_order_cross_month_and_notation_vote():
    meetings = wc.parse_fomc_calendar(FED_PAGE)
    assert [(m["start"], m["end"], m["projections"]) for m in meetings] == [
        (date(2026, 1, 31), date(2026, 2, 1), False),
        (date(2026, 7, 31), date(2026, 8, 1), False),
        (date(2026, 12, 8), date(2026, 12, 9), True),
        (date(2027, 1, 26), date(2027, 1, 27), False),
        (date(2027, 4, 30), date(2027, 5, 1), True),
    ]


def test_parse_fomc_calendar_skips_a_panel_that_does_not_pair():
    broken = FED_PAGE.replace('<div class="fomc-meeting__date col-xs-4">26-27</div>', "")
    assert [m for m in wc.parse_fomc_calendar(broken) if m["start"].year == 2027] == []
    assert wc.parse_fomc_calendar("") == []


def test_fomc_entries_on_decision_day():
    out = wc.fomc_entries([{"start": date(2026, 12, 15), "end": date(2026, 12, 16), "projections": True},
                           {"start": "2027-01-26", "end": "2027-01-27", "projections": False}], START, END)
    assert len(out) == 1 and out[0]["date"] == "2026-12-16" and out[0]["time"] == "2:00 PM ET"
    assert "dot plot" in out[0]["detail"] and out[0]["importance"] == "high"


def test_auction_entries_use_close_date_and_label_kinds():
    rows = [
        {"cusip": "A", "securityType": "Bill", "securityTerm": "4-Week", "type": "Bill", "competitiveAuctionCloseDate": "2026-12-17T00:00:00",
         "competitiveAuctionCloseTime": "11:30 AM", "offeringAmount": "100000000000", "reopening": "Yes", "auctionDate": None},
        {"cusip": "B", "securityType": "Note", "securityTerm": "4-Year 10-Month", "type": "TIPS", "competitiveAuctionCloseDate": "2026-12-23T00:00:00",
         "offeringAmount": ""},
        {"cusip": "B", "securityType": "Note", "securityTerm": "4-Year 10-Month", "type": "TIPS", "competitiveAuctionCloseDate": "2026-12-23T00:00:00"},
        {"cusip": "C", "securityType": "Bond", "securityTerm": "30-Year", "type": "Bond", "competitiveAuctionCloseDate": None},
    ]
    out = wc.auction_entries(rows, START, END)
    assert [e["title"] for e in out] == ["4-Week Treasury bill auction", "4-Year 10-Month Treasury TIPS (inflation-protected) auction"]
    assert out[0]["detail"] == "Size $100 billion; reopening of an existing issue" and out[0]["time"] == "11:30 AM ET"
    assert out[0]["importance"] == "low" and out[1]["importance"] == "normal"
    assert out[1]["detail"] == "Size not yet announced"


def test_earnings_entries_and_cap_per_day():
    rows = [{"ticker": f"T{i}", "date": "2026-12-17", "hour": "amc", "eps_estimate": 1.5, "market_cap": 300e9 if i == 0 else 20e9} for i in range(5)]
    out = wc.earnings_entries(rows, START, END)
    assert out[0]["importance"] == "high" and out[1]["importance"] == "normal"
    assert out[0]["time"] == "after the close" and out[0]["detail"].startswith("Expected profit $1.50 a share")
    capped = wc.cap_earnings(out + wc.fomc_entries([{"end": "2026-12-17"}], START, END), 2)
    assert sum(e["kind"] == "earnings" for e in capped) == 2 and any(e["kind"] == "fomc" for e in capped)


def test_recent_release_entries_latest_per_indicator():
    rows = [
        {"occurred_at": datetime(2026, 12, 15, 13, 30, tzinfo=timezone.utc),
         "macro_data": {"indicator": "CPI", "actual": 3.1, "previous": 3.0, "unit": "%", "period": "2026-11-01"}},
        {"occurred_at": datetime(2026, 12, 12, 13, 30, tzinfo=timezone.utc), "macro_data": {"indicator": "CPI", "actual": 9.9, "unit": "%"}},
        {"occurred_at": datetime(2026, 12, 15, 13, 30, tzinfo=timezone.utc),
         "macro_data": {"indicator": "JOBLESS_CLAIMS", "actual": 189000.0, "previous": 202000.0, "forecast": 199594.6, "unit": ""}},
        {"occurred_at": None, "macro_data": {"indicator": "GDP", "actual": 2.0}},
        {"occurred_at": "2026-12-15", "macro_data": "not a mapping"},
    ]
    out = {e["title"]: e for e in wc.recent_release_entries(rows)}
    assert set(out) == {"Consumer prices (CPI)", "Weekly jobless claims"}
    assert out["Consumer prices (CPI)"]["detail"] == "3.10%, against 3.00% the time before (period 2026-11-01)"
    assert out["Weekly jobless claims"]["detail"].startswith("189,000, against 202,000 the time before; forecast 199,595")


def test_recent_auction_entries():
    out = wc.recent_auction_entries([{"auction_date": date(2026, 12, 15), "security_type": "Note", "security_term": "10-Year",
                                      "bid_to_cover": 2.61, "high_yield": 4.125, "offering_amount": 39e9},
                                     {"auction_date": date(2026, 12, 16), "security_type": "Bill", "security_term": "6-Week"}])
    assert out[0]["detail"] == "Bids 2.61 times the amount sold; high yield 4.125%; $39 billion"
    assert out[1]["detail"] == "Results not yet published"


def test_group_by_day_orders_fed_first_then_importance():
    entries = (wc.earnings_entries([{"ticker": "AAA", "date": "2026-12-17", "market_cap": 1e9}], START, END)
               + wc.release_entries([{"date": "2026-12-17", "title": "U.S. International Trade in Goods and Services, October"},
                                     {"date": "2026-12-16", "title": "GDP (Third Estimate)"}], START, END)
               + wc.fomc_entries([{"end": "2026-12-17"}], START, END))
    days = wc.group_by_day(entries)
    assert [d["date"] for d in days] == ["2026-12-16", "2026-12-17"]
    assert [e["kind"] for e in days[1]["entries"]] == ["fomc", "release", "earnings"]
    assert [d["date"] for d in wc.group_by_day(entries, newest_first=True)] == ["2026-12-17", "2026-12-16"]
