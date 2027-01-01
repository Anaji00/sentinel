"""Lobbying totals count an amended report in place of the original, and the stock page dates its sources (1 Jan 2027)."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone

import pytest

from services.api_gateway.routes import civic, intel_hub
from services.reasoning import subject_evidence as se
from shared.utils import lobbying as lb
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY

USER = {"role": "viewer"}
YEAR = datetime.now(timezone.utc).year


def _filing(period, amount, kind, registrant="Firm A", in_house=False, posted="2026-04-20", year=YEAR):
    return {"vendor": "Palantir", "client_name": "Palantir Technologies", "registrant": registrant, "in_house": in_house, "year": year,
            "period": period, "filing_type": kind, "amount": amount, "posted": posted, "issues": ["Defense"], "entities": []}


FIRST, AMENDED = _filing("1st Quarter", 100_000.0, "Q1"), _filing("1st Quarter", 120_000.0, "1A", posted="2026-05-02")
OTHER_FIRM = _filing("1st Quarter", 30_000.0, "Q1", registrant="Firm B")
ROWS = [AMENDED, FIRST, OTHER_FIRM]


class Db:
    def __init__(self, rows=(), extra=None):
        self.rows, self.extra = list(rows), extra or {}

    async def query(self, sql, *_a):
        if "FROM lobbying_filings" in sql:
            return [] if "ORDER BY" in sql else self.rows
        return next((rows for key, rows in self.extra.items() if key in sql), [])


class Redis:
    def __init__(self, store):
        self.store = store

    async def get(self, key):
        return json.dumps(self.store[key]) if key in self.store else None


def _total(rows):
    return sum(r["amount"] or 0 for r in lb.counted_reports(rows))


def test_an_amended_report_is_counted_in_place_of_the_original():
    assert _total(ROWS) == 150_000.0 and len(lb.counted_reports(ROWS)) == 2


def test_half_year_reports_from_before_2008_are_kept_and_amended_too():
    first, amended = _filing("Mid-Year (Jan 1 - Jun 30)", 40_000.0, "MM", year=2006, posted="2006-08-10"), _filing("Mid-Year (Jan 1 - Jun 30)", 60_000.0, "MA", year=2006, posted="2006-09-01")
    second = _filing("Year-End (July 1 - Dec 31)", 20_000.0, "YY", year=2006)
    assert _total([first, amended, second]) == 80_000.0


def test_a_companys_own_report_stands_in_for_its_firms_reports():
    own = _filing("1st Quarter", 400_000.0, "Q1", registrant="Palantir Technologies", in_house=True)
    assert _total([own, *ROWS]) == 400_000.0 and len(lb.counted_reports([own, *ROWS])) == 3


def test_reports_that_cannot_be_matched_are_all_kept():
    nameless = {**FIRST, "registrant": None}
    assert _total([nameless, dict(nameless)]) == 200_000.0
    assert _total([{**FIRST, "year": None}]) == 100_000.0 and lb.counted_reports([]) == []


def test_the_page_totals_count_a_report_once():
    out = asyncio.run(civic.lobbying(vendor=None, limit=50, db=Db([*ROWS, _filing("1st Quarter", 10_000.0, "Q1", year=YEAR - 1)]), user=USER))
    (palantir,) = out["by_vendor"]
    assert palantir["total"] == 160_000.0 and palantir["years"] == {str(YEAR - 1): 10_000.0, str(YEAR): 150_000.0}


def test_the_vendor_footprint_counts_a_report_once():
    out = asyncio.run(civic.vendor_footprint("Palantir", db=Db(ROWS), user=USER))
    assert out["lobbying_usd"] == 150_000.0 and out["lobbying_filings_count"] == 2


@pytest.mark.parametrize("switch, spent, score", [("", 250_000.0, 2.5), ("1", 150_000.0, 1.5)])
def test_the_vendor_score_waits_for_its_switch(monkeypatch, switch, spent, score):
    monkeypatch.setenv("LOBBYING_COUNTED_ONCE", switch)
    out = asyncio.run(civic.surveillance_vendor_bridge("PLTR", db=Db(ROWS), user=USER))
    assert out["lobbying_usd"] == spent and out["public_contract_momentum"] == score


@pytest.mark.parametrize("switch, spent", [("", "$250,000"), ("1", "$150,000")])
def test_the_scenario_line_waits_for_its_switch(monkeypatch, switch, spent):
    monkeypatch.setenv("LOBBYING_COUNTED_ONCE", switch)
    (line,) = [x for x in asyncio.run(se.lines_for(Db(ROWS), ["PLTR"], "nothing")) if "lobbying" in x]
    assert spent in line


def _health(extra, snapshot=None):
    store = {OSINT_FEEDS_REDIS_KEY: snapshot} if snapshot else {}
    return asyncio.run(intel_hub.get_stock_signals("NVDA", db=Db(extra=extra), redis=Redis(store), _user=USER))["data_health"]


def test_the_stock_page_says_how_old_each_source_is():
    today = date.today()
    read = datetime.now(timezone.utc) - timedelta(hours=9)
    health = _health({
        "FROM option_surface_indicative": [{"day": today - timedelta(days=3), "atm_iv": 0.5, "iv30": 0.5, "skew_25d": 0.1}],
        "FROM short_interest": [{"settlement_date": (today - timedelta(days=40)).isoformat(), "days_to_cover": 3.0}],
        "max(filed)": [{"filed": today - timedelta(days=2)}],
    }, {"updated_at": read.isoformat()})
    assert health["as_of"] == {"options_surface": (today - timedelta(days=3)).isoformat(), "short_interest": (today - timedelta(days=40)).isoformat(),
                               "insider_transactions": (today - timedelta(days=2)).isoformat(), "osint_feeds": read.isoformat()}
    assert sorted(health["fresh_sources"]) == ["insider_transactions", "options_surface"]          # nobody traded in 30 days, and that is known
    assert {s["source"]: s["age_hours"] for s in health["stale_sources"]} == {"short_interest": 960.0, "osint_feeds": 9.0}


def test_a_source_without_a_date_is_unknown_and_never_fresh():
    health = _health({"FROM option_surface_indicative": [{"atm_iv": 0.5}], "FROM borrow_rates": [{"fee_rate": 5.0}]}, {"gdacs_disasters": []})
    assert health["as_of"] == dict.fromkeys(("options_surface", "short_interest", "insider_transactions", "osint_feeds"))
    assert health["fresh_sources"] == [] and len(health["missing_sources"]) == 4
