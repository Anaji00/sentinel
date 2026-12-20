"""services/api_gateway/routes/everyday.py with a fake database and Redis: the routes read only what services/agents/everyday_job.py
stored, say "not_collected" when a key is absent instead of showing nothing, read times that arrive as text, and never return the
people named on a Form D."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pytest

from services.api_gateway.routes import everyday as ev
from shared.utils import local_money as lm
from shared.utils import whats_coming as wc


class FakeDB:
    def __init__(self, tables: Dict[str, List[Dict[str, Any]]], fail: bool = False):
        self.tables = tables
        self.fail = fail

    async def query(self, sql: str, *params: Any) -> List[Dict[str, Any]]:
        if self.fail:
            raise RuntimeError("database down")
        for marker, rows in self.tables.items():
            if marker in sql:
                return rows
        return []


class FakeRedis:
    def __init__(self, data: Optional[Dict[str, Any]] = None, fail: bool = False) -> None:
        self.data: Dict[str, Any] = {k: (v if isinstance(v, str) else json.dumps(v)) for k, v in (data or {}).items()}
        self.fail = fail

    async def get(self, key: str) -> Optional[str]:
        if self.fail:
            raise RuntimeError("redis down")
        return self.data.get(key)

    async def set(self, key: str, value: Any, nx: bool = False, ex: Optional[int] = None) -> bool:
        self.data[key] = value
        return True

    async def mget(self, keys: List[str]) -> List[Optional[str]]:
        return [self.data.get(k) for k in keys]

    async def delete(self, key: str) -> None:
        self.data.pop(key, None)

    async def hmget(self, key: str, names: List[str]) -> List[Optional[str]]:
        return [None for _ in names]


def run(coro):
    return asyncio.run(coro)


def today() -> date:
    return datetime.now(timezone.utc).astimezone(ev.NY).date()


def test_coming_reads_the_job_keys_and_names_what_is_not_collected():
    soon = (today() + timedelta(days=2)).isoformat()
    redis = FakeRedis({
        wc.BEA_SCHEDULE_KEY: {"at": "2026-12-16T12:00:00+00:00", "rows": [{"date": soon, "time": "8:30 AM",
                                                                           "title": "Personal Income and Outlays, November 2026"}]},
        wc.AUCTIONS_KEY: {"at": "2026-12-16T12:00:00+00:00", "rows": [{"cusip": "X", "securityType": "Note", "securityTerm": "10-Year",
                                                                       "type": "Note", "competitiveAuctionCloseDate": soon + "T00:00:00"}]},
    })
    db = FakeDB({"earnings_estimates": [{"ticker": "BIG", "report_date": today() + timedelta(days=1), "hour": "bmo", "eps_estimate": 2.0}],
                 "type = 'macro_release'": [{"occurred_at": (datetime.now(timezone.utc) - timedelta(hours=5)).isoformat(),
                                      "macro_data": {"indicator": "CPI", "actual": 3.1, "previous": 3.0, "unit": "%"}}],
                 "treasury_auctions": []})
    out = run(ev.coming(days=7, db=db, redis=redis, user={}))
    # trials and fda: the biotech dates added 17 Dec 2026 (N4); absent keys read as not collected like the others.
    assert out["sources"] == {"bls": "not_collected", "releases": "ok", "fomc": "not_collected", "auctions": "ok", "trials": "not_collected",
                              "fda": "not_collected", "earnings": "ok", "just_out": "ok"}
    assert out["collected_at"]["releases"] == "2026-12-16T12:00:00+00:00"
    titles = [e["title"] for d in out["days"] for e in d["entries"]]
    assert "Personal income and spending (PCE)" in titles and "10-Year Treasury note auction" in titles
    # BIG has no known market cap, so the $10bn floor leaves it out rather than guessing.
    assert not any(e["kind"] == "earnings" for d in out["days"] for e in d["entries"])
    assert out["just_out"][0]["entries"][0]["title"] == "Consumer prices (CPI)"


def test_coming_marks_failed_reads_missing():
    out = run(ev.coming(days=7, db=FakeDB({}, fail=True), redis=FakeRedis(fail=True), user={}))
    assert set(out["sources"].values()) == {"missing"} and out["days"] == []
    out = run(ev.coming(days=7, db=None, redis=None, user={}))
    assert set(out["sources"].values()) == {"missing"}


def test_headlines_read_text_times_and_judge_the_close():
    posted = datetime(2026, 12, 15, 15, 0, tzinfo=timezone.utc)      # 10:00 ET, during the session
    days = [d for d in (date(2026, 11, 16) + timedelta(days=i) for i in range(30)) if d.weekday() < 5]
    closes = [{"ticker": "LAES", "day": d, "close": 4.0 + (0.04 if i % 2 else 0.0)} for i, d in enumerate(days) if d < date(2026, 12, 15)]
    closes.append({"ticker": "LAES", "day": date(2026, 12, 15), "close": closes[-1]["close"] * 0.92})
    rows = [
        {"event_id": "e1", "occurred_at": posted.isoformat(), "source": "seekingalpha_currents", "headline": "SEALSQ tumbles 26%, reversing a rally",
         "summary": "", "url": "https://example.com/1", "tags": ["subject:stock:LAES"]},
        {"event_id": "e2", "occurred_at": posted.isoformat(), "source": "yahoo_finance", "headline": "SEALSQ Tumbles 26%, Reversing A Rally",
         "summary": "", "url": "https://example.com/2", "tags": ["subject:stock:LAES"]},
        {"event_id": "e3", "occurred_at": posted.isoformat(), "source": "x", "headline": "Two names report", "summary": "",
         "url": None, "tags": ["subject:stock:A", "subject:stock:B"]},
    ]
    db = FakeDB({"FROM events": rows, "ticker = ANY": closes, "ticker = 'SPY'": [{"day": d} for d in days if d <= date(2026, 12, 15)]})
    out = run(ev.headlines(hours=36, db=db, redis=None, user={}))
    assert out["counts"] == {"flagged": 1, "checks_out": 0, "pending": 0, "not_judged": 1}
    first = out["items"][0]
    assert first["event_id"] == "e1" and first["status"] == "flagged" and first["findings"][0]["verdict"] == "shrank"
    assert "-8.0%" in first["findings"][0]["text"]


def test_headlines_without_a_database_is_503():
    with pytest.raises(ev.HTTPException) as e:
        run(ev.headlines(hours=36, db=None, redis=None, user={}))
    assert e.value.status_code == 503


def test_local_counties_and_county_detail_read_what_was_stored():
    fy = lm.fiscal_year(today())
    counties = [{"fips": "48453", "name": "Travis County", "amount": 2.0e10, "population": 1_000_000, "per_capita": 20000.0, "change_pct": 4.0},
                {"fips": "48113", "name": "Dallas County", "amount": 3.0e10, "population": 2_500_000, "per_capita": 12000.0, "change_pct": None}]
    redis = FakeRedis({lm.COUNTIES_KEY.format(state="TX", fy=fy): {"at": "t", "fiscal_year": fy, "counties": counties},
                       lm.COUNTY_KEY.format(fips="48453", fy=fy): {"at": "t2", "agencies": [{"agency": "Department of Defense", "code": "DOD", "amount": 5e9}],
                                                                   "contracts": [{"recipient": "Acme", "amount": 1e8}], "grants": []},
                       lm.COUNTY_KEY.format(fips="48113", fy=fy): {"at": "t3", "unavailable": True}})
    out = run(ev.local_counties(state="tx", sort="total", redis=redis, user={}))
    assert out["status"] == "ok" and [c["fips"] for c in out["counties"]] == ["48113", "48453"]
    # Travis's detail predates recipients and Dallas is parked: neither counts as checked yet.
    assert out["checked"] == 0 and not any(c["checked"] for c in out["counties"])
    travis = run(ev.local_county(fips="48453", redis=redis, user={}))
    assert travis["name"] == "Travis County" and travis["rank"] == {"per_capita": 1, "total": 2, "of": 2}
    assert travis["agencies"][0]["code"] == "DOD" and travis["sources"] == {"counties": "ok", "detail": "ok"}
    assert run(ev.local_county(fips="48113", redis=redis, user={}))["sources"]["detail"] == "unavailable"
    harris = run(ev.local_county(fips="48201", redis=redis, user={}))
    assert harris["sources"]["detail"] == "not_collected" and harris["name"] is None
    empty = run(ev.local_counties(state="CA", sort="total", redis=redis, user={}))
    assert empty["status"] == "not_collected" and empty["counties"] == []
    with pytest.raises(ev.HTTPException):
        run(ev.local_counties(state="ZZ", sort="total", redis=redis, user={}))
    with pytest.raises(ev.HTTPException):
        run(ev.local_county(fips="99999", redis=redis, user={}))


def _hits(n: int) -> List[Dict[str, Any]]:
    return [{"accession": f"00021700{i:02d}-26-000001", "cik": f"21700{i:02d}", "name": f"Fund {i} LP",
             "city": "Austin" if i % 2 else "Irving", "state": "TX", "file_date": f"2026-12-{10 + i:02d}", "amendment": False}
            for i in range(n)]


def test_local_raises_reads_documents_counts_pending_and_filters_city():
    from tests.test_local_money import FUND_D

    facts = lm.parse_form_d(FUND_D)
    hits = _hits(4)
    redis = FakeRedis({lm.RAISES_KEY.format(state="TX"): {"at": "t", "from": "2026-12-03", "to": "2026-12-16", "total": 190, "hits": hits},
                       lm.FORM_D_KEY + hits[0]["accession"]: facts, lm.FORM_D_KEY + hits[1]["accession"]: {"unreadable": True}})
    out = run(ev.local_raises(state="TX", city=None, redis=redis, user={}))
    assert out["status"] == "ok" and out["total_filed"] == 190 and out["listed"] == 4 and out["details_pending"] == 2
    assert [r["file_date"] for r in out["rows"]] == ["2026-12-13", "2026-12-12", "2026-12-11", "2026-12-10"]
    read = next(r for r in out["rows"] if r["accession"] == hits[0]["accession"])
    assert read["category"] == "private_equity" and read["city"] == "Austin" and read["amount_sold"] == 42_500_000
    assert out["summary"]["by_category"][0]["category"] == "private_equity"
    assert "Pat" not in json.dumps(out)
    irving = run(ev.local_raises(state="TX", city="irving", redis=redis, user={}))
    # hits[0] says Irving in the listing but Austin in its document: the document wins.
    assert {r["city"] for r in irving["rows"]} == {"Irving"} and len(irving["rows"]) == 1


def test_local_raises_not_collected_is_not_none():
    out = run(ev.local_raises(state="TX", city=None, redis=FakeRedis(), user={}))
    assert out["status"] == "not_collected" and out["total_filed"] is None and out["rows"] == []



def test_local_counties_flag_a_one_off_award_and_rank_per_resident_without_it():
    fy = lm.fiscal_year(today())
    flag = {"recipient": "Fisher Sand & Gravel Co", "amount": 3.8e9, "share_pct": 57.9, "award_id": "W9126G26C0001",
            "agency": "Department of Homeland Security", "url": None}
    counties = [{"fips": "48453", "name": "Travis County", "amount": 21.9e9, "population": 1290188, "per_capita": 16974.0},
                {"fips": "48043", "name": "Brewster County", "amount": 6.6e9, "population": 9546, "per_capita": 691389.0}]
    redis = FakeRedis({lm.COUNTIES_KEY.format(state="TX", fy=fy): {"at": "t", "counties": counties},
                       lm.COUNTY_KEY.format(fips="48043", fy=fy): {"at": "t", "recipients": [{"name": "X", "amount": 3.8e9}],
                                                                   "one_award": flag},
                       lm.COUNTY_KEY.format(fips="48453", fy=fy): {"at": "t", "recipients": [], "one_award": None}})
    total = run(ev.local_counties(state="TX", sort="total", redis=redis, user={}))
    assert [c["fips"] for c in total["counties"]] == ["48453", "48043"] and total["checked"] == 2
    assert total["counties"][1]["one_award"]["agency"] == "Department of Homeland Security"
    head = run(ev.local_counties(state="TX", sort="per_resident", redis=redis, user={}))
    assert head["counties"][0]["fips"] == "48043" and head["counties"][0]["per_capita_without_one_award"] == round(2.8e9 / 9546, 2)
    brewster = run(ev.local_county(fips="48043", redis=redis, user={}))
    assert brewster["checked"] is True and brewster["one_award"]["share_pct"] == 57.9


def test_local_stakes_place_filings_by_address_and_count_what_is_not_placed():
    from shared.utils import local_stakes as ls
    from tests.test_local_stakes import EVENTS
    redis = FakeRedis({ls.ADDRESS_KEY + "1724521": {"city": "Hayward", "state": "CA", "zip": "94545", "us": True},
                       ls.ADDRESS_KEY + "2026767": {"unknown": True}})
    out = run(ev.local_stakes(state="ca", db=FakeDB({"sec_13d": EVENTS}), redis=redis, user={}))
    assert out["status"] == "ok" and out["filings"] == 4 and out["addresses_pending"] == 1      # GF's address not read yet
    assert [(r["company"], r["form"], r["city"]) for r in out["rows"]] == [("Arcus Biosciences, Inc.", "13D/A", "Hayward"),
                                                                           ("Arcus Biosciences, Inc.", "13G", "Hayward")]
    assert out["summary"]["activist"] == 1 and out["summary"]["passive"] == 1
    # A parked issuer is placed nowhere, never guessed into a state.
    assert run(ev.local_stakes(state="NY", db=FakeDB({"sec_13d": EVENTS}), redis=redis, user={}))["rows"] == []
    down = run(ev.local_stakes(state="CA", db=FakeDB({}, fail=True), redis=redis, user={}))
    assert down["status"] == "missing" and down["rows"] == []


def test_local_jobs_reads_the_state_table_or_says_not_collected():
    from shared.utils import county_jobs as cj
    from tests.test_county_jobs import AREA, _data
    table = cj.county_tables(cj.parse_data(_data().splitlines(), (2025, 8)), cj.parse_area(AREA))["TX"]
    redis = FakeRedis({cj.JOBS_KEY.format(state="TX"): {"at": "t", **table}})
    out = run(ev.local_jobs(state="tx", redis=redis, user={}))
    assert out["status"] == "ok" and out["latest_month"] == "2026-10" and len(out["counties"]) == 2
    assert out["counties"][0]["rate"] is None                               # Brewster: missing, not zero
    none = run(ev.local_jobs(state="CA", redis=redis, user={}))
    assert none["status"] == "not_collected" and none["counties"] == []
