"""Biotech dates on What's coming (17 Dec 2026, expansion N4; pass marks in reports/Biotech dates pre-registration - 17 Dec.md).

Phase 3 completions from ClinicalTrials.gov and FDA advisory meetings from the FDA calendar's data file: pure parsing in
shared/utils/whats_coming.py, the job's task with fake HTTP and a fake name lookup, and the route reading the stored keys. A sponsor
that does not resolve to a listed company is left out, never guessed."""
import asyncio
import json
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from services.agents import everyday_job as ej
from services.api_gateway.routes import everyday as ev
from shared.utils import whats_coming as wc
from tests.test_everyday_job import FakeRedis
from tests.test_everyday_routes import FakeDB, FakeRedis as RouteRedis, today

START, END = date(2026, 12, 17), date(2027, 2, 15)


def study(nct: str, sponsor: str, day: str, title: str = "A Phase 3 Study", conditions: Optional[List[str]] = None) -> Dict[str, Any]:
    return {"protocolSection": {
        "identificationModule": {"nctId": nct, "briefTitle": title},
        "statusModule": {"overallStatus": "ACTIVE_NOT_RECRUITING", "primaryCompletionDateStruct": {"date": day, "type": "ESTIMATED"}},
        "sponsorCollaboratorsModule": {"leadSponsor": {"name": sponsor, "class": "INDUSTRY"}},
        "conditionsModule": {"conditions": conditions or ["Spinocerebellar Ataxia"]}}}


def meeting(start: str, title: str, center: str = "Center for Drug Evaluation and Research", slug: str = "feb-8-2027") -> Dict[str, Any]:
    return {"field_start_date": start, "field_end_date": start,
            "title": f'<a href="/advisory-committees/advisory-committee-calendar/{slug}" hreflang="en">{title}</a>',
            "field_contributing_office": "", "field_center": center}


AGENDA = ("<html><h2>Agenda</h2><p>The Committee will discuss new drug application (NDA) 210862 for troriluzole oral capsules, "
          "submitted by Biohaven, Ltd., for the treatment of spinocerebellar ataxia.</p><h2>Meeting Materials</h2></html>")


def run(coro):
    return asyncio.run(coro)


# ── pure ──

def test_trial_query_asks_for_company_phase_3_in_the_window():
    q = wc.trial_query(START, END)
    assert "AREA[LeadSponsorClass]INDUSTRY" in q["filter.advanced"] and "AREA[Phase]PHASE3" in q["filter.advanced"]
    assert "RANGE[2026-12-17,2027-02-15]" in q["filter.advanced"] and "COMPLETED" not in q["filter.overallStatus"].split(",")


def test_trial_rows_keep_full_days_only():
    rows = wc.trial_rows([study("NCT00000001", "Biohaven, Ltd.", "2027-01-20"), study("NCT00000002", "Pfizer", "2027-01"),
                          study("NCT00000003", "", "2027-01-21"), study("bad", "Pfizer", "2027-01-21")])
    assert [r["nct"] for r in rows] == ["NCT00000001"]
    assert rows[0]["sponsor"] == "Biohaven, Ltd." and rows[0]["conditions"] == ["Spinocerebellar Ataxia"]


def test_sponsor_core_drops_legal_suffixes_only():
    assert wc.sponsor_core("Biohaven, Ltd.") == "Biohaven"
    assert wc.sponsor_core("Merck Sharp & Dohme LLC") == "Merck Sharp & Dohme"
    assert wc.sponsor_core("Vertex Pharmaceuticals Incorporated") == "Vertex Pharmaceuticals"
    assert wc.sponsor_core("Acme Holdings, Inc.") == "Acme"


def test_trial_entries_need_a_ticker_dedupe_and_cap_a_day():
    day = "2027-01-20"
    rows = [{"nct": f"NCT{i:08d}", "title": "T", "sponsor": "S", "date": day, "conditions": [], "ticker": f"T{i}"} for i in range(12)]
    rows += [{"nct": "NCT99999999", "title": "T", "sponsor": "S", "date": day, "conditions": [], "ticker": "T0"},
             {"nct": "NCT99999998", "title": "T", "sponsor": "Private Co", "date": day, "conditions": [], "ticker": None}]
    out = wc.trial_entries(rows, START, END)
    assert len(out) == wc.TRIALS_PER_DAY and len({e["ticker"] for e in out}) == wc.TRIALS_PER_DAY
    e = out[0]
    assert e["kind"] == "trial" and "main results due" in e["title"] and "not when they are announced" in e["detail"]
    assert e["url"].startswith("https://clinicaltrials.gov/study/NCT")
    assert wc.trial_entries(rows, date(2027, 1, 21), END) == []


def test_fda_meetings_window_centres_and_clean_titles():
    rows = [meeting("02/08/2027 08:30 AM EST", "February 8, 2027| Peripheral and Central Nervous System Drugs Advisory Committee "
                    "Meeting Announcement - 02/08/2027"),
            meeting("01/21/2027 09:00 AM EST", "January 21, 2027: Tobacco Products Scientific Advisory Committee Meeting - 01/21/2027",
                    center="Center for Tobacco Products", slug="tobacco"),
            meeting("02/19/2016 03:00 AM EST", "Old meeting", slug="old")]
    out = wc.fda_meetings(rows, START, END)
    assert len(out) == 1
    m = out[0]
    assert m["date"] == "2027-02-08" and m["time"] == "8:30 AM ET"
    assert m["title"] == "Peripheral and Central Nervous System Drugs Advisory Committee"
    assert m["url"] == "https://www.fda.gov/advisory-committees/advisory-committee-calendar/feb-8-2027"


def test_fda_agenda_names_the_applicant_and_product():
    assert wc.fda_agenda(AGENDA) == [{"company": "Biohaven, Ltd", "product": "troriluzole oral capsules"}]
    assert wc.fda_agenda("<h2>Agenda</h2><p>The committee will discuss general issues in pediatric trial design.</p>") == []


def test_fda_entries_high_for_a_listed_company_low_otherwise():
    rows = [{"date": "2027-02-08", "time": "8:30 AM ET", "title": "Nervous System Drugs Advisory Committee", "url": "u",
             "companies": [{"company": "Biohaven, Ltd", "product": "troriluzole oral capsules", "ticker": "BHVN"}]},
            {"date": "2027-02-09", "time": None, "title": "Pediatric Advisory Committee", "url": "v", "companies": []}]
    out = wc.fda_entries(rows, START, END)
    assert out[0]["importance"] == "high" and out[0]["ticker"] == "BHVN" and "troriluzole" in out[0]["title"]
    assert "the FDA decides later" in out[0]["detail"]
    assert out[1]["importance"] == "low" and out[1]["ticker"] is None


def test_group_by_day_orders_the_new_kinds_after_results():
    entries = [wc._entry(START, "trial", "t", ""), wc._entry(START, "fda", "f", ""), wc._entry(START, "earnings", "e", ""),
               wc._entry(START, "auction", "a", "")]
    assert [e["kind"] for e in wc.group_by_day(entries)[0]["entries"]] == ["earnings", "fda", "trial", "auction"]


# ── the job ──

class CardDB:
    async def query(self, sql: str, *params: Any) -> List[Dict[str, Any]]:
        return [{"ticker": "BHVN", "cik": "1689813"}]


def make_job(monkeypatch, answers: Dict[str, Any]):
    calls: List[str] = []

    async def fake_fetch(self, url: str, **kw: Any) -> Any:
        calls.append(url)
        for prefix, value in answers.items():
            if url.startswith(prefix):
                if isinstance(value, Exception):
                    raise value
                return value
        raise RuntimeError(f"unexpected url {url}")

    async def quoted(names, redis):        # the alias registry with a live quote: only Pfizer is quoted here
        return ["PFE"] if any("Pfizer" in n for n in names) else []

    async def resolve(redis, name, record_display=False):
        return {"Biohaven": "BHVN"}.get(name, name.upper().replace(" ", "_"))

    monkeypatch.setattr(ej.EverydayJob, "_fetch", fake_fetch)
    monkeypatch.setattr(ej, "quoted_company_tickers", quoted)
    monkeypatch.setattr(ej, "resolve_entity", resolve)
    monkeypatch.setattr(ej, "PUBLIC_PAUSE_SEC", 0)
    redis = FakeRedis()
    return ej.EverydayJob(CardDB(), redis), redis, calls


def test_biotech_stores_listed_trials_and_named_fda_meetings(monkeypatch):
    soon = today() + timedelta(days=10)
    answers = {
        ej.TRIALS_URL: {"studies": [study("NCT00000001", "Biohaven, Ltd.", soon.isoformat()),
                                    study("NCT00000002", "Pfizer", soon.isoformat()),
                                    study("NCT00000003", "Jiangsu Example Medicine Co., Ltd.", soon.isoformat())]},
        ej.FDA_CALENDAR_URL: [meeting(soon.strftime("%m/%d/%Y") + " 08:30 AM EST", "Nervous System Drugs Advisory Committee")],
        "https://www.fda.gov/advisory-committees/": AGENDA,
    }
    job, redis, calls = make_job(monkeypatch, answers)
    run(job.biotech())
    trials = redis.json(wc.TRIALS_KEY)["rows"]
    # Pfizer through a live quote, Biohaven through the card; the unlisted Chinese sponsor is left out, not guessed.
    assert sorted(r["ticker"] for r in trials) == ["BHVN", "PFE"]
    fda = redis.json(wc.FDA_KEY)["rows"]
    assert fda[0]["companies"] == [{"company": "Biohaven, Ltd", "product": "troriluzole oral capsules", "ticker": "BHVN"}]
    assert redis.ttl[wc.TRIALS_KEY] == ej.BIOTECH_TTL
    assert ("biotech", ej.BIOTECH_EVERY_SEC) in [(n, e) for n, e, _ in job.tasks()]


def test_biotech_keeps_one_source_when_the_other_fails_and_raises_when_both_do(monkeypatch):
    answers: Dict[str, Any] = {ej.TRIALS_URL: RuntimeError("ctgov down"), ej.FDA_CALENDAR_URL: []}
    job, redis, _ = make_job(monkeypatch, answers)
    run(job.biotech())
    assert wc.TRIALS_KEY not in redis.data and redis.json(wc.FDA_KEY)["rows"] == []
    answers[ej.FDA_CALENDAR_URL] = {"not": "a list"}
    try:
        run(job.biotech())
    except RuntimeError:
        pass
    else:
        raise AssertionError("both sources failing must raise so the task is retried sooner")


def test_trials_follow_page_tokens_up_to_the_cap(monkeypatch):
    pages: List[Dict[str, Any]] = []

    async def fake_fetch(self, url: str, **kw: Any) -> Any:
        pages.append(kw.get("params") or {})
        return {"studies": [], "nextPageToken": "next"}

    job, redis, _ = make_job(monkeypatch, {})
    monkeypatch.setattr(ej.EverydayJob, "_fetch", fake_fetch)
    run(job._trials())
    assert len(pages) == wc.TRIAL_MAX_PAGES and pages[1].get("pageToken") == "next"
    assert redis.json(wc.TRIALS_KEY)["rows"] == []


# ── the route ──

def test_coming_shows_trials_and_fda_meetings():
    soon = (today() + timedelta(days=3)).isoformat()
    redis = RouteRedis({
        wc.TRIALS_KEY: {"at": "2026-12-17T12:00:00+00:00", "rows": [
            {"nct": "NCT00000001", "title": "Troriluzole study", "sponsor": "Biohaven, Ltd.", "date": soon, "conditions": ["SCA"],
             "ticker": "BHVN"}]},
        wc.FDA_KEY: {"at": "2026-12-17T12:00:00+00:00", "rows": [
            {"date": soon, "time": "8:30 AM ET", "title": "Nervous System Drugs Advisory Committee", "url": "u",
             "companies": [{"company": "Biohaven, Ltd", "product": "troriluzole", "ticker": "BHVN"}]}]},
    })
    out = run(ev.coming(days=7, db=FakeDB({}), redis=redis, user={}))
    assert out["sources"]["trials"] == "ok" and out["sources"]["fda"] == "ok"
    kinds = [e["kind"] for d in out["days"] for e in d["entries"]]
    assert kinds.count("trial") == 1 and kinds.count("fda") == 1
    assert json.dumps(out)        # the response stays plain JSON
