"""services/agents/everyday_job.py with fake HTTP and Redis: each source is stored on its own, one failure is counted and the rest go
on, runs are capped, every SEC request takes a sec_slot(), and a document that keeps failing is parked after three tries."""
import asyncio
import json
import time
from typing import Any, Dict, List, Optional

import pytest

from services.agents import everyday_job as ej
from shared.utils import local_money as lm
from shared.utils import whats_coming as wc
from tests.test_local_money import FUND_D
from tests.test_whats_coming import BEA_PAGE, BLS_PAGE, FED_PAGE


class FakeRedis:
    def __init__(self) -> None:
        self.data: Dict[str, Any] = {}
        self.hashes: Dict[str, Dict[str, int]] = {}
        self.ttl: Dict[str, int] = {}

    async def get(self, key: str) -> Optional[str]:
        return self.data.get(key)

    async def set(self, key: str, value: Any, ex: Optional[int] = None, nx: bool = False) -> bool:
        self.data[key] = value
        if ex:
            self.ttl[key] = ex
        return True

    async def mget(self, keys: List[str]) -> List[Optional[str]]:
        return [self.data.get(k) for k in keys]

    async def hincrby(self, key: str, field: str, n: int) -> int:
        h = self.hashes.setdefault(key, {})
        h[field] = h.get(field, 0) + n
        return h[field]

    async def hdel(self, key: str, field: str) -> None:
        self.hashes.get(key, {}).pop(field, None)

    async def expire(self, key: str, ttl: int) -> None:
        self.ttl[key] = ttl

    def json(self, key: str) -> Any:
        return json.loads(self.data[key])


@pytest.fixture
def job(monkeypatch):
    answers: Dict[str, Any] = {}
    calls: List[str] = []
    slots = {"n": 0}

    async def fake_fetch(self, url: str, **kw: Any) -> Any:
        calls.append(url)
        for prefix, value in answers.items():
            if url.startswith(prefix):
                value = value(kw) if callable(value) else value
                if isinstance(value, Exception):
                    raise value
                return value
        raise RuntimeError(f"unexpected url {url}")

    async def slot() -> None:
        slots["n"] += 1

    monkeypatch.setattr(ej.EverydayJob, "_fetch", fake_fetch)
    monkeypatch.setattr(ej, "sec_slot", slot)
    monkeypatch.setattr(ej, "PUBLIC_PAUSE_SEC", 0)
    monkeypatch.setattr(ej, "BLS_PAUSE_SEC", 0)
    monkeypatch.setenv("SEC_USER_AGENT", "Test Agent test@example.com")
    redis = FakeRedis()
    return ej.EverydayJob(None, redis), redis, answers, calls, slots


def run(coro):
    return asyncio.run(coro)


def test_calendar_stores_each_source_and_survives_one_failure(job):
    j, redis, answers, _, _ = job
    answers[ej.BLS_SCHEDULE_URL.format(slug="cpi")] = "<html>Access Denied</html>"         # one page fails; the rest are kept
    bls_headers: List[Any] = []
    answers["https://www.bls.gov/"] = lambda kw: (bls_headers.append(kw.get("headers")), BLS_PAGE)[1]
    answers[ej.BEA_SCHEDULE_URLS[1]] = RuntimeError("next year not published yet")       # checked first: it shares the prefix
    answers[ej.BEA_SCHEDULE_URLS[0]] = BEA_PAGE
    answers[ej.FOMC_URL] = FED_PAGE
    answers[ej.AUCTIONS_URL] = RuntimeError("treasury down")
    run(j.calendar())
    assert redis.json(wc.BEA_SCHEDULE_KEY)["rows"] == wc.parse_bea_schedule(BEA_PAGE)      # next year's failure is counted, not fatal
    bls = redis.json(wc.BLS_SCHEDULE_KEY)["rows"]
    assert sorted({r["release"] for r in bls}) == sorted(set(wc.BLS_RELEASES) - {"cpi"}) and len(bls) == 3 * (len(wc.BLS_RELEASES) - 1)
    # BLS refuses automated requests without a contact address: every page carries SEC_USER_AGENT.
    assert bls_headers and all(h["User-Agent"] == "Test Agent test@example.com" for h in bls_headers)
    meetings = wc.parse_fomc_calendar(FED_PAGE)
    assert meetings and redis.json(wc.FOMC_KEY)["rows"] == [
        {"start": m["start"].isoformat(), "end": m["end"].isoformat(), "projections": m["projections"]} for m in meetings]
    assert wc.AUCTIONS_KEY not in redis.data
    assert redis.ttl[wc.BEA_SCHEDULE_KEY] == ej.CALENDAR_TTL


def test_calendar_raises_when_nothing_answered(job):
    j, _, answers, _, _ = job
    answers[ej.BEA_SCHEDULE_URLS[0]] = "<html>no table</html>"
    answers[ej.FOMC_URL] = "<html>no meetings</html>"
    answers[ej.AUCTIONS_URL] = {"not": "a list"}
    with pytest.raises(RuntimeError):
        run(j.calendar())


def geo(kw: Dict[str, Any]) -> Any:
    state = kw["body"]["filters"]["place_of_performance_locations"][0]["state"]
    if state == "AK":
        return RuntimeError("one state fails")
    fips = lm.STATES[state][0]
    year = kw["body"]["filters"]["time_period"][0]["end_date"][:4]
    amount = 110.0 if year == str(lm.fiscal_year(ej.datetime.now(ej.timezone.utc).date())) else 100.0
    return {"results": [{"shape_code": f"{fips}001", "display_name": f"{state} One", "aggregated_amount": amount * 1e6,
                         "population": 1000, "per_capita": amount * 1e3},
                        {"shape_code": f"{fips}003", "display_name": f"{state} Three", "aggregated_amount": 5e6, "population": 500}]}


def test_counties_every_state_this_year_against_last_one_failure_counted(job):
    j, redis, answers, calls, _ = job
    answers[f"{ej.USASPENDING}/search/spending_by_geography/"] = geo
    run(j.counties())
    fy = j._fy()
    tx = redis.json(lm.COUNTIES_KEY.format(state="TX", fy=fy))
    assert tx["fiscal_year"] == fy and tx["counties"][0]["fips"] == "48001" and tx["counties"][0]["change_pct"] == 10.0
    assert lm.COUNTIES_KEY.format(state="AK", fy=fy) not in redis.data
    assert sum(k.startswith("sentinel:everyday:counties:") for k in redis.data) == len(lm.STATES) - 1
    assert len(calls) == 2 * len(lm.STATES) - 1          # AK failed on its first request


def test_county_detail_capped_largest_first_and_parked_after_three_failures(job, monkeypatch):
    j, redis, answers, calls, _ = job
    monkeypatch.setattr(ej, "COUNTIES_PER_RUN", 2)
    fy = j._fy()
    for st, rows in (("TX", [("48001", 9e9), ("48003", 1e6)]), ("CA", [("06037", 8e10), ("06001", 5e9)])):
        redis.data[lm.COUNTIES_KEY.format(state=st, fy=fy)] = json.dumps(
            {"counties": [{"fips": f, "amount": a} for f, a in rows]})
    redis.data[lm.COUNTY_KEY.format(fips="06037", fy=fy)] = json.dumps({"at": "x", "recipients": []})        # already held
    redis.data[lm.COUNTY_KEY.format(fips="48003", fy=fy)] = json.dumps({"at": "x"})        # read before recipients: collected again

    def awards(kw: Dict[str, Any]) -> Any:
        county = kw["body"]["filters"]["place_of_performance_locations"][0]["county"]
        return RuntimeError("bad county") if county == "001" and kw["body"]["filters"]["place_of_performance_locations"][0]["state"] == "CA" else {
            "results": [{"Award ID": "A", "Recipient Name": "ACME", "Award Amount": 1e6, "generated_internal_id": "CONT_AWD_A"}]}

    answers[f"{ej.USASPENDING}/search/spending_by_category/awarding_agency/"] = {"results": [{"name": "DOD", "code": "DOD", "amount": 1e6}]}
    answers[f"{ej.USASPENDING}/search/spending_by_category/recipient/"] = {"results": [{"name": "ACME", "amount": 6e9, "recipient_id": "a"}]}
    answers[f"{ej.USASPENDING}/search/spending_by_award/"] = awards
    run(j.county_detail())
    # The two largest not yet held: TX 48001 ($9bn) then CA 06001 ($5bn); 06001 fails.
    detail = redis.json(lm.COUNTY_KEY.format(fips="48001", fy=fy))
    assert detail["contracts"][0]["recipient"] == "Acme"
    # ACME got $6bn of the county's $9bn: flagged, with its largest award named.
    assert detail["one_award"]["recipient"] == "Acme" and detail["one_award"]["share_pct"] == 66.7 and detail["one_award"]["award_id"] == "A"
    assert lm.COUNTY_KEY.format(fips="06001", fy=fy) not in redis.data
    assert redis.hashes[lm.COUNTY_TRIES_KEY]["06001"] == 1
    run(j.county_detail())
    run(j.county_detail())
    parked = redis.json(lm.COUNTY_KEY.format(fips="06001", fy=fy))
    assert parked["unavailable"] is True and redis.ttl[lm.COUNTY_KEY.format(fips="06001", fy=fy)] == ej.DETAIL_PARKED_TTL
    assert "06001" not in redis.hashes[lm.COUNTY_TRIES_KEY]


def efts(kw: Dict[str, Any]) -> Any:
    state = kw["params"]["locationCodes"]
    start = int(kw["params"]["from"])
    if state not in ("TX", "WY"):
        return {"hits": {"total": {"value": 0}, "hits": []}}
    total = 150 if state == "TX" else 1
    n = min(ej.EFTS_PAGE_SIZE, total - start)
    return {"hits": {"total": {"value": total}, "hits": [
        {"_id": f"{state}{i}", "_source": {"ciks": [f"{1000 + i}"], "display_names": [f"Co {i}  (CIK {1000 + i})"],
                                           "biz_locations": [f"Town, {state}"], "file_date": "2026-12-15", "file_type": "D",
                                           "adsh": f"{(1000 + i) if state == 'TX' else 9999:010d}-26-{i:06d}"}}
        for i in range(start, start + n)]}}


def test_raises_lists_pages_reads_capped_documents_and_paces_every_sec_call(job, monkeypatch):
    j, redis, answers, calls, slots = job
    monkeypatch.setattr(ej, "FORM_D_DOCS_PER_RUN", 5)
    answers[ej.EFTS_URL] = efts
    answers["https://www.sec.gov/Archives/"] = FUND_D
    run(j.raises())
    tx = redis.json(lm.RAISES_KEY.format(state="TX"))
    assert tx["total"] == 150 and len(tx["hits"]) == 150
    assert sum(k.startswith(lm.FORM_D_KEY) for k in redis.data) == 5
    sec_calls = [u for u in calls if u.startswith(ej.EFTS_URL) or u.startswith("https://www.sec.gov/")]
    assert slots["n"] == len(sec_calls) and len(sec_calls) == len(lm.STATES) + 1 + 5     # TX needs a second page
    run(j.raises())
    assert sum(k.startswith(lm.FORM_D_KEY) for k in redis.data) == 10


def test_raises_parks_a_document_after_three_failures(job):
    j, redis, answers, _, _ = job
    answers[ej.EFTS_URL] = lambda kw: efts(kw) if kw["params"]["locationCodes"] == "WY" else {"hits": {"total": {"value": 0}, "hits": []}}
    answers["https://www.sec.gov/Archives/"] = "<not xml"
    for _ in range(3):
        run(j.raises())
    key = lm.FORM_D_KEY + "0000009999-26-000000"
    assert redis.json(key) == {"unreadable": True} and "0000009999-26-000000" not in redis.hashes[lm.FORM_D_TRIES_KEY]


def test_raises_without_sec_user_agent_stores_nothing(job, monkeypatch):
    j, redis, answers, calls, _ = job
    monkeypatch.delenv("SEC_USER_AGENT")
    with pytest.raises(RuntimeError):
        run(j.raises())
    assert calls == [] and redis.data == {}


def test_tick_runs_due_tasks_once_and_retries_a_failure_sooner(job, monkeypatch):
    j, redis, _, _, _ = job
    ran: List[str] = []

    async def ok() -> None:
        ran.append("ok")

    async def bad() -> None:
        ran.append("bad")
        raise RuntimeError("boom")

    monkeypatch.setattr(j, "tasks", lambda: (("a", 3600, ok), ("b", 3600, bad)))
    run(j.tick())
    run(j.tick())
    assert ran == ["ok", "bad"]
    last_b = float(redis.data[ej.LAST_RUN_KEY + "b"])
    # Due again after RETRY_AFTER_FAIL_SEC, not the full hour.
    assert abs((time.time() - last_b) - (3600 - ej.RETRY_AFTER_FAIL_SEC)) < 5


def test_run_survives_any_error_and_only_cancellation_ends_it(job, monkeypatch):
    """It shares the factor model's gather: an error must never leave run(), or it would end the trader's process."""
    j, _, _, _, _ = job
    ticks = {"n": 0}

    async def broken_tick() -> None:
        ticks["n"] += 1
        raise RuntimeError("redis gone")

    monkeypatch.setattr(j, "tick", broken_tick)
    monkeypatch.setattr(ej, "START_DELAY_SEC", 0)
    monkeypatch.setattr(ej, "LOOP_SEC", 0)

    async def go() -> None:
        task = asyncio.create_task(j.run())
        while ticks["n"] < 3:
            await asyncio.sleep(0)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    run(go())


def test_a_stalled_task_is_cut_off_and_the_next_still_runs(job, monkeypatch):
    j, redis, _, _, _ = job
    ran: List[str] = []

    async def stall() -> None:
        await asyncio.sleep(60)

    async def ok() -> None:
        ran.append("ok")

    monkeypatch.setattr(ej, "TASK_TIMEOUT_SEC", 0.01)
    monkeypatch.setattr(j, "tasks", lambda: (("slow", 3600, stall), ("fine", 3600, ok)))
    run(j.tick())
    assert ran == ["ok"] and ej.LAST_RUN_KEY + "slow" in redis.data


def test_bls_refusing_every_page_is_counted_and_the_calendar_still_stores_the_rest(job):
    j, redis, answers, calls, _ = job
    answers["https://www.bls.gov/"] = RuntimeError("https://www.bls.gov/... answered 403")
    answers[ej.BEA_SCHEDULE_URLS[0]] = BEA_PAGE
    answers[ej.FOMC_URL] = FED_PAGE
    answers[ej.AUCTIONS_URL] = []
    run(j.calendar())                     # does not raise: BLS is one source of four
    assert wc.BLS_SCHEDULE_KEY not in redis.data and wc.BEA_SCHEDULE_KEY in redis.data and wc.FOMC_KEY in redis.data
    assert sum(u.startswith("https://www.bls.gov/") for u in calls) == len(wc.BLS_RELEASES) == 5   # five pages, no retries


class FakeEventsDB:
    def __init__(self, rows: List[Dict[str, Any]]) -> None:
        self.rows = rows
        self.sql: List[str] = []

    async def query(self, sql: str, *params: Any) -> List[Dict[str, Any]]:
        self.sql.append(sql)
        return self.rows


def test_stakes_reads_new_issuer_addresses_capped_paced_and_parks_failures(job, monkeypatch):
    from shared.utils import local_stakes as ls
    from tests.test_local_stakes import EVENTS
    j, redis, answers, calls, slots = job
    j.db = FakeEventsDB(EVENTS)
    monkeypatch.setattr(ls, "ISSUERS_PER_RUN", 2)
    redis.data[ls.ADDRESS_KEY + "2026767"] = json.dumps({"city": "New York", "state": "NY"})       # already held

    def submissions(kw: Dict[str, Any]) -> Any:
        return RuntimeError("answered 404")

    answers["https://data.sec.gov/submissions/CIK0000912933.json"] = submissions
    answers["https://data.sec.gov/submissions/"] = json.dumps({"name": "Arcus", "addresses": {"business": {"city": "HAYWARD",
                                                                                                          "stateOrCountry": "CA"}}})
    run(j.stakes())
    assert "make_interval" in j.db.sql[0]                                   # bounded by time, never the whole archive
    assert redis.json(ls.ADDRESS_KEY + "1724521")["state"] == "CA"
    sec = [u for u in calls if u.startswith("https://data.sec.gov/")]
    assert len(sec) == 2 and slots["n"] == 2                                # capped at 2, one sec_slot() each
    for _ in range(2):
        run(j.stakes())
    assert redis.json(ls.ADDRESS_KEY + "912933") == {"unknown": True}       # parked after three failures
    assert redis.ttl[ls.ADDRESS_KEY + "912933"] == ej.ADDRESS_PARKED_TTL


def test_a_redis_error_while_counting_one_failure_does_not_end_the_run(job):
    # Code review, 17 Dec 2026: the try count sat outside any try, so one Redis error skipped the rest of the run's documents.
    j, redis, answers, _, _ = job
    seen: List[str] = []

    async def broken_hincrby(key: str, field: str, n: int) -> int:
        seen.append(field)
        raise ConnectionError("redis blip")

    redis.hincrby = broken_hincrby
    hits = [{"accession": f"000000999{i}-26-000000", "cik": "9999", "file_date": f"2026-12-1{i}"} for i in range(3)]
    answers["https://www.sec.gov/Archives/"] = "<not xml"
    run(j._read_documents(hits))
    assert len(seen) == 3


def test_county_jobs_downloads_only_when_bls_has_updated(job, monkeypatch):
    from shared.utils import county_jobs as cj
    from tests.test_county_jobs import AREA, _data
    j, redis, answers, _, _ = job
    downloads: List[str] = []
    stamp = {"v": "Wed, 02 Dec 2026 15:00:00 GMT"}

    async def last_modified(url: str, headers: Dict[str, str]) -> Optional[str]:
        assert headers["User-Agent"] == "Test Agent test@example.com"        # BLS asks automated clients for a contact
        return stamp["v"]

    async def download(url: str, headers: Dict[str, str], max_bytes: int) -> bytes:
        downloads.append(url)
        return _data().encode()

    monkeypatch.setattr(j, "_last_modified", last_modified)
    monkeypatch.setattr(j, "_download", download)
    answers[cj.LAUS_BASE + cj.AREA_FILE] = AREA
    run(j.county_jobs())
    tx = redis.json(cj.JOBS_KEY.format(state="TX"))
    assert tx["latest_month"] == "2026-10" and [c["fips"] for c in tx["counties"]] == ["48043", "48453"]
    assert redis.ttl[cj.JOBS_KEY.format(state="TX")] == ej.JOBS_TTL and len(downloads) == 1
    run(j.county_jobs())
    assert len(downloads) == 1                                              # unchanged at BLS: nothing downloaded
    stamp["v"] = "Wed, 06 Jan 2027 15:00:00 GMT"
    run(j.county_jobs())
    assert len(downloads) == 2
    # Code review, 17 Dec 2026: with no Last-Modified date, None matched None and the figures were never read again.
    stamp["v"] = None
    run(j.county_jobs())
    run(j.county_jobs())
    assert len(downloads) == 4


def test_county_jobs_refuses_an_empty_file(job, monkeypatch):
    from shared.utils import county_jobs as cj
    j, redis, answers, _, _ = job

    async def last_modified(url: str, headers: Dict[str, str]) -> Optional[str]:
        return "x"

    async def download(url: str, headers: Dict[str, str], max_bytes: int) -> bytes:
        return b"series_id\tyear\tperiod\tvalue\n"

    monkeypatch.setattr(j, "_last_modified", last_modified)
    monkeypatch.setattr(j, "_download", download)
    answers[cj.LAUS_BASE + cj.AREA_FILE] = ""
    with pytest.raises(ValueError):
        run(j.county_jobs())
    assert not any(k.startswith("sentinel:everyday:jobs") for k in redis.data)
