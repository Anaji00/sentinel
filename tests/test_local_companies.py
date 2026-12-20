"""Companies near the reader (17 Dec 2026, N3 and N8): home addresses for the card's companies, the companies route, and the stock
card's head office. Display only; the address is attached when read and never written into stored events."""
import asyncio
import inspect
import json
import pathlib
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from services.agents import everyday_job as ej
from services.api_gateway.routes import everyday as ev
from shared.utils import local_companies as lc
from shared.utils import local_stakes as ls

ROOT = pathlib.Path(__file__).resolve().parents[1]
US = {"name": "NVIDIA CORP", "city": "Santa Clara", "state": "CA", "zip": "95051", "us": True}


def test_hq_entry_places_us_addresses_only():
    assert lc.hq_entry("1045810", US)["state"] == "CA"
    assert lc.hq_entry("1", {"name": "X", "city": "London", "state": None, "zip": None, "us": False}) is None
    assert lc.hq_entry("1", {"unknown": True}) is None and lc.hq_entry("1", None) is None


def test_due_ciks_skips_known_and_duplicates_and_caps():
    pairs = [("A", "1"), ("AA", "1"), ("B", "2"), ("C", "3"), ("D", "4")]
    assert lc.due_ciks(pairs, {"2"}, 2) == ["1", "3"]


def test_companies_in_state_city_and_activity_order():
    hq = {"NVDA": {**US, "cik": "1"}, "AAPL": {**US, "city": "Cupertino", "cik": "2"}, "XOM": {**US, "state": "TX", "cik": "3"}}
    ca = lc.companies_in(hq, "CA")
    assert [c["ticker"] for c in ca] == ["AAPL", "NVDA"]
    assert [c["ticker"] for c in lc.companies_in(hq, "CA", "santa clara")] == ["NVDA"]
    assert lc.by_city(ca) == [{"city": "Cupertino", "companies": 1}, {"city": "Santa Clara", "companies": 1}]
    events = [{"ticker": "NVDA", "type": "filing", "occurred_at": datetime(2026, 12, 16, tzinfo=timezone.utc), "headline": "8-K",
               "form": "8-K", "url": None}] + [{"ticker": "NVDA", "type": "insider_trade", "occurred_at": None, "headline": "x",
                                                "form": None, "url": None}] * 5
    got = lc.with_activity(ca, events, [{"ticker": "AAPL", "report_date": "2027-01-28", "hour": "amc"}])
    assert got[0]["ticker"] == "NVDA" and len(got[0]["insider_trades"]) == 3 and got[0]["filings"][0]["form"] == "8-K"
    assert got[1]["next_report"] == {"date": "2027-01-28", "hour": "amc"}


def test_reads_are_bounded():
    assert "LIMIT" in lc.ACTIVITY_SQL and "make_interval" in lc.ACTIVITY_SQL and "max(day)" in lc.CARD_COMPANIES_SQL


class _Raw:
    def __init__(self, data: Optional[Dict[str, Any]] = None):
        self.kv: Dict[str, Any] = dict(data or {})
        self.hashes: Dict[str, Dict[str, str]] = {}

    async def mget(self, keys: List[str]) -> List[Optional[str]]:
        return [self.kv.get(k) for k in keys]

    async def delete(self, key: str) -> None:
        self.hashes.pop(key, None)

    async def hset(self, key: str, mapping: Dict[str, str]) -> None:
        self.hashes.setdefault(key, {}).update(mapping)

    async def expire(self, key: str, ttl: int) -> None:
        pass

    async def rename(self, a: str, b: str) -> None:
        self.hashes[b] = self.hashes.pop(a)

    async def hgetall(self, key: str) -> Dict[str, str]:
        return self.hashes.get(key, {})

    async def hmget(self, key: str, fields: List[str]) -> List[Optional[str]]:
        return [self.hashes.get(key, {}).get(f) for f in fields]


class _Db:
    async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if sql == lc.CARD_COMPANIES_SQL:
            return [{"ticker": "NVDA", "cik": "0001045810"}, {"ticker": "SHEL", "cik": "1306965"}, {"ticker": "NEW", "cik": "99"}]
        return []


def test_hq_task_reuses_the_address_cache_and_publishes_us_companies(monkeypatch):
    raw = _Raw({ls.ADDRESS_KEY + "1045810": json.dumps(US),
                ls.ADDRESS_KEY + "1306965": json.dumps({"name": "Shell", "city": "London", "state": None, "us": False})})
    job = ej.EverydayJob.__new__(ej.EverydayJob)
    job.db, job.raw = _Db(), raw
    looked: List[List[str]] = []

    async def fake_look_up(due):
        looked.append(list(due))
        raw.kv[ls.ADDRESS_KEY + "99"] = json.dumps({**US, "city": "Austin", "state": "TX"})
        return 1

    job._look_up_addresses = fake_look_up
    asyncio.run(job.hq())
    assert looked == [["99"]]
    stored = {k: json.loads(v) for k, v in raw.hashes[lc.HQ_KEY].items()}
    assert set(stored) == {"NVDA", "NEW"} and stored["NEW"]["state"] == "TX"
    assert ("hq", ej.HQ_EVERY_SEC) in [(n, e) for n, e, _ in job.tasks()]


def test_a_company_whose_address_expired_keeps_its_entry_until_read_again():
    # Code review, 17 Dec 2026: addresses read on one day expire on one day, and the hash shrank to the 300 re-read that run.
    raw = _Raw({ls.ADDRESS_KEY + "1306965": json.dumps({"unknown": True})})
    raw.hashes[lc.HQ_KEY] = {"NVDA": json.dumps({**US, "cik": "1045810"}), "SHEL": json.dumps({**US, "cik": "1306965"}),
                             "GONE": json.dumps({**US, "cik": "5"})}
    job = ej.EverydayJob.__new__(ej.EverydayJob)
    job.db, job.raw = _Db(), raw

    async def no_look_up(due):
        return 0

    job._look_up_addresses = no_look_up
    asyncio.run(job.hq())
    stored = {k: json.loads(v) for k, v in raw.hashes[lc.HQ_KEY].items()}
    # NVDA's address expired: kept. SHEL is parked as unknown: dropped. GONE left the card: dropped.
    assert set(stored) == {"NVDA"} and stored["NVDA"]["city"] == "Santa Clara"


def test_route_lists_a_states_companies_or_says_not_collected():
    raw = _Raw()
    out = asyncio.run(ev.local_companies(state="CA", city=None, db=None, redis=raw, user={}))
    assert out["status"] == "not_collected"
    raw.hashes[lc.HQ_KEY] = {"NVDA": json.dumps({**US, "cik": "1"}), "XOM": json.dumps({**US, "state": "TX", "cik": "3"})}
    out = asyncio.run(ev.local_companies(state="CA", city=None, db=None, redis=raw, user={}))
    assert out["status"] == "ok" and [r["ticker"] for r in out["rows"]] == ["NVDA"] and out["companies_in_state"] == 1


def test_home_addresses_are_not_written_into_events():
    # The correlator links events by place: a head office written into an event would link unrelated companies in one city.
    # Narrowed deliberately on 17 Dec 2026 (N13, reports/Expansion N11-N16 pre-registration - 17 Dec.md): enrichment may read
    # which stocks have a US address on file -- the hash's keys only -- to set country_code 'US', a field no correlation rule
    # reads. It still may not read an address (city, state, zip), and may not set region or coordinates from it.
    for p in (ROOT / "services" / "enrichment").rglob("*.py"):
        text = p.read_text(encoding="utf-8", errors="replace")
        if "local_companies" not in text:
            continue
        assert p.name == "main.py", p
        assert "from shared.utils.local_companies import HQ_KEY\n" in text and text.count("local_companies") == 1, p
        uses = [line for line in text.splitlines() if "HQ_KEY" in line and "import" not in line]
        assert uses and all(".hkeys(HQ_KEY)" in line for line in uses), uses
    import shared.utils.event_place as place
    src = inspect.getsource(place)
    assert "region" not in src.split('"""', 2)[2] and "latitude" not in src and "longitude" not in src
    # The function that applies the country is checked too, not only the helper it calls (code review, 17 Dec 2026).
    from services.enrichment.main import place_event
    body = inspect.getsource(place_event).split('"""', 2)[2]
    assert "e.country_code = code" in body
    assert not any(word in body for word in ("region", "latitude", "longitude", "geo", ".city", "state"))


def test_a_failed_activity_read_is_reported_not_shown_as_nothing_recent():
    # Code review, 17 Dec 2026: the panel said "ok" and listed every company with no filings when the read had failed.
    class _Db:
        async def query(self, *args):
            raise ConnectionError("database busy")

    raw = _Raw()
    raw.hashes[lc.HQ_KEY] = {"NVDA": json.dumps({**US, "cik": "1"})}
    out = asyncio.run(ev.local_companies(state="CA", city=None, db=_Db(), redis=raw, user={}))
    assert out["status"] == "missing" and out["rows"] == [] and out["companies_in_state"] == 1
