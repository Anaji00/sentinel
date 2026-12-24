"""24 Dec 2026: a filing older than the live window was published stamped now, and the trader's 8-K veto took it for news."""
import asyncio
from datetime import datetime, timedelta, timezone

from shared.utils import filing_time
from tests.collection_fakes import Producer, Redis, Resp, Session, load

filings = load("services/collector-filings/main.py", "collector_filings_age_test")
NOW = datetime.now(timezone.utc)


def _company(*ages_in_days, accepted=True):
    dates = [NOW - timedelta(days=d) for d in ages_in_days]
    return {"name": "Example Corp", "filings": {"recent": {
        "form": ["8-K"] * len(dates), "accessionNumber": [f"0001-26-{i:06d}" for i in range(len(dates))],
        "filingDate": [d.date().isoformat() for d in dates], "reportDate": [d.date().isoformat() for d in dates],
        "primaryDocument": ["a.htm"] * len(dates), "items": ["4.02"] * len(dates),
        "acceptanceDateTime": [d.isoformat() if accepted else "" for d in dates]}}}


def _poll(js, dedup=None):
    producer = Producer()
    dedup = dedup or filings.FilingDeduplicator(Redis())
    n = asyncio.run(filings.poll_company_filings(Session(lambda *_: Resp(js=js)), producer, dedup, "EXMP", "1"))
    return n, [p["raw_payload"]["accession_number"] for p in producer.payloads]


def test_only_filings_inside_the_live_window_are_published():
    assert _poll(_company(1, 13, 15, 45)) == (2, ["0001-26-000000", "0001-26-000001"])


def test_an_old_filing_stays_unpublished_after_the_seen_list_forgets_it():
    for _ in range(2):          # a fresh seen-list each time, as after the 30-day eviction
        assert _poll(_company(45)) == (0, [])


def test_the_filing_date_decides_when_the_acceptance_time_is_missing():
    assert _poll(_company(1, 45, accepted=False)) == (1, ["0001-26-000000"])


def test_an_undated_filing_is_not_called_stale():
    assert filing_time.is_stale(None, None, NOW) is False
