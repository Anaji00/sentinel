"""24 Dec 2026: the sweep met each company every few months while the bridge publishes a week, so most accounting flags were never sent."""
import asyncio
from datetime import date, datetime, timezone
from unittest.mock import AsyncMock

from shared.utils import edgar_gap as eg
from tests.collection_fakes import Redis, Resp, Session, load

feeds = load("services/collector-filings/red_flag_feeds.py", "red_flag_feeds_test")
firehose = load("services/collector-filings/edgar_firehose.py", "edgar_firehose_flags_test")
LISTED = {"1111": "AAA", "2222": "BBB"}
INDEX = """Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
8-K         ALPHA CORP                                                    1111        20261222    edgar/data/1111/0001111111-26-000001.txt
8-K12B      GAMMA CORP                                                    3333        20261222    edgar/data/3333/0003333333-26-000001.txt
NT 10-K     ALPHA CORP                                                    1111        20261222    edgar/data/1111/0001111111-26-000002.txt
NT 10-K/A   ALPHA CORP                                                    1111        20261222    edgar/data/1111/0001111111-26-000003.txt
NT 10-Q     UNLISTED  LP                                                  9999        20261222    edgar/data/9999/0009999999-26-000001.txt
"""


def test_the_index_is_read_by_exact_form_with_or_without_a_space():
    assert eg.parse_form_index(INDEX) == {"1111": {"0001111111-26-000001"}}
    assert eg.parse_form_index(INDEX, "NT 10-K") == {"1111": {"0001111111-26-000002"}}
    assert eg.parse_form_index(INDEX, "NT") == {}


def test_late_filing_notices_come_from_one_request_a_day_and_an_unposted_day_is_retried(monkeypatch):
    monkeypatch.setattr(feeds, "sec_slot", AsyncMock())
    db, redis = AsyncMock(), Redis()
    now = datetime(2026, 12, 23, 23, tzinfo=timezone.utc)
    session = Session(lambda url, _p: Resp(text=INDEX) if "20261222" in url else Resp(status=403))

    async def go():
        return [await feeds.poll_late_filing_notices(db, session, {}, LISTED, redis, now=now) for _ in range(2)]
    assert asyncio.run(go()) == [1, 0]
    [row] = db.execute_many.await_args.args[1]
    assert (row[1], row[3], row[4], row[6]) == ("AAA", "NT 10-K", "late_filing_nt", date(2026, 12, 22))
    assert sum("20261222" in u for u, _ in session.calls) == 1
    assert sum("20261221" in u for u, _ in session.calls) == 2


def _record(cik, accession, items):
    return {"form": "8-K", "accession_number": accession, "cik": cik, "company_name": "X", "items": items, "filed_at": "2026-12-22T16:05:00-05:00"}


def test_flagged_items_from_the_current_feed_are_stored_once():
    db = AsyncMock()

    async def database():
        return db
    keep = feeds.FeedFlags(database, lambda: LISTED)
    records = [_record("0000002222", "a-1", ["4.02", "9.01"]), _record("1111", "a-2", ["2.02"]), _record("9999", "a-3", ["3.01"])]

    async def go():
        return [await keep(records) for _ in range(2)]
    assert asyncio.run(go()) == [1, 0]
    [row] = db.execute_many.await_args.args[1]
    assert (row[0], row[1], row[4]) == ("a-1", "BBB", "restatement_4_02")


def test_a_failed_store_or_an_unloaded_registry_leaves_the_filing_for_the_next_read():
    db, registry = AsyncMock(), {}
    db.execute_many.side_effect = [ConnectionError("down"), None]

    async def database():
        return db
    keep = feeds.FeedFlags(database, lambda: registry)

    async def go():
        first = await keep([_record("1111", "a-1", ["4.01"])])
        registry.update(LISTED)
        return [first] + [await keep([_record("1111", "a-1", ["4.01"])]) for _ in range(2)]
    assert asyncio.run(go()) == [0, 0, 1]


def test_the_firehose_offers_every_8k_it_reads(monkeypatch):
    offered = []

    async def feed(_s, _h, form):
        return [_record("9999", f"{form}-1", ["4.01"])]

    async def keep(records):
        offered.extend(r["accession_number"] for r in records)
    monkeypatch.setattr(firehose, "_fetch_form_feed", feed)
    asyncio.run(firehose.poll_edgar_firehose(None, None, AsyncMock(is_seen=AsyncMock(return_value=False)), {}, {}, lambda _n: None, on_8k=keep))
    assert offered == ["8-K-1"]
