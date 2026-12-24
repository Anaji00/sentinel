"""24 Dec 2026: the sweep met each company every few months while the bridge publishes a week, so most accounting flags were never sent."""
import asyncio
from datetime import date, datetime, timezone
from unittest.mock import AsyncMock

from shared.utils import edgar_gap as eg
from shared.utils import public_event_bridge as peb
from shared.utils.publish_once import PublishLedger
from tests.collection_fakes import Producer, Redis, Resp, Session, load

feeds = load("services/collector-filings/red_flag_feeds.py", "red_flag_feeds_test")
firehose = load("services/collector-filings/edgar_firehose.py", "edgar_firehose_flags_test")
wave4 = load("services/collector-civic/public_wave4.py", "public_wave4_flags_test")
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


def _live_flags(monkeypatch, on: bool):
    monkeypatch.setenv("RED_FLAGS_LIVE", "1" if on else "0")
    db, producer, redis = AsyncMock(), Producer(), Redis()

    async def database():
        return db
    return feeds.FeedFlags(database, lambda: LISTED, producer, redis), db, producer, redis


def test_a_stored_flag_is_sent_with_its_acceptance_time_only_when_switched_on(monkeypatch):
    keep, _db, producer, _redis = _live_flags(monkeypatch, on=False)
    assert asyncio.run(keep([_record("1111", "a-1", ["4.02"])])) == 1 and producer.sent == []

    keep, _db, producer, redis = _live_flags(monkeypatch, on=True)
    asyncio.run(keep([_record("1111", "a-1", ["4.02"])]))
    [payload] = producer.payloads
    assert payload["occurred_at"] == payload["raw_payload"]["normalized_event"]["occurred_at"].replace("Z", "+00:00") == "2026-12-22T21:05:00+00:00"
    # The bridge builds the same event from the table and finds it already sent.
    [(_t, _k, from_table)] = peb.build_sec_red_flag_emissions([{"accession": "a-1", "ticker": "AAA", "form": "8-K", "filed_date": date(2026, 12, 22)}])
    assert redis.kv == {peb.seen_key(from_table["event_id"]): "1"}


def test_a_flag_is_never_sent_before_it_is_stored_and_a_failed_send_is_left_for_the_bridge(monkeypatch):
    keep, db, producer, redis = _live_flags(monkeypatch, on=True)
    db.execute_many.side_effect = ConnectionError("down")
    asyncio.run(keep([_record("1111", "a-1", ["4.02"])]))
    assert producer.sent == []
    db.execute_many.side_effect = None
    producer.fail = True
    asyncio.run(keep([_record("1111", "a-1", ["4.02"])]))
    assert redis.kv == {}


def test_only_a_record_dated_today_without_a_time_is_stamped_now():
    now = datetime(2026, 12, 23, 2, tzinfo=timezone.utc)            # still the 22nd in New York

    def built(day):
        return peb.build_sec_red_flag_emissions([{"accession": "a-1", "ticker": "AAA", "filed_date": day}])[0][2]
    for day in (date(2026, 12, 23), date(2026, 12, 22)):
        got = peb.stamp_today(built(day), now)
        assert got["occurred_at"] == got["raw_payload"]["normalized_event"]["occurred_at"] == now.isoformat()
        assert got["raw_payload"]["time_basis"] == "source_day"
    for day in (date(2026, 12, 21), datetime(2026, 12, 22, 21, 5, tzinfo=timezone.utc)):
        payload = built(day)
        assert peb.stamp_today(payload, now) is payload


def test_the_bridge_stamps_today_only_when_switched_on_and_marked(monkeypatch):
    today = datetime.now(timezone.utc).date()

    class Db:
        async def query(self, sql):
            return [{"accession": "a-1", "ticker": "AAA", "filed_date": today}] if "sec_accounting_red_flags" in sql else []

    def sent(redis):
        producer = Producer()
        asyncio.run(wave4.public_bridge_pass(Db(), None, producer=producer, raw_redis=redis))
        return producer.payloads[0]["occurred_at"]
    midnight = f"{today}T00:00:00+00:00"
    assert sent(Redis()) == midnight
    monkeypatch.setenv("BRIDGE_LIVE_TIMES", "1")
    assert sent(Redis()) != midnight
    assert sent(None) == midnight                                   # nothing remembers it was sent, so its time must not change


def test_an_unmatched_8k_takes_its_ticker_from_the_company_number_when_given(monkeypatch):
    async def feed(_s, _h, form):
        return [_record("1111", f"{form}-1", ["4.01"]) | {"form": form, "index_url": "u"}]
    monkeypatch.setattr(firehose, "_fetch_form_feed", feed)

    def sent(ticker_of_cik):
        producer = Producer()
        dedup = AsyncMock(is_seen=AsyncMock(return_value=False))
        asyncio.run(firehose.poll_edgar_firehose(None, producer, dedup, {}, {}, lambda _n: None, publishes=PublishLedger(), ticker_of_cik=ticker_of_cik))
        return [(p["raw_payload"]["ticker"], p["raw_payload"]["form_type"]) for p in producer.payloads]
    assert sent(None) == []
    assert sent(LISTED.get) == [("AAA", "8-K")]                     # the offering forms keep matching by name only
