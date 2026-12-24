"""A filing is marked seen only after the broker has it (shared/utils/publish_once.py).

Both the company-filings pollers and the Form 4 poller marked first, so one failed send lost the filing for the life of the key.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from shared.utils.publish_once import MAX_BUILD_ATTEMPTS, PublishLedger  # noqa: E402


def _load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class Seen:
    def __init__(self):
        self.keys = set()

    async def is_seen(self, k):
        return k in self.keys

    async def mark_seen(self, k):
        self.keys.add(k)


class Producer:
    def __init__(self, fail: int = 0):
        self.fail, self.sent = fail, []

    async def send(self, topic, payload, key=None):
        if self.fail > 0:
            self.fail -= 1
            raise ConnectionError("broker away")
        self.sent.append(payload)


def _pub(ledger, seen, producer, key="a-1"):
    return ledger.publish(key, lambda: producer.send("t", {"k": key}), lambda: seen.is_seen(key), lambda: seen.mark_seen(key), "test.publish")


def test_a_failed_send_leaves_the_key_unmarked_and_the_retry_publishes_once():
    async def go():
        ledger, seen, producer = PublishLedger(), Seen(), Producer(fail=1)
        assert await _pub(ledger, seen, producer) is False
        assert "a-1" not in seen.keys and ledger.pending == {"a-1"}
        assert await _pub(ledger, seen, producer) is True
        assert seen.keys == {"a-1"} and not ledger.pending
        assert await _pub(ledger, seen, producer) is False
        assert len(producer.sent) == 1
    asyncio.run(go())


def test_a_send_that_keeps_failing_is_never_parked():
    async def go():
        ledger, seen, producer = PublishLedger(), Seen(), Producer(fail=50)
        for _ in range(50):
            await _pub(ledger, seen, producer)
        assert not seen.keys
        assert await _pub(ledger, seen, producer) is True
    asyncio.run(go())


def test_two_tasks_cannot_send_one_key_at_the_same_time():
    class Slow(Producer):
        async def send(self, topic, payload, key=None):
            await asyncio.sleep(0.01)
            await super().send(topic, payload, key)

    async def go():
        ledger, seen, producer = PublishLedger(), Seen(), Slow()
        got = await asyncio.gather(_pub(ledger, seen, producer), _pub(ledger, seen, producer))
        assert sorted(got) == [False, True] and len(producer.sent) == 1
    asyncio.run(go())


def test_a_record_that_cannot_be_built_is_parked_after_the_limit():
    ledger = PublishLedger()
    got = [ledger.build_failed("bad", "test.build", ValueError("x")) for _ in range(MAX_BUILD_ATTEMPTS)]
    assert got == [False] * (MAX_BUILD_ATTEMPTS - 1) + [True]


def test_the_firehose_retries_a_filing_whose_send_failed():
    fh = _load("fh_publish_test", "services/collector-filings/edgar_firehose.py")
    rec = {"accession_number": "a-9", "form": "8-K", "company_name": "ACME INC", "cik": "1", "items": ["2.02"],
           "filed_at": datetime.now(timezone.utc).isoformat(), "index_url": "https://www.sec.gov/x"}

    async def fake_feed(session, headers, prefix):
        return [rec] if prefix == "8-K" else []

    fh._fetch_form_feed = fake_feed
    seen, producer, ledger = Seen(), Producer(fail=1), PublishLedger()

    async def go():
        args = (None, producer, seen, {}, {}, lambda name: "ACME")
        assert await fh.poll_edgar_firehose(*args, publishes=ledger) == 0
        assert not seen.keys
        assert await fh.poll_edgar_firehose(*args, publishes=ledger) == 1
        assert seen.keys == {"a-9"} and len(producer.sent) == 1
    asyncio.run(go())


# ── Form 4 ────────────────────────────────────────────────────────────────────

class Raw:
    def __init__(self):
        self.store = {}

    async def exists(self, k):
        return 1 if k in self.store else 0

    async def set(self, k, v, ex=None):
        self.store[k] = v


class Redis:
    def __init__(self):
        self.raw = Raw()


def _atom(accessions, updated):
    entries = "".join(
        f"<entry><title>4 - Person {a} (000{a}) (Reporting)</title>"
        f'<link rel="alternate" href="https://www.sec.gov/Archives/edgar/data/1/{a}/{a}-index.htm"/>'
        f"<updated>{updated}</updated><id>urn:{a}</id></entry>" for a in accessions)
    return f'<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom">{entries}</feed>'.encode()


class Session:
    """Serves `pages` by the start= offset in the URL and records which pages were asked for."""

    def __init__(self, pages):
        self.pages, self.asked = pages, []

    def get(self, url, **kw):
        start = int(url.split("start=")[1].split("&")[0])
        self.asked.append(start)
        body = self.pages.get(start, _atom([], ""))

        class Resp:
            status = 200

            async def __aenter__(self_inner):
                return self_inner

            async def __aexit__(self_inner, *a):
                return False

            async def read(self_inner):
                return body
        return Resp()


@pytest.fixture
def tradfi(monkeypatch):
    monkeypatch.setenv("SEC_SHARED_SLOT", "0")
    mod = _load("tradfi_publish_test", "services/collector-tradfi/main.py")

    # A read document with no trade in it. Until 24 Dec 2026 this returned None and the filing was published empty.
    async def document(session, link):
        return {"ticker": "EXMP", "issuer_name": "Example", "insider_names": ["A B"], "net_buy_usd": 0.0, "open_market_buy_usd": 0.0,
                "open_market_sell_usd": 0.0, "has_open_market_activity": False, "owners": [], "transactions": []}

    async def nothing(*_a):
        return None

    monkeypatch.setattr(mod, "_fetch_form4_document", document)
    monkeypatch.setattr(mod, "_insider_class", nothing)
    monkeypatch.setattr(mod, "_link_insiders", nothing)
    return mod


def test_form4_is_marked_only_after_publish_and_carries_the_sec_time(tradfi):
    accepted = (datetime.now(timezone.utc) - timedelta(minutes=7)).replace(microsecond=0)
    session = Session({0: _atom(["0001-26-000001"], accepted.isoformat())})
    redis, producer = Redis(), Producer(fail=1)

    async def go():
        await tradfi.poll_form4(session, producer, redis)
        assert not redis.raw.store, "a failed publish must leave the filing unseen"
        await tradfi.poll_form4(session, producer, redis)
        assert len(redis.raw.store) == 1 and len(producer.sent) == 1
        event = producer.sent[0]
        assert event["occurred_at"].replace(tzinfo=timezone.utc) == accepted if isinstance(event["occurred_at"], datetime) \
            else datetime.fromisoformat(str(event["occurred_at"]).replace("Z", "+00:00")) == accepted
        assert event["raw_payload"]["time_basis"] == "source"
    asyncio.run(go())


def test_form4_pages_until_it_reaches_a_stored_filing(tradfi, monkeypatch):
    monkeypatch.setattr(tradfi, "FORM4_PAGE_SIZE", 2)
    now = datetime.now(timezone.utc).isoformat()
    session = Session({0: _atom(["0001-26-000005", "0001-26-000004"], now), 2: _atom(["0001-26-000003", "0001-26-000002"], now),
                       4: _atom(["0001-26-000001", "0001-26-000000"], now)})
    redis, producer = Redis(), Producer()
    redis.raw.store["sentinel:seen:form4:0001-26-000003"] = "1"

    async def go():
        await tradfi.poll_form4(session, producer, redis)
    asyncio.run(go())
    assert session.asked == [0, 2], "stops on the page that holds a stored filing"
    assert len(producer.sent) == 3


def test_form4_stops_at_the_page_cap(tradfi, monkeypatch):
    monkeypatch.setattr(tradfi, "FORM4_PAGE_SIZE", 1)
    monkeypatch.setattr(tradfi, "FORM4_MAX_PAGES", 3)
    now = datetime.now(timezone.utc).isoformat()
    session = Session({i: _atom([f"0001-26-00010{i}"], now) for i in range(6)})
    redis, producer = Redis(), Producer()
    asyncio.run(tradfi.poll_form4(session, producer, redis))
    assert session.asked == [0, 1, 2] and len(producer.sent) == 3
