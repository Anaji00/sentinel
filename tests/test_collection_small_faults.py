"""The smaller collection faults fixed on 24 Dec 2026: what each source is asked for, and what is not called news."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_event_bridge as peb
from tests.collection_fakes import Producer, Redis, Resp, Session, load

wave4 = load("services/collector-civic/public_wave4.py", "civic_wave4_small_faults")
civic = load("services/collector-civic/public_expansion.py", "civic_expansion_small_faults")
corp4 = load("services/collector-filings/public_corp_wave4.py", "corp_wave4_small_faults")
crypto = load("services/collector-crypto/main.py", "crypto_small_faults")


@pytest.mark.parametrize("path, cls", [("services/collector-filings/main.py", "FilingDeduplicator"),
                                       ("services/collector-social/main.py", "SocialDeduplicator"),
                                       ("services/collector-macro/regulatory.py", "RegulatoryDeduplicator")])
def test_an_unreadable_seen_list_does_not_make_everything_new(path, cls):
    redis = Redis()
    seen = getattr(load(path, "seen_" + cls), cls)(redis)
    assert asyncio.run(seen.is_seen("x")) is False
    redis.down = True
    assert asyncio.run(seen.is_seen("x")) is True


def test_a_parked_jet_is_not_airborne():
    tail = next(iter(pchi.KNOWN_CORPORATE_TAILS))

    def emitted(alt):
        rows = pchi.parse_airplanes_live({"ac": [{"hex": "A1", "r": tail, "alt_baro": alt, "alt_geom": 500}]}, kind="corporate_jet",
                                         observed_on=date(2026, 12, 24))
        return len(peb.build_aviation_and_hazard_emissions(aviation_rows=rows))
    assert emitted("ground") == 0
    assert emitted(41000) == 1


def test_medicare_spending_is_ranked_over_the_whole_file(monkeypatch):
    monkeypatch.setattr(wave4, "CMS_PAGE_ROWS", 2)
    monkeypatch.setattr(wave4, "CMS_TOP_DRUGS", 1)
    rows = [{"Brnd_Name": n, "Mftr_Name": "Pfizer", "Tot_Spndng_2024": s} for n, s in (("Aa", "5"), ("Bb", "6"), ("Zz", "900"))]
    db = AsyncMock()
    session = Session(lambda _u, p: Resp(js=rows[int(p["offset"]):int(p["offset"]) + 2]))
    assert asyncio.run(wave4.healthcare_money_pass(db, session)) == (1, 2)
    assert db.execute_many.await_args.args[1][0][4] == "Zz"


def test_medicare_pages_are_not_held_together_and_a_failed_page_stores_nothing(monkeypatch):
    monkeypatch.setattr(wave4, "CMS_PAGE_ROWS", 2)
    largest = []
    parse = wave4.pst.parse_cms_medicare_drugs
    monkeypatch.setattr(wave4.pst, "parse_cms_medicare_drugs", lambda rows: (largest.append(len(rows)), parse(rows))[1])
    rows = [{"Brnd_Name": n, "Mftr_Name": "Pfizer", "Tot_Spndng_2024": s} for n, s in (("Aa", "5"), ("Bb", "6"), ("Bb", "9"), ("Zz", "7"), ("Zz", "1"))]

    def answer(fail_at=None):
        return lambda _u, p: Resp(status=503) if p["offset"] == fail_at else Resp(js=rows[int(p["offset"]):int(p["offset"]) + 2])
    db = AsyncMock()
    assert asyncio.run(wave4.healthcare_money_pass(db, Session(answer()))) == (3, 3)
    assert max(largest) == 2
    assert [(r[4], r[6]) for r in db.execute_many.await_args.args[1]] == [("Bb", 9.0), ("Zz", 7.0), ("Aa", 5.0)]
    db = AsyncMock()
    assert asyncio.run(wave4.healthcare_money_pass(db, Session(answer("4")))) == (0, 3)
    db.execute_many.assert_not_awaited()


def test_epa_facilities_come_from_the_second_call(monkeypatch):
    monkeypatch.setattr(civic.asyncio, "sleep", AsyncMock())
    monkeypatch.delenv("OSHA_INSPECTIONS_JSON_URL", raising=False)

    def answer(url, params):
        if url == civic.EPA_ECHO_URL:
            return Resp(js={"Results": {"QueryID": "77", "QueryRows": "1"}})
        assert params["qid"] == "77"
        return Resp(js={"Results": {"Facilities": [{"RegistryID": "1", "FacName": "PLANT"}]}})
    db = AsyncMock()
    stored, calls = asyncio.run(civic.epa_osha_pass(db, Session(answer)))
    assert (stored, calls) == (10, 20)


def test_trials_are_the_latest_changed_and_awards_go_to_companies(monkeypatch):
    monkeypatch.setattr(corp4.asyncio, "sleep", AsyncMock())
    session = Session(lambda _u, _p: Resp(js={}))
    bodies = []

    def post(_url, json=None, **_k):
        bodies.append(json)
        return Resp(js={})
    session.post = post
    asyncio.run(corp4.poll_clinical_trials(AsyncMock(), session))
    asyncio.run(corp4.poll_usaspending_grants(AsyncMock(), session))
    assert {p["sort"] for _, p in session.calls} == {"LastUpdatePostDate:desc"}
    assert all(b["filters"]["recipient_type_names"] == ["category_business"] for b in bodies) and len(bodies) == 2


def test_a_block_mined_between_two_polls_is_read(monkeypatch):
    mined = int((datetime.now(timezone.utc) - timedelta(minutes=9)).timestamp())
    chain = {h: {"hash": h, "prev_block": p, "time": mined} for h, p in (("b1", "b0"), ("b2", "b1"), ("b3", "b2"))}
    heads, read = iter(["b1", "b3", "b3"]), []

    class Stop(BaseException):
        pass

    def answer(url, _params):
        if url.endswith("latestblock"):
            head = next(heads, None)
            if head is None:
                raise Stop
            return Resp(js={"hash": head})
        read.append(url.rsplit("/", 1)[1])
        return Resp(text=json.dumps(chain[read[-1]]))
    flow = {"coins": 1.0, "sender": "a", "receiver": "b", "flow": crypto.wallet_flows.WATCHED, "party": ""}
    monkeypatch.setattr(crypto.aiohttp, "ClientSession", lambda: Session(answer))
    monkeypatch.setattr(crypto.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(crypto, "_flows_in_block", lambda *_a: [(flow, 1.0, "tx")])
    monkeypatch.setitem(crypto._last_price, "BTC", 100.0)
    redis, producer = Redis(), Producer()
    redis.smembers = AsyncMock(return_value=[])
    with pytest.raises(Stop):
        asyncio.run(crypto.watch_bitcoin_blocks(producer, redis))
    assert read == ["b1", "b3", "b2"]
    assert int(producer.payloads[2]["occurred_at"].timestamp()) == mined
    assert producer.payloads[1]["occurred_at"].timestamp() > mined + 60
