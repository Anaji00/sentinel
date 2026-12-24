"""24 Dec 2026: collected items keep the source's own time, old ones are set aside, and a failed read or send is tried again."""
import asyncio
from datetime import date, datetime, timedelta, timezone

import pytest

from shared.utils import public_event_bridge as peb
from shared.utils import source_coverage as sc
from shared.utils import source_time as st
from tests.collection_fakes import Producer, Redis, Resp, Session, load

social = load("services/collector-social/main.py", "collector_social_time_test")
regulatory = load("services/collector-macro/regulatory.py", "collector_regulatory_time_test")
news = load("services/collector-news/main.py", "collector_news_time_test")
tradfi = load("services/collector-tradfi/main.py", "collector_tradfi_form4_test")
wave4 = load("services/collector-civic/public_wave4.py", "collector_civic_wave4_bridge_test")
NOW = datetime.now(timezone.utc)
HOUR, DAY = timedelta(hours=1), timedelta(days=1)


def _at(payload):
    raw = payload["occurred_at"]
    ts = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


# -- the rule ---------------------------------------------------------------------------------------------------------------------------
def test_the_first_usable_time_wins_and_the_basis_is_named():
    assert st.resolve(NOW, None, "junk", NOW - HOUR) == st.Stamp(NOW - HOUR, st.SOURCE)
    assert st.resolve(NOW, NOW + DAY) == st.Stamp(NOW, st.OBSERVED)
    assert st.resolve(NOW) == st.Stamp(NOW, st.OBSERVED)
    assert st.resolve(NOW, NOW.date().isoformat()) == st.Stamp(NOW, st.SOURCE_DAY)
    old = st.resolve(NOW, (NOW - 5 * DAY).date().isoformat(), limit=2 * DAY)
    assert old.stale and old.at.date() == (NOW - 5 * DAY).date()


# -- Telegram ---------------------------------------------------------------------------------------------------------------------------
def _post(text, at):
    stamp = f'<span><time class="message_video_duration">0:12</time><time datetime="{at.isoformat()}" class="time">' if at else ""
    return f'<div class="tgme_widget_message_text js">{text}</div>{stamp}'


def test_a_telegram_post_keeps_its_own_time_and_an_old_one_is_not_news():
    page = _post("An old post about tankers in the strait", NOW - 5 * DAY) + _post("Ships &amp; tankers turning back now", NOW - 2 * HOUR)
    producer, dedup = Producer(), social.SocialDeduplicator(Redis())
    for _ in range(2):
        asyncio.run(social.poll_telegram_channel(Session(lambda *_: Resp(text=page)), producer, dedup, "c", "g", 0.7))
    [sent] = producer.payloads
    assert sent["raw_payload"]["title"] == "Ships & tankers turning back now" and _at(sent) == NOW - 2 * HOUR


def test_a_post_with_no_time_does_not_take_the_next_posts():
    assert social.telegram_posts(_post("one", None) + _post("two", NOW)) == [("one", None), ("two", NOW.isoformat())]


# -- Federal Register -------------------------------------------------------------------------------------------------------------------
def test_an_old_rule_is_not_published_as_todays():
    def doc(n, day):
        return {"document_number": n, "title": "Section 301 action", "publication_date": day, "agencies": [], "type": "NOTICE"}
    docs = [doc("new", (NOW - 3 * DAY).date().isoformat()), doc("old", "2025-04-01")]
    producer = Producer()
    session = Session(lambda *_: Resp(js={"results": docs}))
    asyncio.run(regulatory.poll_federal_register(session, producer, regulatory.RegulatoryDeduplicator(Redis())))
    [sent] = producer.payloads
    assert sent["raw_payload"]["document_number"] == "new" and _at(sent).date() == (NOW - 3 * DAY).date()
    assert any(k == "conditions[publication_date][gte]" for k, _ in session.calls[0][1])


# -- news -------------------------------------------------------------------------------------------------------------------------------
def _atom(updated):
    return ('<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>Story</title><link href="http://a/1"/>'
            f'<updated>{updated:%Y-%m-%dT%H:%M:%SZ}</updated></entry></feed>')


def _feed(text):
    """Answers 304 once it has been told the validator, like a real feed."""
    class Feed(Session):
        def get(self, url, headers=None, **_k):
            return Resp(304) if (headers or {}).get("If-None-Match") == "v1" else Resp(text=text, headers={"ETag": "v1"})
    return Feed(None)


def test_an_item_that_failed_to_send_is_offered_again():
    producer, dedup, session = Producer(), news.URLDeduplicator(Redis()), _feed(_atom(NOW - HOUR))

    async def go():
        producer.fail = True
        first = await news.poll_feed(session, producer, dedup, "f", "http://retry", "x", 0.8)
        producer.fail = False
        return first, await news.poll_feed(session, producer, dedup, "f", "http://retry", "x", 0.8)
    assert asyncio.run(go()) == (0, 1)


@pytest.mark.parametrize("age, sent", [(3 * DAY, 1), (200 * DAY, 0)])
def test_an_updated_date_is_used_and_an_old_item_is_not_published(age, sent):
    producer, redis = Producer(), Redis()
    asyncio.run(news.poll_feed(_feed(_atom(NOW - age)), producer, news.URLDeduplicator(redis), "f", f"http://{age.days}", "x", 0.8))
    assert len(producer.sent) == sent and all(abs(_at(p) - (NOW - age)) < HOUR for p in producer.payloads)
    assert redis.kv[sc.NEWEST_KEY]["f"] == pytest.approx((NOW - age).timestamp(), abs=2)


# -- coverage ---------------------------------------------------------------------------------------------------------------------------
def test_coverage_lists_a_frozen_source_first_then_a_partly_read_one():
    redis = Redis()

    async def go():
        await sc.record_newest(redis, "fresh", NOW)
        await sc.record_newest(redis, "frozen", NOW - 90 * DAY)
        await sc.record_newest(redis, "fresh", None)
        await sc.record_share(redis, "chain", 1000, 6200)
        await sc.record_share(redis, "whole", 40, 40)
        return await sc.source_coverage(redis)
    rows = asyncio.run(go())
    assert [r["source"] for r in rows] == ["frozen", "chain", "fresh", "whole"]
    assert rows[0]["frozen"] and rows[1]["partly_read"] and not rows[3]["partly_read"]


# -- Form 4 -----------------------------------------------------------------------------------------------------------------------------
def test_an_unread_form4_is_retried_then_set_aside_and_never_published_empty(monkeypatch):
    async def unread(*_a):
        return None
    monkeypatch.setattr(tradfi, "_fetch_form4_document", unread)
    producer, redis = Producer(), Redis()
    entry = {"title": "4 - EXAMPLE (0001) (Issuer)", "link": "https://www.sec.gov/Archives/edgar/data/1/000000000126000001/0000000001-26-000001-index.htm"}

    async def go():
        return [await tradfi._publish_form4_entry(None, producer, redis, entry) for _ in range(16)]
    assert asyncio.run(go()) == ["failed"] * 14 + ["rejected", "already_stored"]
    assert producer.sent == []


# -- the public bridge --------------------------------------------------------------------------------------------------------------------
def test_one_bank_record_is_sent_once_over_its_whole_window():
    clock = {"day": date(2026, 9, 1)}

    class Db:
        async def query(self, sql, *_a):
            if "fdic_bank_stress" not in sql or (clock["day"] - date(2026, 9, 1)).days > 120:
                return []
            return [{"cert": 1, "report_date": date(2026, 9, 1), "ticker": "WAL", "bank_name": "W", "stress_flag": "elevated"}]

    class Expiring(Redis):
        async def set(self, key, value, ex=None, nx=False, **_k):
            if nx and self.kv.get(key, date.min) > clock["day"]:
                return None
            self.kv[key] = clock["day"] + timedelta(seconds=ex)
            return True

    producer, redis = Producer(), Expiring()

    async def go():
        for i in range(130):
            clock["day"] = date(2026, 9, 1) + timedelta(days=i)
            await wave4.public_bridge_pass(Db(), None, producer=producer, raw_redis=redis)
    asyncio.run(go())
    assert len([p for p in producer.payloads if "raw_payload" in p]) == 1


def test_a_minor_incident_is_not_scored_as_a_major_one():
    def score(indicator, incidents=1):
        row = {"outage_id": "o", "provider": "P", "ticker": None, "indicator": indicator, "active_incidents": incidents, "observed_date": NOW.date()}
        event = peb.build_cloud_outage_emissions([row])[0][2]["raw_payload"]["normalized_event"]
        return event["anomaly_score"], event["event_id"]
    assert [score(i)[0] for i in ("critical", "major", "minor", "none")] == [0.85, 0.72, 0.55, 0.35]
    assert score("minor", 1)[1] == score("minor", 3)[1], "a change in the count is not a new event"
