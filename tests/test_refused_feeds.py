"""30 December 2026: feeds that had been refused for days, and what the collectors now do about them."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from shared.utils import ofac_actions, switches
from shared.utils import public_cyber_health_infra as pchi
from tests.collection_fakes import Producer, Redis, Resp, Session, load

news = load("services/collector-news/main.py", "collector_news_refused_test")
geo = load("services/collector-geo/main.py", "collector_geo_refused_test")
macro = load("services/collector-macro/public_macro_wave4.py", "collector_macro_refused_test")
filings = load("services/collector-filings/public_corp_expansion.py", "collector_filings_refused_test")


def test_a_feed_that_keeps_refusing_is_asked_once_an_hour_until_it_answers(monkeypatch):
    now, status = [1000.0], [403]
    monkeypatch.setattr(news.time, "monotonic", lambda: now[0])
    session = Session(lambda *_: Resp(status[0], text="<rss/>"))

    def poll(times):
        before = len(session.calls)
        for _ in range(times):
            asyncio.run(news.poll_feed(session, Producer(), news.URLDeduplicator(Redis()), "refuses", "http://refuses", "x", 0.8))
            now[0] += 120
        return len(session.calls) - before
    assert poll(news.REFUSALS_BEFORE_REST) == news.REFUSALS_BEFORE_REST
    assert poll(29) == 0, "resting"
    now[0] += 120
    assert poll(5) == 1, "one question, then another hour"
    now[0], status[0] = now[0] + 3600, 200
    assert poll(5) == 5, "it answered, so it is polled as before"


def test_a_feed_that_refuses_now_and_then_never_rests(monkeypatch):
    answers = iter([429, 200] * 30)
    session = Session(lambda *_: Resp(next(answers), text="<rss/>"))
    for _ in range(60):
        asyncio.run(news.poll_feed(session, Producer(), news.URLDeduplicator(Redis()), "busy", "http://busy", "x", 0.8))
    assert len(session.calls) == 60


def test_portwatch_waits_an_hour_after_a_refusal(monkeypatch):
    asked = []

    async def refuse(_session, redis_client=None):
        asked.append(1)
        raise RuntimeError("HTTP 429")
    monkeypatch.setattr(geo, "poll_portwatch_chokepoints", refuse)

    async def go():
        last = None
        for now in range(0, 7200, 900):
            last = await geo.poll_portwatch_if_due(None, None, last, float(now))
    asyncio.run(go())
    assert len(asked) == 2, "at 0 and 3,600 seconds, not at every sweep"


def test_the_repo_amount_comes_from_the_results_search():
    assert "/rp/results/search.json?operationTypes=Repo" in macro.NYFED_SRF_URL and "/reverserepo/propositions/" in macro.NYFED_RRP_URL


class _Db:
    async def execute_many(self, *_a):
        raise AssertionError("nothing to store")


@pytest.mark.parametrize("body, refused", [('{"Count":0,"Message":"Results returned successfully","results":[]}', 0), ("Bad Request", 1)])
def test_a_model_year_without_recalls_is_not_a_refusal(monkeypatch, body, refused):
    drops = []
    monkeypatch.setattr(filings, "_record_drop", lambda site, *_a, **_k: drops.append(site))
    monkeypatch.setattr(filings, "TRACKED_NHTSA_MAKES", (("RIVIAN", "R1S"),))

    def answer(url, *_a):
        return Resp(400, text=body) if "nhtsa" in str(url) else Resp(200, js={"results": []}, text="{}")
    asyncio.run(filings.poll_safety_recalls(_Db(), Session(answer)))
    assert drops.count("collector_filings.nhtsa_http") == 2 * refused


# -- new addresses, each behind its switch ----------------------------------------------------------------------------------------------
_OFAC_PAGE = ('<html><title>x | Office of Foreign Assets Control</title><h1 class="uswds-page-title page-title"><span class=treas-page-title>'
              'Counter Terrorism, Cuba, &amp; Iran-related Designations</span></h1><time>12/18/2026</time></html>')
FRIDAY = datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)


def test_ofac_reads_washingtons_day_and_the_day_before_but_no_weekend():
    assert [d.isoformat() for d in ofac_actions.days_to_read(FRIDAY + timedelta(hours=5))] == ["2026-12-18", "2026-12-17"]
    assert [d.isoformat() for d in ofac_actions.days_to_read(FRIDAY + timedelta(days=1))] == ["2026-12-18"]
    assert ofac_actions.parse_day(_OFAC_PAGE, FRIDAY.date()) == "Counter Terrorism, Cuba, & Iran-related Designations"
    assert ofac_actions.parse_day(_OFAC_PAGE, FRIDAY.date() + timedelta(days=1)) is None
    assert ofac_actions.parse_day("<h1>Page not found</h1>", FRIDAY.date()) is None


def test_an_ofac_notice_is_published_once_and_a_day_without_one_is_no_error(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return FRIDAY
    monkeypatch.setattr(news, "datetime", Clock)
    drops, producer, dedup = [], Producer(), news.URLDeduplicator(Redis())
    monkeypatch.setattr(news, "dropped", lambda site, *_a, **_k: drops.append(site))
    session = Session(lambda url, *_: Resp(200, text=_OFAC_PAGE) if url.endswith("/20261218") else Resp(404))

    async def go():
        for wait in (0, 60, news.OFAC_INTERVAL_SEC):
            monkeypatch.setattr(news, "_ofac_last", news._ofac_last - wait)
            await news.poll_ofac(session, producer, dedup)
    asyncio.run(go())
    [sent] = producer.payloads
    assert sent["source"] == "ofac_news" and sent["raw_payload"]["url"].endswith("/20261218") and "Iran-related" in sent["raw_payload"]["title"]
    assert sent["raw_payload"]["time_basis"] == "source_day" and not drops
    assert [u[-8:] for u, _ in session.calls] == ["20261218", "20261217", "20261217"], "asked at most every 15 minutes, a read day never again"


def test_the_new_sources_wait_for_their_switches(monkeypatch):
    for name in (switches.OFAC_RECENT_ACTIONS, switches.MARKETWATCH_BULLETINS, switches.DATADOG_STATUS):
        monkeypatch.delenv(name, raising=False)
        assert not switches.set_on(name)
    off = {name for name, *_ in load("services/collector-news/main.py", "collector_news_off").FEEDS}
    monkeypatch.setenv(switches.MARKETWATCH_BULLETINS, "1")
    on = {name for name, *_ in load("services/collector-news/main.py", "collector_news_on").FEEDS}
    assert on - off == {"marketwatch_bulletins"} and not off & {"ofac_news", "marketwatch_pulse"}


def _datadog(status="operational", resolved=True):
    return {"components": [{"name": "Group", "components": [{"name": "Monitors", "status": status}]}, {"name": "APM", "status": "operational"}],
            "incidents": [{"title": "Delayed monitors", "currentStatus": "resolved" if resolved else "investigating", "resolved": resolved}]}


@pytest.mark.parametrize("payload, indicator, active", [
    (_datadog(), "none", 0), (_datadog("partial_outage", False), "major", 1), (_datadog("operational", False), "none", 1)])
def test_datadogs_own_status_file_reads_as_the_others_do(payload, indicator, active):
    snap = pchi.parse_statuspage_summary(pchi.datadog_as_statuspage(payload), provider="Datadog", ticker="DDOG", observed_on=FRIDAY.date())
    assert (snap["indicator"], snap["active_incidents"], snap["ticker"]) == (indicator, active, "DDOG")
    assert snap["headline"] == ("Delayed monitors" if active else "All Systems Operational")


def test_an_unknown_datadog_file_is_an_error_not_a_quiet_day():
    for bad in ({}, [], {"components": [], "incidents": []}):
        with pytest.raises(ValueError):
            pchi.datadog_as_statuspage(bad)
