"""One id for every report of a story, and an opposite report is a dispute, not a second source (24 December 2026)."""
import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from services.enrichment.enrichers import news
from shared.models import RawEvent
from shared.utils import company_table
from shared.utils.source_details import stored_details

NOW = datetime.now(timezone.utc)


class Scorer:
    async def score_news(self, *_a, **_k):
        return 0.6, []

    def get_hawkes_intensity(self, _domain):
        return 1.0

    def record_hawkes_event(self, _domain):
        pass


@pytest.fixture
def enricher(monkeypatch):
    monkeypatch.setattr(news, "nlp", None)
    return news.NewsEnricher(Scorer(), None, None)


def _read(enricher, *stories):
    async def run():
        return [await enricher.enrich(RawEvent(source=source, occurred_at=NOW - timedelta(minutes=len(stories) - i), raw_payload={"title": title, "reliability": 0.8}))
                for i, (title, source) in enumerate(stories)]
    return asyncio.run(run())


def test_copies_share_the_first_reports_id(enricher):
    first, second, unrelated = _read(enricher, ("Ohio sues Best Buy, alleges deceptive sales practices", "ap"),
                                     ("Ohio sues Best Buy for alleged unfair business practices", "wsj"), ("Oil prices rise on Libya outage", "bbc"))
    assert first.story_id == str(first.event_id) == second.story_id
    assert second.corroboration["independent_sources"] == 2
    assert unrelated.story_id == str(unrelated.event_id)
    assert stored_details(second)["story_id"] == first.story_id


def test_the_opposite_is_a_dispute_on_both_rows_and_never_a_second_source(enricher):
    first, second = _read(enricher, ("Fed raises interest rates by quarter point", "ap"), ("Fed cuts interest rates by quarter point", "blog"))
    assert first.story_id != second.story_id
    assert second.corroboration["independent_sources"] == 1 and second.corroboration["disputed_by"] == ["ap"]
    [(event_id, _, assessment)] = enricher.take_corroboration_updates()
    assert event_id == str(first.event_id) and assessment["disputed_by"] == ["blog"] and assessment["independent_sources"] == 1


def test_the_same_event_with_another_number_is_one_story_and_one_source(enricher):
    first, second = _read(enricher, ("Tesla to cut 10% of global staff, memo shows", "ap"), ("Tesla to cut 20% of global staff, memo shows", "blog"))
    assert first.story_id == second.story_id and second.corroboration["independent_sources"] == 1


def test_a_restart_keeps_the_story(enricher, monkeypatch):
    first, second = _read(enricher, ("Ohio sues Best Buy, alleges deceptive sales practices", "ap"),
                          ("Ohio sues Best Buy for alleged unfair business practices", "wsj"))
    rows = [{"event_id": e.event_id, "source": e.source, "reliability": 0.8, "headline": e.headline, "summary": e.summary, "occurred_at": e.occurred_at,
             "story_id": e.story_id} for e in (second,)]          # the first report scored too low to be stored
    after = news.NewsEnricher(Scorer(), None, None)
    assert after.restore_stories(rows) == 1
    [third] = _read(after, ("Ohio sues Best Buy, alleging unfair business practices", "ft"))
    assert third.story_id == first.story_id and third.corroboration["independent_sources"] == 2
    assert [u[0] for u in after.take_corroboration_updates()] == [str(second.event_id)]


def test_the_refill_reads_rows_as_the_database_client_returns_them():
    """24 December 2026: live, every refill failed. The client returns times as ISO text and the test above passed datetimes."""
    from services.enrichment import main
    from shared.db import TimescaleClient

    row = {"event_id": uuid.uuid4(), "source": "ap", "reliability": 0.8, "headline": "Ohio sues Best Buy, alleges deceptive sales practices",
           "summary": None, "occurred_at": NOW, "story_id": "first-report", "thread_id": "days-old-story"}

    class Db:
        async def query(self, _sql):
            return TimescaleClient()._sanitize_rows([row])

    after = news.NewsEnricher(Scorer(), None, None)
    asyncio.run(main.restore_stories(after, Db()))
    [second] = _read(after, ("Ohio sues Best Buy, alleging unfair business practices", "ft"))
    assert second.story_id == "first-report" and second.corroboration["independent_sources"] == 2
    memory = second.story.memory
    assert (memory.kind, memory.thread_id, memory.earlier_id) == ("repeat", "days-old-story", str(row["event_id"]))
    [(event_id, occurred_at, _)] = after.take_corroboration_updates()
    assert event_id == str(row["event_id"]) and occurred_at == NOW      # a datetime again: it is the key of the row to update


def test_the_name_table_is_recorded_only_where_it_differs_and_changes_nothing(enricher, monkeypatch):
    table = company_table.build({"HONEYWELL INTERNATIONAL INC": "HON", "TESLA INC": "TSLA"}, {"HON", "TSLA"})

    async def shadow(_redis):
        return table

    titles = (("Honeywell wins $2 billion contract", "ap"), ("Tesla recalls 1,000 vehicles", "bbc"))
    plain = _read(news.NewsEnricher(Scorer(), None, None), *titles)
    monkeypatch.setattr(news, "shadow_table", shadow)
    honeywell, tesla = _read(enricher, *titles)
    assert honeywell.story.company_check == {"today": [], "table": ["HON"]}
    assert tesla.story.company_check is None
    for before, after in zip(plain, (honeywell, tesla)):
        assert (before.tags, before.named_entities, before.primary_entity, before.anomaly_score, before.sentiment) == (
            after.tags, after.named_entities, after.primary_entity, after.anomaly_score, after.sentiment)


def test_neither_a_dispute_nor_a_second_source_moves_confidence_while_the_switch_is_off(enricher):
    from services.correlation import main as correlation
    events = _read(enricher, ("Fed raises interest rates by quarter point", "ap"), ("Fed cuts interest rates by quarter point", "blog"),
                   ("Federal Reserve raises interest rates by a quarter point", "wsj"))
    assert not correlation.CORROBORATION_RAISES
    assert {correlation._corroboration_weight(e) for e in events} == {correlation.SINGLE_SOURCE_WEIGHT}


def test_the_time_of_the_second_source_survives_a_restart(enricher):
    [_, second] = _read(enricher, ("Ohio sues Best Buy, alleges deceptive sales practices", "ap"), ("Ohio sues Best Buy, alleging unfair business practices", "ft"))
    known = second.corroboration["confirmed_at"]
    assert abs((datetime.fromisoformat(known) - datetime.now(timezone.utc)).total_seconds()) < 60
    [(_, _, first_row)] = enricher.take_corroboration_updates()
    assert first_row["confirmed_at"] == known          # the first report's row says when it was confirmed too

    after = news.NewsEnricher(Scorer(), None, None)
    earlier = (datetime.fromisoformat(known) - timedelta(hours=1)).isoformat()
    after.restore_stories([{"event_id": f"r{i}", "source": s, "reliability": .8, "headline": h, "summary": None, "occurred_at": NOW, "confirmed_at": earlier}
                           for i, (h, s) in enumerate([("Ohio sues Best Buy, alleges deceptive sales practices", "ap"),
                                                       ("Ohio sues Best Buy, alleging unfair business practices", "ft")])])
    [third] = _read(after, ("Ohio sues retailer Best Buy, alleges deceptive practices", "cnbc"))
    assert third.corroboration["confirmed_at"] == earlier


def test_an_alert_is_not_credited_with_a_source_that_came_later():
    from scripts import second_source_report as report

    alert = {"rule_name": "Headline And Move", "ticker": "BBY", "detected_at": NOW.isoformat()}
    [(_, late)] = report.units([{**alert, "confirmed_at": (NOW + timedelta(minutes=5)).isoformat()}]).values()
    [(_, known)] = report.units([{**alert, "confirmed_at": (NOW - timedelta(minutes=5)).isoformat()}]).values()
    [(_, none)] = report.units([{**alert, "confirmed_at": None}]).values()
    assert (late, known, none) == (report.SINGLE, report.SECOND, report.SINGLE)
    days = [NOW.date() - timedelta(days=i) for i in range(20)]
    out = report.compare([("f", d, name, move + i % 3 / 10) for i, d in enumerate(days) for name, move in ((report.SECOND, 1.5), (report.SINGLE, 1.0 - i % 2 / 10))])
    assert out["passed"] is True and out["difference"] > 0
    assert report.compare([("f", days[0], report.SECOND, 1.5), ("g", days[0], report.SINGLE, 1.0)])["dates"] == 0
