"""One story counts once, an alert carries its evidence as fields, and each alert says whether it was unusual for its stock (24 Dec 2026)."""
import asyncio
import json
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

from services.correlation import main as corr
from services.correlation import rarity_job as rj
from services.correlation.event_store import EventStore
from shared.models import NormalizedEvent
from shared.models.events import Entity
from shared.utils import alert_facts, correlation_switches as sw, one_story, quiet_failures, rule_rarity as rr
from tests.integration.market_scenarios import InMemoryRedis

AT = datetime(2027, 3, 10, 15, 20, tzinfo=timezone.utc)
RULE = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_news_financial_impact")


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in sw.ALL:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(rj, "PAUSE_SEC", 0)
    quiet_failures.reset()
    saved = dict(corr._dynamic_rules_cache)
    yield
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update(saved)


def _news(i, text, source, score=0.5, story=None, at=AT):
    return {"event_id": i, "type": "headline", "headline": text, "source": source, "anomaly_score": score, "story_id": story,
            "occurred_at_epoch": at.timestamp()}


# ── One story ───────────────────────────────────────────────────────────────

def test_copies_are_merged_by_id_first_and_by_title_only_where_an_id_is_missing() -> None:
    a = _news("a", "Fed raises rates by 25 basis points", "reuters", story="s1")
    reworded = _news("b", "Central bank lifts borrowing costs a quarter point", "bbc", 0.9, story="s1")
    opposite = _news("c", "Fed raises rates by 25 basis points", "blog", story="s2")          # enrichment says it is another story
    found = one_story.stories([a, reworded, opposite])
    assert [(s.best["event_id"], len(s.reports)) for s in found] == [("b", 2), ("c", 1)]

    plain = _news("d", "Acme cuts its full year profit guidance", "reuters")
    copy = _news("e", "Acme cuts its full-year profit guidance", "yahoo")
    assert len(one_story.stories([plain, copy])) == 1
    assert len(one_story.stories([_news("f", "Acme shares fall 3% on guidance", "x"), _news("g", "Acme shares fall 8% on guidance", "y")])) == 2


def test_two_block_trades_with_the_same_line_are_two_observations_and_one_event_listed_twice_is_one() -> None:
    block = {"event_id": "a", "type": "equity_block", "headline": "ACME block of 100,000 shares", "source": "alpaca"}
    assert len(one_story.stories([block, {**block, "event_id": "b"}])) == 2
    assert len(one_story.stories([block, dict(block)])) == 1


def test_a_copy_of_the_trigger_is_not_evidence_and_is_quoted_only_when_there_is_nothing_else() -> None:
    trigger = _news("t", "Acme cuts guidance", "reuters", story="s1")
    copy, other = _news("c", "Acme cuts guidance", "yahoo", story="s1"), _news("o", "Acme finance chief resigns", "ft", story="s2")
    assert [s.best["event_id"] for s in one_story.apart_from(trigger, [copy, other])] == ["o"]
    assert [e["event_id"] for e in one_story.quotable(trigger, [copy, other])] == ["o"]
    assert one_story.apart_from(trigger, [copy]) == [] and one_story.quotable(trigger, [copy]) == [copy]


# ── Evidence fields ─────────────────────────────────────────────────────────

def _event(kind, entity, score, tags=(), at=None, source="test", headline="h"):
    return NormalizedEvent(event_id=str(uuid.uuid4()), type=kind, source=source, headline=headline, occurred_at=at or datetime.now(timezone.utc),
                           anomaly_score=score, tags=list(tags), named_entities=[entity], primary_entity=Entity(id=entity, name=entity, type="company"))


def _facts(trigger, events):
    return alert_facts.build(trigger, events, one_story.apart_from(trigger, events), 0.5)


def test_order_and_gaps_count_from_a_storys_first_report_and_a_bare_date_has_no_minutes() -> None:
    trigger = _event("market_anomaly", "ACME", 0.8, at=AT)
    late = _news("l", "Acme cuts guidance", "yahoo", 0.9, "s1", AT + timedelta(minutes=10))
    first = _news("f", "Acme cuts guidance", "reuters", 0.4, "s1", AT - timedelta(minutes=40))
    got = alert_facts.build(trigger, [late], one_story.apart_from(trigger, [late, first]), 0.5)
    assert got["items"] == [{"event_id": "l", "type": "headline", "source": "yahoo", "story_id": "s1", "copies": 2, "minutes_from_trigger": -40.0}]
    assert (got["order"], got["gap_minutes"], got["distinct_events"], got["independent_sources"]) == ("evidence_first", 40.0, 1, 1)

    after = _news("a", "Acme finance chief resigns", "ft", at=AT + timedelta(minutes=5))
    assert _facts(trigger, [after])["order"] == "trigger_first" and _facts(trigger, [first, after])["order"] == "mixed"
    for midnight in (datetime(2027, 3, 10, tzinfo=timezone.utc), datetime(2027, 3, 10, 5, tzinfo=timezone.utc)):       # UTC, New York
        dated = _facts(trigger, [_news("d", "Form 4 filed", "sec", at=midnight)])
        assert dated["items"][0]["minutes_from_trigger"] is None and dated["order"] is None and dated["gap_minutes"] is None


def test_a_story_on_three_feeds_changes_the_text_and_the_record_but_not_the_alert() -> None:
    rule = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_news_financial_impact")
    rule = {**rule, "rule_id": "r", "trigger_event_type": "market_anomaly", "conditions": {},
            "correlations": [{"event_types": ["headline"], "hours": 24, "same_entity": True}]}
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache["r"] = rule

    async def go(events):
        store = EventStore(InMemoryRedis(), None)
        for e in events:
            await store.add_event(e)
        (cluster,) = await corr.evaluate_dynamic_rules(_event("market_anomaly", "ACME", 0.8, headline="Acme fell"), store)
        return cluster

    now = datetime.now(timezone.utc) - timedelta(minutes=20)
    copies = [_event("headline", "ACME", 0.8 - i / 10, at=now, source=s, headline=t) for i, (s, t) in enumerate(
        [("reuters", "Acme cuts its full year profit guidance"), ("yahoo", "Acme cuts its full-year profit guidance"),
         ("aol", "Acme cuts its full year profit guidance today")])]
    got, single = asyncio.run(go(copies)), asyncio.run(go(copies[:1]))
    facts = got.metrics_summary["evidence"]
    assert got.supporting_headlines == ["Acme cuts its full year profit guidance"] and facts["items"][0]["copies"] == 3
    assert (facts["distinct_events"], facts["independent_sources"], facts["rule_vs_earlier"]) == (1, 1, None)
    assert "rule_rarity" not in facts                                   # absent means not checked
    assert len(got.supporting_event_ids) == 3 and got.metrics_summary["supporting_event_count"] == 3
    raw = got.metrics_summary["raw_confidence"]
    assert got.metrics_summary["distinct_sources"] == 3 and raw > facts["confidence_one_story"]      # the live score is as it was
    assert facts["confidence_one_story"] == pytest.approx(single.metrics_summary["raw_confidence"])
    json.dumps(got.metrics_summary)


def test_the_window_keeps_the_story_id() -> None:
    redis = InMemoryRedis()
    event = _event("headline", "ACME", 0.8)
    object.__setattr__(event, "story_id", "s9")           # the field comes with the enrichment change; either may be merged first
    asyncio.run(EventStore(redis, None).add_event(event))
    assert redis.members()[0]["story_id"] == "s9"


# ── Rarity ──────────────────────────────────────────────────────────────────

class _Db:
    """Answers the job's reads from rows in memory. `down` are the weeks in which no feed stored anything."""

    def __init__(self, evidence, down=(), broken=False) -> None:
        self.evidence, self.down, self.broken = evidence, set(down), broken
        self.stored, self.attached = [], []
        self.trigger = {"event_id": str(uuid.uuid4()), "type": "headline", "occurred_at": AT.isoformat(), "collected_at": AT.isoformat(),
                        "source": "reuters", "primary_entity_id": "AAA", "primary_entity_name": "AAA", "primary_entity_type": "company",
                        "headline": "h", "tags": ["news", "exposes:AAA"], "named_entities": ["AAA"], "anomaly_score": 0.8}

    async def query(self, sql, *params):
        if "FROM correlations c" in sql:
            done = {r[0] for r in self.stored} | set(params[1])
            return [r for r in [{"correlation_id": "c1", "rule_id": RULE["rule_id"], "rule_name": "n", "primary_entity_id": "AAA",
                                 "detected_at": AT.isoformat(), "trigger_event_id": self.trigger["event_id"]}] if r["correlation_id"] not in done]
        if "generate_series" in sql:
            return [{"hours": 0 if round((AT - params[2]).days / 7) in self.down else 40}]
        if "LIMIT 1" in sql:
            return [self.trigger]
        if self.broken:
            raise ConnectionError("down")
        return [{"event_id": str(uuid.uuid4()), "type": k, "source": k, "anomaly_score": 0.8, "tags": ["aaa"], "named_entities": ["AAA"],
                 "entity_id": "AAA", "entity_name": "AAA", "headline": "h", "occurred_at_epoch": at.timestamp(), "move_pct": None}
                for at in self.evidence for k in ("equity_block", "market_anomaly") if params[0] <= at < params[1]]

    async def execute(self, sql, *params):
        (self.stored if "INSERT" in sql else self.attached).append(params)


def _weeks(*back):
    return [AT - timedelta(days=7 * w, minutes=30) for w in back]


def _job(db):
    return rj.RarityJob(db, corr.evaluate_dynamic_rules, lambda: [RULE])


def test_each_earlier_week_is_asked_once_and_a_week_the_host_was_off_is_not_counted() -> None:
    db = _Db(_weeks(0, 1, 2), down=[4])

    async def go():
        job = _job(db)
        assert await job.run_once() == {"alerts": 1, "stored": 1, "judged": 1}
        assert (await job.run_once())["alerts"] == 0

    asyncio.run(go())
    (key, rule_id, _n, ticker, at, replayed, matched, checked, settings, *shadow, _version), = db.stored
    assert (key, rule_id, ticker, at, replayed, settings) == ("c1", RULE["rule_id"], "AAA", AT, True, "none")
    assert (matched, checked) == (2, 3) and db.attached == [("c1", 2, 3)]
    assert shadow == [None, None, None]                         # three weeks of four: no ranking score


def test_nothing_is_said_when_the_replay_misses_or_the_earlier_weeks_were_stored_differently(monkeypatch) -> None:
    missed = _Db(_weeks(1, 2, 3, 4))
    asyncio.run(_job(missed).run_once())
    assert missed.stored[0][5:8] == (False, 0, 0) and missed.attached == []
    monkeypatch.setattr(rr, "SERIES_START", AT - timedelta(days=11))         # one earlier week with its whole window after the change
    recent = _Db(_weeks(0, 1, 2))
    asyncio.run(_job(recent).run_once())
    assert recent.attached == [("c1", 1, 1)]


def test_a_database_that_does_not_answer_is_never_stored_as_rare() -> None:
    db = _Db(_weeks(0), broken=True)

    async def go():
        job = _job(db)
        return [(await job.run_once())["alerts"] for _ in range(rj.MAX_TRIES + 2)]

    assert asyncio.run(go()) == [1] * rj.MAX_TRIES + [0, 0]
    assert db.stored == [] and quiet_failures.snapshot()["correlation.rarity.parked"]["count"] == 1


def test_the_daily_rule_counts_are_given_only_from_enough_triggers() -> None:
    class Db:
        async def query(self, _sql, *_params):
            def row(rule_id, n):
                return {"rule_id": rule_id, "rule_name": rule_id, "triggers": n, "matched": n // 2, "matched_placebo": n // 5, "matched_both": 0, "unread": 0}
            return [row("busy", 60), row("busy", 40), row("thin", 10)]

    job = _job(Db())
    asyncio.run(job.read_checks())
    assert job.vs_earlier("busy") == {"matched_pct": 50.0, "earlier_pct": 20.0, "triggers": 100, "days": 2} and job.vs_earlier("thin") is None


def test_the_registered_comparison_is_within_a_rule_and_a_date_and_reads_nothing_early() -> None:
    assert [rr.group(*g) for g in ((0, 4), (1, 4), (3, 4), (4, 4), (0, 3))] == ["rare", None, "routine", "routine", None]
    days = [date(2027, 2, 1) + timedelta(days=i) for i in range(25)]
    rows = [r for i, d in enumerate(days) for r in (("a", d, "rare", 1.5 + i % 3 / 10), ("a", d, "routine", 1.0), ("loud", d, "rare", 9.0))]
    early = rr.compare(rows[: 3 * 19])
    assert early["dates"] == 19 and early["passed"] is None and early["difference"] is None and early["t"] is None
    late = rr.compare(rows)
    assert late["passed"] is True and 0.5 < late["difference"] < 0.7         # the loud rule, with no routine alert to set against, is left out
