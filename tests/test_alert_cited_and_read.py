"""Alerts quote their most telling events, and a model reading of one is refused unless it stays inside the alert's own lines."""
import asyncio
import json
from datetime import datetime, timedelta, timezone

from services.alert_manager import reader
from services.alert_manager.formatters.telegram import format_correlation
from services.correlation.cascade import GeopoliticalCascadeEngine  # noqa: F401 - imports the module that quotes cascades
from shared.models import AlertTier, CorrelationCluster
from shared.utils import alert_cited, alert_evidence, alert_read

NOW = datetime(2026, 12, 5, 20, tzinfo=timezone.utc)


def _tick(i, move, subject="LPLA"):
    return {"event_id": f"t{i}", "type": "market_anomaly", "entity_id": subject, "anomaly_score": 0.9,
            "headline": f"{subject} rose {move:.2f}% in 1 minute on $0.{i}M of trading"}


def test_a_filing_and_the_largest_move_are_quoted_ahead_of_small_ticks():
    events = [_tick(1, 0.20), _tick(2, 0.25), _tick(3, 0.18), _tick(4, 2.10),
              {"event_id": "i", "type": "insider_trade", "entity_id": "LPLA", "anomaly_score": 0.4, "headline": "Insider sale: LPLA $20.2M"}]
    got = alert_cited.lines(events)
    assert got == ["Insider sale: LPLA $20.2M", "LPLA rose 2.10% in 1 minute on $0.4M of trading"]
    assert alert_cited.tally(events) == "4 price moves, 1 insider trade"
    assert [e["event_id"] for e in alert_cited.ranked(events)] == ["i", "t4"]


def test_when_there_are_only_small_ticks_the_largest_one_is_still_quoted_and_cascade_entries_work():
    assert alert_cited.lines([_tick(1, 0.20), _tick(2, 0.31)]) == ["LPLA rose 0.31% in 1 minute on $0.2M of trading"]
    entries = [{"event_type": "vessel_dark", "entity_id": "A", "score": 0.5, "headline": "A went dark"},
               {"event_type": "vessel_dark", "entity_id": "B", "score": 0.9, "headline": "B went dark"},
               {"event_type": "headline", "entity_id": "C", "score": 0.2, "headline": "Strait closed to tankers"}]
    assert alert_cited.lines(entries) == ["B went dark", "Strait closed to tankers", "A went dark"]
    assert alert_cited.tally(entries) == "2 vessels gone dark, 1 headline"


def test_a_headlines_own_rating_may_be_repeated_and_the_subject_is_named_to_the_model():
    items = alert_read.facts("IREN alert", "IREN receives Buy rating as its $4B target remains within reach: Citi")
    read, why = alert_read.checked({"what": "Citi reaffirmed a Buy rating on IREN.", "matters": "A rating note is routine on its own.",
                                    "check": "Look for a company filing about the target.", "facts": [2]}, items)
    assert read is not None, why
    assert "about IREN" in alert_read.prompt(items, "IREN")


def _cluster(tier=AlertTier.ELEVATED, **kw):
    base = dict(rule_id="R", rule_name="Company News & Trading (Nvda)", alert_tier=tier, primary_domain="tradfi", confidence_score=0.7,
                summary_headline="NVDA: filing and heavy trading", trigger_event_id="e", supporting_event_ids=[], entity_ids=["NVDA"],
                entity_names=["NVDA"], detected_at=NOW, tags=[],
                description="NVDA filed an 8-K. Related: NVDA fell 3.20% in 1 hour on $90.0M of trading; In the paper book: long NVDA")
    return CorrelationCluster(**{**base, **kw})


GOOD = {"what": "NVDA filed an 8-K and fell 3.20% in an hour.", "matters": "A filing and a large move arrived together.",
        "check": "Read the 8-K for what it reports.", "facts": [1, 2]}


def test_a_reading_must_stay_inside_the_facts_and_give_no_advice():
    items = alert_read.facts("NVDA: filing and heavy trading", _cluster().description)
    assert not any("paper book" in i.lower() for i in items), "what the account holds is never sent to a hosted model"
    assert alert_read.checked(GOOD, items)[0] is not None
    for bad, why in [({**GOOD, "what": "NVDA fell 9.99% in an hour."}, "figure"),
                     ({**GOOD, "matters": "TSMC may be involved in this."}, "symbol"),
                     ({**GOOD, "matters": "The shares are likely to fall further."}, "price"),
                     ({**GOOD, "check": "Buy on any dip tomorrow."}, "trading"),
                     ({**GOOD, "facts": [99]}, "cites"), ({"what": "x"}, "shape")]:
        read, reason = alert_read.checked(bad, items)
        assert read is None and why in reason, reason


class _Raw:
    def __init__(self):
        self.n = 0

    async def incr(self, _k):
        self.n += 1
        return self.n

    async def expire(self, *_a):
        pass

    async def get(self, _k):
        return json.dumps({"NVDA": ["stock", True, True, "NVIDIA Corporation Common Stock"]})


class _Db:
    def __init__(self):
        self.saved = []

    async def execute(self, sql, *args):
        self.saved.append(args)


def _hosted(monkeypatch, answer):
    calls = []

    async def capacity(*_a, **_k):
        return True

    async def complete(*args, **kwargs):
        calls.append(kwargs.get("site"))
        return json.dumps(answer), "groq/openai/gpt-oss-120b", {}

    monkeypatch.setattr(reader.hosted_llm, "has_capacity", capacity)
    monkeypatch.setattr(reader.hosted_llm, "complete", complete)
    return calls


def test_only_a_fresh_higher_tier_alert_is_read_within_the_days_cap_and_the_reading_is_stored_and_sent(monkeypatch):
    calls, db, raw = _hosted(monkeypatch, GOOD), _Db(), _Raw()
    assert asyncio.run(reader.add_reading(_cluster(AlertTier.ALERT), None, db, raw, NOW)) is None
    assert asyncio.run(reader.add_reading(_cluster(), None, db, raw, NOW + timedelta(hours=2))) is None
    assert calls == []
    cluster = _cluster()
    got = asyncio.run(reader.add_reading(cluster, None, db, raw, NOW))
    assert got["what"] == GOOD["what"] and calls == ["alert_reader"]
    assert asyncio.run(reader._subject("NVDA", raw)) == "NVDA (NVIDIA Corporation Common Stock)"
    assert isinstance(db.saved[0][1], dict), "the pool's codec encodes jsonb: pass an object"
    text = format_correlation(cluster)
    assert "Model reading" in text and "Why it could matter" in text
    assert "A filing and a large move" not in alert_evidence.block(cluster), "one model's reading is not the next one's measurement"
    monkeypatch.setenv(reader.CAP_ENV, "1")
    assert asyncio.run(reader.add_reading(_cluster(), None, db, raw, NOW)) is None and len(calls) == 1


def test_a_refused_reading_leaves_the_alert_as_it_was(monkeypatch):
    _hosted(monkeypatch, {**GOOD, "what": "NVDA fell 50% today."})
    cluster, db = _cluster(), _Db()
    assert asyncio.run(reader.add_reading(cluster, None, db, _Raw(), NOW)) is None
    assert alert_read.METRIC_KEY not in (cluster.metrics_summary or {}) and db.saved == []
    assert "Model reading" not in format_correlation(cluster)


def test_a_cascade_is_headlined_by_its_strongest_line_and_tallies_the_window():
    from shared.models import EventType
    from tests.test_correlation_cascade import _evt

    engine = GeopoliticalCascadeEngine()
    engine.ingest_event(_evt(1, EventType.VESSEL_DARK, "ALPHA", 0.6, region="kharg"))
    cluster = engine.ingest_event(_evt(2, EventType.HEADLINE, "BRAVO", 0.95, region="kharg"))
    assert cluster is not None
    assert cluster.summary_headline.endswith("BRAVO event 2") and "Cascade Alert" not in cluster.summary_headline
    assert "In the window: " in cluster.description and cluster.supporting_headlines[0] == "BRAVO event 2"


def test_a_slow_first_model_is_followed_by_the_backup_when_switched_on(monkeypatch):
    asked = []

    async def complete(session, raw, step, *args, **kwargs):
        asked.append(step)
        if step.startswith("groq/"):
            await asyncio.sleep(5)
        return json.dumps(GOOD), step, {}

    _hosted(monkeypatch, GOOD)
    monkeypatch.setattr(reader.hosted_llm, "complete", complete)
    monkeypatch.setattr(reader, "TIMEOUT_SEC", 0.02)
    monkeypatch.delenv("ALERT_READ_NEXT_ON_TIMEOUT", raising=False)
    assert asyncio.run(reader.add_reading(_cluster(), None, _Db(), _Raw(), NOW)) is None and len(asked) == 1
    monkeypatch.setenv("ALERT_READ_NEXT_ON_TIMEOUT", "1")
    got = asyncio.run(reader.add_reading(_cluster(), None, _Db(), _Raw(), NOW))
    assert got["model"] == reader.BACKUP_MODEL and asked[1:] == [reader.DEFAULT_MODEL, reader.BACKUP_MODEL]
