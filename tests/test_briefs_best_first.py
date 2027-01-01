"""News briefs under BRIEFS_BEST_FIRST: the most important stories held, spread over the hour, on models others need least (1 Jan 2027)."""
import asyncio
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.agents import base
from services.agents import knowledge_graph_engine as kg
from shared.utils import hosted_llm, llm_policy
from shared.utils.candidate_buffer import CandidateBuffer


def _engine() -> Any:
    e = kg.KnowledgeGraphEngine.__new__(kg.KnowledgeGraphEngine)
    e.name = "knowledge_graph_engine"
    e.redis = MagicMock(raw=None)
    e._candidates = CandidateBuffer("kg")
    e.is_recently_processed = AsyncMock(return_value=False)
    e.mark_processed = AsyncMock()
    e.capacity_or_defer = AsyncMock(return_value=True)
    e._extraction_batcher = MagicMock(submit=AsyncMock(return_value=None))
    e.fetch_global_context = AsyncMock(return_value="")
    e.get_cross_agent_context = AsyncMock(return_value="")
    return e


def _story(headline: str, score: float, subject: str = "") -> Dict[str, Any]:
    return {"type": "news", "headline": headline, "anomaly_score": score, "primary_entity_id": subject}


@pytest.fixture
def on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    monkeypatch.delenv("BRIEFS_PER_HOUR", raising=False)


def test_off_a_story_goes_to_the_model_as_it_arrives(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BRIEFS_BEST_FIRST", raising=False)
    e = _engine()
    asyncio.run(e.handle(_story("Tanker seized", 0.5)))
    assert e._extraction_batcher.submit.await_count == 1 and len(e._candidates) == 0
    assert base.hosted_share("knowledge_graph_engine") == base.HOSTED_CALLS_PER_AGENT_HOUR


def test_on_stories_wait_and_the_most_important_go_first(on: None) -> None:
    e = _engine()

    async def run() -> List[Dict[str, Any]]:
        for s in (_story("Minor fair opens", 0.3), _story("Tanker seized", 0.9, "HORMUZ"), _story("Second tanker report", 0.85, "hormuz"),
                  _story("Chip plant on fire", 0.8, "TSM"), _story("Bank fails", 0.7, "XYZ")):
            await e.handle(s)
        assert e._extraction_batcher.submit.await_count == 0
        return await e._best_stories()

    picked = asyncio.run(run())
    assert [p["headline"] for p in picked] == ["Tanker seized", "Chip plant on fire", "Bank fails"]      # one story a subject
    asyncio.run(e.handle(picked[0]))                                                                    # its turn has come: to the model
    assert e._extraction_batcher.submit.await_count == 1


def test_importance_counts_and_not_the_name_of_the_feed(on: None) -> None:
    e = _engine()
    for source, headline, score in (("aaa_feed", "Village fete", 0.3), ("telegram", "Strike reported", 0.9), ("telegram", "Second strike", 0.88),
                                    ("zdf", "Central bank acts", 0.7), ("mid_feed", "Port shut", 0.6)):
        m = {**_story(headline, score), "source": source}
        e._candidates.offer(m, score)
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Strike reported", "Central bank acts", "Port shut"]     # one a feed
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Second strike", "Village fete"]


def test_one_busy_feed_alone_still_fills_a_round_and_old_stories_are_let_go(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    e = _engine()
    for n in range(4):
        e._candidates.offer({**_story(f"Report {n}", 0.5 + n / 10), "source": "telegram"}, 0.5 + n / 10)
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Report 3", "Report 2", "Report 1"]
    now = kg.time.time()
    monkeypatch.setattr("shared.utils.candidate_buffer.time.time", lambda: now + 901)
    assert asyncio.run(e._best_stories()) == [] and e._candidates.expired == 1


def test_a_story_briefed_this_hour_is_not_chosen_again(on: None) -> None:
    e = _engine()
    e.is_recently_processed = AsyncMock(side_effect=lambda key, window_seconds: key == kg._dedup_key("Tanker seized"))
    for s in (_story("Tanker seized", 0.9), _story("Bank fails", 0.4)):
        e._candidates.offer(s, s["anomaly_score"])
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Bank fails"]


def test_rounds_are_spread_over_the_hour(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    e = _engine()
    e._best_stories = AsyncMock(side_effect=[[{"a": 1}, {"b": 2}], RuntimeError("redis"), []])
    e._dispatch = AsyncMock()
    waits: List[float] = []

    async def sleep(s: float) -> None:
        waits.append(s)
        if len(waits) == 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(kg.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(e._candidate_drain_loop())
    assert e._dispatch.await_count == 2 and all(445 < w <= 450 for w in waits)                         # a failed round does not end the loop


def _items() -> List[tuple]:
    m = _story("Tanker seized", 0.9)
    return [("k", {"message": m, "headline": m["headline"], "summary": "", "anomaly_score": 0.9, "source": "t"})]


def test_calls_go_to_gemini_and_stop_at_half_its_allowance(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    e = _engine()
    e._may_call = AsyncMock(return_value=True)
    e._execute_with_telemetry = AsyncMock(return_value=None)
    room = {llm_policy.BRIEF_MODELS[1]}
    seen: List[tuple] = []

    async def has_capacity(raw: Any, model: str, tokens: int, reserve: float) -> bool:
        seen.append((model, reserve))
        return model in room

    monkeypatch.setattr(hosted_llm, "has_capacity", has_capacity)
    asyncio.run(e._extract_batch(_items()))
    assert e._execute_with_telemetry.await_args.kwargs["model"] == llm_policy.BRIEF_MODELS[1]
    assert {r for _, r in seen} == {0.5} and all(m.startswith("gemini/") for m, _ in seen)
    room.clear()
    assert asyncio.run(e._extract_batch(_items())) == {}
    assert e._execute_with_telemetry.await_count == 1 and e._may_call.await_count == 1                  # nothing counted, nothing sent


def test_a_refused_round_gives_way_to_the_next(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    e = _engine()
    e._may_call = AsyncMock(return_value=True)
    e._refund_call_caps = AsyncMock()
    e._execute_with_telemetry = AsyncMock(side_effect=base.InferenceShed("kg", "m"))
    monkeypatch.setattr(hosted_llm, "has_capacity", AsyncMock(return_value=True))
    assert asyncio.run(e._extract_batch(_items())) == {} and e._refund_call_caps.await_count == 1
    monkeypatch.delenv("BRIEFS_BEST_FIRST")
    with pytest.raises(base.InferenceShed):                                                             # off: the batcher retries, as before
        asyncio.run(e._extract_batch(_items()))


def test_the_hours_calls(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOSTED_SHARES", "knowledge_graph_engine=4")
    assert base.hosted_share("knowledge_graph_engine") == 8
    for given, used in (("12", 12), ("0", 1), ("500", 20), ("x", 8)):
        monkeypatch.setenv("BRIEFS_PER_HOUR", given)
        assert llm_policy.briefs_per_hour() == used


def _enriched(headline: str, score: float, source: str, entity: str) -> Dict[str, Any]:
    """As enrichment publishes it: the entity is nested, and is the feed when the story names nobody."""
    return {"type": "headline", "headline": headline, "anomaly_score": score, "source": source, "primary_entity": {"id": entity, "name": entity}}


def test_a_second_story_on_a_subject_waits_and_a_feed_is_no_subject(on: None) -> None:
    e = _engine()
    for m in (_enriched("Iran closes strait", 0.9, "bbc", "IRAN"), _enriched("Iran holds talks", 0.85, "ap", "IRAN"),
              _enriched("Blast at port", 0.8, "telegram", "telegram"), _enriched("Power cut in city", 0.7, "telegram", "telegram")):
        e._candidates.offer(m, m["anomaly_score"])
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Iran closes strait", "Blast at port", "Power cut in city"]
    assert [p["headline"] for p in asyncio.run(e._best_stories())] == ["Iran holds talks"]


def test_one_headline_from_two_feeds_takes_one_place(on: None) -> None:
    e = _engine()
    for source in ("bbc", "ap"):
        e._candidates.offer(_enriched("Tanker seized", 0.9, source, source), 0.9)
    assert len(asyncio.run(e._best_stories())) == 1 and len(e._candidates) == 0


def test_the_collectors_unscored_copy_does_not_wait(on: None, monkeypatch: pytest.MonkeyPatch) -> None:
    from shared.models.events import RawEvent
    copy = RawEvent(source="bbc", raw_payload={"title": "Tanker seized"}).model_dump(mode="json")
    e = _engine()
    asyncio.run(e.handle(dict(copy)))
    assert len(e._candidates) == 0 and e._extraction_batcher.submit.await_count == 0
    asyncio.run(e.handle(_enriched("Tanker seized", 0.4, "bbc", "bbc")))
    assert len(e._candidates) == 1
    monkeypatch.delenv("BRIEFS_BEST_FIRST")                                                             # off: as before
    asyncio.run(e.handle(dict(copy)))
    assert e._extraction_batcher.submit.await_count == 1
