"""HEADLINE_THEN_MOVE: the move raises the alert, the story is older than the whole move, and a story raises one alert (1 Jan 2027)."""
import asyncio
from datetime import datetime, timezone
from pathlib import Path

import pytest

from services.correlation import main as corr
from services.correlation.event_store import EventStore
from shared.utils import move_recap, news_then_move as nm, switches
from tests.integration.market_scenarios import InMemoryRedis
from tests.test_alert_titles import HOUR, STORY, _bar, _block
from tests.test_correlation_switches import _clean, _event  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
MINUTE = 60


class _Raw(InMemoryRedis().raw.__class__):
    def __init__(self, inner):
        self.__dict__.update(inner.__dict__)
        self.keys_set = {}

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.keys_set:
            return None
        self.keys_set[key] = value
        return True

    async def delete(self, key):
        return self.keys_set.pop(key, None) is not None


class _Db:
    def __init__(self, before=None, after=None):
        self.row = {"before": before, "after": after}

    async def query(self, sql, *_a):
        return [self.row] if "SPY" in sql else []


def _store(db=None):
    redis = InMemoryRedis()
    redis.raw = _Raw(redis.raw)
    return EventStore(redis, db or _Db())


def _news(*tickers, age, story=STORY, **extra):
    tags = [t for x in tickers for t in (f"exposes:{x}", f"subject:stock:{x}", x)] + list(extra.pop("tags", []))
    return _event("headline", "CNN", 0.6, tags, age=age, headline=story, named_entities=list(extra.pop("named", tickers)), **extra)


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv(switches.HEADLINE_THEN_MOVE, "1")
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update({r["rule_id"]: r for r in [*corr.SHIPPED_RULES, corr.NEWS_THEN_MOVE_RULE]})


def _run(stored, trigger, store=None):
    async def go():
        s = store or _store()
        for e in stored:
            await s.add_event(e)
        return [c for c in await corr.evaluate_dynamic_rules(trigger, s) if c.rule_id in nm.REPLACES | {nm.RULE_ID}]

    return asyncio.run(go())


def test_the_move_after_the_story_raises_it_under_the_stock_that_moved() -> None:
    [alert] = _run([_news("UAL", "DAL", age=40 * MINUTE)], _bar("UAL", -2.1, 0), _store(_Db(600.0, 600.1)))
    assert alert.summary_headline == f"UAL fell 2.1% in 15 minutes, 40 minutes after this story, S&P 500 flat: {STORY}"
    assert alert.primary_entity_id == "UAL" and alert.rule_id == nm.RULE_ID and alert.description.startswith("UAL fell")
    [alert] = _run([_news("UAL", age=40 * MINUTE)], _bar("UAL", -2.1, 0), _store(_Db(600.0, 594.0)))
    assert "S&P 500 -1.0%" in alert.summary_headline
    [alert] = _run([_news("UAL", age=40 * MINUTE)], _bar("UAL", -2.1, 0))
    assert "S&P" not in alert.summary_headline, "an index that was not read is not called flat"


@pytest.mark.parametrize("why, age, trigger", [
    ("the move began before the story", 10 * MINUTE, _bar("UAL", -2.1, 0)), ("the move is small", 40 * MINUTE, _bar("UAL", -1.4, 0)),
    ("another stock moved", 40 * MINUTE, _bar("KO", -2.1, 0)), ("a block states no move", 40 * MINUTE, _block("UAL", 0))])
def test_what_is_not_a_reaction_raises_nothing(why, age, trigger) -> None:
    assert _run([_news("UAL", age=age)], trigger) == [], why


def test_a_recap_is_not_a_cause_and_the_old_rules_are_silent() -> None:
    assert _run([_news("UAL", age=40 * MINUTE, tags=[move_recap.TAG])], _bar("UAL", -2.1, 0)) == []
    assert _run([_bar("UAL", -2.1, HOUR), _bar("DAL", -2.1, HOUR)], _news("UAL", "DAL", age=0)) == []
    assert {"rule_news_financial_impact", "syn_c55d469697"} <= corr._silent_rules() and nm.RULE_ID not in corr._silent_rules()


def test_a_story_raises_one_alert_and_a_lost_alert_gives_it_back() -> None:
    store, story = _store(), _news("UAL", "DAL", age=40 * MINUTE, story_id="s1")
    [first] = _run([story], _bar("UAL", -2.1, 0), store)
    assert _run([], _bar("DAL", -3.0, 0), store) == []
    asyncio.run(corr._release_story(store._redis, first.metrics_summary[corr.STORY_CLAIM]))
    assert len(_run([], _bar("DAL", -3.0, 0), store)) == 1


def test_a_replay_claims_no_story() -> None:
    store, matched = _store(), []

    async def go():
        await store.add_event(_news("UAL", age=40 * MINUTE))
        return await corr.evaluate_dynamic_rules(_bar("UAL", -2.1, 0), store, matched=matched)

    assert asyncio.run(go()) == [] and nm.RULE_ID in matched and store._redis.raw.keys_set == {}


def _at(*parts):
    return datetime(*parts, tzinfo=timezone.utc).timestamp()


def test_a_story_told_while_the_market_is_shut_is_not_carried_to_the_next_open() -> None:
    """Of the 13 overnight pairs in the sample of 1 January 2027 hardly any story explained the opening bar, so only the hour after it counts."""
    fri_night, mon_open = _at(2027, 1, 8, 23), _at(2027, 1, 11, 14, 30)
    move, story = nm.Move("UAL", -2.1, "15 minutes", 15, None), {"headline": "x", "occurred_at_epoch": fri_night}
    assert not nm.follows(story, mon_open + 30 * MINUTE, move)
    assert nm.follows(story, fri_night + 20 * MINUTE, move) and not nm.follows({"headline": "x"}, mon_open, move)


def test_a_story_that_only_carries_the_stocks_tags_is_not_about_it() -> None:
    """"Britain cannot support US strike on Cuba" is tagged as a story about NVDA, TSM and AVGO by the headline map."""
    tagged = _news("NVDA", age=40 * MINUTE, story="Britain cannot support US strike on Cuba", named=())
    assert _run([tagged], _bar("NVDA", -2.5, 0)) == []
    assert len(_run([_news("NVDA", age=40 * MINUTE)], _bar("NVDA", -2.5, 0))) == 1, "named in the story"
    filed = {"entity_id": "MRNA", "named_entities": []}
    assert nm.about(filed, "MRNA") and not nm.about(filed, "PFE") and not nm.about(filed, None)


def test_off_nothing_is_shipped_and_nothing_is_silenced(monkeypatch) -> None:
    monkeypatch.delenv(switches.HEADLINE_THEN_MOVE)
    assert corr._silent_rules() == {nm.RULE_ID} and nm.RULE_ID not in {r["rule_id"] for r in corr.SHIPPED_RULES}
    assert _run([_news("UAL", age=40 * MINUTE)], _bar("UAL", -2.1, 0)) == []
    assert "\nHEADLINE_THEN_MOVE=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")
