"""SCENARIO_FROM_BREAKING (1 Jan 2027): a confirmed breaking story about a large listed company starts a scenario; a one-source line never does."""
import asyncio
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.reasoning import scenario_research, wider_sources as ws
from shared.models import AlertTier
from shared.utils import breaking_news as bn
from shared.utils import reasoning_switches as rs
from shared.utils import scenario_sources as src

NOW = datetime.now(timezone.utc)
ROOT = Path(__file__).resolve().parents[1]


def _head(n, title, source, *companies, minutes=0):
    at = (NOW - timedelta(minutes=60 - minutes)).timestamp()
    return bn.Headline(id=f"00000000-0000-0000-0000-{n:012d}", title=title, source=source, at=at, seen=at + 60, named=companies,
                       tags=frozenset(f"subject:stock:{c}" for c in companies))


def _story(*heads, n=1, **kw):
    companies = sorted({t.split(":")[-1] for h in heads for t in h.tags})
    return bn.Story(**{**dict(id=f"s{n}", first=heads[0], at=heads[-1].seen, last=heads[-1].seen, seeds=list(heads), need=2, companies=companies,
                              outlets={bn.outlet(h.source): h for h in heads}, names=frozenset(), confirmed_at=heads[-1].seen), **kw})


def _google(n=1, company="GOOGL", **kw):
    return _story(_head(10 * n, "Google confirms hackers stole Gemini code", "bleeping_comp", company),
                  _head(10 * n + 1, "Google hacked over Christmas", "zerohedge", company, minutes=5), n=n, **kw)


class Raw:
    def __init__(self):
        self.store, self.expiry = {}, {}

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None, nx=False):
        if nx and k in self.store:
            return None
        self.store[k], self.expiry[k] = v, ex
        return True

    async def incr(self, k):
        self.store[k] = int(self.store.get(k) or 0) + 1
        return self.store[k]

    async def expire(self, k, sec):
        self.expiry[k] = sec
        return True

    async def delete(self, k):
        self.store.pop(k, None)

    async def exists(self, *_keys):
        return 0                                     # a holiday night: no live quote


class Db:
    def __init__(self, *stories):
        self.stories, self.asked = stories, []

    async def query(self, sql, *_a):
        self.asked.append(sql)
        return [{"correlation_id": f"00000000-0000-0000-0001-{i:012d}", "story": json.dumps(s.state()) if isinstance(s, bn.Story) else s}
                for i, s in enumerate(self.stories)]


class Budget:
    def __init__(self, free=True):
        self.free, self.finished = free, 0

    async def is_available(self):
        return self.free

    async def try_acquire(self, **_kw):
        return self.free

    async def finish(self):
        self.finished += 1


def _pass(db, raw, budget=None, room=True, saved=True):
    ran = []

    async def run(cluster, origin):
        ran.append((cluster, origin))
        return object() if saved else None

    async def has_room():
        return room
    wrote = asyncio.run(ws.breaking_pass(db, raw, budget or Budget(), run, has_room))
    return wrote, ran


def test_a_confirmed_story_becomes_the_writers_input() -> None:
    story = _google(move_lines={"GOOGL": "GOOGL fell 2.1% in the hour after it."})
    c = src.breaking_cluster(story, "00000000-0000-0000-0001-000000000000", NOW.timestamp())
    assert c.entity_ids == ["GOOGL"] and c.primary_entity_id == "GOOGL" and c.alert_tier == AlertTier.ALERT
    assert c.correlation_id.endswith("0001-000000000000"), "it hangs on the stored alert"
    assert [c.trigger_event_id, *c.supporting_event_ids] == [h.id for h in story.outlets.values()]
    for said in ("2 independent outlets", "zerohedge: Google hacked", "fell 2.1%", "does not matter"):
        assert said in c.description


def test_early_old_and_doubtful_stories_start_nothing() -> None:
    now = NOW.timestamp()

    def refused(s, at=now):
        return src.breaking_cluster(s, "00000000-0000-0000-0001-000000000000", at) is None
    assert not refused(_google())
    assert refused(_google(early=True, confirmed_at=None)) and refused(_google(early=True)), "one source so far"
    assert refused(_google(), now + src.BREAKING_FRESH_SEC + 3600), "the market has had it"
    beirut = _story(_head(1, "Hezbollah supporters block Beirut airport road", "aljazeera"), _head(2, "Hezbollah protests hit airport again", "bbc_world", "LMT"))
    assert beirut.companies == ["LMT"] and refused(beirut), "one outlet's tag is not a company story"
    cuba = _story(_head(1, "Trump says US struck Cuba", "ap"), _head(2, "US strikes Cuba", "bbc_world"))
    assert refused(cuba)
    same_owner = _story(_head(1, "Google sued", "cnbc_world", "GOOGL"), _head(2, "Google is sued", "cnbc_markets", "GOOGL"))
    assert refused(same_owner), "one owner's feeds are one outlet"


def test_the_most_widely_named_company_leads() -> None:
    s = _story(_head(1, "Judge rejects Meta and Google bid", "cnbc_world", "GOOGL", "META"), _head(2, "Judge rejects Meta, Google", "guardian_world", "GOOGL", "META"),
               _head(3, "Meta loses in court", "reuters", "META"), _head(4, "Apple watches on", "ft_markets", "AAPL"))
    assert src.breaking_companies(s) == ["META", "GOOGL"]


def test_one_attempt_a_pass_two_a_day_and_one_a_company(monkeypatch) -> None:
    raw = Raw()
    wide = _story(_head(1, "Moderna wins appeal", "cnbc_world", "MRNA"), _head(2, "Moderna wins", "seekingalpha", "MRNA"), _head(3, "Moderna win", "ap", "MRNA"))
    db = Db(_google(), wide, _google(n=3, company="COIN"))
    wrote, ran = _pass(db, raw)
    assert wrote == 1 and [(c.primary_entity_id, o) for c, o in ran] == [("MRNA", "breaking")], "the most widely carried first"
    assert "exposes:MRNA" in ran[0][0].tags and raw.expiry[ws.SUBJECT_KEY.format(subject="breaking:MRNA")] == 24 * 3600
    _, ran = _pass(db, raw)
    assert [c.primary_entity_id for c, _ in ran] == ["GOOGL"], "a company has one a day, and the next story has its turn"
    assert _pass(db, raw) == (0, []), "the day's two are used"
    assert ws.BREAKING_DAILY_CAP == 2


def test_an_ordinary_scenario_on_the_company_does_not_block_it() -> None:
    raw = Raw()
    raw.store[ws.SUBJECT_KEY.format(subject="GOOGL")] = "convergence"
    assert _pass(Db(_google()), raw)[0] == 1


def test_without_room_or_slot_nothing_is_spent(monkeypatch) -> None:
    raw = Raw()
    assert _pass(Db(_google()), raw, room=False) == (0, []) and not raw.store
    monkeypatch.setattr(ws, "SLOT_WAIT_SEC", 0)
    assert _pass(Db(_google()), raw, budget=Budget(free=False)) == (0, [])
    assert not [k for k in raw.store if "breaking" in k], "the company can be tried again"


def test_a_failed_attempt_is_tried_again_once() -> None:
    raw, budget = Raw(), Budget()
    _pass(Db(_google()), raw, budget, saved=False)
    key = ws.SUBJECT_KEY.format(subject="breaking:GOOGL")
    assert raw.expiry[key] == ws.RETRY_SEC and budget.finished == 1
    raw.store.pop(key)
    _pass(Db(_google()), raw, budget, saved=False)
    assert raw.expiry[key] == ws.BREAKING_COVER_SEC


def test_an_unreadable_story_costs_only_itself() -> None:
    assert _pass(Db({"id": "broken"}, None, _google()), Raw())[0] == 1


def test_the_query_asks_for_stored_confirmed_stories_without_a_scenario() -> None:
    db = Db()
    _pass(db, Raw())
    assert "rule_id = 'BREAKING_NEWS'" in db.asked[0] and "alert_tier::int >= 2" in db.asked[0] and "NOT EXISTS" in db.asked[0]


def test_off_by_default_and_no_prompt_changes(monkeypatch) -> None:
    monkeypatch.delenv(rs.FROM_BREAKING, raising=False)
    assert not rs.on(rs.FROM_BREAKING) and rs.FROM_BREAKING in rs.ALL and rs.FROM_BREAKING not in rs.PROMPT
    assert "\nSCENARIO_FROM_BREAKING=0\n" in (ROOT / ".env.example").read_text(encoding="utf-8")
    main = (ROOT / "services/reasoning/main.py").read_text(encoding="utf-8")
    assert main.count("breaking_loop(") == 1 and "if reasoning_switches.on(reasoning_switches.FROM_BREAKING) else None" in main


def test_both_writer_comparisons_leave_these_scenarios_out() -> None:
    from types import SimpleNamespace as N

    cluster = N(rule_id=src.BREAKING_RULE_ID)
    assert asyncio.run(scenario_research.pack_shadow(None, None, None, cluster, {}, None, None, {"findings": ["x"]}, [])) is False
    assert "<> 'breaking'" in (ROOT / "scripts/grade_stock_section.py").read_text(encoding="utf-8")


@pytest.mark.parametrize("early", [True, False])
def test_a_story_read_back_from_the_database_is_judged_the_same(early) -> None:
    story = replace(_google(), early=early)
    back = bn.Story.restore(json.loads(json.dumps(story.state())))
    found = [src.breaking_cluster(s, "00000000-0000-0000-0001-000000000000", NOW.timestamp()) for s in (story, back)]
    assert [c is None for c in found] == [early, early]


# -- beside the headline rules, which alert on the same articles under the stock (Alessio kept them, 1 Jan 2027) --------------------------------

def _related(cluster):
    from services.reasoning.context_builder import ContextBuilder

    own, other = str(cluster.supporting_event_ids[0]), "00000000-0000-0000-0000-0000000000ff"

    class Alerts:
        async def query(self, _sql, *_a):
            row = {"rule_id": "r", "detected_at": NOW.isoformat(), "supporting_event_ids": None}
            return [{**row, "rule_name": "Headline And Move", "summary_headline": "told twice", "trigger_event_id": own},
                    {**row, "rule_name": "Options Block", "summary_headline": "a real second sign", "trigger_event_id": other}]

    async def none():
        return set()
    builder = ContextBuilder.__new__(ContextBuilder)
    builder._db, builder._retired_rules = Alerts(), none
    return " ".join(asyncio.run(builder._fetch_related_alerts(cluster)))


def test_an_alert_on_the_storys_own_articles_is_no_second_sign() -> None:
    c = src.breaking_cluster(_google(), "00000000-0000-0000-0001-000000000000", NOW.timestamp())
    assert "a real second sign" in _related(c) and "told twice" not in _related(c)
    assert "told twice" in _related(c.model_copy(update={"rule_id": "rule_x", "rule_name": "Other"})), "other scenarios read what they read before"


def test_the_combined_sources_do_not_read_a_story_as_a_second_subject() -> None:
    assert "rule_id IS DISTINCT FROM 'BREAKING_NEWS'" in ws._ALERTS_SQL


def test_a_headline_alert_gets_no_scenario_on_articles_already_told(monkeypatch) -> None:
    from services.reasoning import main

    class Told:
        async def query(self, sql, *args):
            self.args = args
            return [{"?column?": 1}]
    c, db = src.breaking_cluster(_google(), "00000000-0000-0000-0001-000000000000", NOW.timestamp()), Told()
    monkeypatch.setenv(rs.FROM_BREAKING, "1")
    assert asyncio.run(main.told_as_breaking(c, db)) and db.args == ("GOOGL", [c.trigger_event_id, *c.supporting_event_ids])
    monkeypatch.setenv(rs.FROM_BREAKING, "0")
    assert not asyncio.run(main.told_as_breaking(c, db))
