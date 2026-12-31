"""The rule review of 31 Dec 2026: a rule either matches what it says or does not match. Four switches, all off by default."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from services.agents import rule_agent
from services.correlation import main as corr
from shared.utils import regions, rule_checks, rule_probation, switches, trial_register
from tests.test_rule_agent_fixes_1dec import CANDIDATE, _clause, _good, _synthesiser
from tests.test_seed_rules_survive_the_agent import _agent, _seed

PLACES = regions.get_all_region_names()


def _event(kind="vessel_sts", region=None, lat=None, lon=None, tags=(), subject=None):
    return SimpleNamespace(type=SimpleNamespace(value=kind), region=region, latitude=lat, longitude=lon, tags=list(tags), named_entities=[],
                           headline="", occurred_at=None, financial_data=None,
                           primary_entity=SimpleNamespace(id=subject, name=subject) if subject else None)


# ── A join that cannot be applied ───────────────────────────────────────────

@pytest.mark.parametrize("clause, without, with_it", [
    ({"region": True}, _event(), _event(region="Red Sea")),
    ({"region": True}, _event(region="unknown waters"), _event(region="Red Sea")),
    ({"proximity_km": 50}, _event(region="Red Sea"), _event(lat=1.0, lon=2.0)),
    ({"shared_tags": True}, _event(), _event(tags=["oil"])),
])
def test_a_join_with_nothing_to_join_on_matches_nothing_once_on(monkeypatch, clause, without, with_it):
    monkeypatch.delenv(switches.JOINS_MUST_APPLY, raising=False)
    assert not corr._join_cannot_apply(clause, without)
    monkeypatch.setenv(switches.JOINS_MUST_APPLY, "1")
    assert corr._join_cannot_apply(clause, without) and not corr._join_cannot_apply(clause, with_it)
    assert not corr._join_cannot_apply({"region": "Red Sea"}, without)            # a named place needs nothing from the trigger


def test_the_evaluator_asks_for_no_evidence_when_the_join_cannot_apply(monkeypatch):
    rule = {"rule_id": "syn_r", "rule_name": "Transfer Near Dark Ship", "trigger_event_type": ["vessel_sts"], "conditions": {"min_anomaly": 0.2},
            "correlations": [{"event_types": ["vessel_dark"], "hours": 48, "min_anomaly": 0.2, "region": True}], "alert_tier": "WATCH", "tags": [],
            "expires_at": 4_000_000_000}
    from datetime import datetime, timezone

    from shared.models import NormalizedEvent
    event = NormalizedEvent.model_validate({"type": "vessel_sts", "occurred_at": datetime.now(timezone.utc), "source": "t", "anomaly_score": 0.9,
                                            "headline": "Transfer at sea", "primary_entity": {"id": "111", "name": "A", "type": "vessel"}})
    hit = {"event_id": "x", "type": "vessel_dark", "entity_id": "222", "entity_name": "B", "region": "Panama Canal", "tags": [], "named_entities": [],
           "source": "g", "headline": "went dark", "anomaly_score": 0.9, "occurred_at_epoch": event.occurred_at.timestamp() - 60}
    store = SimpleNamespace(get_recent=AsyncMock(return_value=[hit]))
    seen = {}
    for value in ("0", "1"):
        monkeypatch.setenv(switches.JOINS_MUST_APPLY, value)
        store.get_recent.reset_mock()
        matched = []
        asyncio.run(corr.evaluate_dynamic_rules(event, store, rules=[rule], matched=matched))
        seen[value] = (matched, store.get_recent.await_count)
    assert seen["0"][0] and seen["1"] == ([], 0)


def test_no_registered_trial_changes_when_joins_must_apply(monkeypatch):
    """The trials join on names or shared subjects. One with no subject to share already matched nothing, so no count starts again."""
    monkeypatch.delenv(switches.JOINS_MUST_APPLY, raising=False)
    hit = {"entity_id": "X", "entity_name": "X", "named_entities": [], "tags": ["x"], "type": "headline"}
    shipped = {r["rule_id"]: r for r in corr.SHIPPED_RULES}
    for rule_id in trial_register.BY_RULE:
        for clause in shipped[rule_id].get("correlations") or []:
            assert not clause.get("proximity_km") and clause.get("region") is not True, rule_id
            if clause.get("shared_tags"):
                for kind in rule_checks.trigger_event_types(shipped[rule_id]):
                    assert corr._apply_join_requirement([hit], clause, shipped[rule_id], _event(kind)) == [], rule_id


# ── Conditions the engine cannot apply ──────────────────────────────────────

@pytest.mark.parametrize("over, why", [
    ({"conditions": {"min_anomaly": 0.4, "tags_any": ["call"]}}, "tags_any does not exist"),
    ({"conditions": {"min_anomaly": 0.4, "min_abs_move_pct": "5%"}}, "min_abs_move_pct"),
    ({"conditions": {"min_anomaly": 0.4, "region": "Red Sea"}}, "conditions.region"),
    ({"conditions": {"min_anomaly": 0.4, "tags_none": "planned"}}, "tags_none"),
    ({"conditions": {"min_anomaly": 0.4, "min_abs_move_pct": 8, "max_abs_move_pct": 5}}, "must be above"),
    ({"correlations": [_clause(region="red_sea")]}, "write it 'Red Sea'"),
    ({"correlations": [_clause(region="strait_of_hormuz_zone")]}, "no event carries"),
])
def test_a_condition_the_engine_cannot_apply_is_named(over, why):
    assert why in rule_checks.condition_problem(_good(**over), PLACES)


def test_every_shipped_rule_and_a_plain_model_rule_pass():
    assert "Strait of Hormuz" in PLACES
    for rule in [_good(), _good(correlations=[_clause(region=True)]), *corr.SHIPPED_RULES]:
        if rule.get("conditions", {}).get("min_anomaly"):
            assert rule_checks.condition_problem(rule, PLACES) is None, rule.get("rule_id")


def test_a_name_that_claims_any_known_place_is_read_once_on(monkeypatch):
    monkeypatch.delenv(switches.RULE_CONDITIONS_CHECKED, raising=False)
    assert rule_agent._region_in_name("Persian Gulf Dark Transfer") is None
    assert rule_agent._region_in_name("Red Sea Transfer") == "red sea"
    monkeypatch.setenv(switches.RULE_CONDITIONS_CHECKED, "1")
    assert rule_agent._region_in_name("Persian Gulf Dark Transfer") == "persian gulf"
    assert rule_agent._region_in_name("Options Into Blocks") is None


def _reply(agent, *rules):
    agent._execute_with_telemetry = AsyncMock(return_value=rule_agent.RuleList(rules=[{"rule_id": "syn_1", "tags": ["a", "b"], **r} for r in rules]))


def _run(monkeypatch, *rules, live=(), removed=(), **env):
    for name in (switches.RULE_CONDITIONS_CHECKED, switches.RULE_WRITER_FEEDBACK):
        monkeypatch.setenv(name, env.get(name, "0"))
    agent, stored = _synthesiser(monkeypatch, {})
    stored.update({r["rule_id"]: json.dumps(r) for r in live})
    before = set(stored)
    lists = {rule_agent.REMOVED_KEY: list(removed), rule_agent.REJECTIONS_KEY: []}

    async def lrange(key, _a, _b):
        return lists[key]

    async def lpush(key, value):
        lists[key].insert(0, value)

    agent.redis.raw.lrange, agent.redis.raw.lpush = lrange, lpush
    _reply(agent, *rules)
    asyncio.run(agent.handle(dict(CANDIDATE)))
    return [r for r in stored if r not in before], lists[rule_agent.REJECTIONS_KEY], agent._execute_with_telemetry.await_args.kwargs["user_prompt"]


def test_an_unusable_condition_is_refused_and_remembered_once_on(monkeypatch):
    bad = _good(conditions={"min_anomaly": 0.4, "tags_any": ["call"]})
    assert len(_run(monkeypatch, bad)[0]) == 1                                     # as today
    added, refused, _ = _run(monkeypatch, bad, RULE_CONDITIONS_CHECKED="1")
    assert not added and "tags_any does not exist" in refused[0]


# ── What the rule writer is told ────────────────────────────────────────────

def test_a_rule_that_differs_by_its_labels_is_new_once_feedback_is_on(monkeypatch):
    live = {**_good(), "rule_id": "live", "seed": True}
    new = _good(conditions={"min_anomaly": 0.4, "tags_all": ["call"]})
    assert not _run(monkeypatch, new, live=[live])[0]
    assert len(_run(monkeypatch, new, live=[live], RULE_WRITER_FEEDBACK="1")[0]) == 1
    added, refused, _ = _run(monkeypatch, _good(), live=[live], RULE_WRITER_FEEDBACK="1")
    assert not added and "same events" in refused[0]                               # a true repeat is still refused


def test_the_writer_sees_its_own_rules_first_and_what_was_removed(monkeypatch):
    seeds = [{**_good(trigger_event_type=f"seed_{i}"), "rule_id": f"a{i:02d}", "seed": True} for i in range(20)]
    own = {**_good(trigger_event_type="own_type"), "rule_id": "syn_z", "probation": True}
    gone = [json.dumps({"rule_id": "syn_f", "why": why, "matched": f"{why}_type -> x", "at": 4_000_000_000}) for why in ("flooded", "no_room")]
    off = _run(monkeypatch, _good(), live=[*seeds, own], removed=gone)[2]
    on = _run(monkeypatch, _good(), live=[*seeds, own], removed=gone, RULE_WRITER_FEEDBACK="1")[2]
    assert "own_type ->" not in off and "TRIED AND REMOVED" not in off
    assert on.index("own_type ->") < on.index("seed_0 ->")
    assert "flooded_type -> x: raised too many alerts" in on and "no_room_type" not in on
    assert on.count("seed_") <= rule_agent.TAKEN_SHOWN


def test_the_same_rule_does_not_return_after_failing_but_may_after_making_room(monkeypatch):
    body = rule_agent.DynamicRule.model_validate({"rule_id": "x", "tags": ["a", "b"], **_good()}).model_dump()
    rid = rule_probation.synth_rule_id(body)

    def gone(why):
        return [json.dumps({"rule_id": rid, "why": why, "matched": "m", "at": 4_000_000_000})]

    added, refused, _ = _run(monkeypatch, _good(), removed=gone("graded_out"), RULE_WRITER_FEEDBACK="1")
    assert not added and "tried before and removed" in refused[0]
    assert _run(monkeypatch, _good(), removed=gone("no_room"), RULE_WRITER_FEEDBACK="1")[0] == [rid]
    assert _run(monkeypatch, _good(), removed=gone("graded_out"))[0] == [rid]


# ── Upkeep without a model ──────────────────────────────────────────────────

def _upkept(monkeypatch, rules, grades=None, floods=(), **env):
    for name in (switches.RULE_CONDITIONS_CHECKED, switches.RULE_FLOOD_TIMER):
        monkeypatch.setenv(name, env.get(name, "0"))
    agent = _agent({r["rule_id"]: r for r in rules})
    agent._producer, records = None, []

    async def lpush(_key, value):
        records.append(json.loads(value))

    raw = agent.redis.raw
    raw.lpush, raw.ltrim, raw.expire = lpush, AsyncMock(), AsyncMock()
    raw.get = AsyncMock(return_value=grades)
    agent.db = SimpleNamespace(query=AsyncMock(return_value=[{"rule_id": r, "n": 200} for r in floods]))
    asyncio.run(agent._upkeep())
    return sorted(raw.store), [(r["rule_id"], r["why"]) for r in records]


def test_the_timer_removes_floods_and_records_why(monkeypatch):
    rules = [{**_good(), "rule_id": "syn_loud", "probation": True}, {**_good(), "rule_id": "syn_ok", "probation": True}, _seed("shipped")]
    assert _upkept(monkeypatch, rules, floods=["syn_loud"], RULE_FLOOD_TIMER="1") == (["shipped", "syn_ok"], [("syn_loud", "flooded")])
    assert _upkept(monkeypatch, rules, floods=["syn_loud"]) == (["shipped", "syn_loud", "syn_ok"], [])


def test_stored_rules_the_engine_cannot_apply_go_but_a_passed_one_stays(monkeypatch):
    bad = _good(conditions={"min_anomaly": 0.4, "tags_any": ["x"]})
    rules = [{**bad, "rule_id": "syn_bad", "probation": True}, {**bad, "rule_id": "syn_passed", "rule_name": "Passed", "probation": True},
             {**_good(), "rule_id": "syn_ok", "probation": True}]
    monkeypatch.setattr(rule_agent.pg, "move_flagging_families", lambda _g: {"Passed"})
    assert len(_upkept(monkeypatch, rules, RULE_CONDITIONS_CHECKED="1")[0]) == 3          # no grades to read: nothing goes
    left, why = _upkept(monkeypatch, rules, grades="{}", RULE_CONDITIONS_CHECKED="1")
    assert left == ["syn_ok", "syn_passed"] and why == [("syn_bad", "not_applicable")]


def test_the_upkeep_loop_does_not_start_while_both_switches_are_off(monkeypatch):
    for name in (switches.RULE_CONDITIONS_CHECKED, switches.RULE_FLOOD_TIMER):
        monkeypatch.delenv(name, raising=False)
    agent = _agent({})
    agent._upkeep = AsyncMock()
    asyncio.run(asyncio.wait_for(agent.on_start(), 1))
    agent._upkeep.assert_not_awaited()
