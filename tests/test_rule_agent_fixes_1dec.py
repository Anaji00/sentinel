"""Two rule agent bugs fixed on 1 Dec 2026 (reports/Rules review - 1 Dec.md).

R1: a model-written clause linked only by timing matched across unrelated names when both event types were in one domain: "Filing to Market
Anomaly" raised 88 alerts in a day, none with the price move in the filing's own stock.
R2: rules were pushed out of the set of forty after about a week, before the grader's ten alert days, whether or not they had fired."""
import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from services.agents import rule_agent
from services.correlation import main as corr
from shared.models.event_producers import unproduced_values
from shared.models.correlation_rules import TEMPORAL_JOIN_MAX_MINUTES
from shared.utils import rule_checks, rule_probation, trial_register
from shared.utils.inference_budget import InferenceShed
from tests.test_rule_synthesizer_waits_for_a_slot import CANDIDATE
from tests.test_rule_synthesizer_waits_for_a_slot import _agent as _waiting_agent
from tests.test_seed_rules_survive_the_agent import _agent, _seed, _synthetic

CLAUSE = {"event_types": ["market_anomaly"], "follows_trigger": True, "within_minutes": 15}
RULE = {"rule_id": "syn_f", "trigger_event_type": "filing", "correlations": [CLAUSE]}


def _filing():
    return SimpleNamespace(primary_entity=SimpleNamespace(id="ACME", name="Acme Corp"), named_entities=[], tags=[], type="filing",
                           region=None, occurred_at=datetime.now(timezone.utc), latitude=None, longitude=None)


def _move(ticker):
    return {"entity_id": ticker, "entity_name": ticker, "named_entities": [], "tags": [], "type": "market_anomaly"}


def test_same_domain_meaningless_timing_keeps_only_the_triggers_own_stock():
    event = _filing()
    assert corr._rule_is_cross_domain(RULE, event) is False                      # the shape that slipped through
    kept = corr._apply_join_requirement([_move("OTHER"), _move("ACME")], CLAUSE, RULE, event, timing_ok=False)
    assert [h["entity_id"] for h in kept] == ["ACME"]
    assert corr._apply_join_requirement([_move("OTHER")], CLAUSE, RULE, event, timing_ok=False) == []


def test_same_domain_timing_that_means_something_and_shipped_rules_are_unchanged():
    event, hits = _filing(), [_move("OTHER")]
    assert corr._apply_join_requirement(hits, CLAUSE, RULE, event, timing_ok=True) == hits
    plain = {"event_types": ["market_anomaly"]}                                  # one domain, no timing link: untouched, as before
    assert corr._apply_join_requirement(hits, plain, {**RULE, "correlations": [plain]}, event) == hits
    assert corr._rests_on_timing_alone(CLAUSE, {**RULE, "seed": True}) is False


# ── Which rules go when the set is full ─────────────────────────────────────

def _now():
    return int(datetime.now(timezone.utc).timestamp())


def _aged(days_old):
    return _now() + (rule_agent.PROBATION_DAYS - days_old) * 86400


class _History:
    def __init__(self, ids):
        self.ids = ids

    async def query(self, _sql, _days):
        return [{"rule_id": i, "times_fired": 3} for i in self.ids]


def _full_set(extra):
    """The ceiling's forty fired rules, all older than `extra`'s members unless they say otherwise, plus `extra`."""
    n = rule_agent.MAX_ACTIVE_SYNTHETIC_RULES + 1 - len(extra)
    rules = {f"fired{i:02d}": _synthetic(f"fired{i:02d}", expires=_aged(15) + i) for i in range(n)}
    rules.update({rid: _synthetic(rid, expires=expires) for rid, expires in extra.items()})
    rules["seed"] = _seed("seed")
    return rules, [r for r in rules if r.startswith("fired")]


def _enforce(rules, history):
    agent = _agent(rules)
    agent.db = history
    asyncio.run(agent._enforce_rule_ceiling())
    return set(agent.redis.raw.store)


def test_a_rule_that_never_fired_goes_before_an_older_one_that_did():
    rules, fired = _full_set({"idle": _aged(5)})
    left = _enforce(rules, _History(fired))
    assert "idle" not in left and "fired00" in left and "seed" in left


def test_a_new_rule_keeps_its_grace_and_the_oldest_goes_instead():
    rules, fired = _full_set({"newborn": _aged(1)})
    left = _enforce(rules, _History(fired))
    assert "newborn" in left and "fired00" not in left


def test_without_a_readable_history_age_alone_decides():
    class Broken:
        async def query(self, *_a):
            raise RuntimeError("down")

    for history in (Broken(), None, _History([])):
        rules, _ = _full_set({"idle": _aged(5)})
        left = _enforce(rules, history)
        assert "idle" in left and "fired00" not in left, type(history).__name__


def _rules(n):
    """n distinct rules the checks accept."""
    return rule_agent.RuleList(rules=[rule_agent.DynamicRule(
        rule_id=f"syn_{i}", rule_name="Options Into Block Activity", trigger_event_type="options_flow", conditions={"min_anomaly": 0.4 + i / 100},
        correlations=[{"event_types": [("equity_block", "insider_trade", "earnings_report")[i]], "hours": 24, "min_anomaly": 0.5,
                       "same_entity": True}], alert_tier="WATCH", tags=["equity"]) for i in range(n)])


def _synthesiser(monkeypatch, counts):
    agent = _waiting_agent(capacity=True)
    stored = {}

    async def incr(key):
        counts[key] = counts.get(key, 0) + 1
        return counts[key]

    async def get(key):
        return counts.get(key)

    async def hset(_name, rid, body):
        stored[rid] = body

    agent.redis.raw.incr, agent.redis.raw.get, agent.redis.raw.hset = incr, get, hset
    agent.redis.raw.hexists = AsyncMock(return_value=False)

    async def hgetall(_name):
        return {k: v for k, v in stored.items()}

    agent.redis.raw.hgetall = hgetall
    agent._execute_with_telemetry = AsyncMock(return_value=_rules(3))
    agent._maybe_prune_rules = AsyncMock()
    agent._producer = None
    monkeypatch.setattr(rule_agent, "_observed_vocabulary", AsyncMock(return_value=([], [])))
    return agent, stored


def test_the_day_adds_at_most_two_rules_and_then_spends_no_model_call(monkeypatch):
    counts = {}
    agent, stored = _synthesiser(monkeypatch, counts)
    asyncio.run(agent.handle(dict(CANDIDATE)))
    assert len(stored) == 2 == rule_agent.RULE_ADD_DAILY_CAP                    # three came back from one call
    asyncio.run(agent.handle(dict(CANDIDATE)))
    assert len(stored) == 2 and agent._execute_with_telemetry.await_count == 1


# ── Checks on a new model-written rule, and the one rule added to the build ──

def _good(**over):
    rule = {"rule_name": "Options Into Block Activity", "trigger_event_type": ["options_flow"], "conditions": {"min_anomaly": 0.4},
            "correlations": [{"event_types": ["equity_block"], "hours": 24, "min_anomaly": 0.5, "same_entity": True}], "alert_tier": "WATCH"}
    rule.update(over)
    return rule


def _clause(**over):
    return {**_good()["correlations"][0], **over}


def test_a_sound_rule_passes():
    assert rule_checks.problem(_good()) is None
    assert rule_checks.problem(_good(trigger_event_type="headline", correlations=[_clause(same_entity=None, shared_tags=True)])) is None
    # 17 Dec 2026: a peer link is something the two sides share, not timing alone.
    peers = _good(trigger_event_type="market_anomaly",
                  correlations=[_clause(event_types=["market_anomaly"], same_entity=None, peer_of=True, precedes_trigger=True)])
    assert rule_checks.problem(peers) is None
    assert "peer_of" in rule_checks.describe(peers)
    assert rule_checks.problem(_good(trigger_event_type="vessel_dark",
                                     correlations=[_clause(event_types=["vessel_sts"], same_entity=None, region=True)])) is None


@pytest.mark.parametrize("change, says", [
    ({"correlations": [_clause(same_entity=None, precedes_trigger=True, within_minutes=60)]}, "timing alone"),
    ({"correlations": [_clause(follows_trigger=True, within_minutes=60)]}, "after the trigger"),
    ({"correlations": [_clause(event_types=["vessel_sts"])]}, "never name the same subject"),
    ({"correlations": [_clause(same_entity=None, region=True)]}, "carries no place"),
    # 17 Dec 2026: a peer link joins two stock moves only; a vessel or a headline lists no peers.
    ({"correlations": [_clause(event_types=["vessel_sts"], same_entity=None, peer_of=True)]}, "only stock moves"),
    ({"correlations": [_clause(event_types=["vessel_position"])]}, "nothing produces evidence"),
    ({"correlations": [_clause(hours=0)]}, "hours"),
    ({"correlations": [_clause(hours=999)]}, "hours"),
    ({"correlations": [_clause(min_anomaly=1.5)]}, "min_anomaly"),
    ({"correlations": [_clause(within_minutes=-5)]}, "within_minutes"),
    ({"correlations": []}, "between 1 and"),
    ({"correlations": [_clause()] * 4}, "between 1 and"),
    ({"conditions": {}}, "min_anomaly"),
    ({"conditions": {"min_anomaly": 0}}, "min_anomaly"),
    ({"alert_tier": "URGENT"}, "not a tier"),
])
def test_a_rule_that_could_not_mean_anything_is_refused(change, says):
    assert says in rule_checks.problem(_good(**change))


def test_a_repeat_under_another_name_or_threshold_is_refused_and_a_different_one_is_not():
    live = _good(rule_name="Live One")
    again = _good(rule_name="New Words", conditions={"min_anomaly": 0.9}, correlations=[_clause(hours=72, min_anomaly=0.1)])
    assert "Live One" in rule_checks.problem(again, [live])
    assert rule_checks.problem(_good(correlations=[_clause(precedes_trigger=True, within_minutes=60)]), [live]) is None
    assert "nothing produces evidence" in rule_checks.problem(_good(), unproduced=frozenset({"equity_block"}))


def test_the_prompts_worked_example_passes_the_checks_it_describes():
    source = open(rule_agent.__file__, encoding="utf-8").read()
    start = source.index('{{"rules": [{{"rule_id": "syn_1"')
    example = json.loads(source[start:source.index('}}]}}', start) + 4].replace("{{", "{").replace("}}", "}"))["rules"][0]
    assert rule_checks.problem(example, corr.SHIPPED_RULES, frozenset(unproduced_values())) is None
    assert 'Never use "follows_trigger"' in source


def test_the_added_rule_is_quiet_joined_by_stock_and_not_a_repeat():
    rule = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_filing_news_followthrough")
    assert rule["alert_tier"] == "WATCH" and rule["seed"] is True
    others = [r for r in corr.SHIPPED_RULES if r is not rule]
    assert rule_checks.problem(rule, others, frozenset(unproduced_values())) is None


# ── Trial rules and the agent's protections ─────────────────────────────────

def test_trial_rules_are_quiet_labelled_dated_and_not_repeats():
    trials = [r for r in corr.SHIPPED_RULES if r.get("trial")]
    assert [r["rule_id"] for r in trials] == ["rule_trial_dark_then_spoof", "rule_trial_spoof_then_transfer", "rule_trial_move_before_filing", "rule_trial_shock_after_news", "rule_trial_shock_after_filing", "rule_trial_news_after_shock",
                                                # 17 Dec 2026: the three crisis-gap rules (N5, reports/Crisis gap rules
                                                # pre-registration - 17 Dec.md). Quiet, dated, trials.
                                                "rule_trial_block_then_fall", "rule_trial_story_then_move",
                                                "rule_trial_release_then_market_day",
                                                "rule_trial_asset_move_with_news",
                                                # 16 Dec 2026: a sector moving together, joined to a member's own news (R1,
                                                # reports/Everyday coverage pre-registration - 16 Dec.md). Quiet, dated, a trial.
                                                "rule_trial_sector_wave_cause",
                                                "rule_trial_asset_move_with_ships", "rule_trial_asset_move_with_odds",
                                                "rule_trial_insider_sale_and_fall",
                                                # 17 Dec 2026: the two horizon rules (reports/Horizon crisis replays
                                                # pre-registration - 17 Dec.md): a listed peer fell first; a second fall
                                                # of the same stock within six weeks. Quiet, dated, trials.
                                                "rule_trial_peer_contagion", "rule_trial_second_leg"]
    for rule in trials:
        assert rule["alert_tier"] == "WATCH" and rule["rule_name"].startswith("Trial: ") and rule["rule_id"] in trial_register.BY_RULE
        others = [r for r in corr.SHIPPED_RULES if r is not rule]
        if rule["rule_id"] == "rule_trial_release_then_market_day":
            # 17 Dec 2026, deliberately: a CPI print names no fund, so this trial is the one joined on order and a window alone,
            # which the synthesiser's admission check refuses for model-written rules. Its pass mark 5 tests whether that timing
            # means anything (release days over-represented 1.5 times among market days); the alternative, a shared "US" subject
            # on every release, would make the ELEVATED macro-repricing rule claim moves that came before a release. Every other
            # admission check still applies: with a join added, the rule must pass.
            assert rule_checks.problem(rule, others, frozenset(unproduced_values())).endswith("timing alone is not a link")
            joined = {**rule, "correlations": [{**c, "shared_tags": True} for c in rule["correlations"]]}
            assert rule_checks.problem(joined, others, frozenset(unproduced_values())) is None
        elif rule["rule_id"] == "rule_trial_second_leg":
            # 17 Dec 2026, deliberately: a second fall comes days to weeks after the first (SMCI 29 and 34 days, Silvergate 7), so
            # this shipped trial looks back six weeks, past the one-week limit the admission check puts on model-written rules. Every
            # other admission check still applies: inside that limit, the rule must pass.
            assert rule_checks.problem(rule, others, frozenset(unproduced_values())).endswith(f"at most {rule_checks.MAX_HOURS}")
            week = {**rule, "correlations": [{**c, "hours": rule_checks.MAX_HOURS} for c in rule["correlations"]]}
            assert rule_checks.problem(week, others, frozenset(unproduced_values())) is None
        else:
            assert rule_checks.problem(rule, others, frozenset(unproduced_values())) is None, rule["rule_id"]
        # The 13 December rules join differently on purpose: a commodity shares no ticker with its news, and a late Form 4 or a
        # story after the move arrives in either order.
        if rule["rule_id"].startswith(("rule_trial_asset_move", "rule_trial_insider_sale")):
            assert all(c.get("shared_tags") or c.get("same_entity") for c in rule["correlations"])
        elif rule["rule_id"] == "rule_trial_release_then_market_day":
            # 17 Dec 2026: a release names no fund, so it joins on order and a window inside the timing-only limit.
            assert all(c["precedes_trigger"] and c["within_minutes"] <= TEMPORAL_JOIN_MAX_MINUTES for c in rule["correlations"])
        elif rule["rule_id"] == "rule_trial_sector_wave_cause":
            # 16 Dec 2026: a sector is no one stock, so it joins through its members' ticker tags, and only to news that came first.
            assert all(c["shared_tags"] and c["precedes_trigger"] for c in rule["correlations"])
        elif rule["rule_id"] == "rule_trial_peer_contagion":
            # 17 Dec 2026: a peer is another stock, so it joins on the stored peer lists, and only to a fall that came first.
            assert all(c["peer_of"] and c["precedes_trigger"] and not c.get("same_entity") for c in rule["correlations"])
        elif rule["rule_id"] == "rule_trial_second_leg":
            # 17 Dec 2026: the same stock, and only a fall at least 18 hours older, so one day's move is not its own second leg.
            assert all(c["same_entity"] and c["precedes_trigger"] and c["min_age_hours"] >= 18 for c in rule["correlations"])
        else:
            assert all(c["same_entity"] and c["precedes_trigger"] for c in rule["correlations"])


def test_a_pair_that_can_never_share_a_subject_costs_no_model_call(monkeypatch):
    assert not rule_checks.can_share("crypto_liquidation", "vessel_sts") and not rule_checks.can_share("filing", "vessel_dark")
    assert not rule_checks.can_share("prediction_market_trade", "vessel_sts")
    for a, b in (("filing", "headline"), ("headline", "crypto_liquidation"), ("macro_release", "equity_block"),
                 ("vessel_dark", "vessel_sts"), ("climate_stress", "vessel_dark"), ("no_such_type", "filing")):
        assert rule_checks.can_share(a, b), (a, b)
    agent, stored = _synthesiser(monkeypatch, {})
    asyncio.run(agent.handle({**CANDIDATE, "event_type_a": "crypto_liquidation", "event_type_b": "vessel_sts"}))
    assert agent._execute_with_telemetry.await_count == 0 and not agent.queue and not stored


def test_a_call_that_never_reached_a_model_gives_back_its_observations_slot_and_place(monkeypatch):
    counts = {}
    agent, _ = _synthesiser(monkeypatch, counts)

    async def decr(key):
        counts[key] -= 1

    agent.redis.raw.decr, agent.redis.raw.delete = decr, AsyncMock()
    agent._execute_with_telemetry = AsyncMock(side_effect=InferenceShed("rule_synthesizer", "m"))
    with pytest.raises(InferenceShed):
        asyncio.run(agent.handle(dict(CANDIDATE)))
    assert len(agent.queue) == 1 and list(agent.queue.values()) == [6.0]
    assert sum(counts.values()) == 0 and agent.redis.raw.delete.await_args.args == (rule_agent.SYNTH_SLOT_KEY,)


def test_a_call_that_timed_out_is_not_given_back(monkeypatch):
    agent, _ = _synthesiser(monkeypatch, {})
    agent._execute_with_telemetry = AsyncMock(side_effect=TimeoutError("busy"))
    agent.redis.raw.delete = AsyncMock()
    asyncio.run(agent.handle(dict(CANDIDATE)))
    assert not agent.queue and agent.redis.raw.delete.await_count == 0


def test_the_prompt_says_what_is_taken_and_why_rules_were_refused(monkeypatch):
    agent, stored = _synthesiser(monkeypatch, {})
    stored["live"] = json.dumps({**_good(trigger_event_type="insider_trade"), "rule_id": "live", "seed": True})
    agent.redis.raw.lrange = AsyncMock(return_value=[b"clause ['filing']: names nothing the two sides share"])
    asyncio.run(agent.handle(dict(CANDIDATE)))
    prompt = agent._execute_with_telemetry.await_args.kwargs["user_prompt"]
    assert "insider_trade -> equity_block [same_entity]" in prompt and "RECENTLY REJECTED" in prompt
    assert "counted by TYPE only" in prompt


def test_unreadable_guidance_leaves_the_prompt_without_it(monkeypatch):
    agent, _ = _synthesiser(monkeypatch, {})
    agent.redis.raw.lrange = AsyncMock(side_effect=RuntimeError("down"))
    asyncio.run(agent.handle(dict(CANDIDATE)))
    prompt = agent._execute_with_telemetry.await_args.kwargs["user_prompt"]
    assert "ALREADY MATCHED" not in prompt and agent._execute_with_telemetry.await_count == 1


def test_a_flooding_rule_on_trial_is_removed_and_nothing_else():
    class Flood:
        async def query(self, _sql, ids, limit):
            assert limit == rule_agent.FLOOD_ALERTS_PER_DAY and "shipped" not in ids and "graded" not in ids
            return [{"rule_id": "noisy", "n": 400}]

    agent = _agent({})
    agent.db, gone = Flood(), []

    async def deprecate(rid):
        gone.append(rid)

    agent._deprecate_rule = deprecate
    decoded = {"noisy": json.dumps({"probation": True}), "quiet": json.dumps({"probation": True}), "graded": json.dumps({}),
               "shipped": json.dumps({"seed": True})}
    left = asyncio.run(agent._retire_floods(decoded))
    assert gone == ["noisy"] and sorted(left) == ["graded", "quiet", "shipped"]
    agent.db = None
    assert asyncio.run(agent._retire_floods(decoded)) == decoded


# ── Rules that read the event's detail ──────────────────────────────────────

# 16 Dec 2026: a stablecoin off its peg (C6, ELEVATED: a fact like a listed wallet) and a trading halt (C5, quiet until the owner
# turns the halt feed on), reports/Everyday coverage pre-registration - 16 Dec.md.
SINGLES = ["rule_event_cross_asset_move", "rule_event_stablecoin_depeg", "rule_event_trading_halt", "rule_event_sanctioned_wallet", "rule_event_development_turn", "rule_event_opportunistic_insider_buy", "rule_event_activist_stake", "rule_event_insider_buy_cluster", "rule_event_opening_call_buy"]


def test_single_event_rules_are_shipped_quiet_ungraded_and_always_require_labels():
    found = [r for r in corr.SHIPPED_RULES if r.get("standalone")]
    assert [r["rule_id"] for r in found] == SINGLES
    for rule in found:
        # A listed wallet moving money is a fact, not a pattern to prove, so it alone is sent to the reader (owner's ask, 13 Dec).
        tier = "ELEVATED" if rule["rule_id"] in ("rule_event_sanctioned_wallet", "rule_event_development_turn",
                                                 "rule_event_stablecoin_depeg") else "WATCH"
        assert corr._is_single_event_rule(rule) and rule["alert_tier"] == tier and rule["ungraded"] and rule["conditions"]["tags_all"]
        assert not corr._is_single_event_rule({**rule, "seed": False})                      # a model-written rule always needs evidence
        assert not corr._is_single_event_rule({**rule, "conditions": {"min_anomaly": 0.2}})   # without labels it would take every event
        assert rule_checks.problem(rule) is not None                                        # the agent could never deploy this shape
    assert len({rule_checks.shape(r) for r in corr.SHIPPED_RULES}) == len(corr.SHIPPED_RULES)


def test_every_new_rule_is_marked_so_the_ai_analyst_skips_it_until_graded():
    new = SINGLES + ["rule_filing_news_followthrough", "rule_trial_dark_then_spoof", "rule_trial_spoof_then_transfer", "rule_trial_move_before_filing", "rule_trial_shock_after_news", "rule_trial_shock_after_filing", "rule_trial_news_after_shock"]
    by_id = {r["rule_id"]: r for r in corr.SHIPPED_RULES}
    for rule_id in new:
        assert rule_probation.on_probation(by_id[rule_id], set()) is True, rule_id
        assert rule_probation.on_probation(by_id[rule_id], {by_id[rule_id]["rule_name"]}) is False, rule_id     # graded in: no longer skipped
    assert rule_probation.on_probation(by_id["rule_financial_block_volume_spike"], set()) is False
    assert by_id["rule_filing_news_followthrough"]["definition_version"] == corr.RULE_DEFINITION_VERSION + 1


def test_required_labels_change_what_a_rule_is_and_must_be_a_list():
    plain, labelled = _good(), _good(conditions={"min_anomaly": 0.4, "tags_all": ["call"]})
    assert rule_checks.problem(labelled, [plain]) is None and rule_checks.shape(labelled) != rule_checks.shape(plain)
    for bad in ("call", [], [1], [""]):
        assert "tags_all" in rule_checks.problem(_good(conditions={"min_anomaly": 0.4, "tags_all": bad}))
    assert "{call}" in rule_checks.describe(labelled)


class _Store:
    _redis = None

    async def get_recent(self, *_a, **_k):
        return []


def _insider(tags):
    from shared.models.events import EventType, NormalizedEvent
    return NormalizedEvent.model_validate({
        "event_id": "00000000-0000-0000-0000-000000000001", "trace_id": "t", "type": EventType.INSIDER_TRADE, "source": "sec_form4",
        "occurred_at": datetime.now(timezone.utc), "primary_entity": {"id": "ACME", "name": "Acme Corp", "type": "company"},
        "anomaly_score": 0.28, "tags": tags, "summary": "ACME insider buy"})


def test_the_engine_alerts_on_the_labelled_event_alone_and_not_on_a_routine_one(monkeypatch):
    rule = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_event_opportunistic_insider_buy")
    monkeypatch.setattr(corr, "_dynamic_rules_cache", {rule["rule_id"]: rule})
    got = asyncio.run(corr.evaluate_dynamic_rules(_insider(["insider_trade", "open_market_buy", "insider_opportunistic"]), _Store()))
    assert len(got) == 1 and got[0].rule_name == "Opportunistic Insider Buy" and got[0].alert_tier.value == "WATCH"
    assert got[0].metrics_summary["probation"] is True and got[0].primary_entity_id == "ACME"
    assert asyncio.run(corr.evaluate_dynamic_rules(_insider(["insider_trade", "open_market_buy", "insider_routine"]), _Store())) == []
