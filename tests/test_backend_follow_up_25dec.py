"""The recommendations left over from the December reviews, built on 25 Dec 2026: a region's block while its alert is being stored, the
short-volume spike that is not a price move, the local model's window, and a member's lots counted as one trade."""
import asyncio
import itertools
from types import SimpleNamespace

import pytest

from services.api_gateway import lean_log
from services.correlation import main as corr
from services.correlation.event_store import EventStore
from services.reasoning import scenario_generator as sg
from shared.utils import alert_dedup, correlation_switches as sw, lean_record as lr, ollama, quiet_failures, switches
from shared.utils import stock_signals as ss
from tests.integration.market_scenarios import InMemoryRedis
from tests.test_alert_dedup import FakeRedis
from tests.test_correlation_round2 import _fired, _rules
from tests.test_correlation_switches import _Db, _event
from tests.test_scenario_prompt_evidence import _cluster, _context, _events

RULE = "rule_maritime_chokepoint_evasion"
MOVE_RULE = "rule_trial_move_before_filing"


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (*sw.ALL, *lr.SWITCH_VERSIONS, switches.POLICY_LOTS_AS_ONE_TRADE):
        monkeypatch.delenv(name, raising=False)
    quiet_failures.reset()
    corr._unsettled_episodes.clear()
    saved = dict(corr._dynamic_rules_cache)
    yield
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update(saved)


# ── A region's block while its alert is being stored ─────────────────────────

def _two_alerts(outcome: str):
    """A second alert of the region arrives while the first is on its way to the table. (second waited, second was a repeat, the redis)."""
    async def go():
        redis, claimed, finish = SimpleNamespace(raw=FakeRedis()), asyncio.Event(), asyncio.Event()

        async def first():
            assert await corr._episode_is_open(redis, RULE, "Red Sea") is False
            claimed.set()
            await finish.wait()
            if outcome == "stored":
                corr._settle_episode(RULE, "Red Sea")
            elif outcome == "save failed":
                await corr._release_episode(redis, RULE, "Red Sea")
            elif outcome == "refused":
                await corr._release_unsent(redis, RULE, "Red Sea")

        async def second():
            await claimed.wait()
            return await corr._episode_is_open(redis, RULE, "Red Sea")

        one, two = asyncio.create_task(first()), asyncio.create_task(second())
        await claimed.wait()
        await asyncio.sleep(0.02)
        waited = not two.done()
        finish.set()
        await one
        return waited, await two, redis.raw
    return asyncio.run(go())


@pytest.mark.parametrize("outcome,repeat", [("stored", True), ("save failed", False), ("refused", False)])
def test_a_second_alert_waits_and_takes_over_only_a_block_nobody_heard_about(monkeypatch, outcome, repeat) -> None:
    monkeypatch.setenv(sw.RELEASE_UNSENT, "1")
    waited, was_repeat, raw = _two_alerts(outcome)
    assert waited and was_repeat is repeat
    counted = corr.EPISODE_REPEATS_KEY.format(rule=RULE, region="red_sea") in raw.d
    assert counted is repeat, "only a real repeat is counted"
    assert len(corr._unsettled_episodes) == (0 if repeat else 1)          # the second alert's own, still to be stored


def test_with_the_switch_off_nothing_waits() -> None:
    waited, was_repeat, _ = _two_alerts("save failed")
    assert not waited and was_repeat


def test_a_claim_that_is_never_settled_holds_the_next_alert_only_for_the_wait(monkeypatch) -> None:
    monkeypatch.setenv(sw.RELEASE_UNSENT, "1")
    monkeypatch.setattr(alert_dedup, "SAVE_WAIT_SEC", 0.1)
    waited, was_repeat, _ = _two_alerts("lost")
    assert waited and was_repeat

    async def alone():                                                    # an alert never waits for its own block
        redis = SimpleNamespace(raw=FakeRedis())
        monkeypatch.setattr(alert_dedup, "SAVE_WAIT_SEC", 30.0)
        assert await corr._episode_is_open(redis, RULE, "Red Sea") is False
        async with asyncio.timeout(1.0):
            return await corr._episode_is_open(redis, RULE, "Red Sea")
    assert asyncio.run(alone()) is True


@pytest.mark.parametrize("on", [True, False])
def test_an_alert_lost_to_an_error_after_the_claim_gives_the_region_back(monkeypatch, on) -> None:
    if on:
        monkeypatch.setenv(sw.RELEASE_UNSENT, "1")

    async def broken(*_a):
        raise RuntimeError("the counter is away")

    monkeypatch.setattr(corr, "_recurrence_count", broken)
    _rules(RULE)

    async def go():
        store = EventStore(InMemoryRedis(), _Db())
        store._redis = SimpleNamespace(raw=FakeRedis())
        dark, transfer = (_event(kind, ship, 0.9, region="Red Sea") for kind, ship in (("vessel_dark", "MMSI1"), ("vessel_sts", "MMSI2")))
        row = {"event_id": "t", "type": "vessel_sts", "source": "ais", "entity_id": "MMSI2", "headline": transfer.headline, "region": "Red Sea",
               "occurred_at_epoch": transfer.occurred_at.timestamp(), "anomaly_score": 0.9, "tags": []}

        async def recent(**_kw):
            return [row, {**row, "event_id": "s", "type": "vessel_spoof", "entity_id": "MMSI3", "headline": "position does not fit the track"}]
        store.get_recent = recent
        assert await corr.evaluate_dynamic_rules(dark, store) == []
        return store._redis.raw.d
    held = corr.EPISODE_KEY.format(rule=RULE, region="red_sea") in asyncio.run(go())
    assert held is not on
    assert ("correlation.episode_held_unsent" in quiet_failures.snapshot()) is not on, "the claim was made"
    assert not corr._unsettled_episodes


# ── A short-volume spike is not a price move ─────────────────────────────────

def test_a_short_volume_spike_stands_in_for_the_price_move_until_the_switch_is_on(monkeypatch) -> None:
    filing = _event("filing", "ACME", 0.8)
    move = _event("market_anomaly", "ACME", 0.9, age=3600)
    spike = move.model_copy(update={"event_id": "s", "source": "finra_short_volume", "tags": [corr.SHORT_VOLUME_TAG]})
    _rules(MOVE_RULE)
    assert _fired([spike], filing) == {MOVE_RULE}
    monkeypatch.setenv(sw.SHORT_VOLUME_NOT_A_MOVE, "1")
    assert _fired([spike], filing) == set()
    assert _fired([spike, move], filing) == {MOVE_RULE}, "a real move still counts"
    clause = {"exclude_tags": ["market_day"]}
    assert corr._excluded_tags(clause, {"rule_id": MOVE_RULE}) == ["market_day", corr.SHORT_VOLUME_TAG]
    assert corr._excluded_tags(clause, {"rule_id": "rule_other"}) == ["market_day"] and clause == {"exclude_tags": ["market_day"]}
    source = (corr.ROOT / "services/collector-filings/catalysts.py").read_text(encoding="utf-8")
    assert f'tags=["{corr.SHORT_VOLUME_TAG}"' in source


# ── The local model's window is known before its first prompt is sized ───────

class _Answer:
    status = 200

    def __init__(self, body):
        self.body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False

    async def json(self):
        return self.body


def _first_prompt(monkeypatch, model: str):
    """(characters of the first prompt after a restart, the paths Ollama was asked for before it was sent)."""
    asked, sent = [], []

    class Session:
        def get(self, url, **_kw):
            asked.append(url.rsplit("/", 1)[1])
            return _Answer({"models": [{"name": model}]})

        def post(self, url, **_kw):
            asked.append(url.rsplit("/", 1)[1])
            return _Answer({"model_info": {"qwen2.context_length": 8192}})

    async def infer(self, **kw):
        sent.append(len(kw["user_prompt"]))
        raise ollama.InferenceTimeout("stop here")

    monkeypatch.setenv("SCENARIO_MODEL", model)
    monkeypatch.setattr(ollama, "_MODEL_CTX_CACHE", {})
    monkeypatch.setattr(ollama, "OLLAMA_MAX_CTX", 8192)
    monkeypatch.setattr(ollama, "_permitted", lambda names: list(names))
    monkeypatch.setattr(ollama.OllamaClient, "infer", infer)

    class Db:
        async def query(self, *_a):
            return []

    gen = sg.ScenarioGenerator(Db())
    gen._get_session = Session
    asyncio.run(gen.generate(_cluster(), _context(_events(40)), []))
    return sent[0], asked


def test_the_first_local_prompt_is_sized_by_the_models_own_window(monkeypatch) -> None:
    size, asked = _first_prompt(monkeypatch, "qwen2.5:3b")
    assert "show" in asked
    learnt = sg._writer_prompt_chars("qwen2.5:3b", local=True)
    monkeypatch.setattr(ollama, "_MODEL_CTX_CACHE", {})
    assert sg._writer_prompt_chars("qwen2.5:3b", local=True) < size <= learnt


def test_a_hosted_writer_does_not_ask_ollama(monkeypatch) -> None:
    assert _first_prompt(monkeypatch, "groq/openai/gpt-oss-120b")[1] == []


# ── Lots of one stock on one day ─────────────────────────────────────────────

def _lot(member="A. Member", side="buy", day="2026-12-01"):
    return {"member": member, "side": side, "traded_date": day}


def test_lots_of_one_member_side_and_day_are_one_trade() -> None:
    assert ss.one_trade_per_day([_lot(), _lot(), _lot("a. member ", "purchase")]) == [_lot()]
    apart = [_lot(), _lot(side="sell"), _lot(day="2026-12-02"), _lot("B. Member")]
    assert ss.one_trade_per_day(apart) == apart
    unknown = [_lot(member=None), _lot(member=None), _lot(day=None), _lot(day=None)]
    assert ss.one_trade_per_day(unknown) == unknown
    two_lots = [_lot(), _lot()]
    assert ss.detect_policy_catalyst_convergence("ACME", congress_trades=two_lots)["convergence_score"] == 25.0
    assert ss.detect_policy_catalyst_convergence("ACME", congress_trades=ss.one_trade_per_day(two_lots))["convergence_score"] == 0.0


def test_a_lean_worked_out_with_another_disruption_score_is_a_record_of_its_own(monkeypatch) -> None:
    assert lr.version_now() == lr.LEAN_VERSION
    monkeypatch.setenv(switches.POLICY_LOTS_AS_ONE_TRADE, "1")
    assert lr.version_now() == lr.LEAN_VERSION, "the policy score has no vote in the lean"
    seen = set()
    for hazards, straits, levels, falls in itertools.product("01", repeat=4):
        monkeypatch.setenv(switches.STRAITS_ONLY_FALLS, falls)
        monkeypatch.setenv(switches.STRAITS_BELOW_NORMAL, levels)
        monkeypatch.setenv(switches.HAZARDS_NEED_ASSETS, hazards)
        monkeypatch.setenv(switches.STRAITS_NEED_TIES, straits)
        seen.add(lr.version_now())
    assert len(seen) == 16
    asked = []

    class Db:
        async def query(self, sql, *args):
            asked.append(args)
            return []

    asyncio.run(lean_log.lean_record(Db()))
    assert asked and all(a[0] == lr.version_now() for a in asked)
