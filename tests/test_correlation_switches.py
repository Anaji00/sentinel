"""The correlation fixes that wait for the owner (shared/utils/correlation_switches.py, 24 Dec 2026): off, the engine behaves as before and
counts what it loses; on, the loss is gone."""
import asyncio
import math
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.correlation import batch
from services.correlation import main as corr
from services.correlation.event_store import EventStore
from shared.models import NormalizedEvent
from shared.models.events import Entity
from shared.utils import block_prints, correlation_switches as sw, feed_lateness, quiet_failures
from tests.integration.market_scenarios import InMemoryRedis

ROOT = Path(__file__).resolve().parents[1]


class _Db:
    async def query(self, *_a):
        return []


def _event(kind: str, entity: str, score: float, tags=(), age: float = 0, source: str = "test", **extra) -> NormalizedEvent:
    return NormalizedEvent(event_id=str(uuid.uuid4()), type=kind, source=source, headline=extra.pop("headline", "h"),
                           occurred_at=datetime.now(timezone.utc) - timedelta(seconds=age), anomaly_score=score, tags=list(tags),
                           primary_entity=Entity(id=entity, name=entity, type="company"), **extra)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in sw.ALL:
        monkeypatch.delenv(name, raising=False)
    quiet_failures.reset()
    saved = dict(corr._dynamic_rules_cache)
    yield
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update(saved)


def _fires(rule_id: str, evidence, trigger) -> int:
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache[rule_id] = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == rule_id)

    async def go() -> int:
        store = EventStore(InMemoryRedis(), _Db())
        for e in evidence:
            await store.add_event(e)
        return len(await corr.evaluate_dynamic_rules(trigger, store))

    return asyncio.run(go())


def test_every_switch_is_off_until_it_is_set(monkeypatch) -> None:
    assert not any(sw.on(name) for name in sw.ALL)
    monkeypatch.setenv(sw.LATE_FEEDS, "1")
    assert [n for n in sw.ALL if sw.on(n)] == [sw.LATE_FEEDS]


# ── Feeds that are late by design ───────────────────────────────────────────

def test_an_options_print_is_refused_and_counted_until_the_switch_is_on(monkeypatch) -> None:
    late = _event("options_flow", "AAPL", 0.8, age=1200, source="alpaca_options")
    assert corr._is_stale(late, count=True) is True
    assert quiet_failures.snapshot()["correlation.stale_event"]["count"] == 1
    monkeypatch.setenv(sw.LATE_FEEDS, "1")
    assert corr._is_stale(late) is False


def test_a_backlog_of_the_same_feed_is_still_refused(monkeypatch) -> None:
    monkeypatch.setenv(sw.LATE_FEEDS, "1")
    now = datetime.now(timezone.utc)
    backlog = _event("options_flow", "AAPL", 0.8, age=1700, source="alpaca_options")
    assert corr._is_stale(backlog.model_copy(update={"collected_at": now - timedelta(seconds=1000)})) is True      # arrived long ago
    assert corr._is_stale(_event("options_flow", "AAPL", 0.8, age=1900, source="alpaca_options")) is True          # older than its delay
    assert corr._is_stale(_event("market_anomaly", "AAPL", 0.8, age=1000, source="alpaca")) is True                # a feed with no delay
    assert corr._is_stale(_event("equity_block", "AAPL", 0.8, age=1200, source="alpaca_extended_hours")) is False


def test_the_delays_are_the_ones_the_collectors_wait() -> None:
    options = (ROOT / "services/collector-tradfi/main.py").read_text(encoding="utf-8")
    delay = math.prod(int(n) for n in re.search(r"^OPTION_FEED_DELAY_SEC = ([\d *]+)", options, re.M).group(1).split("*"))
    assert feed_lateness.FEED_DELAY_SEC["alpaca_options"] == delay
    prints = (ROOT / "services/collector-tradfi/extended_prints.py").read_text(encoding="utf-8")
    source = re.search(r'^SOURCE = "(\w+)"', prints, re.M).group(1)
    assert feed_lateness.FEED_DELAY_SEC[source] == block_prints.SIP_DELAY.total_seconds()


def test_a_late_radar_bar_has_a_switch_of_its_own(monkeypatch) -> None:
    late = _event("market_anomaly", "AAPL", 0.8, age=1500, source="alpaca_quant_radar")
    monkeypatch.setenv(sw.LATE_FEEDS, "1")                                  # turned on for options and extended hours; says nothing of the radar
    assert corr._is_stale(late) is True
    assert "alpaca_quant_radar" not in feed_lateness.admitted_sql(900, True)
    monkeypatch.setenv(sw.LATE_FEEDS, "0")
    monkeypatch.setenv(sw.LATE_RADAR, "1")
    assert corr._is_stale(late) is False
    assert corr._is_stale(_event("options_flow", "AAPL", 0.8, age=1200, source="alpaca_options")) is True
    assert "WHEN 'alpaca_quant_radar' THEN 1800" in feed_lateness.admitted_sql(900, False, True)
    radar = (ROOT / "services/collector-radar/main.py").read_text(encoding="utf-8")
    assert "MAX_LIVE_BAR_AGE = timedelta(minutes=30)" in radar              # the delay above plus the ordinary fifteen minutes


# ── The join before the cut ─────────────────────────────────────────────────

def _news_and_crowd():
    trigger = _event("headline", "TSLA", 0.9, ["news", "exposes:TSLA"], source="reuters", named_entities=["TSLA"])
    crowd = [_event("equity_block" if i % 2 else "market_anomaly", f"N{i}", 0.9, ["tradfi"], age=i) for i in range(60)]
    own = [_event("equity_block", "TSLA", 0.6, ["tradfi", "tsla"], age=600, source="finnhub"),
           _event("market_anomaly", "TSLA", 0.6, ["tradfi", "tsla"], age=600, source="candles")]
    return trigger, crowd, own


def test_stronger_unrelated_rows_no_longer_hide_the_ones_that_join(monkeypatch) -> None:
    trigger, crowd, own = _news_and_crowd()
    rule = "rule_news_financial_impact"
    assert _fires(rule, own, trigger) == 1
    assert _fires(rule, [*crowd, *own], trigger) == 0
    assert quiet_failures.snapshot()["correlation.join_lost_to_cut"]["count"] == 1
    monkeypatch.setenv(sw.JOIN_BEFORE_CUT, "1")
    assert _fires(rule, [*crowd, *own], trigger) == 1
    assert _fires(rule, crowd, trigger) == 0


def test_the_row_filter_never_refuses_what_the_join_accepts() -> None:
    """It only chooses which rows are kept, so for every shipped clause it must agree with the join applied afterwards."""
    trigger, crowd, own = _news_and_crowd()
    rows = [{"event_id": str(e.event_id), "type": e.type.value, "entity_id": e.primary_entity.id, "entity_name": e.primary_entity.name,
             "tags": e.tags, "named_entities": e.named_entities, "move_pct": None} for e in [*crowd[:4], *own]]
    for rule in corr.SHIPPED_RULES:
        for clause in rule["correlations"]:
            if clause.get("move_down") or clause.get("peer_of") or clause.get("other_entity"):
                continue                          # applied by the evaluator, outside the join
            keep = corr._row_filter(clause, rule, trigger, "TSLA")
            for row in rows:
                if keep is not None and corr._apply_join_requirement([row], clause, rule, trigger):
                    assert keep(row), (rule["rule_id"], row)


# ── One label set at a time ─────────────────────────────────────────────────

def test_labels_are_not_pooled_across_events() -> None:
    planned = _event("insider_trade", "ACME", 0.9, ["open_market_sale", "planned_10b5_1"])
    unplanned = _event("insider_trade", "ACME", 0.5, ["open_market_sale"])
    weaker_copy = _event("insider_trade", "ACME", 0.4, ["open_market_sale"])
    pooled = batch.merge([planned, unplanned])
    assert set(next(iter(pooled.values())).tags) == {"open_market_sale", "planned_10b5_1"} and len(pooled) == 1
    sets = batch.by_labels([planned, unplanned, weaker_copy])
    assert list(sets) == list(pooled)
    assert next(iter(sets.values())) == [planned, unplanned]


def test_a_call_and_a_buy_do_not_become_a_call_buy() -> None:
    call = _event("options_flow", "ACME", 0.9, ["call"])
    buy = _event("options_flow", "ACME", 0.5, ["opening", "buy"])
    assert set(batch.merge([call, buy])["ACME_options_flow"].tags) == {"call", "opening", "buy"}
    assert not any({"call", "opening", "buy"} <= set(e.tags) for e in batch.by_labels([call, buy])["ACME_options_flow"])


def test_stories_stay_separate_and_label_sets_are_bounded() -> None:
    assert len(batch.merge([_event("headline", "ACME", 0.5), _event("headline", "ACME", 0.6)])) == 2
    many = [_event("market_anomaly", "ACME", i / 100, [f"t{i}"]) for i in range(20)]
    kept = batch.by_labels(many)["ACME_market_anomaly"]
    assert len(kept) == batch.MAX_LABEL_SETS and kept[0].tags == ["t19"]
    assert quiet_failures.snapshot()["correlation.batch.label_sets"]["count"] == 1


def test_a_weak_event_that_a_rule_asks_for_by_label_survives_the_limit() -> None:
    rule = "rule_event_opportunistic_insider_buy"
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache[rule] = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == rule)
    sales = [_event("insider_trade", "ACME", 0.9 - i / 100, ["open_market_sale", f"t{i}"]) for i in range(12)]
    buy = _event("insider_trade", "ACME", 0.3, ["open_market_buy", "insider_opportunistic"])
    kept = batch.by_labels([*sales, buy], corr._trigger_labels())["ACME_insider_trade"]
    assert len(kept) == batch.MAX_LABEL_SETS and kept[0] is sales[0] and kept[-1] is buy
    assert quiet_failures.snapshot()["correlation.batch.label_sets"]["count"] == 1


class _Counters:
    """The window's own commands, plus the plain counters behind the repeat count and the hourly tier budget."""

    def __init__(self, window) -> None:
        self._window, self.values = window, {}

    def __getattr__(self, name):
        return getattr(self._window, name)

    async def get(self, key):
        return self.values.get(key)

    async def incr(self, key):
        self.values[key] = self.values.get(key, 0) + 1
        return self.values[key]

    async def expire(self, *_a):
        return True

    def pipeline(self):
        pipe = self._window.pipeline()
        pending = []
        pipe.incr = pending.append
        pipe.expire = lambda *_a: None
        window_execute = pipe.execute

        async def execute():
            if not pending:
                return await window_execute()
            return [await self.incr(key) for key in pending]

        pipe.execute = execute
        return pipe


def test_one_batch_counts_as_one_firing_however_many_label_sets_it_holds() -> None:
    """The repeat count, the hourly tier budget and the confidence of the next alert are those of one event."""
    rule = "rule_financial_block_volume_spike"
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache[rule] = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == rule)

    async def go(sets: int):
        redis = InMemoryRedis()
        redis.raw = _Counters(redis.raw)
        store = EventStore(redis, _Db())
        for e in (_event("options_flow", "ACME", 0.9, ["call"], age=600), _event("insider_trade", "ACME", 0.9, ["x"], age=600)):
            await store.add_event(e)
        confidence = []
        for _ in range(4):
            prints = [_event("equity_block", "ACME", 0.8 - i / 100, ["tradfi", f"t{i}"]) for i in range(sets)]
            alerts = await corr._alerts_of_batch(prints, store)
            assert [t for t, _c in alerts] == prints[:1]
            confidence.append(alerts[0][1].confidence_score)
        return confidence, {k: v for k, v in redis.raw.values.items() if rule in k}

    one, several = asyncio.run(go(1)), asyncio.run(go(5))
    assert several == one
    assert one[1][corr.RECURRENCE_KEY.format(rule=rule, entity="ACME")] == 4 and set(one[1].values()) == {4}


def test_a_rule_that_only_a_later_label_set_satisfies_still_fires() -> None:
    rule = "rule_event_opportunistic_insider_buy"
    fired = []

    async def evaluate(event, _store, rules=None):
        fired.append([r["rule_id"] for r in rules])
        wanted = [r for r in rules if r["rule_id"] == "always" or "insider_opportunistic" in event.tags]
        return [type("C", (), {"rule_id": r["rule_id"]})() for r in wanted]

    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update({"always": {"rule_id": "always"}, rule: {"rule_id": rule}})
    sale = _event("insider_trade", "ACME", 0.9, ["open_market_sale"])
    buy = _event("insider_trade", "ACME", 0.3, ["insider_opportunistic"])
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(corr, "evaluate_dynamic_rules", evaluate)
        alerts = asyncio.run(corr._alerts_of_batch([sale, buy], None))
    assert fired == [["always", rule], [rule]]
    assert [(t, c.rule_id) for t, c in alerts] == [(sale, "always"), (buy, rule)]


# ── One cause ───────────────────────────────────────────────────────────────

def test_one_members_story_explains_a_sector_wave(monkeypatch) -> None:
    wave = _event("market_anomaly", "XLE", 0.8, ["sector_wave", "exposes:XOM", "exposes:CVX"], named_entities=["XOM", "CVX"])
    story = _event("headline", "XOM", 0.8, ["news"], age=600, source="reuters", named_entities=["XOM"], headline="XOM cuts guidance")
    other = _event("headline", "ZZZ", 0.8, ["news"], age=600, source="reuters", named_entities=["ZZZ"], headline="ZZZ news")
    rule = "rule_trial_sector_wave_cause"
    assert _fires(rule, [story], wave) == 0
    monkeypatch.setenv(sw.ONE_CAUSE_ENOUGH, "1")
    assert _fires(rule, [story], wave) == 1
    assert _fires(rule, [other], wave) == 0
