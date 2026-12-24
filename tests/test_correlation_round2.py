"""The second round of correlation-layer recommendations (24 Dec 2026): dated events, the cascade's clock, one read of the window for a
batch, unsent alerts' blocks, the shadow ranking score, and counts that say which code made them."""
import asyncio
import json
import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import yaml

from services.correlation import main as corr
from services.correlation import statistical_discovery as sd
from services.correlation.cascade import GeopoliticalCascadeEngine
from services.correlation.event_store import EventStore
from shared.models import NormalizedEvent
from shared.utils import alert_facts, code_version, collection_switches as cs, correlation_switches as sw, feed_lateness as fl, one_story, quiet_failures
from shared.utils import alert_shadow_rank as sr
from shared.utils import public_event_bridge as peb
from tests.integration.market_scenarios import InMemoryRedis
from tests.test_correlation_switches import ROOT, _Db, _event


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in sw.ALL:
        monkeypatch.delenv(name, raising=False)
    quiet_failures.reset()
    saved = dict(corr._dynamic_rules_cache)
    yield
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update(saved)


def _rules(*ids):
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update({r["rule_id"]: r for r in corr.SHIPPED_RULES if r["rule_id"] in ids})


def _red_flag(days_ago: int = 1) -> NormalizedEvent:
    """As the bridge sends it, through the same envelope enrichment reads."""
    filed = datetime.now(timezone.utc).date() - timedelta(days=days_ago)
    _topic, _key, raw = peb.build_sec_red_flag_emissions([{"accession": "0001-26-1", "ticker": "ACME", "form": "NT 10-K", "severity": "high",
                                                           "flag_type": "late_filing", "filed_date": filed, "summary": "cannot file on time"}])[0]
    return NormalizedEvent.model_validate(json.loads(json.dumps(raw["raw_payload"]["normalized_event"])))


# ── Events that carry only a day ─────────────────────────────────────────────

def test_a_red_flag_is_refused_until_its_switch_is_on_and_then_dated_by_its_arrival(monkeypatch) -> None:
    flag = _red_flag()
    assert corr._is_stale(corr._as_known(flag))
    monkeypatch.setenv(sw.DATED_RELEASES, "1")
    assert corr._as_known(flag) is flag                       # the other switch does not admit it
    monkeypatch.setenv(sw.DATED_RED_FLAGS, "1")
    seen = corr._as_known(flag)
    assert not corr._is_stale(seen) and seen.occurred_at == flag.collected_at and fl.DATE_ONLY_TAG in seen.tags
    assert flag.occurred_at.hour == 0 and fl.DATE_ONLY_TAG not in flag.tags


def test_old_flags_backlogs_and_events_with_a_real_time_are_left_alone(monkeypatch) -> None:
    monkeypatch.setenv(sw.DATED_RED_FLAGS, "1")
    assert corr._is_stale(corr._as_known(_red_flag(days_ago=5)))
    waited = _red_flag().model_copy(update={"collected_at": datetime.now(timezone.utc) - timedelta(hours=2)})
    assert corr._is_stale(corr._as_known(waited))
    timed = _event("filing", "ACME", 0.8, source="sec_red_flags", age=5)
    assert corr._as_known(timed.model_copy(update={"occurred_at": timed.occurred_at.replace(minute=7)})).tags == []
    other = _event("filing", "ACME", 0.8, source="sec_edgar").model_copy(update={"occurred_at": _red_flag().occurred_at})
    assert corr._as_known(other) is other


def test_the_stamps_are_the_ones_the_collectors_write() -> None:
    source = (ROOT / "services/collector-filings/catalysts.py").read_text(encoding="utf-8")
    assert '"%Y%m%d").replace(hour=22, tzinfo=timezone.utc)' in source and 'source="finra_short_volume"' in source
    assert "datetime.combine(approval[\"date\"], datetime.min.time(), tzinfo=timezone.utc)" in source and 'source="openfda"' in source
    assert fl.DATED_RELEASES == {"openfda": 0, "finra_short_volume": 22} and _red_flag().source in fl.DATED_RED_FLAGS


def _fired(evidence, trigger):
    async def go():
        store = EventStore(InMemoryRedis(), _Db())
        for e in evidence:
            await store.add_event(e)
        return {c.rule_id for c in await corr.evaluate_dynamic_rules(trigger, store)}
    return asyncio.run(go())


def test_a_flag_explains_a_later_fall_but_never_says_what_came_before_it(monkeypatch) -> None:
    monkeypatch.setenv(sw.DATED_RED_FLAGS, "1")
    flag = corr._as_known(_red_flag())
    fall = _event("market_anomaly", "ACME", 0.9, financial_data={"ticker": "ACME", "price": 90.0, "change_pct_day": -10.0})
    assert corr.event_move_pct(fall)
    _rules("rule_trial_shock_after_filing", "rule_trial_move_before_filing")
    assert _fired([flag], fall) == {"rule_trial_shock_after_filing"}
    # The filing may have been made at eight and read at five: a fall between the two did not come before it.
    earlier = fall.model_copy(update={"occurred_at": fall.occurred_at - timedelta(hours=1)})
    assert _fired([earlier], flag) == set()
    timed = flag.model_copy(update={"tags": [t for t in flag.tags if t != fl.DATE_ONLY_TAG]})
    assert _fired([earlier], timed) == {"rule_trial_move_before_filing"}
    row = {"occurred_at_epoch": 200.0, "tags": [fl.DATE_ONLY_TAG]}
    assert corr._apply_temporal_constraint([row], {"follows_trigger": True}, 100.0) == []
    assert corr._apply_temporal_constraint([{**row, "tags": []}], {"follows_trigger": True}, 100.0)


def test_one_switch_covers_the_flag_with_a_time_and_the_one_without_and_no_other_record(monkeypatch) -> None:
    assert sw.DATED_RED_FLAGS == cs.RED_FLAGS_LIVE == "RED_FLAGS_LIVE"
    monkeypatch.setenv("RED_FLAGS_LIVE", "1")
    assert not cs.on(cs.BRIDGE_LIVE_TIMES) and not sw.on(sw.LATE_RADAR) and not sw.on(sw.DATED_RELEASES)
    # The filings collector's copy has the SEC's own time, which stays: a fall before it did come before it.
    accepted = datetime.now(timezone.utc) - timedelta(minutes=3)
    [(_t, _k, raw)] = peb.build_sec_red_flag_emissions([{"accession": "a-1", "ticker": "ACME", "form": "8-K", "filed_date": accepted,
                                                       "flag_type": "restatement", "severity": "high"}])
    live = NormalizedEvent.model_validate(raw["raw_payload"]["normalized_event"])
    assert corr._as_known(live) is live and not corr._is_stale(live)


def test_a_flagged_8k_read_late_is_kept_with_the_secs_own_time(monkeypatch) -> None:
    now = datetime.now(timezone.utc)

    def flag(accepted_ago, arrived_ago=timedelta(0), source="sec_red_flags"):
        return _event("filing", "ACME", 0.8, tags=["sec_red_flag"], source=source).model_copy(
            update={"occurred_at": now - accepted_ago - timedelta(microseconds=7), "collected_at": now - arrived_ago})

    late = flag(timedelta(hours=2))
    assert corr._is_stale(late)
    monkeypatch.setenv(sw.DATED_RED_FLAGS, "1")
    assert not corr._is_stale(late) and corr._as_known(late) is late
    assert corr._is_stale(flag(timedelta(days=4))) and corr._is_stale(flag(timedelta(hours=2), timedelta(hours=1)))
    assert corr._is_stale(flag(timedelta(hours=2), source="sec_edgar"))
    # The order is still known: a fall after the filing follows it, one before it came first.
    _rules("rule_trial_shock_after_filing", "rule_trial_move_before_filing")
    fall = _event("market_anomaly", "ACME", 0.9, financial_data={"ticker": "ACME", "price": 90.0, "change_pct_day": -10.0})
    assert _fired([late], fall) == {"rule_trial_shock_after_filing"}
    assert _fired([fall], late) == set()
    assert _fired([fall.model_copy(update={"occurred_at": now - timedelta(hours=3)})], late) == {"rule_trial_move_before_filing"}


def test_a_flagged_filing_is_one_observation_and_not_two_sources() -> None:
    filing = {"event_id": "f", "type": "filing", "source": "sec_edgar", "entity_id": "ACME", "occurred_at_epoch": 1000.0, "headline": "8-K"}
    flag = {**filing, "event_id": "r", "source": "sec_red_flags", "headline": "restatement"}
    assert corr._independent_support([filing, flag]) == corr._independent_support([filing]) == 1.0
    assert [s.best["event_id"] for s in one_story.stories([flag, filing])] == ["f"]
    for other in ({**flag, "occurred_at_epoch": 2000.0}, {**flag, "entity_id": "OTHER"}):
        assert corr._independent_support([filing, other]) == 2.0
    assert one_story.one_filing([flag]) == [flag]


def test_an_arrival_time_is_not_given_as_minutes_on_the_alert() -> None:
    assert alert_facts._epoch({"occurred_at_epoch": 1_790_000_123.0, "tags": []}) is not None
    assert alert_facts._epoch({"occurred_at_epoch": 1_790_000_123.0, "tags": [fl.DATE_ONLY_TAG]}) is None


def test_a_dated_copy_does_not_stand_in_for_the_timed_filing() -> None:
    _rules("rule_trial_move_before_filing")
    assert fl.DATE_ONLY_TAG in corr._trigger_labels()["filing"]


# ── The cascade's clock ──────────────────────────────────────────────────────

def _cascade(kind, at, i=0):
    return _event(kind, f"V{i}", 0.9, region="Taiwan Strait").model_copy(update={"occurred_at": at})


def test_a_cascade_counts_the_hour_in_which_its_events_happened(monkeypatch) -> None:
    now = datetime.now(timezone.utc)
    pair = [_cascade("vessel_dark", now), _cascade("flight_dark", now - timedelta(minutes=80), 1)]

    def fires(events):
        engine = GeopoliticalCascadeEngine(window_seconds=3600)
        return [bool(engine.ingest_event(e)) for e in events]

    assert fires(pair) == [False, True]                       # read together, so counted together
    monkeypatch.setenv(sw.CASCADE_EVENT_TIME, "1")
    assert fires(pair) == [False, False] and fires(pair[::-1]) == [False, False]
    assert fires([pair[0], _cascade("flight_dark", now - timedelta(minutes=20), 2)]) == [False, True]


# ── One read of the window for a batch ───────────────────────────────────────

class _Raw:
    def __init__(self, members):
        self.members, self.reads, self.broken = members, 0, False

    async def zrange(self, _key, _hi, lo, *, offset, num, **_kw):
        if offset == 0:
            self.reads += 1
        if self.broken:
            raise ConnectionError("down")
        await asyncio.sleep(0)
        return [(m, s) for m, s in sorted(self.members, key=lambda r: (-r[1], r[0])) if s >= lo][offset:offset + num]


class _Redis:
    def __init__(self, members=()):
        self.raw = _Raw(list(members))

    async def zadd(self, _key, rows):
        self.raw.members += list(rows.items())


def _member(i, kind, age_h, score):
    return (json.dumps({"event_id": f"e{i}", "type": kind, "anomaly_score": score, "tags": [f"t{i % 3}"], "region": None, "entity_id": f"S{i % 5}"}),
            time.time() - age_h * 3600)


def test_one_read_answers_every_clause_as_separate_reads_did(monkeypatch) -> None:
    from services.correlation import event_store as es
    monkeypatch.setattr(es, "RECENT_WINDOW_SCAN_BATCH", 7)
    members = [_member(i, ("headline", "filing", "options_flow")[i % 3], i * 0.7, (0.3, 0.6, 0.6, 0.9)[i % 4]) for i in range(80)]
    clauses = [dict(event_types=["headline"], hours=48), dict(event_types=["headline", "filing"], hours=6, min_anomaly=0.5),
               dict(event_types=["options_flow"], hours=24, entity_id="S2"), dict(event_types=["filing"], tags=["t1"], hours=24, limit=3),
               dict(event_types=["headline"], hours=1), dict(event_types=["filing"], hours=48, before_epoch=time.time() - 9 * 3600)]

    async def go():
        store = EventStore(_Redis(members), None)
        apart = [await store.get_recent(**c) for c in clauses]
        assert store._redis.raw.reads == len(clauses)
        with store.one_window():
            assert await asyncio.gather(*[store.get_recent(**c) for c in clauses]) == apart
            assert store._redis.raw.reads == len(clauses) + 1
            # One rule's change to a row does not reach the next rule.
            (await store.get_recent(**clauses[0]))[0]["type"] = "changed"
            assert await store.get_recent(**clauses[0]) == apart[0]
        await store.get_recent(**clauses[0])
        assert store._redis.raw.reads == len(clauses) + 2     # outside the block nothing old is reused
        assert any(apart)
    asyncio.run(go())


def test_an_event_added_meanwhile_is_seen_and_a_failed_read_is_tried_again() -> None:
    async def go():
        store = EventStore(_Redis([_member(1, "headline", 1, 0.6)]), None)
        with store.one_window():
            assert len(await store.get_recent(["headline"])) == 1
            await store.add_event(_event("headline", "ACME", 0.8))
            assert len(await store.get_recent(["headline"])) == 2
        with store.one_window():
            store._redis.raw.broken = True
            assert await store.get_recent(["headline"]) == []
            store._redis.raw.broken = False
            assert len(await store.get_recent(["headline"])) == 2
    asyncio.run(go())


# ── Blocks held by alerts nobody received ────────────────────────────────────

def test_a_region_is_given_back_only_with_the_switch(monkeypatch) -> None:
    deleted = []

    class Raw:
        async def delete(self, key):
            deleted.append(key)

    rule = next(iter(corr.EPISODE_RULES))
    redis = SimpleNamespace(raw=Raw())
    asyncio.run(corr._release_unsent(redis, rule, "Hormuz"))
    asyncio.run(corr._release_unsent(redis, "rule_without_a_block", "Hormuz"))
    assert not deleted and quiet_failures.snapshot()["correlation.episode_held_unsent"]["count"] == 1
    monkeypatch.setenv(sw.RELEASE_UNSENT, "1")
    asyncio.run(corr._release_unsent(redis, rule, "Hormuz"))
    assert deleted == [corr.EPISODE_KEY.format(rule=rule, region=corr._episode_region("Hormuz"))]


# ── Replays add nothing to the live counters ─────────────────────────────────

def test_a_replay_is_not_counted_as_a_live_loss() -> None:
    _rules("rule_news_financial_impact")
    noise = _event("headline", "AI", 0.9, tags=["news"])
    store = EventStore(InMemoryRedis(), _Db())
    asyncio.run(corr.evaluate_dynamic_rules(noise, store, matched=[]))
    assert not quiet_failures.snapshot()
    asyncio.run(corr.evaluate_dynamic_rules(noise, store))
    assert "correlation.non_company_subject" in quiet_failures.snapshot()


# ── The shadow score ─────────────────────────────────────────────────────────

def test_the_score_is_the_registered_one() -> None:
    assert sr.score(0, 4, {"distinct_events": 9, "gap_minutes": 0}) == 1.0
    assert sr.score(4, 4, {"distinct_events": 0, "gap_minutes": -3000}) == 0.0
    assert sr.score(2, 4, {"distinct_events": 2, "gap_minutes": None}) == round(0.25 + 0.15 + 0.1, 4)
    assert sr.score(0, 3, {"distinct_events": 9}) is None and sr.score(0, 4, None) is None
    text = (ROOT / "reports/Shadow ranking pre-registration - 24 Dec.md").read_text(encoding="utf-8")
    assert f"{sr.W_RARE} x rarity + {sr.W_SEPARATE} x separate events + {sr.W_CLOSE} x closeness" in text
    assert (sr.MIN_ALERTS, sr.MIN_DATES, sr.PASS_T, sr.MAX_SESSIONS) == (6, 20, 1.65, 60)


def test_the_comparison_is_read_once_and_only_at_twenty_dates() -> None:
    def day(n, edge):
        # The two scores rank six alerts in opposite orders; the shadow's first two moved more by `edge`.
        return [(date(2027, 2, 1) + timedelta(days=n), f"{n}-{i}", 1 - i / 10, i / 10, 1.0 + (edge + n % 3 / 10 if i < 2 else 0)) for i in range(6)]

    rows = [r for n in range(19) for r in day(n, 1.0)]
    assert sr.compare(rows)["passed"] is None and sr.compare(rows)["dates"] == 19
    assert sr.compare(rows + day(19, 1.0)[:5])["dates"] == 19              # five alerts are too few for a third
    rows += day(19, 1.0)
    first = sr.compare(rows)
    assert first["passed"] and first["difference"] == pytest.approx(1.095, abs=0.01)
    later = sr.compare(rows + [r for n in range(20, 40) for r in day(n, -5.0)])
    assert later["difference"] == first["difference"]                      # later dates do not change the reading
    assert sr.compare([(d, i, c, s, m) for d, i, s, c, m in rows])["passed"] is False


def test_nothing_that_ranks_filters_or_sizes_reads_the_score() -> None:
    users = {p.relative_to(ROOT).as_posix() for folder in ("services", "shared", "scripts") for p in (ROOT / folder).rglob("*.py")
             if "alert_shadow_rank" in (text := p.read_text(encoding="utf-8", errors="ignore")) or "shadow_score " in text or '"shadow_score"' in text}
    assert users == {"services/correlation/rarity_job.py", "shared/utils/alert_shadow_rank.py", "scripts/alert_shadow_rank_report.py", "shared/db/migrate.py"}


# ── Which code made a count ──────────────────────────────────────────────────

def test_the_version_follows_the_rule_and_the_code() -> None:
    rule = corr.SHIPPED_RULES[0]
    same = {**rule, "description": "other words", "expires_at": 1}
    changed = {**rule, "conditions": {**(rule.get("conditions") or {}), "min_anomaly": 0.99}}
    assert code_version.of_rule(rule) == code_version.of_rule(same) != code_version.of_rule(changed)
    assert all((ROOT / name).is_file() for name in code_version.MATCHING_FILES)


# ── Statistical discovery ────────────────────────────────────────────────────

def test_a_monthly_release_is_never_paired_with_five_minute_prices() -> None:
    engine = sd.StatisticalDiscoveryEngine()

    async def go():
        assert not [p for p in await engine.build_candidate_pairs() if any(t.startswith("MACRO:") for t in p)]
        asked = []

        async def aligned(a, b, limit=120):
            asked.append((a, b))
            return [], []

        async def pairs():
            return [("MACRO:CPI", "TLT"), ("NVDA", "TSM")]

        engine.build_candidate_pairs, engine.fetch_aligned_pair = pairs, aligned
        await engine.discover_pairwise_correlations()
        assert asked == [("NVDA", "TSM")]
    asyncio.run(go())


def test_a_sectors_moves_are_placed_at_their_own_bars(monkeypatch) -> None:
    monkeypatch.setenv(sw.PUBLISH_SECTOR_HAWKES, "1")
    engine, t0 = sd.StatisticalDiscoveryEngine(), datetime(2026, 12, 22, 15, tzinfo=timezone.utc)
    jump = {etf: (10 if etf == "XLK" else 12) for etf in sd.SECTOR_ETF_MAP.values()}

    async def timed(etf, limit=100):
        # XLK has no bars after the jump for an hour, which counting back from now hid.
        bars = [(t0 + timedelta(minutes=5 * (i + (12 if etf == "XLK" and i > 10 else 0))), 100.0 if i < jump[etf] else 110.0) for i in range(30)]
        return bars

    async def on(_name, **_kw):
        return True

    seen = {}
    engine.fetch_timed_series, engine.flags.is_enabled = timed, on
    monkeypatch.setattr(engine.sector_hawkes, "fit", lambda streams, T: seen.update(streams) or {})
    asyncio.run(engine.discover_sector_hawkes_contagion())
    assert seen["Technology"] == [0.0] and seen["Energy"] == [600.0]


# ── The migrator ─────────────────────────────────────────────────────────────

def test_the_migrator_runs_the_checked_out_steps_and_database_users_wait_for_it() -> None:
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    assert "./shared:/app/shared:ro" in services["migrator"]["volumes"]
    for name in ("correlation", "reasoning", "collector-radar", "collector-social"):
        assert services[name]["depends_on"]["migrator"] == {"condition": "service_completed_successfully"}, name
