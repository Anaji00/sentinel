"""Escalation (18 Dec 2026, reports/Four signal proposals pre-registration - 18 Dec.md, E).

Built, then switched off: it failed mark E2 on the four weeks of stored alerts to 17 Dec (about 44 escalations a weekday against
at most 10). These tests keep the switched-off code honest: the pure rules, the Redis path, and that it stays off by default."""
import asyncio
from datetime import datetime, timezone
from typing import Dict, List

import pytest

from shared.models.events import AlertTier, CorrelationCluster
from shared.utils import escalation as E

H = 3600.0


def test_three_distinct_families_inside_a_day_escalate_and_two_do_not() -> None:
    recs = [("A", "1", 0.0), ("B", "2", 1 * H), ("A", "3", 2 * H)]
    assert not E.escalates(recs, 3 * H)
    recs.append(("C", "4", 3 * H))
    assert E.escalates(recs, 3 * H)
    # Earliest alert per family, in arrival order.
    assert E.families(recs, 3 * H) == [("A", "1"), ("B", "2"), ("C", "4")]
    # A family whose last alert is older than 24 hours no longer counts (B at 1 h; A still has its 2 h alert).
    assert not E.escalates(recs, 25.5 * H)


def test_the_escalation_itself_and_unnamed_alerts_do_not_count() -> None:
    assert not E.counts(E.RULE_ID, E.RULE_NAME)
    assert not E.counts("rule_x", "")
    assert E.counts("rule_x", "Filing Then News on the Same Stock")
    # A cascade rule's appended subject is not a new family.
    assert E.family_of("Contagion (NVDA)") == E.family_of("Contagion (AMD)")


def test_members_round_trip_and_junk_is_skipped() -> None:
    assert E.parse(E.member("Fam | with bar", "cid-1").encode()) == ("Fam | with bar", "cid-1")
    assert E.parse(b"nothing") is None and E.parse(None) is None


def test_offline_escalates_once_a_subject_a_day() -> None:
    alerts = [("sivb", "r1", "One", 0.0), ("SIVB", "r2", "Two", 1 * H), ("SIVB", "r3", "Three", 2 * H),
              ("SIVB", "r4", "Four", 3 * H), ("WOLF", "r1", "One", 0.0), ("WOLF", "r2", "Two", 1 * H)]
    out = E.offline(alerts)
    assert [(s, at, f) for s, at, f in out] == [("SIVB", 2 * H, ["One", "Two", "Three"])]
    # A day later, three more families escalate again.
    later = [("SIVB", "r5", n, 30 * H + i * H) for i, n in enumerate(("Five", "Six", "Seven"))]
    assert len(E.offline(alerts + later)) == 2


class _Raw:
    def __init__(self, fail: bool = False) -> None:
        self.z: Dict[str, Dict[str, float]] = {}
        self.kv: Dict[str, str] = {}
        self.fail = fail

    async def zadd(self, key: str, mapping: Dict[str, float]) -> int:
        if self.fail:
            raise ConnectionError("down")
        self.z.setdefault(key, {}).update(mapping)
        return 1

    async def zremrangebyscore(self, key: str, lo: float, hi: float) -> int:
        self.z[key] = {m: s for m, s in self.z.get(key, {}).items() if not lo <= s <= hi}
        return 0

    async def expire(self, key: str, sec: int) -> bool:
        return True

    async def zrangebyscore(self, key: str, lo: float, hi: float, withscores: bool = False) -> List:
        return sorted(((m, s) for m, s in self.z.get(key, {}).items() if lo <= s <= hi), key=lambda x: x[1])

    async def set(self, key: str, val: str, nx: bool = False, ex: int = 0) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = val
        return True

    async def get(self, key: str):
        return None


class _Redis:
    def __init__(self, fail: bool = False) -> None:
        self.raw = _Raw(fail)


def _alert(rule: str, cid: str) -> CorrelationCluster:
    return CorrelationCluster(rule_id=rule.lower().replace(" ", "_"), rule_name=rule, description="SIVB fell", alert_tier=AlertTier.WATCH,
                              tags=["a"], entity_ids=["SIVB"], detected_at=datetime(2023, 3, 9, tzinfo=timezone.utc), correlation_id=cid,
                              event_ids=["e1"], trigger_event_id="e1", confidence_score=0.5)


def _run(corr, redis, rules, start: float = 1_000_000.0):
    published: List[CorrelationCluster] = []

    async def publish(c: CorrelationCluster) -> bool:
        published.append(c)
        return True

    async def go() -> List[bool]:
        return [await corr._maybe_escalate(redis, _alert(r, f"c{i}"), start + i * 60.0, publish) for i, r in enumerate(rules)]
    return asyncio.run(go()), published


@pytest.fixture
def corr(monkeypatch):
    from services.correlation import main as corr
    monkeypatch.setattr(corr, "ESCALATION", True)
    return corr


def test_it_is_off_unless_switched_on() -> None:
    from services.correlation import main as corr
    assert corr.ESCALATION is False
    fired, published = _run(corr, _Redis(), ["One", "Two", "Three"])
    assert fired == [False, False, False] and not published


def test_the_third_family_publishes_one_watch_escalation_once_a_day(corr) -> None:
    redis = _Redis()
    fired, published = _run(corr, redis, ["One", "Two", "One", "Three", "Four"])
    assert fired == [False, False, False, True, False]
    (esc,) = published
    assert esc.rule_id == E.RULE_ID and esc.alert_tier == AlertTier.WATCH          # ungraded: capped at WATCH
    assert esc.metrics_summary["escalation_families"] == ["One", "Two", "Three"]
    assert esc.metrics_summary["escalation_alert_ids"] == ["c0", "c1", "c3"]
    assert esc.correlation_id not in {"c0", "c1", "c3"} and "escalation" in esc.tags


def test_a_failed_redis_write_is_counted_and_nothing_escalates(corr, monkeypatch) -> None:
    seen = []
    monkeypatch.setattr(corr, "swallowed", lambda where, *a, **k: seen.append(where))
    fired, published = _run(corr, _Redis(fail=True), ["One", "Two", "Three"])
    assert fired == [False, False, False] and not published
    assert seen == ["correlation.escalation_records"] * 3
