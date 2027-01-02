"""Which news briefs Telegram gets under BRIEFS_BEST_FIRST, and one message a story between them and breaking news (2 Jan 2027)."""
import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

import pytest

from services.alert_manager import main as am
from shared.models import AlertTier, CorrelationCluster
from shared.utils import brief_messages as bm
from shared.utils import breaking_news as bn


class _Raw:
    """The few Redis calls used here."""

    def __init__(self) -> None:
        self.kv: Dict[str, Any] = {}
        self.z: Dict[str, Dict[str, float]] = {}

    async def exists(self, k: str) -> bool:
        return k in self.kv

    async def get(self, k: str) -> Any:
        return self.kv.get(k)

    async def set(self, k: str, v: Any, ex: int = 0) -> None:
        self.kv[k] = v

    async def zadd(self, k: str, m: Dict[str, float]) -> None:
        self.z.setdefault(k, {}).update(m)

    async def expire(self, k: str, s: int) -> None:
        return None

    async def zremrangebyscore(self, k: str, lo: str, hi: float) -> None:
        self.z[k] = {m: s for m, s in self.z.get(k, {}).items() if s > hi}

    async def zrange(self, k: str, a: int, b: int) -> List[str]:
        return sorted(self.z.get(k, {}), key=self.z[k].get) if k in self.z else []


@pytest.fixture
def desk(monkeypatch: pytest.MonkeyPatch) -> Any:
    class Redis:
        raw = _Raw()

    Redis.raw = _Raw()
    mgr = am.AlertManager(None, None, Redis())                     # type: ignore[arg-type]
    mgr.sent = []

    async def send(text: str) -> bool:
        mgr.sent.append(text)
        return True

    async def nothing(*a: Any, **k: Any) -> None:
        return None

    async def yes(rule: str) -> bool:
        return True

    monkeypatch.setattr(am, "WEBHOOK_URL", None)
    monkeypatch.setattr(am, "add_reading", nothing)
    monkeypatch.setattr(am, "read_locally", nothing)
    for name, f in (("_send_telegram", send), ("_check_rate_limit", yes), ("_record_alert_sent", nothing), ("_record_alert", nothing)):
        monkeypatch.setattr(mgr, name, f)
    monkeypatch.setattr(mgr._records, "of", nothing)
    return mgr


def _brief(headline: str, severity: int = 4, run: str = "intel_1") -> Dict[str, Any]:
    return {"agent": "knowledge_graph_engine", "agent_run_id": run, "computed_severity": severity, "story_headline": headline,
            "brief": {"headline": headline, "headline_summary": headline, "severity": severity}}


def _breaking(headline: str, rule: str = bn.RULE_ID) -> CorrelationCluster:
    return CorrelationCluster(correlation_id="c-1", rule_id=rule, rule_name=bn.RULE_NAME, alert_tier=AlertTier.ALERT, trigger_event_id="e-1",
                              description="d", summary_headline=f"Breaking: {headline}", supporting_headlines=[headline], entity_ids=["story:abc"],
                              detected_at=datetime.now(timezone.utc))


SUBJECTS = ("copper mine", "dairy farm", "rail depot", "opera house", "paper mill", "ferry line", "wheat silo", "chip plant", "gold vault", "cable firm",
            "solar park", "tyre maker", "coal barge", "drug lab", "fish market", "steel works", "toy shop", "data centre")


def _stories(n: int) -> List[str]:
    return [f"Owner {s.split()[0]} {s.split()[1]} bankrupt" for s in SUBJECTS[:n]]


def test_off_every_brief_of_severity_three_is_sent_once_a_run(desk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BRIEFS_BEST_FIRST", raising=False)
    for b in (_brief("Port shut", 3, "a"), _brief("Bank fails", 4, "a"), _brief("Port shut", 3, "b")):
        asyncio.run(desk.handle_intel_brief(b))
    asyncio.run(desk.handle_correlation(_breaking("Port shut")))
    assert len(desk.sent) == 3 and am.STORIES_TOLD_KEY not in desk._redis.raw.z


def test_on_only_severe_briefs_go_out_and_two_of_one_second_both_do(desk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    for b in (_brief("Port shut", 3), _brief("Bank fails", 4), _brief("Tanker seized", 5)):
        asyncio.run(desk.handle_intel_brief(b))
    assert len(desk.sent) == 2


def test_the_day_holds_twelve_and_three_more_of_the_gravest(desk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    for h in _stories(14):
        asyncio.run(desk.handle_intel_brief(_brief(h)))
    assert len(desk.sent) == 12
    for h in _stories(18)[14:]:
        asyncio.run(desk.handle_intel_brief(_brief(h, 5)))
    assert len(desk.sent) == 15
    later = time.time() + bm.TOLD_SEC + 1
    monkeypatch.setattr(am.time, "time", lambda: later)
    asyncio.run(desk.handle_intel_brief(_brief("Tanker seized")))
    assert len(desk.sent) == 16


def test_one_message_a_story_whichever_comes_first(desk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    asyncio.run(desk.handle_correlation(_breaking("Finland Says Downed Object Was Likely a Russian Cruise Missile")))
    asyncio.run(desk.handle_intel_brief(_brief("Finland says downed object was probably a Russian cruise missile")))
    assert len(desk.sent) == 1
    asyncio.run(desk.handle_intel_brief(_brief("Houthi missile debris kills 2 in Saudi capital")))
    asyncio.run(desk.handle_correlation(_breaking("Houthi missile debris kills 2 in Saudi capital")))
    assert len(desk.sent) == 2


def test_a_brief_near_the_subject_does_not_hide_breaking_news(desk: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    asyncio.run(desk.handle_intel_brief(_brief("US lawmakers increasingly warn Trump against taking military strike on Cuba")))
    asyncio.run(desk.handle_correlation(_breaking("Trump says US launched strike against Cuba")))
    assert len(desk.sent) == 2
    asyncio.run(desk.handle_intel_brief(_brief("Port shut")))
    desk._redis.raw.kv.clear()
    asyncio.run(desk.handle_correlation(_breaking("Port shut", rule="OTHER")))                       # other alerts are never held back
    assert len(desk.sent) == 4


def test_short_titles_match_only_when_equal() -> None:
    assert bm.same_story("Port shut", "port shut ") and not bm.same_story("Port shut", "Port of Oslo shut") and not bm.same_story("", "")


@pytest.mark.parametrize("told,now", [
    ("Ford recalls 300,000 vehicles over brake issue", "Toyota recalls 300,000 vehicles over brake issue"),
    ("US launches strikes on Houthi targets in Yemen", "Israel launches strikes on Houthi targets in Yemen"),
    ("Iran releases oil tanker in Strait of Hormuz", "Iran seizes oil tanker in Strait of Hormuz"),
    ("Ceasefire in Gaza agreed by Israel and Hamas", "Ceasefire in Gaza rejected by Israel and Hamas"),
    ("Iran seizes oil tanker in Strait of Hormuz", "Iran did not seize oil tanker in Strait of Hormuz")])
def test_breaking_news_in_the_same_words_about_another_event_is_sent(desk: Any, monkeypatch: pytest.MonkeyPatch, told: str, now: str) -> None:
    monkeypatch.setenv("BRIEFS_BEST_FIRST", "1")
    asyncio.run(desk.handle_intel_brief(_brief(told)))
    asyncio.run(desk.handle_correlation(_breaking(now)))
    assert len(desk.sent) == 2


def test_a_reordered_or_longer_copy_is_one_story() -> None:
    assert bm.same_story("US launched strike against Cuba, Trump says", "Trump says US launched strike against Cuba", copy=True)
    assert bm.same_story("Iran seizes oil tanker in Strait of Hormuz", "Iran seizes Greek oil tanker in Strait of Hormuz", copy=True)


def test_a_turn_of_a_story_or_another_company_gets_its_own_brief() -> None:
    assert not bm.same_story("Ceasefire in Gaza agreed by Israel and Hamas", "Israel and Hamas reject Gaza ceasefire")
    assert not bm.same_story("Ford recalls 300,000 vehicles over brake issue", "Toyota recalls 300,000 vehicles over brake issue")
