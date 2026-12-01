"""29 Nov 2026: the watchlist check answered "not watched" for every member of every list, because SISMEMBER on a sorted set raises and the error
was swallowed. Corrected behind WATCHLIST_CHECK_FIXED: switching it on changes scores and starts the stock candle events (the owner's choice)."""
import asyncio
from types import SimpleNamespace

from services.enrichment.anomaly_scorer import DynamicAnomalyScorer


class _SortedSet:
    """Redis as it answers for a sorted set: SISMEMBER is a type error, ZSCORE answers."""

    def __init__(self, members, broken=False):
        self.members, self.broken, self.asked = members, broken, []

    async def sismember(self, key, member):
        raise AssertionError("the lists are sorted sets; SISMEMBER is refused by Redis")

    async def zscore(self, key, member):
        self.asked.append((key, member))
        if self.broken:
            raise ConnectionError("down")
        return self.members.get(member)


def _check(redis, entity="NVDA", kind="equities"):
    return asyncio.run(DynamicAnomalyScorer.check_watchlist(SimpleNamespace(redis=SimpleNamespace(raw=redis)), entity, kind))


# 29 Nov 2026, the owner's choice: the corrected check is on by default; WATCHLIST_CHECK_FIXED=0 is the way back.
def test_it_is_on_by_default(monkeypatch):
    monkeypatch.delenv("WATCHLIST_CHECK_FIXED", raising=False)
    assert _check(_SortedSet({"NVDA": 1.0})) is True


def test_switched_off_it_answers_as_before_and_reads_nothing(monkeypatch):
    monkeypatch.setenv("WATCHLIST_CHECK_FIXED", "0")
    redis = _SortedSet({"NVDA": 1.0})
    assert _check(redis) is False and redis.asked == []


def test_switched_on_a_member_of_a_sorted_set_is_watched(monkeypatch):
    monkeypatch.setenv("WATCHLIST_CHECK_FIXED", "1")
    redis = _SortedSet({"NVDA": 1.0, "MMSI1": 0.0})
    assert _check(redis) is True and _check(redis, "MMSI1", "vessels") is True          # a score of 0 is still a member
    assert _check(redis, "ZZZZ") is False
    assert redis.asked[0] == ("sentinel:watched:equities", "NVDA")


def test_a_failed_read_is_counted_not_silent(monkeypatch):
    monkeypatch.setenv("WATCHLIST_CHECK_FIXED", "1")
    seen = []
    monkeypatch.setattr("services.enrichment.anomaly_scorer.swallowed", lambda where, *a, **k: seen.append(where))
    assert _check(_SortedSet({}, broken=True)) is False
    assert seen == ["enrichment.anomaly_scorer.watchlist_read"]
