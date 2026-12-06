"""Stock price-bar score v2 (CB, registered 5 Dec 2026). The live score put 23% of events on exactly 1.000, barely followed the size of the
bar's own move, added the watch-list lift twice and published one bar again on every minute. Behind CANDLE_SCORE_V2, off by default."""
import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest

from shared.utils import candle_score as cs
from shared.utils.candles import evaluate_multi_timeframe

T0 = datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc)


def closes(step=0.001, n=30, start=100.0):
    out = [start]
    for i in range(n):
        out.append(out[-1] * (1 + step if i % 2 == 0 else 1 - step))
    return out


def test_off_by_default(monkeypatch):
    monkeypatch.delenv(cs.FLAG, raising=False)
    assert not cs.enabled()
    monkeypatch.setenv(cs.FLAG, "1")
    assert cs.enabled()


def test_usual_move_needs_twenty_returns_and_has_a_floor():
    assert cs.usual_move(closes(n=19)) is None
    assert cs.usual_move(closes(n=20)) == pytest.approx(0.001, rel=1e-3)
    assert cs.usual_move([100.0] * 30) == cs.USUAL_FLOOR


def test_usual_move_ignores_unusable_closes():
    assert cs.usual_move([0.0, float("nan")] * 20) is None


def test_score_is_the_registered_curve():
    assert cs.score(0.004, 0.001) == pytest.approx(0.6)
    assert cs.score(-0.004, 0.001) == pytest.approx(0.6)
    assert cs.score(0.0, 0.001) == 0.0
    assert 0.69 < cs.score(0.0062, 0.001) < 0.71
    assert cs.score(10.0, 0.001) == cs.TOP


def test_score_rises_with_the_move_and_does_not_pile_up():
    got = [cs.score(m / 1000, 0.001) for m in range(1, 200)]
    assert got == sorted(got)
    assert len({round(v, 3) for v in got[:40]}) == 40


def test_bands():
    assert [cs.band(v) for v in (0.59, 0.6, 0.69, 0.7, 0.8, 0.9, 0.995)] == [0, 1, 1, 2, 3, 4, 4]


class _Pipe:
    def __init__(self, raw):
        self.raw, self.ops = raw, []

    def __getattr__(self, name):
        def op(*a):
            self.ops.append((name, a))
        return op

    async def execute(self):
        for name, a in self.ops:
            await getattr(self.raw, name)(*a)


class _Raw:
    def __init__(self):
        self.kv, self.lists = {}, {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None):
        self.kv[k] = v

    async def lrange(self, k, a, b):
        return self.lists.get(k, [])[a:b + 1]

    async def lpush(self, k, v):
        self.lists.setdefault(k, []).insert(0, v)

    async def ltrim(self, k, a, b):
        self.lists[k] = self.lists.get(k, [])[a:b + 1]

    async def expire(self, k, s):
        return None

    def pipeline(self):
        return _Pipe(self)


class _Redis:
    def __init__(self):
        self.raw = _Raw()


class _Scorer:
    def __init__(self):
        self.calls = 0

    async def check_watchlist(self, asset, kind):
        return True

    async def score_market_candle(self, domain, asset, features):
        self.calls += 1
        return {"score": 0.9, "is_significant": False, "coverage": None}

    async def score_crypto_candle(self, asset, features):
        self.calls += 1
        return {"score": 0.9, "is_significant": False, "coverage": None}


def seeded(domain="tradfi", asset="AAA"):
    redis = _Redis()
    for tf in (1, 5, 15, 30, 60, 240):
        redis.raw.lists[f"{domain}:history{tf}m:{asset}:closes"] = list(reversed(closes()))
    return redis


async def feed(redis, scorer, price, second, domain="tradfi", open_p=100.0):
    return await evaluate_multi_timeframe(redis, scorer, domain=domain, asset="AAA", ts=T0 + timedelta(seconds=second),
                                          open_p=open_p, high_p=max(open_p, price), low_p=min(open_p, price), close_p=price, volume=10_000.0)


def test_v2_publishes_once_per_block_and_again_only_in_a_higher_band(monkeypatch):
    monkeypatch.setenv(cs.FLAG, "1")
    redis, scorer = seeded(), _Scorer()

    async def run():
        first = await feed(redis, scorer, 100.5, 0)
        same = await feed(redis, scorer, 100.51, 10)
        higher = await feed(redis, scorer, 101.5, 20)
        back = await feed(redis, scorer, 100.5, 30)
        return first, same, higher, back

    first, same, higher, back = asyncio.run(run())
    assert [f[0] for f in first] == [1, 5, 15, 30, 60, 240]
    assert same == [] and back == []
    assert [f[0] for f in higher] == [1, 5, 15, 30, 60, 240]
    assert scorer.calls == 0
    tf, block, features, score, significant, coverage = first[0]
    assert score == pytest.approx(cs.score(0.005, cs.usual_move(closes() + [])), rel=1e-3)
    assert significant is (score >= cs.SIGNIFICANT)
    assert coverage["basis"] == "own_history"
    assert json.loads(redis.raw.kv["tradfi:candle1m:AAA"])["published_band"] >= 1


def test_v2_adds_no_watch_list_lift_and_keeps_the_gate(monkeypatch):
    monkeypatch.setenv(cs.FLAG, "1")
    redis = seeded()
    assert asyncio.run(feed(redis, _Scorer(), 100.3, 0)) == []     # 3 times the usual: 0.53, below the gate; the old +0.15 would pass it


def test_v2_publishes_nothing_without_twenty_returns(monkeypatch):
    monkeypatch.setenv(cs.FLAG, "1")
    redis = seeded()
    for k in list(redis.raw.lists):
        redis.raw.lists[k] = redis.raw.lists[k][:12]
    assert asyncio.run(feed(redis, _Scorer(), 105.0, 0)) == []


def test_off_the_old_path_is_unchanged(monkeypatch):
    monkeypatch.delenv(cs.FLAG, raising=False)
    redis, scorer = seeded(), _Scorer()

    async def run():
        return await feed(redis, scorer, 100.5, 0), await feed(redis, scorer, 100.5, 10)

    first, again = asyncio.run(run())
    assert [f[3] for f in first] == [1.0] * 6 and len(again) == 6 and scorer.calls == 12


def test_crypto_bars_are_not_touched(monkeypatch):
    monkeypatch.setenv(cs.FLAG, "1")
    redis, scorer = seeded("crypto"), _Scorer()
    got = asyncio.run(feed(redis, scorer, 100.5, 0, domain="crypto"))
    assert scorer.calls == 6 and [f[3] for f in got] == [1.0] * 6
