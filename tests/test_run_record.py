"""How a correlation run ended is on record even when the process could not say (4 Dec 2026)."""
from __future__ import annotations

import asyncio
from collections import deque

import pytest

from services.correlation import run_recorder
from shared.utils import run_record as rr


class _Redis:
    def __init__(self) -> None:
        self.kv, self.lists, self.ttl = {}, {}, {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None):
        self.kv[k], self.ttl[k] = v, ex

    async def lpush(self, k, v):
        self.lists.setdefault(k, []).insert(0, v)

    async def ltrim(self, k, a, b):
        self.lists[k] = self.lists[k][a:b + 1]

    async def expire(self, k, t):
        self.ttl[k] = t


def _run(redis, main) -> None:
    async def factory():
        return redis

    asyncio.run(run_recorder.recorded("t", main, factory))


async def _ok() -> None:
    return None


async def _boom() -> None:
    raise ValueError("bad rule")


def test_a_crash_a_clean_stop_and_a_silent_death_are_told_apart() -> None:
    redis = _Redis()
    with pytest.raises(ValueError):
        _run(redis, _boom())
    _run(redis, _ok())
    assert "crashed with ValueError: bad rule" in redis.lists["sentinel:exits:t"][0]
    killed = rr.RunRecord(started="a", sampled="b", memory=rr.MemorySample(current=3 * 2**30, limit=4 * 2**30, limit_hits=7))
    redis.kv["sentinel:run:t"] = killed.model_dump_json()
    _run(redis, _ok())
    line = redis.lists["sentinel:exits:t"][0]
    assert "without saying why" in line and "3.00 GiB of 4.00 GiB" in line and "limit hits 7" in line
    assert redis.ttl["sentinel:run:t"] and redis.ttl["sentinel:exits:t"]          # both keys can expire


def test_unreadable_records_never_stop_the_service() -> None:
    redis, ran = _Redis(), []
    redis.kv["sentinel:run:t"] = "not json"

    async def main() -> None:
        ran.append(True)

    _run(redis, main())
    assert ran == [True]


def test_memory_that_cannot_be_read_is_unknown_not_zero(tmp_path) -> None:
    assert rr.read_memory(str(tmp_path)) == rr.MemorySample()
    (tmp_path / "memory.current").write_text("5\n")
    (tmp_path / "memory.max").write_text("max\n")
    (tmp_path / "memory.events").write_text("low 0\nmax 3\noom_kill 1\n")
    assert rr.read_memory(str(tmp_path)) == rr.MemorySample(current=5, limit_hits=3, oom_kills=1)


def test_the_largest_containers_are_named() -> None:
    class Own:
        def __init__(self) -> None:
            self.windows = {"a": deque([1, 2, 3]), "b": deque([4])}

    Own.__module__ = "services.correlation.x"

    class Holder:
        def __init__(self) -> None:
            self.child, self.seen = Own(), {1, 2}

    assert rr.container_sizes({"h": Holder()}) == {"h.child.windows (inside)": 4, "h.child.windows": 2, "h.seen": 2}


def test_correlation_runs_under_the_recorder() -> None:
    from pathlib import Path

    src = (Path(__file__).resolve().parents[1] / "services/correlation/main.py").read_text(encoding="utf-8")
    assert 'run_service(run_recorder.recorded("correlation", main(), get_redis))' in src and "run_recorder.watch(" in src
