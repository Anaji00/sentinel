import asyncio
import sys
import threading
from types import SimpleNamespace

import pytest

from shared.utils import heartbeat, memory_release as mr


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(mr, "_last", None)
    # Only this module's view: changing sys.platform itself broke numpy's import on Windows.
    monkeypatch.setattr(mr, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.delenv("MEMORY_TRIM_MINUTES", raising=False)


def _clock(monkeypatch):
    at = {"now": 1000.0}
    monkeypatch.setattr(mr.time, "monotonic", lambda: at["now"])
    return at


def test_releases_once_an_interval_and_never_on_the_first_beat(monkeypatch):
    at, done = _clock(monkeypatch), []
    monkeypatch.setattr(mr, "release", lambda c: done.append(c))
    assert mr.release_if_due("news") is False
    at["now"] += 599
    assert mr.release_if_due("news") is False
    at["now"] += 1
    assert mr.release_if_due("news") is True
    assert mr.release_if_due("news") is False
    for t in threading.enumerate():
        if t.name == "memory-release":
            t.join(5)
    assert done == ["news"]


@pytest.mark.parametrize("component, minutes", [("auto-trader", "10"), ("news", "0")])
def test_the_trader_and_a_zero_interval_are_left_alone(monkeypatch, component, minutes):
    at = _clock(monkeypatch)
    monkeypatch.setenv("MEMORY_TRIM_MINUTES", minutes)
    monkeypatch.setattr(mr, "release", lambda c: pytest.fail("released"))
    mr.release_if_due(component)
    at["now"] += 1e6
    assert mr.release_if_due(component) is False


def test_the_trader_beats_under_the_name_that_is_left_alone():
    from services.agents import trader_service
    assert trader_service.COMPONENT in mr.LEFT_ALONE


def test_an_unreadable_interval_means_the_default(monkeypatch):
    monkeypatch.setenv("MEMORY_TRIM_MINUTES", "ten")
    assert mr.interval_seconds() == 600


def test_a_failed_release_is_counted_and_raises_nothing(monkeypatch):
    seen = []
    monkeypatch.setattr(mr.ctypes, "CDLL", lambda _n: (_ for _ in ()).throw(OSError("no libc")))
    monkeypatch.setattr(mr, "swallowed", lambda where, *a, **k: seen.append(where))
    assert mr.release("news") == 0 and seen == ["utils.memory_release"]
    assert mr._running.acquire(blocking=False)
    mr._running.release()


def test_a_release_error_does_not_stop_the_beat(monkeypatch):
    beats = []

    async def touch(*a, **k):
        beats.append(1)

    async def nothing(*a, **k):
        return None

    monkeypatch.setattr(heartbeat, "touch_heartbeat", touch)
    monkeypatch.setattr(heartbeat, "liveness_flush", nothing)
    monkeypatch.setattr(heartbeat, "release_if_due", lambda c: (_ for _ in ()).throw(RuntimeError("x")))

    async def run():
        task = asyncio.create_task(heartbeat.start_heartbeat_task(None, "news", interval=0))
        while len(beats) < 3:
            await asyncio.sleep(0)
        task.cancel()

    asyncio.run(asyncio.wait_for(run(), 5))


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="malloc_trim is glibc's")
def test_freed_memory_really_goes_back():
    blocks = [bytes(3000 + i % 2000) for i in range(60000)]
    kept = blocks[::200]
    del blocks
    before = mr.resident_mb()
    given = mr.release("test")
    assert given > 50 and mr.resident_mb() < before - 50 and len(kept) == 300
