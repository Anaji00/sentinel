"""29 Nov 2026: the radar slept a closed-market interval (up to 900 s) straight through the pre-market open; on 27 Nov its first scan came at
04:07 New York and its starvation alarm fired at 04:05. The wait now asks the session again every base interval."""
import asyncio
from pathlib import Path

from shared.utils.market_session import wait_for_next_poll


def _run(interval_at, base=60.0):
    clock, naps = [0.0], []

    async def sleep(seconds):
        naps.append(seconds)
        clock[0] += seconds

    asyncio.run(wait_for_next_poll(base, 0.0, lambda: clock[0], sleep, interval=lambda b, a: interval_at(clock[0])))
    return clock[0], naps


def test_a_closed_market_wait_is_the_full_interval_in_steps():
    woke, naps = _run(lambda t: 900.0)
    assert woke == 900.0 and max(naps) == 60.0 and len(naps) == 15


def test_a_session_that_opens_mid_wait_ends_it_within_a_minute():
    woke, _ = _run(lambda t: 900.0 if t < 130 else 120.0)           # reopens at t=130
    assert 130 <= woke <= 190


def test_no_wait_when_the_poll_already_overran():
    clock = [500.0]

    async def sleep(seconds):
        raise AssertionError("nothing to wait for")

    asyncio.run(wait_for_next_poll(60.0, 0.0, lambda: clock[0], sleep, interval=lambda b, a: 120.0))


def test_the_radar_uses_it():
    src = Path("services/collector-radar/main.py").read_text(encoding="utf-8")
    assert "await wait_for_next_poll(RADAR_BASE_POLL_SEC, t0," in src and "asyncio.sleep(max(0, interval - elapsed))" not in src
