"""The request pace collectors share for one key, and OpenSky's daily allowance. Offline."""
from __future__ import annotations

import asyncio
from typing import List

import pytest

from shared.utils import api_pace, opensky_credits


class _Clock:
    """The Lua script's arithmetic, on a clock that does not move."""

    def __init__(self) -> None:
        self.next = {}
        self.down = False

    async def eval(self, _script: str, _n: int, key: str, step: int, limit: int, burst: int) -> int:
        if self.down:
            raise ConnectionError("redis down")
        wait = self.next.get(key, -step * burst)
        if wait > limit:
            return -1
        self.next[key] = wait + step
        return max(wait, 0)


@pytest.fixture()
def paced(monkeypatch):
    clock, slept = _Clock(), []

    async def provider():
        return clock

    async def sleep(seconds: float) -> None:
        slept.append(round(seconds, 2))
    monkeypatch.setenv("API_PACE", "1")
    monkeypatch.setattr(api_pace, "_raw_provider", provider)
    monkeypatch.setattr(api_pace.asyncio, "sleep", sleep)
    return clock, slept


def test_callers_of_one_service_queue_and_two_services_do_not(paced) -> None:
    _clock, slept = paced

    async def go() -> None:
        for _ in range(3):
            await api_pace.slot(api_pace.ALPACA_STOCKS)
        await api_pace.slot(api_pace.ALPACA_OPTIONS)
    asyncio.run(go())
    assert slept == [0, 0.6, 1.2, 0]


def test_a_live_caller_goes_without_rather_than_wait_behind_a_queue(paced) -> None:
    clock, slept = paced

    async def go() -> List[bool]:
        return [await api_pace.try_slot(api_pace.FINNHUB) for _ in range(14)]
    assert asyncio.run(go()) == [True] * 12 + [False] * 2 and slept == [0] * 11 + [1.25]      # ten at once after a quiet spell
    assert clock.next["sentinel:api_pace:finnhub"] == 2500          # a caller turned away reserved nothing


def test_a_full_queue_is_asked_again_a_few_times_at_most(paced) -> None:
    clock, slept = paced
    clock.next["sentinel:api_pace:finnhub"] = 10**9
    asyncio.run(api_pace.slot(api_pace.FINNHUB))
    assert slept == [api_pace.MAX_WAIT_SEC] * api_pace.QUEUE_TRIES


def test_a_lost_clock_or_the_switch_lets_requests_through(paced, monkeypatch) -> None:
    clock, slept = paced
    clock.down = True
    asyncio.run(api_pace.slot(api_pace.FINNHUB))
    assert asyncio.run(api_pace.try_slot(api_pace.FINNHUB)) and slept == []
    clock.down = False
    monkeypatch.setenv("API_PACE", "0")
    asyncio.run(api_pace.slot(api_pace.FINNHUB))
    assert clock.next == {}


def test_every_finnhub_and_bulk_alpaca_reader_takes_a_slot() -> None:
    """A new caller of the shared key has to join the queue."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1] / "services"
    for path in root.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        if "https://finnhub.io/api" in text:
            assert "api_pace.FINNHUB" in text, path
    for name in ("historical_backfill", "option_history", "alpaca_surface", "stock_news"):
        assert "api_pace.ALPACA_" in (root / "collector-tradfi" / f"{name}.py").read_text(encoding="utf-8"), name


REGIONS = [(11.5, 47.0, 32.0, 63.0), (40.0, 53.0, 22.0, 42.0), (1.0, 26.0, 103.0, 123.0)]


def test_a_sweep_costs_what_opensky_charges_and_is_spread_over_the_day() -> None:
    assert [opensky_credits.cost(*r) for r in REGIONS] == [4, 3, 4]
    anonymous = opensky_credits.sweep_interval(REGIONS, False, 300)
    assert 86_400 / anonymous * 11 <= 400 and anonymous > 2_000
    assert opensky_credits.sweep_interval(REGIONS, True, 300) == 300        # with an account five minutes fits


def test_a_refusal_is_waited_out_for_as_long_as_asked() -> None:
    wait = opensky_credits.wait_after_refusal
    assert wait({"X-Rate-Limit-Retry-After-Seconds": "7200"}) == 7200
    assert wait({}) == wait({"X-Rate-Limit-Retry-After-Seconds": "soon"}) == wait({"X-Rate-Limit-Retry-After-Seconds": "1"}) == 180
    assert wait({"X-Rate-Limit-Retry-After-Seconds": "9999999"}) == 86_400
