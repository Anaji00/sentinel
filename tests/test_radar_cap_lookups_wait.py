"""A big mover queued for its market cap waits briefly for the shared Finnhub pace; the rest of the board does not. Offline."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from typing import Any, List, Tuple

import pytest

RADAR = Path(__file__).resolve().parents[1] / "services" / "collector-radar"


class _Redis:
    """The board and the watchlist; no symbol has been resolved yet."""

    async def zrevrange(self, *_a: Any) -> List[str]:
        return ["BOARD1", "BOARD2"]

    async def zrange(self, *_a: Any) -> List[str]:
        return []

    async def exists(self, _key: str) -> int:
        return 0


@pytest.fixture()
def radar(monkeypatch):
    monkeypatch.syspath_prepend(str(RADAR))
    spec = importlib.util.spec_from_file_location("radar_main_cap_lookups", RADAR / "main.py")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


def _run(radar, monkeypatch, queued: List[str], slot_after: float) -> Tuple[int, List[str]]:
    """One pass while the next free slot is always `slot_after` seconds away. Returns the count and the symbols asked for."""
    asked: List[str] = []
    stored: List[str] = []

    async def try_slot(_pace: Any, max_wait: float) -> bool:
        if slot_after > max_wait:
            return False
        await asyncio.sleep(slot_after)
        return True

    class _Response:
        status = 200

        async def __aenter__(self) -> "_Response":
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

        async def json(self) -> dict:
            return {"marketCapitalization": 20_000, "currency": "USD"}

    class _Session:
        def get(self, _url: str, params: dict, timeout: Any) -> _Response:
            asked.append(params["symbol"])
            return _Response()

    async def store(_redis: Any, ticker: str, _usd: Any, _currency: Any) -> None:
        stored.append(ticker)

    async def nothing(*_a: Any) -> set:
        return set()

    async def needs_cap(_raw: Any) -> List[str]:
        return queued

    monkeypatch.setattr(radar, "FINNHUB_API_KEY", "test")
    monkeypatch.setattr(radar.api_pace, "try_slot", try_slot)
    monkeypatch.setattr(radar, "store_market_cap", store)
    monkeypatch.setattr(radar.cap_fallback, "needs_cap", needs_cap)
    monkeypatch.setattr(radar.cap_fallback, "sweep_due", lambda: False)
    for name in ("refresh_fx", "lacking_local", "update_fallback"):
        monkeypatch.setattr(radar.cap_fallback, name, nothing)
    resolved = asyncio.run(radar._backfill_market_caps(_Redis(), _Session()))
    assert resolved == len(stored) and stored == asked
    return resolved, asked


def test_a_queued_mover_waits_for_a_slot_and_the_board_does_not(radar, monkeypatch) -> None:
    assert _run(radar, monkeypatch, ["MOVER"], 0.01) == (1, ["MOVER"])
    assert _run(radar, monkeypatch, [], 0.01) == (0, [])
    assert _run(radar, monkeypatch, ["MOVER"], 0.0) == (3, ["MOVER", "BOARD1", "BOARD2"])       # a free pace serves everyone


def test_the_waiting_of_one_pass_is_bounded(radar, monkeypatch) -> None:
    monkeypatch.setattr(radar, "MCAP_PRIORITY_WAIT_SEC", 0.2)
    assert _run(radar, monkeypatch, ["MOVER1", "MOVER2", "MOVER3"], 0.15) == (1, ["MOVER1"])
