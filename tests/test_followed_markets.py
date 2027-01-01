"""A restart of the Polymarket collector does not forget the markets it followed."""
import asyncio
import importlib.util
import json
from pathlib import Path

import pytest

from shared.utils import followed_markets as fm

ROOT = Path(__file__).resolve().parents[1]
NOW = 1_798_800_000.0                       # 1 January 2027, 10:40 UTC
DAY = 86400


def _row(slug="houthis-capture-taiz-city-by-january-31-2027", ends="2027-01-31T12:00:00Z", age=0.0):
    return fm.entry(f"{slug} | q | Yes", {"slug": slug, "resolution_date": ends}, NOW - age)


def test_what_is_read_back_and_what_is_forgotten(monkeypatch):
    monkeypatch.delenv("SWEEP_SKIPS_MATCHES", raising=False)
    rows = {b"new": _row().encode(), "older": _row(age=DAY), "no-end": _row(ends=None), "odd-end": _row(ends="soon"), "ended-today": _row(ends="2027-01-01T04:00:00Z"),
            "ended": _row(ends="2026-12-28"), "stale": _row(age=8 * DAY), "broken": "{", "match": _row(slug="cricbbl-psc-mst-2026-12-26", ends="2027-01-02")}
    kept, gone = fm.read_back(rows, NOW)
    assert set(gone) == {"ended", "stale", "broken"} and list(kept)[-1] == "older" and len(kept) == 6
    assert kept["new"]["meta"]["slug"].startswith("houthis") and kept["new"]["label"].endswith("| Yes")
    monkeypatch.setenv("SWEEP_SKIPS_MATCHES", "1")
    assert "match" in fm.read_back(rows, NOW)[1]


def test_the_newest_are_kept_up_to_the_limit_and_sent_in_parts(monkeypatch):
    monkeypatch.setattr(fm, "MAX_TOKENS", 3)
    kept, gone = fm.read_back({str(i): _row(age=i) for i in range(5)}, NOW)
    assert list(kept) == ["0", "1", "2"] and gone == ["3", "4"]
    assert [len(f) for f in fm.frames([str(i) for i in range(1200)])] == [500, 500, 200] and list(fm.frames([])) == []


def test_a_stored_trade_gives_the_same_record():
    token, blob = fm.from_trade({"asset_id": "7", "asset_label": "a | q | No", "market_slug": "a", "market_question": "q", "outcome_name": "No"}, NOW)
    row = json.loads(blob)
    assert token == "7" and row["at"] == NOW and row["meta"]["outcome_name"] == "No" and row["meta"]["question"] == "q"
    assert fm.from_trade({"asset_id": "7"}, NOW) is None


@pytest.mark.parametrize("broken", [False, True])
def test_a_new_connection_follows_them_before_its_first_pass(monkeypatch, broken):
    spec = importlib.util.spec_from_file_location("prediction_followed", ROOT / "services/collector-prediction/main.py")
    collector = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(collector)
    sent, events, forgotten = [], [], []

    class _Raw:
        async def hgetall(self, key):
            if broken:
                raise ConnectionError("redis down")
            return {"tok": _row(), "old": _row(ends="2026-12-01")}

        async def hdel(self, key, *tokens):
            forgotten.extend(tokens)

        async def smembers(self, key):
            events.append("first pass")
            raise asyncio.CancelledError

    class _Redis:
        raw = _Raw()

    class _Socket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def send(self, text):
            sent.append(json.loads(text))

        async def recv(self):
            while not events:
                await asyncio.sleep(0)
            raise asyncio.CancelledError

    monkeypatch.setattr(collector.websockets, "connect", lambda url, **kwargs: _Socket())
    monkeypatch.setattr(collector.time, "time", lambda: NOW)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(collector.stream_polymarket(None, _Redis()))
    assert sent == ([] if broken else [{"assets_ids": ["tok"], "type": "market"}]) and forgotten == ([] if broken else ["old"])
