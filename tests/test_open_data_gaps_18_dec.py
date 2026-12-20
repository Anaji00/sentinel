"""The data check's open gaps, 18 Dec 2026 (reports/Open data gaps pre-registration - 18 Dec.md).

D1 funds out of the day-move watches; D2 caps for companies the six-hourly table lacks, including figures in another currency
converted with the ECB's rates; B1 extended-hours blocks are single SIP prints, not IEX minute bars; B2 the websocket keeps a
print's own time and conditions and drops same-second repeats.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

from shared.utils import asset_universe, block_prints as bp, day_moves as dm, fx_rates, market_cap as mc

ROOT = pathlib.Path(__file__).resolve().parents[1]

ECB = """<?xml version="1.0" encoding="UTF-8"?>
<gesmes:Envelope xmlns:gesmes="http://www.gesmes.org/xml/2002-08-01" xmlns="http://www.ecb.int/vocabulary/2002-08-01/eurofxref">
<Cube><Cube time="2026-12-17"><Cube currency="USD" rate="1.0711"/><Cube currency="KRW" rate="1440.18"/>
<Cube currency="JPY" rate="160.5"/><Cube currency="GBP" rate="0.84"/></Cube></Cube></gesmes:Envelope>"""


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class _Redis:
    """Strings, hashes and sets, enough for the watches and the reader."""

    def __init__(self) -> None:
        self.keys: dict = {}
        self.raw = self

    async def get(self, key):
        return self.keys.get(key)

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.keys:
            return None
        self.keys[key] = value
        return True

    async def delete(self, key):
        self.keys.pop(key, None)

    async def mget(self, keys):
        return [self.keys.get(k) for k in keys]

    async def hmget(self, key, fields):
        table = self.keys.get(key) or {}
        return [table.get(f) for f in fields]

    async def hgetall(self, key):
        return dict(self.keys.get(key) or {})

    async def hset(self, key, mapping):
        self.keys.setdefault(key, {}).update(mapping)

    async def expire(self, key, ttl):
        return True

    async def sadd(self, key, member):
        bucket = self.keys.setdefault(key, set())
        added = member not in bucket
        bucket.add(member)
        return int(added)

    async def smembers(self, key):
        return set(self.keys.get(key) or set())


# ── ECB rates ────────────────────────────────────────────────────────────────

def test_ecb_rates_convert_a_won_figure_to_dollars() -> None:
    rates = fx_rates.parse_ecb_daily(ECB)
    assert rates["USD"] == 1.0711 and rates["EUR"] == 1.0 and fx_rates.rates_date(ECB) == "2026-12-17"
    usd = fx_rates.to_usd(144_018e9, "KRW", rates)                 # 144 trillion won = 100bn euro
    assert abs(usd - 107.11e9) < 1e6
    assert fx_rates.to_usd(5.0, "usd", rates) == 5.0


def test_no_rate_means_no_dollar_figure() -> None:
    rates = fx_rates.parse_ecb_daily(ECB)
    assert fx_rates.to_usd(1e12, "TWD", rates) is None             # the ECB does not publish TWD
    assert fx_rates.to_usd(0, "KRW", rates) is None and fx_rates.to_usd(None, "KRW", rates) is None
    assert fx_rates.parse_ecb_daily(ECB.replace('currency="USD"', 'currency="XXX"')) == {}
    assert fx_rates.parse_ecb_daily("not xml") == {}


# ── Caps ─────────────────────────────────────────────────────────────────────

def test_a_figure_in_another_currency_is_kept_beside_not_in_usd() -> None:
    r = _Redis()
    asyncio.run(mc.store_market_cap(r, "skhy", 144_018e9, "krw"))
    assert r.keys[mc.market_cap_key("SKHY")] == mc.NOT_IN_USD
    assert mc.parse_local_cap(r.keys[mc.local_cap_key("SKHY")]) == (144_018e9, "KRW")
    rates = fx_rates.parse_ecb_daily(ECB)
    assert abs(mc.fallback_cap(r.keys[mc.market_cap_key("SKHY")], r.keys[mc.local_cap_key("SKHY")], rates) - 107.11e9) < 1e6
    assert mc.fallback_cap("2500000000.0", None, rates) == 2.5e9
    assert mc.fallback_cap(mc.NOT_A_COMPANY, None, rates) is None
    assert mc.parse_local_cap('{"value": 0, "currency": "KRW"}') is None and mc.parse_local_cap("junk") is None


def test_merged_caps_prefer_the_best_table_and_skip_unreadable_values() -> None:
    out = dm.merged_caps(["A", "B", "C", "D"], ["3e9", None, "x", None], ["1e9", "2e9", "4e9", None])
    assert out == {"A": 3e9, "B": 2e9, "C": 4e9}


def test_funds_and_other_kinds_are_skipped_but_an_empty_asset_list_skips_nothing() -> None:
    kinds = {"SOXL": "fund", "VXX": "other", "NVDA": "stock"}
    assert dm.companies_only(["SOXL", "VXX", "NVDA", "NEW"], kinds) == (["NVDA", "NEW"], ["SOXL", "VXX"])
    assert dm.companies_only(["SOXL", "NVDA"], {}) == (["SOXL", "NVDA"], [])


def _with_kinds(redis: _Redis, kinds: dict) -> None:
    asset_universe._kinds_cache.update(at=0.0, kinds={})
    redis.keys[asset_universe.ASSET_META_KEY] = json.dumps({s: [k, True, True, s, "NYSE", False] for s, k in kinds.items()})


def test_the_day_move_watch_skips_funds_and_uses_the_fallback_cap(monkeypatch) -> None:
    monkeypatch.setenv("DAY_MOVE_EVENTS", "1")
    monkeypatch.setenv("SECTOR_WAVE_EVENTS", "0")
    w = _load("services/collector-radar/day_move_watch.py", "day_move_watch_gaps")
    r, producer = _Redis(), MagicMock()
    producer.send = AsyncMock()
    _with_kinds(r, {"SOXL": "fund", "SKHY": "stock", "ASAN": "stock"})
    r.keys[mc.CAPS_KEY] = {"SOXL": "9e9"}
    r.keys[mc.FALLBACK_CAPS_KEY] = {"SKHY": "107e9"}
    moves = {"SOXL": {"day_pct": 15.0}, "SKHY": {"day_pct": 9.5}, "ASAN": {"day_pct": 12.0}}
    volume = {t: 5e7 for t in moves}
    at = datetime(2026, 12, 16, 17, 0, tzinfo=timezone.utc)
    assert asyncio.run(w.check(producer, r, moves, volume, "2026-12-16", at, 0.5)) == 1
    assert producer.send.call_args.args[1]["raw_payload"]["ticker"] == "SKHY"
    assert r.keys[dm.NEEDS_CAP_KEY] == {"ASAN"}                     # a company past every bar but the cap's is queued
    asset_universe._kinds_cache.update(at=0.0, kinds={})


def test_the_after_hours_watch_reads_the_fallback_and_leaves_funds_out() -> None:
    ah = _load("services/collector-radar/after_hours_watch.py", "after_hours_watch_gaps")
    r = _Redis()
    _with_kinds(r, {"SOXL": "fund", "SKHY": "stock", "MSFT": "stock"})
    r.keys[mc.CAPS_KEY] = {"SOXL": "9e9", "MSFT": "3e12"}
    r.keys[mc.FALLBACK_CAPS_KEY] = {"SKHY": "107e9", "MSFT": "1"}
    caps = asyncio.run(ah._caps(r))
    assert caps == {"MSFT": 3e12, "SKHY": 107e9}
    asset_universe._kinds_cache.update(at=0.0, kinds={})


def test_the_radar_converts_stored_local_figures_into_the_fallback_table() -> None:
    cf = _load("services/collector-radar/cap_fallback.py", "cap_fallback_gaps")
    r = _Redis()
    r.keys[fx_rates.FX_KEY] = {k: repr(v) for k, v in fx_rates.parse_ecb_daily(ECB).items()} | {fx_rates.DATE_FIELD: "2026-12-17"}
    asyncio.run(mc.store_market_cap(r, "SKHY", 144_018e9, "KRW"))
    asyncio.run(mc.store_market_cap(r, "TWX", 1e12, "TWD"))
    r.keys[mc.market_cap_key("ASAN")] = "4000000000.0"
    r.keys[mc.market_cap_key("OLD")] = mc.NOT_IN_USD               # stored before the local figure was kept
    assert asyncio.run(cf.update_fallback(r, {"SKHY", "TWX", "ASAN"})) == 2
    assert set(r.keys[mc.FALLBACK_CAPS_KEY]) == {"SKHY", "ASAN"}
    assert asyncio.run(cf.lacking_local(r, ["OLD", "SKHY", "ASAN"])) == {"OLD"}


# ── Extended-hours prints ────────────────────────────────────────────────────

def _row(t: str, p: float, s: float, i: int, c=("@", "T"), x: str = "D") -> dict:
    return {"t": t, "p": p, "s": s, "i": i, "c": list(c), "x": x}


def test_a_print_keeps_nanosecond_time_and_its_conditions() -> None:
    p = bp.parse_print(_row("2026-12-17T21:05:26.860123456Z", 50.0, 10_000, 7))
    assert p.at == datetime(2026, 12, 17, 21, 5, 26, 860123, tzinfo=timezone.utc) and p.notional == 500_000.0
    assert p.conditions == ("@", "T") and p.trade_id == "7" and p.exchange == "D"
    assert bp.parse_print({"t": "2026-12-17T21:05:26Z", "p": 1, "s": 1}) is None       # no trade id


def test_only_extended_session_prints_outside_the_auctions_count() -> None:
    after = bp.parse_print(_row("2026-12-17T21:05:00Z", 50.0, 10_000, 1))
    cross = bp.parse_print(_row("2026-12-17T21:00:26.86Z", 50.0, 10_000, 2, c=("@", "6")))
    report = bp.parse_print(_row("2026-12-17T21:00:26.87Z", 50.0, 10_000, 3, c=("M",)))
    regular = bp.parse_print(_row("2026-12-17T20:59:59Z", 50.0, 10_000, 4))
    pre = bp.parse_print(_row("2026-12-17T13:00:00Z", 50.0, 10_000, 5))
    late = bp.parse_print(_row("2026-12-18T01:00:00Z", 50.0, 10_000, 6))
    weekend = bp.parse_print(_row("2026-12-19T21:05:00Z", 50.0, 10_000, 8))
    assert bp.extended_session(after) == "AFTER_HOURS" and bp.extended_session(pre) == "PRE_MARKET"
    assert [bp.extended_session(x) for x in (cross, report, regular, late, weekend)] == [None] * 5


def test_the_tick_test_keeps_the_side_of_the_last_change() -> None:
    assert bp.tick(None, None, 10.0) == "ZeroTick"
    assert bp.tick(10.0, "ZeroTick", 10.5) == "UpTick" and bp.tick(10.5, "UpTick", 10.5) == "UpTick"
    assert bp.tick(10.5, "UpTick", 10.4) == "DownTick"


def test_the_window_trails_the_delay_is_capped_and_skips_old_tape() -> None:
    now = datetime(2026, 12, 17, 22, 0, tzinfo=timezone.utc)
    window, skipped = bp.plan_window(None, now)
    assert window == (now - bp.SIP_DELAY - timedelta(minutes=1), now - bp.SIP_DELAY) and not skipped
    window, _ = bp.plan_window(now - timedelta(minutes=50), now)
    assert window[1] - window[0] == bp.MAX_SPAN
    window, skipped = bp.plan_window(now - timedelta(hours=5), now)
    assert window[0] == now - bp.SIP_DELAY - bp.MAX_CATCHUP and skipped > timedelta(hours=2)
    assert bp.plan_window(now - bp.SIP_DELAY, now)[0] is None
    assert bp.overlaps_extended(datetime(2026, 12, 17, 20, 55, tzinfo=timezone.utc), datetime(2026, 12, 17, 21, 2, tzinfo=timezone.utc))
    assert not bp.overlaps_extended(datetime(2026, 12, 17, 17, 0, tzinfo=timezone.utc), datetime(2026, 12, 17, 17, 9, tzinfo=timezone.utc))
    # The end sits on a whole minute, and only 16:01-20:00 and 04:00-09:30 New York are read.
    assert bp.plan_window(None, datetime(2026, 12, 17, 22, 0, 40, tzinfo=timezone.utc))[0][1] == datetime(2026, 12, 17, 21, 44, tzinfo=timezone.utc)
    utc = lambda h, m: datetime(2026, 12, 17, h, m, tzinfo=timezone.utc)          # noqa: E731
    assert bp.extended_part(utc(20, 55), utc(21, 5)) == (utc(21, 1), utc(21, 5))
    assert bp.extended_part(utc(14, 25), utc(14, 35)) == (utc(14, 25), utc(14, 30))
    assert bp.extended_part(utc(17, 0), utc(17, 9)) is None
    assert bp.extended_part(datetime(2026, 12, 19, 21, 5, tzinfo=timezone.utc), datetime(2026, 12, 19, 21, 15, tzinfo=timezone.utc)) is None


def test_the_size_bar_is_eight_typical_prints_with_a_floor() -> None:
    assert bp.size_bar(None) == bp.BLOCK_FLOOR_USD and bp.size_bar(0.0) == bp.BLOCK_FLOOR_USD
    assert bp.size_bar(float("nan")) == bp.BLOCK_FLOOR_USD and bp.size_bar(10_000.0) == bp.BLOCK_FLOOR_USD
    assert bp.size_bar(2_205_489.0) == 2_205_489.0 * 8


def test_the_reader_publishes_each_block_print_once_with_its_own_time(monkeypatch) -> None:
    ep = _load("services/collector-tradfi/extended_prints.py", "extended_prints_gaps")
    tape = {"JCI": [
        _row("2026-12-17T21:00:26.860Z", 120.0, 1_108_979, 1, c=("6",)),      # closing auction
        _row("2026-12-17T21:00:26.870Z", 120.0, 1_108_979, 2, c=("M",)),      # its official report
        _row("2026-12-17T21:03:00Z", 120.1, 100, 3),
        _row("2026-12-17T21:03:05Z", 119.9, 5_000, 4),                       # $599,500 on a down tick
        _row("2026-12-17T21:03:06Z", 119.9, 50, 5),
    ]}
    monkeypatch.setattr(ep, "_fetch_window", AsyncMock(return_value=(tape, "ok")))
    r, producer = _Redis(), MagicMock()
    producer.send = AsyncMock()
    now = datetime(2026, 12, 17, 21, 20, tzinfo=timezone.utc)
    r.keys[bp.CURSOR_KEY] = (now - bp.SIP_DELAY - timedelta(minutes=5)).isoformat()
    last: dict = {}
    typical = lambda _t: None          # noqa: E731
    assert asyncio.run(ep.one_pass(MagicMock(), {}, producer, r, ["JCI"], typical, last, now)) == 1
    sent = producer.send.call_args.args[1]
    assert sent["source"] == "alpaca_extended_hours" and sent["occurred_at"] == datetime(2026, 12, 17, 21, 3, 5, tzinfo=timezone.utc)
    assert sent["raw_payload"]["tick_direction"] == "DownTick" and sent["raw_payload"]["trade_id"] == "4"
    assert sent["raw_payload"]["size_shares"] == 5_000 and sent["raw_payload"]["session"] == "AFTER_HOURS"
    r.keys[bp.CURSOR_KEY] = (now - bp.SIP_DELAY - timedelta(minutes=5)).isoformat()
    assert asyncio.run(ep.one_pass(MagicMock(), {}, producer, r, ["JCI"], typical, last, now)) == 0   # same print, once


def test_the_reader_keeps_one_block_a_minute_skips_the_bell_minute_and_uses_the_stock_bar(monkeypatch) -> None:
    ep = _load("services/collector-tradfi/extended_prints.py", "extended_prints_gaps_bar")
    tape = {"MU": [
        _row("2026-12-17T21:00:30Z", 830.0, 5_000, 1, c=("@", "T")),   # $4.15M report in the minute after the bell
        _row("2026-12-17T21:02:01Z", 830.0, 300, 2),                   # $249k: under 8x MU's typical print
        _row("2026-12-17T21:02:10Z", 830.0, 4_000, 3),                 # $3.32M
        _row("2026-12-17T21:02:20Z", 831.0, 5_000, 4),                 # $4.155M: the minute's largest
        _row("2026-12-17T21:03:00Z", 829.0, 3_000, 5),                 # $2.487M in the next minute
        _row("2026-12-17T21:03:26Z", 859.81, 175_198, 6, c=("@", "T", "P")),   # $150M at the closing price, reported late
    ]}
    fetch = AsyncMock(return_value=(tape, "ok"))
    monkeypatch.setattr(ep, "_fetch_window", fetch)
    r, producer = _Redis(), MagicMock()
    producer.send = AsyncMock()
    now = datetime(2026, 12, 17, 21, 21, tzinfo=timezone.utc)
    r.keys[bp.CURSOR_KEY] = datetime(2026, 12, 17, 20, 55, tzinfo=timezone.utc).isoformat()
    n = asyncio.run(ep.one_pass(MagicMock(), {}, producer, r, ["MU"], lambda _t: 250_000.0, {}, now))
    assert fetch.call_args.args[3] == datetime(2026, 12, 17, 21, 1, tzinfo=timezone.utc)   # the bell minute is not read
    assert n == 2
    assert sorted(c.args[1]["raw_payload"]["trade_id"] for c in producer.send.call_args_list) == ["4", "5"]


def test_a_failed_request_leaves_the_cursor_for_the_next_pass(monkeypatch) -> None:
    ep = _load("services/collector-tradfi/extended_prints.py", "extended_prints_gaps_fail")
    monkeypatch.setattr(ep, "_fetch_window", AsyncMock(return_value=({}, "failed")))
    r = _Redis()
    now = datetime(2026, 12, 17, 21, 20, tzinfo=timezone.utc)
    start = (now - bp.SIP_DELAY - timedelta(minutes=5)).isoformat()
    r.keys[bp.CURSOR_KEY] = start
    asyncio.run(ep.one_pass(MagicMock(), {}, MagicMock(), r, ["JCI"], lambda _t: None, {}, now))
    assert r.keys[bp.CURSOR_KEY] == start


def test_the_websocket_drops_a_same_second_repeat_but_not_a_new_size() -> None:
    f = bp.RepeatFilter()
    assert not f.is_repeat("JCI", 1_000, 120.0, 1_108_979)
    assert f.is_repeat("JCI", 1_010, 120.0, 1_108_979)
    assert not f.is_repeat("JCI", 1_020, 120.0, 500)
    assert not f.is_repeat("JCI", 3_000, 120.0, 1_108_979)
    assert bp.websocket_time(1_766_005_226_860) == datetime(2025, 12, 17, 21, 0, 26, 860000, tzinfo=timezone.utc)
    assert bp.websocket_time(None) is None


def test_the_websocket_block_uses_trade_time_and_regular_hours_only() -> None:
    src = (ROOT / "services" / "collector-tradfi" / "main.py").read_text(encoding="utf-8")
    ws = src[src.index("async def stream_equities"):src.index("# ── ALPACA EXTENDED-HOURS EQUITIES")]
    assert "occurred_at=traded_at" in ws and "occurred_at=datetime.now(timezone.utc)" not in ws
    assert 'block_prints.session_of(traded_at) != "REGULAR"' in ws and "_WS_REPEATS.is_repeat(" in ws
