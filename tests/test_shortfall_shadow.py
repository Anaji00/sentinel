"""Shortfall-gate shadow run (owner yes, 21 Nov 2026): record what the Almgren-Chriss gate would veto, never change an order."""
import asyncio
import json
import math
from datetime import date

from services.agents import auto_trader as tr
from shared.utils import auto_trade as at
from shared.utils import shortfall_shadow as ss


def _bars(n=25, base=50.0, rng=0.02):
    out, px = [], base
    for i in range(n):
        o = px * (1 + 0.003 * math.sin(i))
        c = o * (1 + 0.004 * math.cos(i))
        out.append((o, max(o, c) * (1 + rng), min(o, c) * (1 - rng), c, 1e6))
        px = c
    return out


def test_a_liquid_name_passes_and_an_illiquid_one_is_vetoed_in_shadow():
    plans = [at.Plan("LIQ", 100, "buy", "open"), at.Plan("ILL", 100, "buy", "open")]
    prices = {"LIQ": 50.0, "ILL": 50.0}
    bars = {"LIQ": _bars(rng=0.0005), "ILL": _bars(rng=0.08)}
    adv = {"LIQ": 5e9, "ILL": 2e5}
    rows = ss.shadow_verdicts(plans, prices, bars, adv, edge_bps=66.0)
    by = {r["symbol"]: r for r in rows}
    assert by["LIQ"]["would_pass"] is True and by["ILL"]["would_pass"] is False
    assert by["ILL"]["cost_bps"] > by["LIQ"]["cost_bps"]


def test_unknown_inputs_are_recorded_as_unknown_not_invented():
    rows = ss.shadow_verdicts([at.Plan("NEW", 10, "buy", "open")], {"NEW": 20.0}, {}, {}, edge_bps=66.0)
    assert rows[0]["would_pass"] is False and rows[0]["cost_bps"] is None and "unknown" in rows[0]["reason"]
    summary = ss.summarise(rows)
    assert summary["orders"] == 1 and summary["unknown"] == 1 and summary["would_veto"] == 0


class _Raw:
    def __init__(self):
        self.kv = {}

    async def set(self, k, v, **kw):
        self.kv[k] = v

    async def get(self, k):             # 29 Nov 2026 (Phase 2): the record reads the day's earlier window before writing
        return self.kv.get(k)


class _Db:
    async def query(self, sql, *a):
        if "tick_quotes" in sql:        # the shadow now also reads quote spreads (21 Nov); this fake has none
            return []
        return [{"ticker": "AAA", "day": date(2026, 11, d), "open": o, "high": h, "low": l, "close": c, "volume": v}
                for d in range(1, 21) for (o, h, l, c, v) in [(50, 51, 49, 50.5, 1e6)]]


def test_the_trader_records_the_shadow_and_never_touches_the_plans():
    t = tr.AutoTrader(_Db(), None, broker=None)
    t.raw = _Raw()
    plans = [at.Plan("AAA", 10, "buy", "open")]
    before = list(plans)
    asyncio.run(t._record_shortfall_shadow(date(2026, 11, 23), plans, {"AAA": 50.0}, {"AAA": 1e8}))
    assert plans == before
    key = tr.SHORTFALL_SHADOW_KEY.format(portfolio=tr.PORTFOLIO, day="2026-11-23")
    rec = json.loads(t.raw.kv[key])
    assert rec["orders"] == 1 and rec["edge_bps"] == ss.REFERENCE_EDGE_BPS and rec["rows"][0]["symbol"] == "AAA"


def test_a_failing_shadow_never_stops_the_run():
    class Broken(_Db):
        async def query(self, sql, *a):
            raise ConnectionError("db down")

    t = tr.AutoTrader(Broken(), None, broker=None)
    t.raw = _Raw()
    asyncio.run(t._record_shortfall_shadow(date(2026, 11, 23), [at.Plan("AAA", 1, "buy", "open")], {"AAA": 5.0}, {}))
    assert not t.raw.kv


# 27 Nov 2026 (owner approved): the recorder moved from before the orders to after them, so it can never delay a send; in `finally`, so a raising
# send loop still leaves the day's record.
def test_the_shadow_is_called_in_run_once_after_the_orders_even_when_the_loop_raises():
    import pathlib
    src = pathlib.Path(tr.__file__).read_text(encoding="utf-8")
    body = src.split("async def run_once")[1].split("async def _halted")[0]
    assert body.index("plans = [p for p in plans if p.qty > 0]") < body.index("self._send_sliced(") < body.index("finally:") < body.index("_record_shortfall_shadow")


# ── live quote spread (21 Nov): the daily-bar estimate overstates spreads about 3x against IEX quotes, so quotes lead ──

def test_a_quoted_name_uses_its_quote_spread_and_says_so():
    plans = [at.Plan("QQQQ", 100, "buy", "open")]
    rows = ss.shadow_verdicts(plans, {"QQQQ": 50.0}, {"QQQQ": _bars(rng=0.03)}, {"QQQQ": 5e9}, quote_spread_bps={"QQQQ": 4.0})
    assert rows[0]["spread_source"] == "iex_quote" and rows[0]["spread_bps"] == 4.0
    assert rows[0]["cost_bps"] < 10


def test_bar_spread_is_scaled_by_the_measured_overlap_and_labelled():
    overlap = {f"N{i}": (30.0, 90.0) for i in range(12)}            # (quote bps, bar bps): bars read 3x
    scale = ss.bars_scale(overlap)
    assert abs(scale - 1 / 3) < 1e-9
    plans = [at.Plan("UNQ", 100, "buy", "open")]
    bars = {"UNQ": _bars(rng=0.02)}
    raw = ss.shadow_verdicts(plans, {"UNQ": 50.0}, bars, {"UNQ": 5e9})[0]
    scaled = ss.shadow_verdicts(plans, {"UNQ": 50.0}, bars, {"UNQ": 5e9}, bars_scale=scale)[0]
    assert raw["spread_source"] == "bars_unscaled" and scaled["spread_source"] == "bars_scaled"
    assert abs(scaled["spread_bps"] - raw["spread_bps"] * scale) < 0.01


def test_too_little_overlap_means_no_scaling_is_invented():
    assert ss.bars_scale({f"N{i}": (30.0, 90.0) for i in range(5)}) is None
    assert ss.bars_scale({}) is None


def test_the_trader_reads_quotes_and_records_the_sources():
    class QDb(_Db):
        async def query(self, sql, *a):
            if "tick_quotes" in sql:
                return [{"ticker": "AAA", "med": 6.0, "n": 900}]
            return await super().query(sql, *a)

    t = tr.AutoTrader(QDb(), None, broker=None)
    t.raw = _Raw()
    asyncio.run(t._record_shortfall_shadow(date(2026, 11, 23), [at.Plan("AAA", 10, "buy", "open")], {"AAA": 50.0}, {"AAA": 1e8}))
    rec = json.loads(t.raw.kv[tr.SHORTFALL_SHADOW_KEY.format(portfolio=tr.PORTFOLIO, day="2026-11-23")])
    assert rec["rows"][0]["spread_source"] == "iex_quote" and rec["rows"][0]["spread_bps"] == 6.0
    assert "bars_scale" in rec and "quoted_names" in rec


def test_the_round_trip_is_gated_for_openings_and_exits_are_never_gated(monkeypatch):
    # One-way 44 bps passes 66 at the 1.5 bar although the round trip is 88: the old fields stay, the new ones say so.
    monkeypatch.setattr(ss, "shortfall_cost_bps", lambda *a, **k: 44.0)
    plans = [at.Plan("AAA", 1, "buy", "open"), at.Plan("BBB", 1, "sell", "close")]
    rows = ss.shadow_verdicts(plans, {"AAA": 10.0, "BBB": 10.0}, {}, {}, edge_bps=66.0)
    by = {r["symbol"]: r for r in rows}
    assert by["AAA"]["would_pass"] is True and by["AAA"]["round_trip_bps"] == 88.0 and by["AAA"]["would_pass_round_trip"] is False
    assert by["BBB"]["would_pass_round_trip"] is None and by["BBB"]["borrow_included"] is False
    summary = ss.summarise(rows)
    assert summary["opening_orders_gated_round_trip"] == 1 and summary["would_veto_round_trip"] == 1 and summary["would_veto"] == 0
