"""shared/utils/order_replay.plan_day must give exactly the orders the live trader sends from the same inputs (replay-to-live parity)."""
from __future__ import annotations

import asyncio
import random
from datetime import datetime
from types import SimpleNamespace

import pytest

from services.agents import auto_trader as tr
from shared.utils import market_cap as mc
from shared.utils.order_replay import Held, plan_day

NAMES = [f"T{i:02d}" for i in range(24)]


def _case(seed: int):
    rng = random.Random(seed)
    longs = rng.sample(NAMES[:12], 7)
    shorts = rng.sample(NAMES[12:], 7)
    closes = {t: round(rng.uniform(5, 600), 2) for t in NAMES}
    positions = []
    for t in rng.sample(NAMES, 10):
        qty = rng.choice([1, -1]) * rng.uniform(1, 40)
        qty = float(int(qty)) or 1.0 if qty < 0 else round(qty, 4)
        mark = closes[t] * rng.uniform(0.9, 1.1) if rng.random() < 0.8 else 0.0
        positions.append(Held(t, qty, round(mark, 2), round(qty * (mark or closes[t]), 2)))
    managed = {p.symbol for p in positions if rng.random() < 0.8} | set(rng.sample(NAMES, 3))
    return {
        "book": {"long": longs, "short": shorts, "risk_weights": {t: 0.5 for t in rng.sample(longs + shorts, 3)}},
        "allowed": set(NAMES) - set(rng.sample(NAMES, 2)),
        "positions": positions, "managed": managed, "portfolio_value": rng.uniform(20_000, 150_000), "closes": closes,
        "vetoes": {t: "8-K item 3.01" for t in rng.sample(longs + shorts, rng.randint(0, 2))},
        "unshortable": set(rng.sample(shorts, 1)), "adv_usd": {t: rng.choice([5e4, 5e8]) for t in NAMES},
        "capital_cap": rng.choice([None, 60_000.0]),
        "kept": {p.symbol for p in positions if p.symbol in longs and p.qty > 0 and rng.random() < 0.3},
    }


def _live_plans(c, monkeypatch, when=None, raw=None, result=None):
    """The real run_once with its reads replaced by the case and its sends recorded. `when`, `raw` (a store) and `result` (a dict that receives
    what the run returned) are for the two-window tests."""
    sent = []
    positions = [SimpleNamespace(symbol=p.symbol, qty=p.qty, current_price=p.current_price, market_value=p.market_value)
                 for p in c["positions"]]

    class Broker:
        paper = True

        async def is_market_open(self):
            return True

        async def get_account(self):
            return SimpleNamespace(portfolio_value=c["portfolio_value"])

        async def get_positions(self):
            return positions

        async def latest_prices(self, symbols):
            return {}

    class Db:
        async def query(self, sql, *args):
            if sql == tr._MANAGED_SQL:
                return [{"symbol": s} for s in c["managed"]]
            if sql == tr._PRICES_SQL:
                return [{"ticker": t, "close": c["closes"][t]} for t in args[0] if t in c["closes"]]
            if sql == tr._ADV_SQL:
                return [{"ticker": t, "adv": c["adv_usd"][t]} for t in args[0]]
            if sql == tr._NET_FILLED_SQL:
                return []
            raise AssertionError("unexpected query")

    t = tr.AutoTrader(Db(), None, broker=Broker())
    t.raw = raw

    def returns(value):
        async def f(*a, **k):
            return value
        return f

    book = {**c["book"], "vetoes": {}}
    patches = {"_done": returns(False), "_book": returns(book), "_stocks": returns(set(NAMES)), "_size_unknown": returns(set()),
               "_freeze_alert_weights": None, "_vetoes": returns(dict(c["vetoes"])), "_keep_size_unknown": returns(set(c["kept"])),
               "_check_and_record": returns([]), "_halted": returns(None), "_engine_stale": returns(None),
               "_scores_sessions_behind": returns(0), "_record_shortfall_shadow": returns(None), "_mark_done": returns(None),
               "_unshortable": returns(set(c["unshortable"]))}
    for name, fake in patches.items():
        if fake is None:
            async def same(b, today=None):            # 28 Nov 2026: the freeze also takes the day it sets the weights
                return b
            fake = same
        monkeypatch.setattr(t, name, fake)

    async def record(today, plan, ref=None, five_min_usd=None, urgent=False):
        sent.append(plan)
        return True

    # 29 Nov 2026 (Phase 2): caught before slicing. Parity is of the plan; slicing has its own tests (test_phase2_pure, test_phase2_wiring).
    monkeypatch.setattr(t, "_send_sliced", record)
    monkeypatch.setattr(mc, "large_caps", returns(set(c["allowed"])))
    monkeypatch.setattr(tr, "ORDER_GAP_SEC", 0)
    if c["capital_cap"] is not None:
        monkeypatch.setattr(tr, "capital_cap", lambda: c["capital_cap"])
    else:
        monkeypatch.setattr(tr, "capital_cap", lambda: None)
    monkeypatch.setenv("AUTO_TRADE_ALLOW_EMPTY", "1")
    for env in ("AUTO_TRADE_MAX_NAME_WEIGHT", "AUTO_TRADE_MAX_ADV_SHARE"):
        monkeypatch.delenv(env, raising=False)
    # 29 Nov 2026 (Phase 2): routine orders wait until 10:15, so the whole day's plan is read from a run after it.
    out = asyncio.run(t.run_once(when or datetime(2026, 11, 30, 10, 30, tzinfo=tr.NY)))
    assert "orders" in out, out
    if result is not None:
        result.update(out)
    return sent


@pytest.mark.parametrize("seed", range(40))
def test_the_replay_plans_the_same_orders_as_the_live_trader(seed, monkeypatch):
    c = _case(seed)
    live = _live_plans(c, monkeypatch)
    replay = plan_day(book=c["book"], allowed=c["allowed"], positions=c["positions"], managed=c["managed"],
                      portfolio_value=c["portfolio_value"], closes=c["closes"], vetoes=c["vetoes"], veto_scale=tr.veto_scale(),
                      leg=tr.leg_fraction(), max_name=0.03, capital_cap=c["capital_cap"], unshortable=c["unshortable"],
                      adv_usd=c["adv_usd"], participation=0.01, kept=c["kept"])
    # run_once skips a flip-open whose close did not fill; every close "fills" here, so the lists must match order for order.
    assert replay.plans == live


def test_the_cases_exercise_every_order_kind(monkeypatch):
    seen, kept = set(), 0
    for seed in range(40):
        c = _case(seed)
        kept += len(c["kept"])
        seen |= {p.reason for p in _live_plans(c, monkeypatch)}
    assert {"open", "add", "trim", "close", "flip-close", "flip-open"} <= seen and kept > 0
