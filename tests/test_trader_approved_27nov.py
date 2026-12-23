"""The trader changes the owner approved on 27 November 2026: a flip opens only after its close fills, nothing trades on positions that read empty while
fills are on record, a held name merely missing from the size table is kept for a while, holidays are not missed sessions, and a copy of the model report
outlives the live keys under the same age limit."""
import asyncio
import json
from datetime import date, datetime

import pytest

from services.agents import auto_trader as tr
from shared.utils import auto_trade as at
from shared.utils import market_cap as mc
from shared.utils.signal_store import FACTOR_BACKUP_KEY, FACTOR_REPORT_KEY


class _Order:
    def __init__(self, status, order_id="o1"):
        self.status, self.order_id = status, order_id


class _Broker:
    paper = True

    def __init__(self, status):
        self.status, self.sent = status, []

    async def submit_order(self, symbol, qty, side, **kw):
        self.sent.append(symbol)
        return _Order(self.status)

    async def get_order_status(self, order_id):
        return None if self.status is None else _Order(self.status)


class _Db:
    def __init__(self):
        self.rows = []

    async def execute(self, sql, *a):
        self.rows.append(a)


# ── a flip opens only once its close has filled ──

@pytest.mark.parametrize("status,filled", [(tr.OrderStatus.FILLED, True), (tr.OrderStatus.CANCELLED, False), (tr.OrderStatus.REJECTED, False),
                                           (None, False)])
def test_only_a_complete_fill_lets_the_other_side_open(status, filled):
    t = tr.AutoTrader(_Db(), None, broker=_Broker(status))
    t._unfilled_closes = set()
    asyncio.run(t._send(date(2026, 11, 30), at.Plan("AAA", 1.0, "sell", "flip-close"), 10.0))
    assert ("AAA" not in t._unfilled_closes) is filled


def test_a_close_still_working_after_the_wait_is_not_a_fill(monkeypatch):
    monkeypatch.setattr(tr, "FLIP_WAIT_SEC", 2)

    async def no_sleep(_):
        return None

    monkeypatch.setattr(tr.asyncio, "sleep", no_sleep)
    working = next(s for s in tr.OrderStatus if s not in (tr.OrderStatus.FILLED, tr.OrderStatus.CANCELLED, tr.OrderStatus.REJECTED))
    assert asyncio.run(tr.AutoTrader(_Db(), None, broker=_Broker(working))._await_fill("o1")) is False


def test_the_send_loop_skips_the_open_of_an_unfilled_or_failed_close():
    body = __import__("inspect").getsource(tr.AutoTrader.run_once)
    loop = body[body.index("for i, plan in enumerate(plans):"):body.index("finally:")]      # 28 Nov 2026: indexed for price batches
    assert loop.index('plan.reason == "flip-open" and plan.symbol in self._unfilled_closes') < loop.index("continue") < loop.index("self._send_sliced(")      # 29 Nov 2026: the loop sends through the slicer
    assert 'not ok and plan.reason == "flip-close"' in loop


# ── positions that read empty while fills are on record ──

def test_an_empty_position_list_with_open_fills_on_record_stops_before_any_order():
    body = __import__("inspect").getsource(tr.AutoTrader.run_once)
    guard = body[body.index("AUTO_TRADE_ALLOW_EMPTY"):body.index("kept = await self._keep_size_unknown")]
    assert "_NET_FILLED_SQL" in guard and '"halted": why' in guard and "positions_empty_with_fills" in guard
    assert body.index("AUTO_TRADE_ALLOW_EMPTY") < body.index("self._send_sliced(")      # 29 Nov 2026: see above
    # A first run has no filled orders, and a book closed in full nets to zero: neither is stopped.
    # The netting left the query for _open_from_fills, which applies splits before it sums the
    # signed balances; a HAVING back in SQL would net pre-split quantities and strand a name that
    # split while it was held. The rule this guards is the behaviour, so assert that instead.
    assert "filled_qty > 0" in tr._NET_FILLED_SQL
    _rows = [{"symbol": "ABC", "day": "2026-01-02", "side": "buy", "filled_qty": 10.0},
             {"symbol": "ABC", "day": "2026-01-03", "side": "sell", "filled_qty": 10.0}]
    assert tr._open_from_fills([]) == []                 # a first run stops nothing
    assert tr._open_from_fills(_rows) == []              # bought then sold in full: flat, stops nothing
    assert tr._open_from_fills(_rows[:1]) == ["ABC"]     # still held: this is what halts the run
    assert tr._open_from_fills(_rows[:1] + [dict(_rows[1], filled_qty=4.0)]) == ["ABC"]  # part-closed


# ── a held name merely missing from the size table ──

class _Hash:
    def __init__(self, caps=None):
        self.h, self.caps = {}, caps or {}

    async def hmget(self, key, names):
        assert key == mc.CAPS_KEY
        return [self.caps.get(n) for n in names]

    async def hgetall(self, key):
        return dict(self.h)

    async def hset(self, key, field, value):
        self.h[field] = value

    async def hdel(self, key, *fields):
        for f in fields:
            self.h.pop(f, None)


def _trader(raw):
    t = tr.AutoTrader(_Db(), None, broker=None)
    t.raw = raw
    return t


def test_missing_is_not_the_same_as_small():
    t = _trader(_Hash({"SMALL": "100000.0", "BIG": "5000000000.0"}))
    assert asyncio.run(t._size_unknown({"long": ["GONE", "SMALL"], "short": ["BIG", "FUND"]}, {"GONE", "SMALL", "BIG"})) == {"GONE"}


def test_a_held_unknown_is_kept_for_five_sessions_unless_vetoed_or_not_held():
    t = _trader(_Hash())
    held, unknown = {"GONE": 5.0, "VETO": -3.0}, {"GONE", "VETO", "NOTHELD"}
    book = {"long": ["GONE", "NOTHELD"], "short": ["VETO"]}

    def keep(day, names, vetoes, legs=book):
        return asyncio.run(t._keep_size_unknown(day, names, held, vetoes, legs))

    assert keep(date(2026, 11, 30), unknown, {"VETO": "8-K"}) == {"GONE"}
    assert keep(date(2026, 12, 7), unknown, {"VETO": "8-K"}) == {"GONE"}        # four sessions in between (1-4 Dec)
    assert keep(date(2026, 12, 8), unknown, {"VETO": "8-K"}) == set()
    # Back in the table, then missing again: the count starts over.
    assert keep(date(2026, 12, 9), set(), {}) == set() and t.raw.h == {}
    assert keep(date(2026, 12, 10), {"GONE"}, {}) == {"GONE"}
    # A rebuild that moved the name to the other leg: the old long is not kept, it closes.
    assert keep(date(2026, 12, 10), {"GONE"}, {}, {"long": [], "short": ["GONE"]}) == set()


def test_without_the_asset_list_nothing_is_kept():
    assert asyncio.run(_trader(_Hash())._size_unknown({"long": ["SPDN"], "short": ["X"]}, None)) == set()


@pytest.mark.parametrize("missing", [0.025, 0.25, 0.5, 0.8])
def test_keeping_names_never_raises_gross_exposure_above_the_design(missing):
    longs, shorts = [f"L{i}" for i in range(80)], [f"S{i}" for i in range(80)]
    px = {t: 10.0 for t in longs + shorts}
    held = at.target_shares(at.target_weights(longs, shorts, 0.5), 100_000.0, px)
    k = int(80 * missing)
    kept = set(longs[:k]) | set(shorts[:k])
    full, day = {"long": longs, "short": shorts}, {"long": longs[k:], "short": shorts[k:]}
    weighed = at.with_kept(day, full, kept)
    weights = at.cap_weights(at.target_weights(weighed["long"], weighed["short"], 0.5), 0.03)
    target = {t: q for t, q in at.target_shares(weights, 100_000.0, px).items() if t not in kept}
    after = dict(held)
    for p in at.plan_orders(target, {t: q for t, q in held.items() if t not in kept}, set(held) - kept, px):
        after[p.symbol] = after.get(p.symbol, 0.0) + (p.qty if p.side == "buy" else -p.qty)
    assert sum(abs(q) * px[t] for t, q in after.items()) / 100_000.0 <= 1.001
    assert day["long"] == longs[k:]                     # the day's book is not changed by weighing


def test_run_once_weighs_with_the_kept_names_before_the_drift_beta_and_drops_them_before_the_targets():
    body = __import__("inspect").getsource(tr.AutoTrader.run_once)
    # 28 Nov 2026: the beta line is now net_beta (held exposure, which includes kept names; the planned-weight fallback does too).
    assert (body.index("at.with_kept(book, full_book, kept)") < body.index("net_beta = ") < body.index("at.cap_weights(")
            < body.index("at.target_shares(weights, equity, prices, _setting(") < body.index("at.plan_orders("))


def test_kept_names_are_left_out_of_order_planning():
    body = __import__("inspect").getsource(tr.AutoTrader.run_once)
    assert "managed - kept, prices)" in body
    plans = at.plan_orders({}, {k: v for k, v in {"GONE": 5.0, "OUT": 2.0}.items() if k != "GONE"}, {"GONE", "OUT"} - {"GONE"}, {"OUT": 10.0})
    assert [(p.symbol, p.reason) for p in plans] == [("OUT", "close")]


# ── holidays ──

def test_a_holiday_is_not_a_missed_session():
    assert at.weekdays_between(date(2026, 11, 25), date(2026, 11, 27)) == 0       # Thanksgiving
    assert at.weekdays_between(date(2026, 11, 25), date(2026, 11, 30)) == 1       # the 27th, a half day, still counts
    assert at.weekdays_between(date(2026, 11, 20), date(2026, 11, 25)) == 2


# ── the stored copy ──

class _Kv:
    def __init__(self, store):
        self.store = store

    async def get(self, k):
        return self.store.get(k)


class _Bars:
    async def query_one(self, sql, *a):
        return {"n": 0}


def _behind(store):
    t = tr.AutoTrader(_Bars(), None, broker=None)
    t.raw = _Kv(store)
    return asyncio.run(t._scores_sessions_behind())


def test_the_copy_answers_when_the_live_report_has_expired_and_old_copies_still_halt():
    assert _behind({}) is None and at.scores_too_old(None)
    old = _behind({FACTOR_BACKUP_KEY: json.dumps({"as_of": "2026-11-06"})})
    assert old >= at.MAX_SESSIONS_BEHIND and at.scores_too_old(old)
    # The live report wins over the copy.
    assert _behind({FACTOR_REPORT_KEY: json.dumps({"as_of": datetime.now(tr.NY).date().isoformat()}),
                    FACTOR_BACKUP_KEY: json.dumps({"as_of": "2026-11-06"})}) == 0


def test_stored_scores_are_used_only_while_their_own_date_passes_the_age_limit():
    def read(copy):
        t = tr.AutoTrader(_Bars(), None, broker=None)
        t.raw = _Kv({FACTOR_BACKUP_KEY: json.dumps(copy)} if copy else {})
        return asyncio.run(t._backup_scores())

    today = datetime.now(tr.NY).date().isoformat()
    assert read({"as_of": today, "scores": {"AAA": {"percentile": 0.9}}}) == ({"AAA": {"percentile": 0.9}}, today)
    for bad in ({"as_of": "2026-11-06", "scores": {"AAA": {}}}, {"scores": {"AAA": {}}}, None):
        assert read(bad) == ({}, None)


def test_the_engine_writes_the_copy_with_the_publish_and_only_the_trader_reads_it():
    import pathlib
    root = pathlib.Path(__file__).resolve().parents[1]
    engine = (root / "services/agents/factor_engine.py").read_text(encoding="utf-8")
    assert engine.index("await raw.set(FACTOR_REPORT_KEY") < engine.index('if horizon_scores.get("monthly"):') < engine.index(
        "await raw.set(FACTOR_BACKUP_KEY") < engine.index("await self._keep_and_grade")
    readers = [p.name for p in (root / "services").rglob("*.py")
               if "FACTOR_BACKUP_KEY" in p.read_text(encoding="utf-8", errors="replace")]
    assert sorted(readers) == ["auto_trader.py", "factor_engine.py"]
    assert FACTOR_BACKUP_KEY.startswith("sentinel:factor_model:backup:")
