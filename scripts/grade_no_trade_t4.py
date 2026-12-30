"""T4, the no-trade rule replayed on the live order stream (registered 18 Nov 2026, reports/Quant methods and trading bot research - 18 Nov.md).
Read-only; the rule is never applied. Under 30 complete sessions it computes nothing but the count.

As registered: skip an add or trim unless the dollar change is at least 35% of the name's target dollars and at least $250 (exits, opens, flips and
any order that reverses a position's sign still go). Replay 30 sessions of `auto_trade_orders` after 30 Nov. Bar: at least 40% fewer add/trim
orders, mean exposure deviation under 25 bps of NAV, and savings at the observed 8 bps a side of at least 5 bps per 21 sessions. Unit: session.
Details the registration left open, fixed on 4 Dec 2026 before any counterfactual was computed:
  sessions      the first 30 days from 1 Dec with orders whose outcomes are all on record.
  start         both books begin from the positions recorded as filled before 1 Dec.
  target        a name the trader ordered: its actual position plus the signed shares ordered; any other name: its actual position.
  counterfactual an order the rule lets through fills in full at the day's price; one it skips leaves the position, and the gap is judged again
                next session.
  price         the order's reference price, else its fill price, else the last daily close before the day. A name with none is left out and counted.
  deviation     per session, the larger of |net| and |gross| dollar difference between the counterfactual and the target, over NAV; the bar reads
                the mean over sessions. The mean absolute per-name difference is reported beside it.
  savings       (notional the trader ordered minus notional the rule sends) / NAV, summed, times 8 bps, per 21 sessions.

Run: as scripts/grade_fair_combined.py, with scripts/grade_no_trade_t4.py.
"""
import asyncio
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

START = date(2026, 12, 1)
SESSIONS = 30
SHARE, MIN_USD = 0.35, 250.0
COST_BPS = 8.0
ORDER_CUT, MAX_DEVIATION_BPS, MIN_SAVING_BPS = 0.40, 25.0, 5.0
SMALL = 1e-3
Order = Mapping[str, Any]          # symbol, side, qty, filled_qty, reason, ref_price, fill_price


def _signed(side: object, qty: float) -> float:
    return float(qty) if str(side).lower() == "buy" else -float(qty)


def goes(held: float, target: float, price: float) -> Tuple[bool, bool]:
    """(sent, forced): forced orders are exits, opens and sign changes; otherwise the add or trim must pass both tests."""
    if abs(target - held) <= SMALL:
        return False, False
    if abs(target) <= SMALL or abs(held) <= SMALL or (held > 0) != (target > 0):
        return True, True
    change = abs(target - held) * price
    return change >= SHARE * abs(target) * price and change >= MIN_USD, False


def replay(start: Mapping[str, float], days: Sequence[Tuple[date, Sequence[Order]]], prices: Mapping[Tuple[date, str], float],
           nav: Mapping[date, float]) -> Dict[str, Any]:
    actual = dict(start)
    counter = dict(start)
    deviations: List[float] = []
    per_name: List[float] = []
    saved = 0.0
    n_actual = n_counter = forced = unpriced = 0
    for day, orders in days:
        value = nav[day]
        target = dict(actual)
        for o in orders:
            target[o["symbol"]] = target.get(o["symbol"], 0.0) + _signed(o["side"], o["qty"])
        order_price = {o["symbol"]: float(o.get("ref_price") or o.get("fill_price") or 0) for o in orders}
        n_actual += sum(1 for o in orders if o["reason"] in ("add", "trim"))
        ordered = sent_usd = net = gross = absolute = 0.0
        names = 0
        for s in sorted(set(target) | set(counter)):
            price = order_price.get(s) or prices.get((day, s), 0.0)
            want, have = target.get(s, 0.0), counter.get(s, 0.0)
            if price <= 0:
                unpriced += 1
                counter[s] = want
                continue
            ordered += sum(abs(float(o["qty"])) * price for o in orders if o["symbol"] == s)
            sent, must = goes(have, want, price)
            if sent:
                sent_usd += abs(want - have) * price
                counter[s] = have = want
                forced += must
                n_counter += not must
            if abs(want) > SMALL or abs(have) > SMALL:
                names += 1
                net += (have - want) * price
                gross += (abs(have) - abs(want)) * price
                absolute += abs(have - want) * price
        saved += (ordered - sent_usd) / value
        deviations.append(max(abs(net), abs(gross)) / value * 1e4)
        per_name.append(absolute / names / value * 1e4 if names else 0.0)
        for o in orders:
            actual[o["symbol"]] = actual.get(o["symbol"], 0.0) + _signed(o["side"], o.get("filled_qty") or 0.0)
        actual = {s: q for s, q in actual.items() if abs(q) > SMALL}
        counter = {s: q for s, q in counter.items() if abs(q) > SMALL}
    n = len(days)
    cut = 1.0 - n_counter / n_actual if n_actual else 0.0
    deviation = sum(deviations) / n if n else 0.0
    saving = saved * COST_BPS * 21.0 / n if n else 0.0
    bars = {"add_trim_orders_cut_40pct": cut >= ORDER_CUT, "mean_deviation_under_25bps": deviation < MAX_DEVIATION_BPS,
            "saving_5bps_per_21_sessions": saving >= MIN_SAVING_BPS}
    return {"sessions": n, "add_trim_orders_actual": n_actual, "add_trim_orders_rule": n_counter, "order_cut": cut, "forced_orders_rule": forced,
            "mean_deviation_bps": deviation, "mean_per_name_deviation_bps": sum(per_name) / n if n else 0.0,
            "saving_bps_per_21_sessions": saving, "unpriced_name_days": unpriced, "bars": bars, "met": all(bars.values())}


def complete_days(orders: Sequence[Mapping[str, Any]], start: date = START) -> List[date]:
    """Days from `start` with orders, up to the first day that still has an order without a recorded outcome."""
    out: List[date] = []
    for day in sorted({o["day"] for o in orders if o["day"] >= start}):
        if any(o["day"] == day and o.get("order_id") and not o.get("fill_status") for o in orders):
            break
        out.append(day)
    return out


async def main() -> None:
    from shared.db import get_timescale
    from shared.utils.yardstick import positions_after

    db = await get_timescale()
    orders = [dict(r) for r in await db.query(
        "SELECT day, symbol, side, qty, filled_qty, reason, ref_price, fill_price, order_id, fill_status FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND status <> 'duplicate' ORDER BY day, id") or []]
    days = complete_days(orders)
    if len(days) < SESSIONS:
        print(json.dumps({"status": "too early: nothing is computed", "complete_sessions": len(days), "needed": SESSIONS}))
        return
    days = days[:SESSIONS]
    start = positions_after([(o["day"], o["symbol"], o["side"], o["filled_qty"]) for o in orders if o["day"] < START], START)
    symbols = sorted(set(start) | {o["symbol"] for o in orders if days[0] <= o["day"] <= days[-1]})
    prices: Dict[Tuple[date, str], float] = {}
    nav: Dict[date, Optional[float]] = {}
    for day in days:
        for r in await db.query("SELECT DISTINCT ON (ticker) ticker, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day < $2::date "
                                "AND day > $2::date - 15 AND close > 0 ORDER BY ticker, day DESC", symbols, day) or []:
            prices[(day, r["ticker"])] = float(r["close"])
        row = await db.query_one("SELECT equity FROM auto_trade_equity WHERE portfolio = 'b1_extremes' AND day = $1::date", day)
        nav[day] = float(row["equity"]) if row and row["equity"] else None
    missing = [d.isoformat() for d in days if not nav[d]]
    if missing:
        print(json.dumps({"status": "cannot be graded: account value missing", "days": missing}))
        return
    by_day = [(d, [o for o in orders if o["day"] == d and o.get("order_id")]) for d in days]
    out = replay(start, by_day, prices, {d: float(v) for d, v in nav.items() if v})
    print(json.dumps({"status": "registered reading", "from": days[0].isoformat(), "to": days[-1].isoformat(), **out}, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
