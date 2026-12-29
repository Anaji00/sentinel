"""The practice account's market sensitivity over the last 21 sessions has come apart from what its holdings were expected to carry. A measure of
the account, not of any stock; it changes no size and no stop."""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import book_exposure as bx
from shared.utils import quant_patterns as qp
from shared.utils import yardstick as ys

_EQUITY_SQL = """
    SELECT day, equity, spy_close, (to_jsonb(t) ->> 'spy_at_equity')::float8 AS spy_at_equity FROM auto_trade_equity t
    WHERE portfolio = 'b1_extremes' AND day > ($1::timestamptz)::date ORDER BY day
"""
_FILLS_SQL = "SELECT day, symbol, side, filled_qty FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND filled_qty > 0 AND status <> 'duplicate' AND day > ($1::timestamptz)::date ORDER BY day"
_CLOSES_SQL = """
    SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY(ARRAY(
        SELECT symbol::text FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND day > CURRENT_DATE - 90 AND filled_qty > 0 AND status <> 'duplicate' UNION SELECT 'SPY'))
      AND day > ($1::timestamptz)::date AND close > 0
"""


def _read(inputs: Inputs, back: int = 0) -> Optional[Dict[str, object]]:
    """Realised and expected beta over the 21 intervals ending `back` intervals before the newest, from 1 Dec 2026 on (the sizes changed then)."""
    rows = [(r["day"], r["equity"], r["spy_close"], r.get("spy_at_equity")) for r in rows_of(inputs, "equity")]
    fills = [(r["day"], r["symbol"], r["side"], r["filled_qty"]) for r in rows_of(inputs, "fills")]
    closes: Dict[str, Dict] = {}
    for r in rows_of(inputs, "closes"):
        closes.setdefault(r["ticker"], {})[qp.day_of(r["day"])] = float(r["close"])
    rows = [r for r in rows if r[1] and r[2]]
    if back:
        rows = rows[:-back]
    since = [r for r in rows if qp.day_of(r[0]) >= ys.SINCE]
    if len(since) < qp.BETA_INTERVALS:
        return None
    first = max(0, len(rows) - qp.BETA_INTERVALS - 1)
    window = rows[first:]
    betas = ys.interval_betas(window, fills, closes, ys.SINCE)
    account: List[float] = []
    market: List[float] = []
    expected: List[float] = []
    for (d0, e0, s0, a0), (d1, e1, s1, a1) in zip(window, window[1:]):
        day = qp.day_of(d1)
        if day < ys.SINCE or betas.get(day) is None:
            continue
        account.append(float(e1) / float(e0) - 1.0)
        market.append(float(a1) / float(a0) - 1.0 if a0 and a1 else float(s1) / float(s0) - 1.0)
        expected.append(betas[day])
    realised = qp.realised_beta(account, market)
    if realised is None:
        return None
    mean_expected = sum(expected[-qp.BETA_INTERVALS:]) / qp.BETA_INTERVALS
    return {"realised": realised, "expected": mean_expected, "gap": realised - mean_expected, "day": qp.day_of(window[-1][0]),
            "equity": float(window[-1][1]), "fills": fills, "closes": closes}


def _largest(got: Dict[str, object], top: int = 5) -> List[Tuple[str, float]]:
    """The names adding most to the expected beta now: weight x beta."""
    closes, day, equity = got["closes"], got["day"], got["equity"]
    spy = bx.daily_returns({d: c for d, c in closes.get("SPY", {}).items() if d < day})
    out = []
    for name, qty in ys.positions_after(got["fills"], day).items():
        own = {d: c for d, c in closes.get(name, {}).items() if d < day}
        beta, _ = bx.beta_and_vol(bx.daily_returns(own), spy)
        if beta is not None and equity:
            out.append((name, qty * own[max(own)] / equity * beta))
    return sorted(out, key=lambda x: -abs(x[1]))[:top]


def detect(inputs: Inputs) -> List[Finding]:
    got = _read(inputs)
    if not got or abs(got["gap"]) <= qp.BETA_GAP:
        return []
    before = _read(inputs, back=1)
    if before and abs(before["gap"]) > qp.BETA_GAP:
        return []                                               # said once, when it starts
    largest = _largest(got)
    return [Finding(
        subject="account", session=got["day"], stocks=(),
        headline=(f"The account moved with the market at {got['realised']:+.2f} over 21 sessions, "
                  f"against {got['expected']:+.2f} expected from its holdings"),
        cause=("Largest shares of the expected sensitivity now: " + ", ".join(f"{n} {v:+.3f}" for n, v in largest),) if largest else (),
        numbers={"realised_beta": round(got["realised"], 3), "expected_beta": round(got["expected"], 3), "gap": round(got["gap"], 3)},
        checks=(Check(5, "whether the gap is still over 0.3"), Check(21, "whether the gap is still over 0.3 on a wholly new window")),
    )]


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = _read(inputs)
    if not got or got["day"] <= finding.session:
        return None
    return Verdict(abs(got["gap"]) > qp.BETA_GAP, f"realised {got['realised']:+.2f}, expected {got['expected']:+.2f} to {got['day']}")


PATTERN = Pattern(id="quant_beta_drift", version=1, title="Account sensitivity off its sizing", claim="operational", daily_cap=1, detect=detect,
                  judge=judge, queries=(Query("equity", _EQUITY_SQL, 60), Query("fills", _FILLS_SQL, 400), Query("closes", _CLOSES_SQL, 330)),
                  every_minutes=720)
