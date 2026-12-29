"""Borrowing a stock the practice account is short has suddenly become dearer or scarcer. It changes no order and says nothing of direction."""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import pattern_followup as pf
from shared.utils import quant_patterns as qp

_BORROW_SQL = """
    WITH held AS (
        SELECT symbol FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND filled_qty > 0 AND status <> 'duplicate' AND day > CURRENT_DATE - 400
        GROUP BY symbol HAVING sum(CASE WHEN side = 'buy' THEN filled_qty ELSE -filled_qty END) < -0.001
    )
    SELECT b.ticker, b.day, b.fee_rate, b.available FROM borrow_rates b JOIN held h ON h.symbol = b.ticker
    WHERE b.day > ($1::timestamptz)::date ORDER BY b.ticker, b.day
"""


def _histories(inputs: Inputs) -> Dict[str, List[Tuple[Any, Optional[float], Optional[float]]]]:
    out: Dict[str, List[Tuple[Any, Optional[float], Optional[float]]]] = {}
    for r in rows_of(inputs, "borrow"):
        out.setdefault(r["ticker"], []).append((qp.day_of(r["day"]), None if r["fee_rate"] is None else float(r["fee_rate"]),
                                                None if r["available"] is None else float(r["available"])))
    return {t: sorted(v, key=lambda x: x[0]) for t, v in out.items()}


def detect(inputs: Inputs) -> List[Finding]:
    histories = _histories(inputs)
    if not histories:
        return []
    newest = max(h[-1][0] for h in histories.values())
    out = []
    for ticker, history in sorted(histories.items()):
        if history[-1][0] != newest:
            continue
        now = qp.borrow_stress(history, len(history) - 1)
        earlier = qp.borrow_stress(history, len(history) - 2) if len(history) > 1 else None
        if not now or not now["stressed"] or (earlier and earlier["stressed"]):
            continue                                            # said once, when it starts
        cause = []
        if now["fee_jumped"]:
            cause.append(f"The quoted fee is {now['fee']:.1f}% a year against a usual {now['prior_fee']:.1f}% over the earlier snapshots.")
        if now["supply_fell"]:
            cause.append(f"Shares available to borrow are {now['available']:,.0f} against a usual {now['prior_available']:,.0f}.")
        out.append(Finding(
            subject=ticker, session=newest, stocks=(ticker,), cause=tuple(cause),
            headline=f"{ticker}, which the account is short, has become {'dearer' if now['fee_jumped'] else 'scarcer'} to borrow",
            numbers={k: now[k] for k in ("fee", "prior_fee", "available", "prior_available")},
            checks=(Check(5, "whether the borrow is still dear or scarce"),
                    Check(21, "whether the stock moved against the S&P 500 by more than its own usual")),
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    if check.sessions == 21:
        got = pf.size_after(finding.subject, finding.session, check.sessions, inputs.closes)
        return None if got is None else Verdict(got["larger"], f"moved {got['ratio']:.2f}x its own usual over {check.sessions} sessions")
    history = _histories(inputs).get(finding.subject)
    if not history:
        return Verdict(None, "no longer held short, so its borrow was not read")
    day, fee, available = history[-1]
    if day <= finding.session:
        return None
    prior_fee, prior_available = finding.numbers.get("prior_fee"), finding.numbers.get("prior_available")
    dear = fee is not None and prior_fee is not None and fee >= qp.FEE_FLOOR_PCT and fee >= 1.5 * prior_fee
    scarce = available is not None and bool(prior_available) and available <= 0.5 * prior_available
    return Verdict(bool(dear or scarce), f"fee {'unknown' if fee is None else f'{fee:.1f}%'}, shares available "
                                         f"{'unknown' if available is None else f'{available:,.0f}'} on {day}")


PATTERN = Pattern(id="quant_borrow", version=1, title="Borrow tightening on a short", claim="operational", daily_cap=5, detect=detect, judge=judge,
                  queries=(Query("borrow", _BORROW_SQL, 45),), needs_closes=True, every_minutes=360)
