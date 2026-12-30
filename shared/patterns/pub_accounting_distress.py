"""Pattern: SEC accounting red flag paired with elevated short-sale or borrow pressure."""
from __future__ import annotations

from datetime import date
from typing import Dict, List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap

_Q_FLAGS = Query(
    name="red_flags",
    sql="SELECT accession, ticker, form, flag_type, severity, filed_date, summary FROM sec_accounting_red_flags WHERE filed_date >= ($1::timestamptz)::date",
    days=14,
)
_Q_BORROW = Query(
    name="borrow",
    sql="SELECT ticker, fee_rate, taken_at FROM borrow_rates WHERE day >= ($1::timestamptz)::date AND taken_at >= $1",
    days=7,
)


def _judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    return ap.size_verdict(check, finding, inputs, larger_holds=True)


def _to_date(val: object, fallback: date) -> date:
    if isinstance(val, date):
        return val.date() if hasattr(val, "hour") else val
    if isinstance(val, str) and len(val) >= 10:
        try:
            return date.fromisoformat(val[:10])
        except ValueError:
            return fallback
    return fallback


def _detect(inputs: Inputs) -> List[Finding]:
    borrow_by_tk: Dict[str, float] = {}
    for b in rows_of(inputs, "borrow"):
        tk = str(b.get("ticker") or "").upper()
        fee = b.get("fee_rate")
        if tk and fee is not None:
            borrow_by_tk[tk] = max(borrow_by_tk.get(tk, 0.0), float(fee))

    fallback_session: date = inputs.now.date()
    out: List[Finding] = []
    seen = set()
    for r in rows_of(inputs, "red_flags"):
        tk = str(r.get("ticker") or "").upper()
        if not tk or tk in seen:
            continue
        seen.add(tk)
        session = min(_to_date(r.get("filed_date"), fallback_session), fallback_session)
        fee = borrow_by_tk.get(tk)
        cause = [f"SEC {r.get('form')}: {r.get('summary') or r.get('flag_type')} (filed {r.get('filed_date')})"]
        if fee is not None and fee >= 2.0:
            cause.append(f"Elevated IBKR borrow fee ({fee:.1f}%)")
        out.append(
            Finding(
                subject=tk,
                session=session,
                headline=f"{tk}: SEC {r.get('form')} accounting notice ({r.get('flag_type')})",
                cause=cause,
                numbers={"borrow_fee": fee or 0.0, "severity": r.get("severity") or "high", "accession": str(r.get("accession") or "")},
                stocks=[tk],
                checks=[
                    Check(sessions=1, what=f"{tk} next-session move size vs usual"),
                    Check(sessions=5, what=f"{tk} 5-session move size vs peers"),
                ],
            )
        )
    return out


PATTERN = Pattern(
    id="pub_accounting_distress",
    version=1,
    title="Accounting filing notice and borrow strain",
    claim="size",
    daily_cap=20,
    every_minutes=180,
    queries=(_Q_FLAGS, _Q_BORROW),
    detect=_detect,
    judge=_judge,
    needs_closes=True,
)
