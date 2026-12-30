"""Pattern: Elevated FDIC bank balance-sheet stress paired with CFPB consumer complaint spikes."""
from __future__ import annotations

from datetime import date
from typing import Dict, List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap

_Q_FDIC = Query(
    name="fdic",
    sql="SELECT cert, ticker, bank_name, uninsured_dep_pct, cre_to_equity_pct, stress_flag, report_date, ingested_at FROM fdic_bank_stress WHERE ticker IS NOT NULL AND stress_flag IN ('elevated', 'failed') AND ingested_at >= $1",
    days=120,
)
_Q_CFPB = Query(
    name="cfpb",
    sql="SELECT ticker, product, complaint_count, velocity_z, day FROM cfpb_complaints_daily WHERE day >= ($1::timestamptz)::date AND velocity_z >= 2.5",
    days=30,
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
    cfpb_by_tk: Dict[str, dict] = {}
    for c in rows_of(inputs, "cfpb"):
        tk = str(c.get("ticker") or "").upper()
        if tk and float(c.get("velocity_z") or 0) > float((cfpb_by_tk.get(tk) or {}).get("velocity_z") or 0):
            cfpb_by_tk[tk] = dict(c)

    fallback_session: date = inputs.now.date()
    out: List[Finding] = []
    seen = set()
    for b in rows_of(inputs, "fdic"):
        tk = str(b.get("ticker") or "").upper()
        if not tk or tk in seen:
            continue
        spike = cfpb_by_tk.get(tk)
        if b.get("stress_flag") != "failed" and spike is None:
            continue
        seen.add(tk)
        src_dates = [_to_date(b.get("ingested_at") or b.get("report_date"), fallback_session)]
        if b.get("report_date") is not None:
            src_dates.append(_to_date(b.get("report_date"), fallback_session))
        if spike and spike.get("day") is not None:
            src_dates.append(_to_date(spike.get("day"), fallback_session))
        session = min(max(src_dates), fallback_session)
        cause = [
            f"FDIC {b.get('stress_flag')}: {b.get('bank_name')} "
            f"(uninsured={b.get('uninsured_dep_pct') or '?'}%, CRE/eq={b.get('cre_to_equity_pct') or '?'}%)"
        ]
        if spike:
            cause.append(f"CFPB spike in {spike.get('product')}: {spike.get('complaint_count')} (+{float(spike['velocity_z']):.1f}σ)")
        out.append(
            Finding(
                subject=tk,
                session=session,
                headline=f"{tk}: Bank balance-sheet fragility and customer complaint surge",
                cause=cause,
                numbers={
                    "uninsured_dep_pct": float(b.get("uninsured_dep_pct") or 0.0),
                    "cfpb_z": float((spike or {}).get("velocity_z") or 0.0),
                    "fdic_cert": str(b.get("cert") or ""),
                },
                stocks=[tk],
                checks=[Check(sessions=5, what=f"{tk} 5-session move size vs bank peers")],
            )
        )
    return out


PATTERN = Pattern(
    id="pub_bank_fragility_pulse",
    version=1,
    title="Bank Call Report stress and complaint spike",
    claim="size",
    daily_cap=15,
    every_minutes=360,
    queries=(_Q_FDIC, _Q_CFPB),
    detect=_detect,
    judge=_judge,
    needs_closes=True,
)
