"""Pattern: Congressional disclosure overlapping a material Federal Register rule or PAC flow."""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Dict, List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap
from shared.utils.house_ptr import live_rows_sql

_Q_CONGRESS = Query(
    name="congress",
    sql="SELECT doc_id, member, ticker, side, committee_conflict, filed_date FROM congress_trades WHERE ticker IS NOT NULL "
        f"AND {live_rows_sql()} AND filed_date >= ($1::timestamptz)::date",
    days=30,
)
_Q_FEDREG = Query(
    name="fedreg",
    sql="SELECT document_number, title, affected_tickers, updated_at FROM federal_register_inspection WHERE is_material AND updated_at >= $1",
    days=21,
)
_Q_PAC = Query(
    name="pac",
    sql="SELECT ticker, SUM(amount_usd) AS total_usd, MAX(contribution_date) AS latest_date FROM fec_pac_contributions WHERE ticker IS NOT NULL AND contribution_date >= ($1::timestamptz)::date GROUP BY ticker",
    days=90,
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
    fallback_session: date = inputs.now.date()
    rules_by_tk: Dict[str, List[str]] = defaultdict(list)
    rule_dates_by_tk: Dict[str, List[date]] = defaultdict(list)
    for r in rows_of(inputs, "fedreg"):
        r_date = _to_date(r.get("updated_at"), fallback_session) if r.get("updated_at") is not None else None
        for tk in r.get("affected_tickers") or ():
            key = str(tk).upper()
            rules_by_tk[key].append(str(r.get("title") or r.get("document_number") or "Rule"))
            if r_date is not None:
                rule_dates_by_tk[key].append(r_date)
    pac_by_tk: Dict[str, float] = {}
    pac_date_by_tk: Dict[str, date] = {}
    for p in rows_of(inputs, "pac"):
        if p.get("ticker"):
            tk_key = str(p["ticker"]).upper()
            pac_by_tk[tk_key] = float(p.get("total_usd") or 0.0)
            if p.get("latest_date") is not None:
                pac_date_by_tk[tk_key] = _to_date(p.get("latest_date"), fallback_session)
    trades_by_tk: Dict[str, List[dict]] = defaultdict(list)
    for t in rows_of(inputs, "congress"):
        tk = str(t.get("ticker") or "").upper()
        if tk:
            trades_by_tk[tk].append(dict(t))

    out: List[Finding] = []
    for tk, trades in sorted(trades_by_tk.items()):
        conflicts = [t for t in trades if t.get("committee_conflict")]
        rules = rules_by_tk.get(tk) or []
        pac_usd = pac_by_tk.get(tk, 0.0)
        if not conflicts and len(trades) < 2:
            continue
        if not rules and pac_usd <= 0 and not conflicts:
            continue
        src_dates = [_to_date(t.get("filed_date"), fallback_session) for t in trades]
        src_dates.extend(rule_dates_by_tk.get(tk, ()))
        if pac_usd > 0 and tk in pac_date_by_tk:
            src_dates.append(pac_date_by_tk[tk])
        session = min(max(src_dates), fallback_session)
        cause = [f"{len(trades)} STOCK Act disclosure(s) on {tk}"]
        if conflicts:
            cause.append(f"Committee overlap: {conflicts[0]['committee_conflict']} ({conflicts[0]['member']})")
        if rules:
            cause.append(f"Material Federal Register rule: {rules[0][:120]}")
        if pac_usd > 0:
            cause.append(f"Corporate PAC disbursements: ${pac_usd:,.0f} in last 90d")
        out.append(
            Finding(
                subject=tk,
                session=session,
                headline=f"{tk}: Congressional disclosure aligns with policy or PAC activity",
                cause=cause,
                numbers={"trades": len(trades), "conflicts": len(conflicts), "rules": len(rules), "pac_usd": round(pac_usd, 2)},
                stocks=[tk],
                checks=[Check(sessions=5, what=f"{tk} 5-session move size following policy convergence")],
            )
        )
    return out


PATTERN = Pattern(
    id="pub_policy_insider_trifecta",
    version=1,
    title="Lawmaker disclosure and regulatory overlap",
    claim="size",
    daily_cap=20,
    every_minutes=360,
    queries=(_Q_CONGRESS, _Q_FEDREG, _Q_PAC),
    detect=_detect,
    judge=_judge,
    needs_closes=True,
)
