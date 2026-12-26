"""Pattern: Critical CISA zero-day exploit or HIPAA breach paired with live cloud service incident."""
from __future__ import annotations

from datetime import date
from typing import Dict, List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap

_Q_CYBER = Query(
    name="cyber",
    sql="SELECT event_id, source, ticker, entity_name, severity, summary, event_date FROM cyber_breach_events WHERE ticker IS NOT NULL AND severity = 'critical' AND event_date >= ($1::timestamptz)::date ORDER BY event_date DESC, event_id",
    days=14,
)
_Q_CLOUD = Query(
    name="cloud",
    sql="SELECT outage_id, provider, ticker, indicator, active_incidents, headline FROM cloud_infra_outages WHERE observed_date >= ($1::timestamptz)::date AND (active_incidents > 0 OR indicator <> 'none')",
    days=3,
)


def _judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    return ap.size_verdict(check, finding, inputs, larger_holds=True)


def _detect(inputs: Inputs) -> List[Finding]:
    outages_by_tk: Dict[str, dict] = {}
    for c in rows_of(inputs, "cloud"):
        tk = str(c.get("ticker") or "").upper()
        if tk:
            outages_by_tk[tk] = dict(c)

    session: date = inputs.now.date()
    out: List[Finding] = []
    seen = set()
    for ev in rows_of(inputs, "cyber"):
        tk = str(ev.get("ticker") or "").upper()
        if not tk or tk in seen:
            continue
        seen.add(tk)
        outage = outages_by_tk.get(tk)
        cause = [f"{str(ev.get('source') or 'cyber').upper()}: {ev.get('summary') or ev.get('entity_name')}"]
        if outage:
            cause.append(f"Active service outage at {outage.get('provider')}: {outage.get('headline')}")
        out.append(
            Finding(
                subject=tk,
                session=session,
                headline=f"{tk}: Critical security exposure" + (" with live service disruption" if outage else ""),
                cause=cause,
                numbers={"active_incidents": int((outage or {}).get("active_incidents") or 0), "ref_id": str(ev.get("event_id") or "")},
                stocks=[tk],
                checks=[Check(sessions=1, what=f"{tk} next-session move size")],
                about=str(ev.get("event_id") or ""),
            )
        )
    return out


PATTERN = Pattern(
    id="pub_cyber_cloud_shock",
    version=1,
    title="Critical exploit notice and service disruption",
    claim="size",
    daily_cap=20,
    every_minutes=180,
    queries=(_Q_CYBER, _Q_CLOUD),
    detect=_detect,
    judge=_judge,
    needs_closes=True,
)
