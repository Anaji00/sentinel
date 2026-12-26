"""Pattern: US nuclear fleet offline jump coinciding with elevated RTO power demand."""
from __future__ import annotations

from datetime import date
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import pattern_followup as pf

_Q_ALT = Query(
    name="power",
    sql="SELECT feed, series, obs_date, value FROM alt_series WHERE feed IN ('nrc_nuclear', 'eia_grid') AND obs_date >= ($1::timestamptz)::date ORDER BY obs_date DESC",
    days=14,
)


def _judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    measured = []
    for tk in finding.stocks:
        got = pf.size_after(tk, finding.session, check.sessions, inputs.closes)
        if got is not None:
            measured.append((tk, got))
    if not measured:
        return None
    summary = ", ".join(f"{tk} {m['ratio']:.1f}x" for tk, m in measured)
    return Verdict(
        held=any(m["larger"] for _, m in measured),
        result=f"Basket move size vs usual against the S&P 500 to {measured[0][1]['to']}: {summary}.",
    )


def _detect(inputs: Inputs) -> List[Finding]:
    rows = rows_of(inputs, "power")
    offline_vals = [float(r["value"]) for r in rows if r.get("series") == "nrc:US_FLEET:offline_reactors"]
    fleet_pcts = [float(r["value"]) for r in rows if r.get("series") == "nrc:US_FLEET:avg_power_pct"]
    if not offline_vals or not fleet_pcts:
        return []
    latest_offline = offline_vals[0]
    latest_pct = fleet_pcts[0]
    if latest_offline < 8.0 and latest_pct > 85.0:
        return []

    pjm_peaks = [float(r["value"]) for r in rows if r.get("series") == "rto:PJM:peak_mwh"]
    erco_peaks = [float(r["value"]) for r in rows if r.get("series") == "rto:ERCO:peak_mwh"]
    cause = [f"NRC US nuclear fleet at {latest_pct:.1f}% average capacity ({int(latest_offline)} reactors offline)"]
    if pjm_peaks:
        cause.append(f"Latest PJM peak load: {pjm_peaks[0]:,.0f} MWh")
    if erco_peaks:
        cause.append(f"Latest ERCOT peak load: {erco_peaks[0]:,.0f} MWh")

    session: date = inputs.now.date()
    return [
        Finding(
            subject="CEG",
            session=session,
            headline=f"Nuclear fleet outage squeeze: {int(latest_offline)} US reactors offline ({latest_pct:.1f}% output)",
            cause=cause,
            numbers={"offline_reactors": latest_offline, "fleet_power_pct": latest_pct},
            stocks=["CEG", "VST", "SO", "DUK"],
            checks=[Check(sessions=5, what="Nuclear utility basket 5-session dispersion")],
            about="{}-W{:02d}".format(*session.isocalendar()[:2]),          # low water and outages last for weeks: once a week
        )
    ]


PATTERN = Pattern(
    id="pub_grid_nuclear_squeeze",
    version=1,
    title="Nuclear reactor outages and grid demand load",
    claim="size",
    daily_cap=5,
    every_minutes=360,
    queries=(_Q_ALT,),
    detect=_detect,
    judge=_judge,
    needs_closes=True,
)
