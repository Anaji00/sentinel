"""Pattern: Low-water Mississippi/Ohio river gauge readings affecting inland grain barge transit."""
from __future__ import annotations

from datetime import date
from typing import List

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, rows_of
from shared.utils.public_physical_dev import USGS_RIVER_GAUGES

_Q_WATER = Query(
    name="water",
    sql="SELECT feed, series, obs_date, value FROM alt_series WHERE feed IN ('usgs_water', 'usda_crops') AND obs_date >= $1::date ORDER BY obs_date DESC",
    days=14,
)


def _detect(inputs: Inputs) -> List[Finding]:
    thresholds = {series: (label, low_ft) for _, series, label, low_ft in USGS_RIVER_GAUGES}
    latest_by_series = {}
    for r in rows_of(inputs, "water"):
        s = str(r.get("series") or "")
        if s and s not in latest_by_series:
            latest_by_series[s] = float(r["value"])

    alerts = []
    for series, (label, low_ft) in thresholds.items():
        if series in latest_by_series and latest_by_series[series] <= low_ft:
            alerts.append((label, latest_by_series[series], low_ft))
    if not alerts:
        return []

    cause = [f"{label}: {val:.1f} ft (low-water threshold {low_ft:.1f} ft)" for label, val, low_ft in alerts]
    session: date = inputs.now.date()
    return [
        Finding(
            subject="ADM",
            session=session,
            headline=f"Inland river barge low-water watch ({len(alerts)} gauge(s) below threshold)",
            cause=cause,
            numbers={"low_gauges": len(alerts), "lowest_ft": min(v for _, v, _ in alerts)},
            stocks=["ADM", "BG", "UNP", "CSX"],
            checks=[Check(sessions=5, what="Ag and rail basket 5-session move dispersion")],
        )
    ]


PATTERN = Pattern(
    id="pub_barge_grain_chokepoint",
    version=1,
    title="Inland river low-water barge constraint",
    claim="context",
    daily_cap=5,
    every_minutes=360,
    queries=(_Q_WATER,),
    detect=_detect,
)
