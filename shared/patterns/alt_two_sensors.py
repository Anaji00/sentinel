"""Two sensors on one waterway: while IMF PortWatch shows an open transit episode, has our own count of ships going dark in the same water moved too?

Fewer ships and fewer ships transmitting look alike from one side. Our counts move with receiver coverage, so the number of observations is printed.
"""
from __future__ import annotations

from datetime import date, timedelta
from statistics import fmean, median
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import alt_episodes as ep
from shared.utils import switches

# PortWatch waterway -> the site names our own AIS counts are stored under (oil_flow_daily).
SITES: Dict[str, str] = {"Malacca Strait": "singapore_approach", "Strait of Hormuz": "iranian_territorial", "Bab el-Mandeb Strait": "bab_el_mandeb"}
METRIC = "dark_events"
RECENT_DAYS, BASE_DAYS, MIN_RECENT, MIN_BASE = 7, 28, 5, 14
MIN_USUAL = 5.0                          # events a day; fewer and a ratio of two means nothing
APART = 2.0

TRANSITS_SQL = """
    SELECT DISTINCT ON (entity_id, obs_date) entity_id, name, obs_date, n_total FROM portwatch_daily
    WHERE kind = 'chokepoint' AND obs_date >= ($1::timestamptz)::date ORDER BY entity_id, obs_date, first_seen_at DESC
"""
COUNTS_SQL = """
    SELECT site, day, value, n FROM oil_flow_daily WHERE metric = 'dark_events' AND day >= ($1::timestamptz)::date
"""


def reading(rows: Sequence[Mapping[str, Any]], site: str, today: date) -> Optional[Tuple[date, float, float, int]]:
    """(last full day, recent mean, usual, observations in the recent days). Today is left out: it is not over."""
    daily = {ep.as_day(r["day"]): (float(r["value"]), int(r.get("n") or 0)) for r in rows if r["site"] == site and ep.as_day(r["day"]) < today}
    if not daily:
        return None
    last = max(daily)
    if (today - last).days > 3:
        return None
    recent = [daily[d] for d in (last - timedelta(days=i) for i in range(RECENT_DAYS)) if d in daily]
    base = [daily[d][0] for d in (last - timedelta(days=i) for i in range(RECENT_DAYS, RECENT_DAYS + BASE_DAYS)) if d in daily]
    if len(recent) < MIN_RECENT or len(base) < MIN_BASE or median(base) < MIN_USUAL:
        return None
    return last, fmean(v for v, _ in recent), median(base), sum(n for _, n in recent)


def _site(waterway: str) -> Optional[str]:
    """The site of our own counts. None for Hormuz with TERRITORY_OUTLINES: what was counted there as Iranian water lay in the Emirates' harbours, and
    the series falls when the label is put right, which would read as ships vanishing from the strait."""
    if waterway == "Strait of Hormuz" and switches.set_on(switches.TERRITORY_OUTLINES):
        return None
    return SITES.get(waterway)


def _apart(ratio: float) -> bool:
    return ratio >= APART or ratio <= 1 / APART


def detect(inputs: Inputs) -> List[Finding]:
    out: List[Finding] = []
    today = inputs.now.date()
    for entity, (name, daily) in ep.series_of(rows_of(inputs, "transits")).items():
        site = _site(name)
        found = ep.episodes(daily) if site else []
        if site is None or not found or found[-1].closed is not None:
            continue
        got = reading(rows_of(inputs, "counts"), site, today)
        now = ep.change_pct(daily, max(daily))
        if got is None or now is None:
            continue
        last, recent, usual, seen = got
        ratio = recent / usual
        if not _apart(ratio):
            continue
        both = "fewer transits while more ships go dark" if now < 0 and ratio > 1 else \
            "fewer transits and fewer dark events: less traffic, or less being heard" if now < 0 else \
            "more transits and more dark events" if ratio > 1 else "more transits while fewer ships go dark"
        out.append(Finding(
            subject=name, session=last - timedelta(days=last.weekday()),
            headline=f"{name}: our dark-ship count {ratio:.1f}x its usual while transits are {now:+.0f}% on a year earlier",
            cause=[f"The two together: {both}.",
                   f"Ours: {recent:.0f} dark events a day in the week to {last:%d %b} against a usual {usual:.0f}, from {seen} observations "
                   f"(area {site}). A change in receiver coverage looks the same.",
                   f"IMF PortWatch: transit data to {max(daily):%d %b}, a different and later-published measure. Source: IMF PortWatch."],
            numbers={"entity": entity, "site": site, "ratio": round(ratio, 2), "recent": round(recent, 1), "usual": round(usual, 1),
                     "observations": seen, "transit_pct": round(now, 1)},
            checks=[Check(5, f"is our dark-ship count still {APART:.0f} times its earlier usual (or half) the same way?")],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = reading(rows_of(inputs, "counts"), str(finding.numbers.get("site")), inputs.now.date())
    if got is None:
        return None
    last, recent, _, seen = got
    was, usual = float(finding.numbers["ratio"]), float(finding.numbers["usual"])
    ratio = recent / usual
    held = _apart(ratio) and (ratio > 1) == (was > 1)
    return Verdict(held, f"{'still apart' if held else 'back toward usual'}: {ratio:.1f}x the earlier usual in the week to {last:%d %b}, "
                         f"from {seen} observations")


PATTERN = Pattern(
    id="alt_two_sensors", version=1, title="Strait seen by two sensors", claim="operational", daily_cap=3, detect=detect, judge=judge,
    queries=(Query("transits", TRANSITS_SQL, 800), Query("counts", COUNTS_SQL, 45)), every_minutes=720,
)
