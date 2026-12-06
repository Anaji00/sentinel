"""
shared/utils/altdata_health.py

Whether each alternative-data feed is current, judged against its own release rhythm. Pure.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Dict, Optional

from pydantic import BaseModel


class FeedSpec(BaseModel):
    label: str
    cadence: str
    max_obs_age_days: int                 # newest observation older than this means the publisher or the parser has stopped
    max_check_age_hours: int = 36         # no successful check for this long means our collector has stopped


FEEDS: Dict[str, FeedSpec] = {
    # Released Tuesdays with data to the weekend before: 2 to about 10 days old; a skipped week reaches 17.
    "portwatch": FeedSpec(label="IMF PortWatch ports and chokepoints", cadence="weekly (Tuesday)", max_obs_age_days=17),
    # The month's first day is the observation date: mid-next-month release, so up to about 80 days old before the next one.
    "census_retail": FeedSpec(label="US Census advance retail sales", cadence="monthly (mid-month)", max_obs_age_days=85),
    "gscpi": FeedSpec(label="NY Fed Global Supply Chain Pressure Index", cadence="monthly (early month)", max_obs_age_days=75),
    "wikipedia": FeedSpec(label="Wikipedia page views (company articles)", cadence="daily", max_obs_age_days=5),
    # Port trade is published about five weeks after the month; observation date is the month's first day.
    "census_ports": FeedSpec(label="US Census imports by port", cadence="monthly", max_obs_age_days=110),
    "npm": FeedSpec(label="npm package downloads", cadence="daily", max_obs_age_days=5),
    "indeed": FeedSpec(label="Indeed Hiring Lab US job postings", cadence="weekly", max_obs_age_days=35),
    # Border crossings are published about two months after the month; the observation date is its first day.
    "bts": FeedSpec(label="BTS inbound border crossings", cadence="monthly", max_obs_age_days=125),
    "drought": FeedSpec(label="US Drought Monitor", cadence="weekly (Thursday)", max_obs_age_days=17),
    # The observation date is the month's first day; a month appears early in the second month after it.
    "imf": FeedSpec(label="IMF monthly commodity prices", cadence="monthly", max_obs_age_days=100),
    "bis": FeedSpec(label="BIS policy rates and inflation abroad", cadence="monthly", max_obs_age_days=100),
    "bls": FeedSpec(label="BLS figures (kept record)", cadence="monthly", max_obs_age_days=75),
    "nyfed_target": FeedSpec(label="New York Fed target range (kept record)", cadence="daily", max_obs_age_days=7),
    "nasa_fires": FeedSpec(label="NASA FIRMS heat detections at oil terminals", cadence="daily", max_obs_age_days=14),
}


class FeedHealth(BaseModel):
    feed: str
    label: str
    cadence: str
    status: str                           # ok | stale | failing | never | off
    detail: str
    last_ok_at: Optional[datetime] = None
    newest_obs: Optional[date] = None


def assess(feed: str, now: datetime, last_ok_at: Optional[datetime], newest_obs: Optional[date], last_error: Optional[str] = None,
           enabled: bool = True, off_reason: str = "Turned off in this deployment.") -> FeedHealth:
    spec = FEEDS[feed]
    if not enabled:
        status, detail = "off", off_reason
    elif last_ok_at is None or newest_obs is None:
        status, detail = ("failing", f"No successful read yet: {last_error}") if last_error else ("never", "No successful read yet.")
    elif now - last_ok_at > timedelta(hours=spec.max_check_age_hours):
        status = "failing"
        detail = f"No successful check for {(now - last_ok_at).total_seconds() / 3600:.0f} hours. {last_error or ''}".strip()
    elif (now.date() - newest_obs).days > spec.max_obs_age_days:
        status = "stale"
        detail = f"Newest observation is {(now.date() - newest_obs).days} days old; expected within {spec.max_obs_age_days}."
    else:
        status, detail = "ok", f"Newest observation is {(now.date() - newest_obs).days} days old."
    return FeedHealth(feed=feed, label=spec.label, cadence=spec.cadence, status=status, detail=detail, last_ok_at=last_ok_at,
                      newest_obs=newest_obs)


__all__ = ["FEEDS", "FeedHealth", "FeedSpec", "assess"]
