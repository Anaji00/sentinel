"""
shared/utils/ofac_actions.py

OFAC's page for one day's sanctions notices, https://ofac.treasury.gov/recent-actions/YYYYMMDD. A day without a notice answers 404. OFAC ended its
RSS feed on 31 January 2025 and its list page fills in by script, so the day's page is what a program can read. A second notice on one day has an
address of its own that nothing here points to, so only the first is read. Pure; collector-news fetches.
"""
from __future__ import annotations

import html
import re
from datetime import date, datetime, timedelta
from typing import List, Optional
from zoneinfo import ZoneInfo

SOURCE = "ofac_news"
DAY_URL = "https://ofac.treasury.gov/recent-actions/{day:%Y%m%d}"
_WASHINGTON = ZoneInfo("America/New_York")
_TITLE = re.compile(r"<h1[^>]*>(.*?)</h1>", re.S)
_DATE = re.compile(r"<time[^>]*>\s*(\d{2})/(\d{2})/(\d{4})\s*</time>")
_TAG = re.compile(r"<[^>]+>")


def days_to_read(now: datetime) -> List[date]:
    """Washington's today and yesterday, so a notice put up late in the evening is still read. Weekends have none."""
    today = now.astimezone(_WASHINGTON).date()
    return [d for d in (today, today - timedelta(days=1)) if d.weekday() < 5]


def parse_day(page: str, day: date) -> Optional[str]:
    """The notice's title, or None when the page is not that day's notice."""
    title, stamp = _TITLE.search(page), _DATE.search(page)
    if not title or not stamp or (int(stamp[3]), int(stamp[1]), int(stamp[2])) != (day.year, day.month, day.day):
        return None
    return " ".join(html.unescape(_TAG.sub("", title[1])).split()) or None


__all__ = ["DAY_URL", "SOURCE", "days_to_read", "parse_day"]
