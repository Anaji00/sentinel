"""
shared/utils/altdata_census.py

The US Census advance monthly retail sales spreadsheet (marts_current.xlsx and the archive's rsYYMM.xlsx). Pure parsing.

This is a survey estimate of retail sales by kind of business. It is NOT card-spending data.
"""
from __future__ import annotations

import calendar
import re
from datetime import date
from typing import Dict, List, Optional, Sequence

from pydantic import BaseModel

from shared.utils.altdata_map import TOTAL

# Columns of Table 1 (0-based): seasonally adjusted current month, previous month, and the same two months a year earlier.
_ADJ_CUR, _ADJ_PREV, _ADJ_CUR_LY, _ADJ_PREV_LY = 9, 10, 12, 13
_MONTHS = {name.lower(): i for i, name in enumerate(calendar.month_abbr) if name}
MIN_LAG_DAYS, MAX_LAG_DAYS = 10, 75          # a file dated outside this window after its month end is a re-upload, not the release
_ARCHIVE_ROW = re.compile(r'<a href="(rs(\d\d)(\d\d)\.xlsx)">[^<]*</a>.{0,200}?(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}', re.S)


class RetailEstimate(BaseModel):
    naics: str
    label: str
    period: date                              # first day of the month the estimate is for
    estimate: str                             # "advance", or "preliminary" where the release prints no advance figure
    sales: float                              # millions of dollars, seasonally adjusted
    sales_year_ago: float

    @property
    def yoy(self) -> float:
        return self.sales / self.sales_year_ago - 1.0


class ArchiveFile(BaseModel):
    name: str
    period: date
    file_date: date


def _num(cell: Optional[str]) -> Optional[float]:
    try:
        value = float(str(cell).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _text(row: Sequence[Optional[str]], i: int) -> str:
    return (row[i] or "").strip() if i < len(row) else ""


def release_period(rows: Sequence[Sequence[Optional[str]]]) -> date:
    """The month the release is about, read from the column headings."""
    for i, row in enumerate(rows[:20]):
        if _text(row, 0).upper().startswith("NAICS") and i + 1 < len(rows):
            year = re.match(r"(\d{4})", _text(row, _ADJ_CUR))
            month = re.match(r"([A-Za-z]{3})", _text(rows[i + 1], _ADJ_CUR))
            if year and month and month.group(1).lower() in _MONTHS:
                return date(int(year.group(1)), _MONTHS[month.group(1).lower()], 1)
    raise ValueError("no month heading found in the retail release")


def _previous_month(d: date) -> date:
    return date(d.year - 1, 12, 1) if d.month == 1 else date(d.year, d.month - 1, 1)


def parse_release(rows: Sequence[Sequence[Optional[str]]]) -> List[RetailEstimate]:
    """One estimate per kind of business: the advance month, else the preliminary previous month. A row without either is left out."""
    period = release_period(rows)
    out: Dict[str, RetailEstimate] = {}
    pending_code = ""
    started = False
    for row in rows:
        code, label = _text(row, 0), _text(row, 1)
        if code.upper().startswith("NAICS") or code == "code":
            started = True
            continue
        if not started:
            continue
        if code.startswith("("):              # the footnotes
            break
        code = code.replace(" ", "")
        if not re.fullmatch(r"\d{3,6}(,\d{3,6})*", code):
            code = ""
        has_values = len(row) > _ADJ_PREV_LY and any(_text(row, i) for i in (_ADJ_CUR, _ADJ_PREV))
        if not has_values:
            pending_code = code or pending_code     # a long name wraps: the code is on the first line, the figures on the next
            continue
        name = code or pending_code
        pending_code = ""
        if not name:
            if TOTAL in out or not label.lower().startswith("total"):
                continue
            name = TOTAL                            # the first "total" line is retail and food services, all of it
        for column, base, month, kind in ((_ADJ_CUR, _ADJ_CUR_LY, period, "advance"),
                                          (_ADJ_PREV, _ADJ_PREV_LY, _previous_month(period), "preliminary")):
            now, ago = _num(row[column]), _num(row[base])
            if now is not None and ago is not None:
                out.setdefault(name, RetailEstimate(naics=name, label=label.rstrip(" ."), period=month, estimate=kind,
                                                    sales=now, sales_year_ago=ago))
                break
    if TOTAL not in out:
        raise ValueError("the retail release has no total line")
    return list(out.values())


def lag_days(period: date, known: date) -> int:
    return (known - date(period.year, period.month, calendar.monthrange(period.year, period.month)[1])).days


def usable_release(period: date, known: date) -> bool:
    return MIN_LAG_DAYS <= lag_days(period, known) <= MAX_LAG_DAYS


def archive_files(listing_html: str) -> List[ArchiveFile]:
    """The .xlsx releases in the archive's directory listing, oldest first, whose file date can stand for the release date."""
    out = []
    for name, yy, mm, stamp in _ARCHIVE_ROW.findall(listing_html):
        if not 1 <= int(mm) <= 12:
            continue
        item = ArchiveFile(name=name, period=date(2000 + int(yy), int(mm), 1), file_date=date.fromisoformat(stamp))
        if usable_release(item.period, item.file_date):
            out.append(item)
    return sorted(out, key=lambda f: f.period)


__all__ = ["ArchiveFile", "MAX_LAG_DAYS", "MIN_LAG_DAYS", "RetailEstimate", "archive_files", "lag_days", "parse_release",
           "release_period", "usable_release"]
