"""
shared/utils/altdata_gscpi.py

The New York Fed Global Supply Chain Pressure Index file: one column per monthly vintage, one row per observation month. Pure parsing.

© Federal Reserve Bank of New York. Content from the New York Fed subject to the Terms of Use at newyorkfed.org.
"""
from __future__ import annotations

import calendar
import csv
import io
from datetime import date, datetime, timedelta
from typing import Dict, List

from pydantic import BaseModel

_EXCEL_EPOCH = date(1899, 12, 30)
KNOWN_ON_WEEKDAY = 6                     # the Fed states the 4th business day; two days of margin


class GscpiPoint(BaseModel):
    vintage: date                        # first day of the month the vintage was published in
    month: date                          # first day of the observation month
    value: float


def _month(text: str) -> date:
    text = text.strip()
    parsed = datetime.strptime(text, "%d-%b-%y" if len(text.rsplit("-", 1)[-1]) == 2 else "%d-%b-%Y")   # two-digit years since 4 Dec 2026
    return date(parsed.year, parsed.month, 1)


def _vintage(cell: str) -> date:
    """A vintage heading: an Excel day number until November 2026, "12/1/2026" in the file posted on 4 December 2026."""
    if "/" in cell:
        d = datetime.strptime(cell.strip(), "%m/%d/%Y").date()
    else:
        d = _EXCEL_EPOCH + timedelta(days=int(float(cell)))
    return date(d.year, d.month, 1)


def parse_vintages(text: str) -> List[GscpiPoint]:
    reader = csv.reader(io.StringIO(text.lstrip("﻿")))
    header = next(reader, [])
    if not header or header[0].strip() != "Date":
        raise ValueError("not the GSCPI vintage file")
    vintages = [_vintage(cell) for cell in header[1:]]
    points: List[GscpiPoint] = []
    for row in reader:
        if not row or not row[0].strip():
            continue
        month = _month(row[0])
        for vintage, cell in zip(vintages, row[1:]):
            try:
                value = float(cell)
            except ValueError:
                continue                 # #N/A: the month did not exist yet in that vintage
            if value == value and month < vintage:
                points.append(GscpiPoint(vintage=vintage, month=month, value=value))
    if not points:
        raise ValueError("the GSCPI file holds no values")
    return points


def known_date(vintage: date) -> date:
    """The date a vintage can be treated as public: the KNOWN_ON_WEEKDAY-th weekday of its month."""
    seen = 0
    for day in range(1, calendar.monthrange(vintage.year, vintage.month)[1] + 1):
        d = date(vintage.year, vintage.month, day)
        seen += d.weekday() < 5
        if seen == KNOWN_ON_WEEKDAY:
            return d
    raise ValueError("a month has more than six weekdays")


def changes(points: List[GscpiPoint]) -> Dict[date, float]:
    """Per vintage: its newest month minus the month before, both as that vintage printed them."""
    by_vintage: Dict[date, Dict[date, float]] = {}
    for p in points:
        by_vintage.setdefault(p.vintage, {})[p.month] = p.value
    out: Dict[date, float] = {}
    for vintage, series in sorted(by_vintage.items()):
        months = sorted(series)[-2:]
        if len(months) == 2 and (months[1] - months[0]).days <= 31:
            out[vintage] = series[months[1]] - series[months[0]]
    return out


__all__ = ["GscpiPoint", "KNOWN_ON_WEEKDAY", "changes", "known_date", "parse_vintages"]
