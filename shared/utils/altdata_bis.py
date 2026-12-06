"""
shared/utils/altdata_bis.py

Month-end central bank policy rates (dataset WS_CBPOL) and consumer-price inflation on a year earlier (WS_LONG_CPI) from the Bank
for International Settlements. Pure. US inflation comes from BLS: the BIS month for the US ran behind on 5 Dec 2026.

Source: BIS, central bank policy rates and consumer prices, data.bis.org. The Data Portal terms (data.bis.org/help/legal, read 5 Dec 2026) allow use with the
BIS cited as the source and no implied endorsement; the BIS may limit API access. Two small requests per pass.
"""
from __future__ import annotations

import csv
import io
import math
import re
from datetime import date
from typing import Dict, List, Mapping, Tuple

from shared.utils.altdata_series import Point

AREAS: Dict[str, str] = {"US": "United States", "XM": "Euro area", "JP": "Japan", "GB": "United Kingdom", "CN": "China", "IN": "India",
                         "CA": "Canada", "BR": "Brazil"}
INFLATION: Dict[str, str] = {"XM": "Euro area", "DE": "Germany", "JP": "Japan", "GB": "United Kingdom", "CN": "China", "IN": "India",
                             "CA": "Canada", "BR": "Brazil"}
YEAR_ON_YEAR = "771"                      # the BIS unit code for the change on a year earlier
_BASE = "https://stats.bis.org/api/v1/data/"
# (series prefix, areas wanted, address)
QUERIES: Tuple[Tuple[str, Dict[str, str], str], ...] = (
    ("rate", AREAS, f"{_BASE}WS_CBPOL/M.{'+'.join(AREAS)}/all"),
    ("cpi", INFLATION, f"{_BASE}WS_LONG_CPI/M.{'+'.join(INFLATION)}.{YEAR_ON_YEAR}/all"),
)
YEARS_BACK = 3
SERIES: Tuple[str, ...] = tuple(f"{prefix}:{a}" for prefix, areas, _ in QUERIES for a in areas)
_MONTH = re.compile(r"(\d{4})-(0[1-9]|1[0-2])")


def parse(text: str, prefix: str, areas: Mapping[str, str]) -> Tuple[List[Point], int]:
    """The wanted monthly points of one table, and how many of their rows could not be read."""
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or not {"REF_AREA", "TIME_PERIOD", "OBS_VALUE"} <= set(reader.fieldnames):
        raise ValueError(f"not a BIS monthly table: {text[:80]!r}")
    points: List[Point] = []
    unread = 0
    for row in reader:
        area = row.get("REF_AREA")
        if area not in areas:
            continue
        month = _MONTH.fullmatch(row.get("TIME_PERIOD") or "")
        try:
            value = float(row.get("OBS_VALUE") or "")
        except ValueError:
            value = math.nan
        if month and math.isfinite(value):
            points.append(Point(series=f"{prefix}:{area}", obs_date=date(int(month.group(1)), int(month.group(2)), 1), value=value))
        else:
            unread += 1
    return points, unread


__all__ = ["AREAS", "INFLATION", "QUERIES", "SERIES", "YEARS_BACK", "YEAR_ON_YEAR", "parse"]
