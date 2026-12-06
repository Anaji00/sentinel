"""
shared/utils/altdata_imf.py

Monthly world commodity prices from the IMF's public SDMX service. Pure.

Source: International Monetary Fund, Primary Commodity Price System (PCPS), data.imf.org.
Interest rates and inflation come from the BIS (shared/utils/altdata_bis.py), which may be read on a schedule.

IMF's terms forbid bulk automated downloading without permission, so the scheduled read is off unless IMF_MONTHLY_ENABLED is set.
"""
from __future__ import annotations

import math
import os
import re
import xml.etree.ElementTree as ET
from datetime import date
from typing import Dict, List, Mapping, Optional, Tuple

from shared.utils.altdata_series import Point

ENABLE_ENV = "IMF_MONTHLY_ENABLED"
BASE = "https://api.imf.org/external/sdmx/2.1/data/"
YEARS_BACK = 3
MAX_BYTES = 2_000_000                     # the answer is about 15 KB with one month; three years stays far below this

# code -> (published form, label, unit)
COMMODITIES: Dict[str, Tuple[str, str, str]] = {
    "PALLFNF": ("INDEX", "All commodities (IMF index)", "index"),
    "POILBRE": ("USD", "Brent crude oil", "$/barrel"),
    "PNGAS": ("INDEX", "Natural gas (IMF index)", "index"),
    "PCOPP": ("USD", "Copper", "$/tonne"),
    "PWHEAMT": ("USD", "Wheat", "$/tonne"),
    "PGOLD": ("USD", "Gold", "$/ounce"),
}
QUERIES: Tuple[str, ...] = (
    f"PCPS/G001.{'+'.join(COMMODITIES)}.INDEX+USD.M",
)
SERIES: Tuple[str, ...] = tuple(f"price:{c}" for c in COMMODITIES)
_MONTH = re.compile(r"(\d{4})-M(0[1-9]|1[0-2])")


def enabled() -> bool:
    return (os.getenv(ENABLE_ENV) or "").strip().lower() in {"1", "true", "yes", "on"}


def _series_id(attributes: Mapping[str, str]) -> Optional[str]:
    code, country = attributes.get("INDICATOR"), attributes.get("COUNTRY", "")
    if code in COMMODITIES and country == "G001" and attributes.get("DATA_TRANSFORMATION") == COMMODITIES[code][0]:
        return f"price:{code}"
    return None


def _observation(attributes: Mapping[str, str]) -> Optional[Tuple[date, float]]:
    month = _MONTH.fullmatch(attributes.get("TIME_PERIOD", ""))
    try:
        value = float(attributes.get("OBS_VALUE", ""))
    except ValueError:
        return None
    if not month or not math.isfinite(value):
        return None
    return date(int(month.group(1)), int(month.group(2)), 1), value


def parse(data: bytes) -> Tuple[List[Point], int]:
    """The wanted monthly points of one answer, and how many of their observations could not be read."""
    if len(data) > MAX_BYTES or b"<!DOCTYPE" in data[:2000]:
        raise ValueError(f"not an IMF data answer ({len(data)} bytes)")
    points: List[Point] = []
    unread = 0
    for element in ET.fromstring(data).iter():
        series = _series_id(element.attrib) if element.tag.rsplit("}", 1)[-1] == "Series" else None
        if series is None:
            continue
        for child in element:
            if child.tag.rsplit("}", 1)[-1] != "Obs":
                continue
            found = _observation(child.attrib)
            if found:
                points.append(Point(series=series, obs_date=found[0], value=found[1]))
            else:
                unread += 1
    return points, unread


__all__ = ["BASE", "COMMODITIES", "ENABLE_ENV", "MAX_BYTES", "QUERIES", "SERIES", "YEARS_BACK", "enabled", "parse"]
