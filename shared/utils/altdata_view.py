"""
shared/utils/altdata_view.py

Summaries of the alternative-data series for the dashboard. Pure.
"""
from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence

from pydantic import BaseModel

from shared.utils import altdata_bis as bis
from shared.utils import altdata_imf as imf
from shared.utils import altdata_portwatch as pw


class SeriesLine(BaseModel):
    key: str
    label: str
    as_of: date
    value: float
    unit: str
    change: Optional[float]                # against a year earlier: percent, or points for a share
    change_unit: str
    history: List[float]                   # oldest first


def _by_series(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Dict[date, float]]:
    out: Dict[str, Dict[date, float]] = {}
    for r in rows:
        out.setdefault(r["series"], {})[r["obs_date"]] = float(r["value"])
    return out


def windowed(daily: Mapping[date, float], key: str, label: str, unit: str, points: int = 26) -> Optional[SeriesLine]:
    """A daily series as its latest 28-day mean, the change on a year earlier and a weekly history."""
    if not daily:
        return None
    end = max(daily)

    def mean(last: date) -> Optional[float]:
        values = [daily[d] for d in (last - timedelta(days=i) for i in range(pw.WINDOW_DAYS)) if d in daily]
        return sum(values) / len(values) if len(values) >= pw.MIN_WINDOW_DAYS else None

    level = mean(end)
    if level is None:
        return None
    yoy = pw.year_on_year(daily, end)
    history = [m for m in (mean(end - timedelta(weeks=w)) for w in range(points - 1, -1, -1)) if m is not None]
    return SeriesLine(key=key, label=label, as_of=end, value=level, unit=unit, change=None if yoy is None else (math.exp(yoy) - 1) * 100,
                      change_unit="%", history=history)


def stepped(series: Mapping[date, float], key: str, label: str, unit: str, year_back: timedelta, share: bool = False,
            points: int = 36) -> Optional[SeriesLine]:
    """A weekly or monthly series against its own observation a year earlier."""
    if not series:
        return None
    end = max(series)
    before = [d for d in series if d <= end - year_back]
    ago = series[max(before)] if before and (end - year_back - max(before)).days <= 31 else None
    if ago is None:
        change = None
    else:
        change = series[end] - ago if share else ((series[end] / ago - 1) * 100 if ago else None)
    return SeriesLine(key=key, label=label, as_of=end, value=series[end], unit=unit, change=change, change_unit="pts" if share else "%",
                      history=[series[d] for d in sorted(series)[-points:]])


def board(rows_by_feed: Mapping[str, Sequence[Mapping[str, Any]]]) -> List[SeriesLine]:
    out: List[Optional[SeriesLine]] = []
    indeed = _by_series(rows_by_feed.get("indeed", []))
    out.append(windowed(indeed.get("total_postings", {}), "indeed", "US job postings (Indeed index, Feb 2020 = 100)", "index"))
    bts = _by_series(rows_by_feed.get("bts", []))
    for series, label in (("trucks", "Trucks entering the US"), ("rail_containers_loaded", "Loaded rail containers entering the US")):
        out.append(stepped(bts.get(series, {}), f"bts:{series}", label, "a month", timedelta(days=365)))
    drought = _by_series(rows_by_feed.get("drought", []))
    out.append(stepped(drought.get("D2", {}), "drought", "Contiguous US in severe drought or worse", "% of area", timedelta(weeks=52), share=True,
                       points=104))
    return [line for line in out if line is not None]


def world(rows: Sequence[Mapping[str, Any]]) -> List[SeriesLine]:
    """IMF commodity prices, each with its change in percent on a year earlier."""
    series = _by_series(rows)
    year = timedelta(days=365)
    out = [stepped(series.get(f"price:{code}", {}), f"price:{code}", label, unit, year) for code, (_, label, unit) in imf.COMMODITIES.items()]
    return [line for line in out if line is not None]


def rates(rows: Sequence[Mapping[str, Any]]) -> List[SeriesLine]:
    """BIS month-end policy rates and inflation abroad, each with its change in points against a year earlier."""
    series = _by_series(rows)
    year = timedelta(days=365)
    out = [stepped(series.get(f"rate:{code}", {}), f"rate:{code}", f"Policy rate, {name}", "%", year, share=True)
           for code, name in bis.AREAS.items()]
    out += [stepped(series.get(f"cpi:{code}", {}), f"cpi:{code}", f"Consumer-price inflation, {name}", "%", year, share=True)
            for code, name in bis.INFLATION.items()]
    return [line for line in out if line is not None]


def downloads(rows: Sequence[Mapping[str, Any]], packages: Mapping[str, str]) -> List[SeriesLine]:
    series = _by_series(rows)
    lines = [windowed(series.get(ticker, {}), ticker, f"{ticker} ({package})", "a day") for ticker, package in packages.items()]
    return sorted((x for x in lines if x is not None), key=lambda x: -(x.change if x.change is not None else -1e9))


__all__ = ["SeriesLine", "board", "downloads", "rates", "stepped", "windowed", "world"]
