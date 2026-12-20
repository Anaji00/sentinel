"""
shared/utils/county_jobs.py

County jobs and unemployment (reports/Everyday reader features - 16 Dec.md, F5) from BLS Local Area Unemployment Statistics flat files
(download.bls.gov/pub/time.series/la/). Not FRED.

Pure: file text in, per-state tables out. services/agents/everyday_job.py downloads the current five-year file (and the one before when
the window reaches back into it) only when BLS has updated it, parses it here in a thread and stores one Redis key per state;
services/api_gateway/routes/everyday.py reads those keys.

Series ids are LAUCN + county FIPS (5) + 0000000 + measure: 03 unemployment rate, 04 unemployed, 05 employed, 06 labour force. Periods
M01-M12 are months; M13 (annual average) is skipped. A value of "-" is missing (October 2025, the federal shutdown, for example) and
stays missing; footnote P marks a preliminary month.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils import local_money as lm

LAUS_BASE = "https://download.bls.gov/pub/time.series/la/"
AREA_FILE = "la.area"
WINDOW_MONTHS = 13
JOBS_KEY = "sentinel:everyday:jobs:{state}"          # per state: county_tables() output for that state
MODIFIED_KEY = "sentinel:everyday:jobs_source"        # {file: Last-Modified} of the files last parsed
MEASURES = {"03": "rate", "04": "unemployed", "05": "employed", "06": "labor_force"}

Month = Tuple[int, int]


def _add_months(m: Month, n: int) -> Month:
    i = m[0] * 12 + (m[1] - 1) + n
    return i // 12, i % 12 + 1


def month_text(m: Month) -> str:
    return f"{m[0]:04d}-{m[1]:02d}"


def current_files(today: date) -> List[str]:
    """The five-year 'CurrentU' files that cover the 13 months before the latest county month (BLS publishes counties about two months
    late, so the window reaches back 16 months from today): one file, or two around the turn of a five-year block."""
    newest = (today.year, today.month)
    oldest = _add_months(newest, -(WINDOW_MONTHS + 3))
    names = []
    for year in (oldest[0], newest[0]):
        start = year % 100 // 5 * 5
        name = f"la.data.0.CurrentU{start:02d}-{start + 4:02d}"
        if name not in names:
            names.append(name)
    return names


def parse_area(text: str) -> Dict[str, str]:
    """County names from la.area: {fips: "Autauga County, AL"} (area type F, code CN + FIPS + zeros)."""
    out: Dict[str, str] = {}
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) < 3 or parts[0] != "F" or not parts[1].startswith("CN"):
            continue
        fips = lm.county_fips(parts[1][2:7])
        if fips:
            out[fips] = parts[2].strip()
    return out


def parse_data(lines: Iterable[str], keep_from: Month) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """County rows of a LAUS data file from `keep_from` on: {fips: {"YYYY-MM": {rate, unemployed, employed, labor_force, prelim}}}.
    Other areas, annual averages and malformed lines are skipped; "-" stays None."""
    out: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for line in lines:
        if not line.startswith("LAUCN"):
            continue
        parts = line.split("\t")
        if len(parts) < 4:
            continue
        sid, year, period = parts[0].strip(), parts[1].strip(), parts[2].strip()
        if len(sid) != 20 or not period.startswith("M") or period == "M13":
            continue
        measure = MEASURES.get(sid[-2:])
        fips = lm.county_fips(sid[5:10])
        try:
            m = (int(year), int(period[1:]))
        except ValueError:
            continue
        if measure is None or fips is None or not 1 <= m[1] <= 12 or m < keep_from:
            continue
        raw = parts[3].strip()
        try:
            value: Optional[float] = float(raw)
        except ValueError:
            value = None
        cell = out.setdefault(fips, {}).setdefault(month_text(m), {"prelim": False})
        cell[measure] = value
        if len(parts) > 4 and "P" in parts[4]:
            cell["prelim"] = True
    return out


def _num(v: Optional[float], whole: bool) -> Optional[float]:
    if v is None:
        return None
    return int(v) if whole else round(v, 1)


def county_tables(data: Mapping[str, Mapping[str, Mapping[str, Any]]], names: Mapping[str, str]) -> Dict[str, Dict[str, Any]]:
    """Per state: {latest_month, year_ago_month, year_ago_reported, months, counties: [{fips, name, month, rate, rate_year_ago, change, labor_force, unemployed, prelim,
    series: [{month, rate}]}]}. The latest month is the newest month any county in the data has a rate for; a county without a rate
    that month keeps rate None (missing, not zero). year_ago_reported says whether BLS has a rate for any of the state's counties
    the month a year earlier (for October 2025, the federal shutdown, it has Puerto Rico's only), so the page can say why the change is
    blank. Counties by name."""
    latest = max((mm for cells in data.values() for mm, c in cells.items() if c.get("rate") is not None), default=None)
    if latest is None:
        return {}
    ly, lmon = int(latest[:4]), int(latest[5:7])
    months = [month_text(_add_months((ly, lmon), -i)) for i in range(WINDOW_MONTHS - 1, -1, -1)]
    year_ago = months[0]
    out: Dict[str, Dict[str, Any]] = {}
    for fips, cells in data.items():
        st = lm.STATE_BY_FIPS.get(fips[:2])
        if st is None:
            continue
        now, before = cells.get(latest) or {}, cells.get(year_ago) or {}
        rate, rate_ago = now.get("rate"), before.get("rate")
        row = {"fips": fips, "name": names.get(fips) or f"County {fips}", "month": latest, "rate": _num(rate, False),
               "rate_year_ago": _num(rate_ago, False),
               "change": round(rate - rate_ago, 1) if rate is not None and rate_ago is not None else None,
               "labor_force": _num(now.get("labor_force"), True), "unemployed": _num(now.get("unemployed"), True),
               "prelim": bool(now.get("prelim")),
               "series": [{"month": mm, "rate": _num((cells.get(mm) or {}).get("rate"), False)} for mm in months]}
        table = out.setdefault(st, {"latest_month": latest, "year_ago_month": year_ago, "year_ago_reported": False,
                                    "months": months, "counties": []})
        table["year_ago_reported"] = table["year_ago_reported"] or rate_ago is not None
        table["counties"].append(row)
    for table in out.values():
        table["counties"].sort(key=lambda r: r["name"])
    return out


def keep_from(today: date) -> Month:
    """The oldest month worth parsing: 16 months back covers 13 months before a latest month up to three months old."""
    return _add_months((today.year, today.month), -(WINDOW_MONTHS + 3))
