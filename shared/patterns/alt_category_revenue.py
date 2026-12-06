"""A retail category well above or below all retail in a new Census release: name its companies and, as they file, say whether their revenue agreed.

Rules fixed in reports/Category revenue pre-registration - 5 Dec.md. About revenue, not prices.
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils.alt_episodes import as_day
from shared.utils.altdata_map import SIC_TO_NAICS, TOTAL, naics_for

REGISTRATION = "reports/Category revenue pre-registration - 5 Dec.md"
GAP_POINTS = 3.0
NEW_WITHIN_DAYS = 10
MIN_COMPANIES, SHOWN = 3, 12
QUARTER_DAYS, YEAR_BACK_DAYS = (80, 100), (350, 380)
OUTCOME_WITHIN_DAYS = 100
MAX_GROWTH = 2.0
# The release's printed labels carry dot leaders and some are split over two lines, so the mapped categories are named here.
NAMES: Dict[str, str] = {
    "441": "Motor vehicle and parts dealers", "4411,4412": "Auto and other motor vehicle dealers", "4413": "Auto parts and tyre stores",
    "442": "Furniture and home furnishings stores", "443": "Electronics and appliance stores", "444": "Building material and garden dealers",
    "445": "Food and beverage stores", "4451": "Grocery stores", "446": "Health and personal care stores", "456": "Health and personal care stores",
    "44611": "Pharmacies and drug stores", "45611": "Pharmacies and drug stores", "448": "Clothing and accessories stores",
    "458": "Clothing and accessories stores", "4482": "Shoe stores", "4582": "Shoe stores", "449": "Furniture, electronics and appliance stores",
    "451": "Sporting goods, hobby, music and book stores", "452": "General merchandise stores", "455": "General merchandise stores",
    "4521": "Department stores", "4551": "Department stores", "453": "Miscellaneous store retailers",
    "459": "Sporting goods, hobby, book and other stores", "454": "Online and other non-store retailers",
    "4541": "Online shopping and mail-order houses", "722": "Restaurants and bars",
}


def category_name(code: str, printed: str) -> str:
    return NAMES.get(code) or re.sub(r"\s*[.…]{2,}.*$", "", printed).strip(" :")

RELEASES_SQL = """
    SELECT release_period, naics, label, period, sales, sales_year_ago, published_at FROM census_retail_releases
    WHERE published_at >= ($1::timestamptz)::date
"""
REVENUE_SQL = f"""
    SELECT p.ticker, p.sic, f.period_start, f.period_end, f.value, f.filed, f.accn FROM fundamental_facts f
    JOIN company_profile p ON p.cik = f.cik
    WHERE f.filed >= ($1::timestamptz)::date AND f.concept IN ('Revenues', 'RevenueFromContractWithCustomerExcludingAssessedTax')
      AND p.sic IN ({', '.join(str(s) for s in sorted(SIC_TO_NAICS))}) AND f.period_end - f.period_start BETWEEN 80 AND 100
"""


def growths(rows: Sequence[Mapping[str, Any]]) -> Dict[str, List[Tuple[date, date, float, int]]]:
    """ticker -> (quarter end, filed, revenue year on year, SIC), both quarters from one filing; the larger figure where two concepts name one."""
    filings: Dict[Tuple[str, str], Dict[date, float]] = {}
    meta: Dict[Tuple[str, str], Tuple[date, int]] = {}
    for r in rows:
        key = (str(r["ticker"]), str(r["accn"]))
        end, value = as_day(r["period_end"]), float(r["value"])
        quarters = filings.setdefault(key, {})
        quarters[end] = max(quarters.get(end, value), value)
        meta[key] = (as_day(r["filed"]), int(r["sic"]))
    out: Dict[str, List[Tuple[date, date, float, int]]] = {}
    for key, quarters in filings.items():
        end = max(quarters)
        ago = [v for d, v in quarters.items() if YEAR_BACK_DAYS[0] <= (end - d).days <= YEAR_BACK_DAYS[1]]
        if ago and ago[0] > 0 and quarters[end] > 0 and abs(quarters[end] / ago[0] - 1) <= MAX_GROWTH:
            out.setdefault(key[0], []).append((end, meta[key][0], quarters[end] / ago[0] - 1, meta[key][1]))
    return out


def detect(inputs: Inputs) -> List[Finding]:
    releases = rows_of(inputs, "releases")
    if not releases:
        return []
    newest = max(as_day(r["published_at"]) for r in releases)
    if (inputs.now.date() - newest).days > NEW_WITHIN_DAYS:
        return []
    latest = [r for r in releases if as_day(r["published_at"]) == newest]
    month = max(as_day(r["period"]) for r in latest)
    current = {str(r["naics"]): r for r in latest if as_day(r["period"]) == month and float(r["sales_year_ago"]) > 0}
    if TOTAL not in current:
        return []
    yoy = {k: (float(r["sales"]) / float(r["sales_year_ago"]) - 1) * 100 for k, r in current.items()}
    members: Dict[str, List[str]] = {}
    for ticker, found in growths(rows_of(inputs, "revenue")).items():
        code = naics_for(found[-1][3], current)
        if code is not None:
            members.setdefault(code, []).append(ticker)
    out: List[Finding] = []
    for code, tickers in members.items():
        gap = yoy[code] - yoy[TOTAL]
        if abs(gap) < GAP_POINTS or len(tickers) < MIN_COMPANIES:
            continue
        label = category_name(code, str(current[code]["label"]))
        named = sorted(tickers)
        out.append(Finding(
            subject=f"Census retail {code}", session=newest,
            headline=f"{label}: US sales {gap:+.1f} points against all retail ({month:%b %Y}, Census advance)",
            cause=[f"Category {yoy[code]:+.1f}% on a year earlier, all retail {yoy[TOTAL]:+.1f}%. A survey of sales, not company results.",
                   f"{len(named)} companies filed under it, among them: {', '.join(named[:SHOWN])}.",
                   "Whether their revenue agrees is being measured under a registered test; no result yet."],
            numbers={"naics": code, "gap": round(gap, 2), "total_yoy": round(yoy[TOTAL], 2), "month": month.isoformat(),
                     "published": newest.isoformat(), "companies": named},
            checks=[Check(65, "did most of the companies that have filed report revenue growth on the same side of all retail?")],
        ))
    return sorted(out, key=lambda f: -abs(float(f.numbers["gap"])))


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    month, published = as_day(finding.numbers["month"]), as_day(finding.numbers["published"])
    gap, total = float(finding.numbers["gap"]), float(finding.numbers["total_yoy"]) / 100
    found = growths(rows_of(inputs, "revenue"))
    sides: List[bool] = []
    for ticker in finding.numbers.get("companies") or []:
        fitting = sorted((end, growth) for end, filed, growth, _ in found.get(str(ticker), [])
                         if month <= end <= month + timedelta(days=OUTCOME_WITHIN_DAYS) and filed > published)
        if fitting:
            sides.append((fitting[0][1] - total > 0) == (gap > 0))
    if len(sides) < MIN_COMPANIES:
        return None
    agreed = sum(sides)
    return Verdict(agreed * 2 > len(sides), f"{agreed} of {len(sides)} companies that have filed reported revenue growth on the same side of all retail")


PATTERN = Pattern(
    id="alt_category_revenue", version=1, title="Retail category against company revenue", claim="context", daily_cap=5, detect=detect,
    judge=judge, queries=(Query("releases", RELEASES_SQL, 20), Query("revenue", REVENUE_SQL, 200)), every_minutes=1440,
    registration=REGISTRATION,
)
