"""Alternative data as background lines on theme-watch alerts.

Built 5 December 2026. Every feed here failed its registered test against returns (reports/Alternative data results - 3 Dec.md), so a line
is context: it carries its date, says it was tested and did not predict, adds no tag, and changes no tier, confidence or subject. At most two.
Pure; no I/O.
"""
from __future__ import annotations

import math
from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from shared.utils import altdata_context
from shared.utils.altdata_series import NPM_PACKAGES
from shared.utils.altdata_wiki import last_wednesday

LABEL = "(background only: tested, did not predict returns)"
# A single strait, or an oil stock, was never tested: only totals by ship class on shipping stocks.
STRAIT_LABEL = "(background only: untested; transit totals by ship class did not predict shipping stocks)"
SHOWN = 2
WIKI_TIMES = 1.5                    # readership below this many times usual says nothing worth a line
WIKI_DAYS, STRAIT_DAYS, RETAIL_DAYS = 5, 14, 45
NPM_DAYS = 7
# PortWatch chokepoints, most relevant first. Oil: Hormuz, Bab el-Mandeb, Suez, Malacca, Bosporus; shipping adds Panama and the Cape.
STRAITS: Dict[str, Tuple[str, ...]] = {"energy": ("CHOKEPOINT6", "CHOKEPOINT4", "CHOKEPOINT1", "CHOKEPOINT5", "CHOKEPOINT3")}
STRAITS["shipping"] = (*STRAITS["energy"], "CHOKEPOINT2", "CHOKEPOINT7")

Feature = Mapping[str, Tuple[float, date]]


def _fresh(day: date, today: date, limit: int) -> bool:
    return 0 <= (today - day).days <= limit


def views_end(feature_day: date) -> date:
    """The last day of views behind a readership figure: the feature is dated by when it was computed (shared/utils/altdata_wiki.py)."""
    return last_wednesday(feature_day - timedelta(days=2))


def lines(kind: str, theme: str, stocks: Sequence[str], data: Mapping[str, Any], today: date) -> List[str]:
    """`data`: {"wiki": {ticker: (value, day computed)}, "npm": {ticker: (percent on a year earlier, last day)},
    "retail": {ticker: (value, day)}, "retail_published": date or None, "straits": [(day, headline)] most relevant first}."""
    out: List[str] = []
    if kind == "STOCK_CATALYST":
        for t in stocks:
            got = data.get("wiki", {}).get(t)
            if got and _fresh(got[1], today, WIKI_DAYS) and math.exp(got[0]) >= WIKI_TIMES:
                out.append(f"{t}: Wikipedia readers of the company {math.exp(got[0]):.1f}x their usual level in the week to "
                           f"{views_end(got[1]):%d %b} {LABEL}.")
        for t in stocks:
            got = data.get("npm", {}).get(t)
            if got and t in NPM_PACKAGES and _fresh(got[1], today, NPM_DAYS):
                out.append(f"{t}: downloads of its npm package {NPM_PACKAGES[t]} {got[0]:+.0f}% on a year earlier, four weeks to "
                           f"{got[1]:%d %b}; a package, not revenue {LABEL}.")
    if theme in STRAITS:
        for day, headline in data.get("straits", []):
            if _fresh(day, today, STRAIT_DAYS):
                out.append(f"{headline.rstrip('.')}, data of {day:%d %b}. Source: IMF PortWatch {STRAIT_LABEL}.")
    if theme == "retail":
        same: Dict[str, List[str]] = {}                       # stocks in one Census category share a figure: said once
        for t in stocks:
            got = data.get("retail", {}).get(t)
            if got and _fresh(got[1], today, RETAIL_DAYS):
                same.setdefault(altdata_context.describe("alt_retail_rel_yoy", got[0]), []).append(t)
        published = data.get("retail_published")
        when = f"Census survey published {published:%d %b}" if published else "Census survey"
        out += [f"{', '.join(names)}: {text}, {when} {LABEL}." for text, names in same.items()]
    return out[:SHOWN]


__all__ = ["LABEL", "STRAITS", "STRAIT_LABEL", "lines", "views_end"]
