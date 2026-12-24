"""Which sources behind a stock page's sections are frozen or were read only in part, so that an empty section is not taken for "nothing
happened" (24 Dec 2026). Reads what shared/utils/source_coverage.py records, and the daily report on each source (shared/utils/source_report.py) for the stock page's own
sections.

Pure: stored rows in, one entry per section out."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Mapping

from shared.utils.source_report import STOCK_SECTIONS

# The page section a recorded source feeds. The news collector records each feed under the feed's own name, so a name not listed is a feed.
SECTION_OF = {"option_chains": "options"}
NAMES = {"option_chains": "option chains"}
DEFAULT_SECTION = "news"
SECTIONS = ("news", "options")
# Days without anything new after which a feed is named. Feeds that land every trading day get a long weekend; the rest arrive in batches, and short
# interest is published twice a month about two weeks late.
DAILY = frozenset({"daily_bars", "stock_news", "option_daily", "option_iv_history", "earnings_estimates", "wiki_pageviews_daily", "sec_edgar"})
LATE_DAILY, LATE_OTHER = 5, 45
FEED_NAMES = {"daily_bars": "daily prices", "stock_news": "company news", "option_daily": "daily options figures",
              "option_iv_history": "implied volatility", "short_interest": "short interest", "earnings_estimates": "earnings estimates",
              "earnings_surprises": "earnings results", "wiki_pageviews_daily": "Wikipedia page views", "congress_trades": "congress trades",
              "sec_accounting_red_flags": "accounting red flags", "cfpb_complaints_daily": "consumer complaints", "sec_edgar": "SEC filings",
              "sec_form4": "insider filings", "eight_k_filings": "company 8-K filings"}
# Per source over the report's last 60 days: the newest item, or the last day that brought any where the report keeps no time.
REPORT_SQL = """
    SELECT source, max(COALESCE(newest_at, CASE WHEN items > 0 THEN day::timestamptz END)) AS newest_at
    FROM source_report_daily WHERE day > CURRENT_DATE - 60 GROUP BY source
"""


def gaps(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Per section: how many sources were recorded, and those that are frozen or partly read. None recorded means not known, not fine."""
    out: Dict[str, Dict[str, Any]] = {s: {"recorded": 0, "frozen": [], "partly_read": []} for s in SECTIONS}
    for r in rows:
        source = str(r["source"])
        part = out[SECTION_OF.get(source, DEFAULT_SECTION)]
        name = NAMES.get(source, source.replace("_", " "))
        part["recorded"] += 1
        if r.get("frozen"):
            part["frozen"].append({"source": name, "newest_item_age_days": r.get("newest_item_age_days")})
        if r.get("partly_read"):
            part["partly_read"].append({"source": name, "read": r.get("rows_read"), "total": r.get("rows_total")})
    return out


def _age_days(at: Any, now: datetime) -> Any:
    if isinstance(at, str):
        at = datetime.fromisoformat(at.replace("Z", "+00:00"))
    return None if at is None else round((now - at).total_seconds() / 86400, 1)


def late_feeds(rows: Iterable[Mapping[str, Any]], now: datetime | None = None) -> Dict[str, Dict[str, Any]]:
    """Per section of the stock page: how many of its feeds the daily report covers, and those with nothing new for too long. A feed the report does
    not list is not known to be late, so it only lowers `recorded`. An age of None is nothing in the whole window."""
    now = now or datetime.now(timezone.utc)
    ages = {str(r["source"]): _age_days(r.get("newest_at"), now) for r in rows}
    out: Dict[str, Dict[str, Any]] = {}
    for section, feeds in STOCK_SECTIONS.items():
        known = [f for f in feeds if f in ages]
        out[section] = {"recorded": len(known), "frozen": [], "partly_read": [],
                        "late": [{"source": FEED_NAMES.get(f, f.replace("_", " ")), "newest_item_age_days": ages[f]} for f in known
                                 if ages[f] is None or ages[f] > (LATE_DAILY if f in DAILY else LATE_OTHER)]}
    return out


__all__ = ["REPORT_SQL", "SECTIONS", "gaps", "late_feeds"]
