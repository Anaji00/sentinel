"""Nasdaq's trade halt RSS feed, parsed. Pure.

Free, updated once a minute; Nasdaq asks that it is read no more than once a minute. Using it means accepting its terms
(nasdaqtrader.com, Trade Halt RSS Feed Terms and Conditions): the data may not be edited or misrepresented, or combined with other
data in a way that misrepresents it. The collector that reads it is off until the owner turns it on (HALTS_FEED=1).

A halt is often the first record of news: T1 means "news pending", LUDP a limit-up/limit-down volatility pause, H10 an SEC
trading suspension.
"""
from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import datetime
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

FEED_URL = "https://www.nasdaqtrader.com/rss.aspx?feed=tradehalts"
SOURCE = "nasdaq_halts"
TAG = "trading_halt"
POLL_SEC = 60
SENT_KEY = "sentinel:halts:sent:{symbol}:{date}:{time}:{code}"
SENT_TTL_SEC = 3 * 86400
NY = ZoneInfo("America/New_York")

# Reason codes and what they mean, from Nasdaq's halt code list. Scores reflect how much each says about the company itself.
REASONS: Dict[str, tuple] = {
    "T1": ("news pending", 0.8),
    "T2": ("news released", 0.6),
    "T3": ("news and resumption times", 0.6),
    "T5": ("single stock trading pause", 0.6),
    "T6": ("extraordinary market activity", 0.7),
    "T7": ("quotation-only period", 0.5),
    "T8": ("exchange-traded product halt", 0.4),
    "T12": ("additional information requested by Nasdaq", 0.8),
    "H4": ("non-compliance", 0.7),
    "H9": ("not current in required filings", 0.7),
    "H10": ("SEC trading suspension", 0.9),
    "H11": ("regulatory concern", 0.8),
    "LUDP": ("volatility trading pause", 0.6),
    "LUDS": ("volatility trading pause, straddle condition", 0.5),
    "MWC1": ("market-wide circuit breaker level 1", 0.9),
    "MWC2": ("market-wide circuit breaker level 2", 0.9),
    "MWC3": ("market-wide circuit breaker level 3", 0.9),
    "M": ("volatility trading pause", 0.6),
    "IPO1": ("IPO not yet trading", 0.2),
    "IPOQ": ("IPO quotation-only period", 0.2),
    "IPOE": ("IPO positioning window extension", 0.2),
    "D": ("security deletion", 0.6),
}
DEFAULT_SCORE = 0.5


def _text(item: ET.Element, name: str) -> str:
    for child in item:
        if child.tag.split("}")[-1].lower() == name.lower():
            return (child.text or "").strip()
    return ""


def parse(xml_text: str) -> List[Dict[str, str]]:
    """Each halt in the feed as a dict of its fields; malformed XML gives an empty list."""
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []
    out = []
    for item in root.iter():
        if item.tag.split("}")[-1].lower() != "item":
            continue
        row = {k: _text(item, k) for k in ("HaltDate", "HaltTime", "IssueSymbol", "IssueName", "Market", "ReasonCode",
                                            "PauseThresholdPrice", "ResumptionDate", "ResumptionQuoteTime", "ResumptionTradeTime")}
        if row["IssueSymbol"] and row["HaltDate"] and row["HaltTime"]:
            out.append(row)
    return out


def halted_at(row: Dict[str, str]) -> Optional[datetime]:
    """The halt's New York date and time as an aware datetime, or None if unreadable."""
    for fmt in ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M:%S.%f"):
        try:
            return datetime.strptime(f"{row['HaltDate']} {row['HaltTime']}", fmt).replace(tzinfo=NY)
        except (KeyError, ValueError):
            continue
    return None


def describe(row: Dict[str, str]) -> Dict[str, object]:
    """Headline, tags and score for one halt."""
    code = row.get("ReasonCode", "").upper()
    meaning, score = REASONS.get(code, (f"reason code {code or 'unknown'}", DEFAULT_SCORE))
    symbol = row.get("IssueSymbol", "").upper()
    name = row.get("IssueName", "") or symbol
    resumed = row.get("ResumptionTradeTime", "")
    headline = f"Trading halt: {name} ({symbol}), {meaning}" + (f"; trading resumed {resumed} ET" if resumed else "")
    tags = ["tradfi", TAG, f"halt_code:{code.lower()}" if code else "halt_code:unknown", symbol.lower()]
    if code.startswith("MWC"):
        tags.append("market_wide_halt")
    return {"headline": headline, "tags": tags, "score": score, "code": code, "meaning": meaning}


__all__ = ["FEED_URL", "POLL_SEC", "REASONS", "SENT_KEY", "SENT_TTL_SEC", "SOURCE", "TAG", "describe", "halted_at", "parse"]
