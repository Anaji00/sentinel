"""Pure parts of the record-only retail attention collector (services/collector-social/retail_attention.py): what traders talk about and how they
feel about it. No I/O. Trade prints and page views are not tracked (owner, 26 Nov 2026)."""
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple

# Fields kept from an Adanos trending row. The sentiment figures are the vendor's own scoring, so each row names its scorer.
ADANOS_FIELDS = ("mentions", "unique_posts", "unique_tweets", "subreddit_count", "total_upvotes", "buzz_score", "trend",
                 "sentiment_score", "bullish_pct", "bearish_pct", "company_name")
SETTLE = timedelta(hours=2)          # how long after UTC midnight before the previous day is asked for


def _int(x: Any) -> Optional[int]:
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def parse_apewisdom(page: Mapping[str, Any]) -> List[Tuple[str, Dict[str, Optional[int]]]]:
    """(ticker, counts) rows; crypto symbols (".X") and rows without a mention count are dropped."""
    out: List[Tuple[str, Dict[str, Optional[int]]]] = []
    for r in page.get("results") or []:
        ticker, mentions = str(r.get("ticker") or "").upper(), _int(r.get("mentions"))
        if not ticker or ticker.endswith(".X") or mentions is None:
            continue
        out.append((ticker, {"rank": _int(r.get("rank")), "mentions": mentions, "upvotes": _int(r.get("upvotes")),
                             "rank_24h_ago": _int(r.get("rank_24h_ago")), "mentions_24h_ago": _int(r.get("mentions_24h_ago"))}))
    return out


def parse_adanos(body: Any) -> List[Tuple[str, Dict[str, Any]]]:
    """(ticker, figures) rows from a trending response; anything without a ticker and a mention count is dropped."""
    if not isinstance(body, list):
        return []
    out: List[Tuple[str, Dict[str, Any]]] = []
    for r in body:
        if not isinstance(r, Mapping):
            continue
        ticker = str(r.get("ticker") or "").upper()
        if not ticker or _int(r.get("mentions")) is None:
            continue
        out.append((ticker, {**{k: r[k] for k in ADANOS_FIELDS if k in r}, "scorer": "adanos"}))
    return out


def completed_days(now: datetime, count: int) -> List[date]:
    """The last `count` completed UTC days, oldest first. A day counts as complete SETTLE after its midnight."""
    last = (now.astimezone(timezone.utc) - SETTLE).date() - timedelta(days=1)
    return [last - timedelta(days=i) for i in range(count - 1, -1, -1)]
