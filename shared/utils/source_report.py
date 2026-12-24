"""The daily report on each source: how much arrived, how late, and whether the time on it is the source's own.

Enrichment counts every item as it stores it (`note_items`), into one Redis hash a day, so the report reads no event table. Delay runs from the time the
source gives to the moment of storing, over items whose source gave a time of day; the correlator refuses an event over fifteen minutes old, hence
`within_15m_share`. A day is a UTC day of arrival.

STOCK_SECTIONS says which feeds stand behind each section of the stock page.
"""
from __future__ import annotations

import logging
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Tuple

from shared.utils.quiet_failures import swallowed
from shared.utils.source_time import OBSERVED, SOURCE, SOURCE_DAY

logger = logging.getLogger("shared.source_report")

ITEMS_KEY = "sentinel:source_report:items:{day}"         # hash "source|basis|bucket" -> items
ITEMS_TTL_SEC = 14 * 86400
# Upper edges of the delay buckets in seconds; the last bucket is open.
EDGES: Tuple[int, ...] = (1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 900, 1800, 3600, 10800, 21600, 43200, 86400, 172800, 604800, 2592000)
LIVE_SEC = 900
SAME_MOMENT = timedelta(milliseconds=20)        # an event stamped with the clock as it was built, not with a time from the source


class Item(NamedTuple):
    source: str
    basis: str
    delay_sec: float


def basis_of(payload: Optional[Mapping[str, Any]], occurred_at: Optional[datetime], collected_at: datetime) -> str:
    """Whose time an item carries. The collector's own word when it gives one; otherwise judged from the time: none, or the moment the message was
    built, is the collector's clock, and an exact midnight or noon UTC is a date without a time. A collector that stamps its poll's start and says
    nothing still reads as the source's, so the share is an upper bound for those."""
    said = (payload or {}).get("time_basis")
    if said in (SOURCE, SOURCE_DAY, OBSERVED):
        return str(said)
    if occurred_at is None or abs(collected_at - occurred_at) < SAME_MOMENT:
        return OBSERVED
    at = occurred_at.astimezone(timezone.utc)
    return SOURCE_DAY if at.hour in (0, 12) and not (at.minute or at.second or at.microsecond) else SOURCE


def item_of(source: str, payload: Optional[Mapping[str, Any]], occurred_at: Optional[datetime], collected_at: datetime, now: datetime) -> Item:
    def aware(t: datetime) -> datetime:
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    at, got = aware(occurred_at) if occurred_at else None, aware(collected_at)
    return Item(str(source or "unknown").strip().lower(), basis_of(payload, at, got), max(0.0, (now - (at or got)).total_seconds()))


def _bucket(delay_sec: float) -> int:
    return next((k for k, edge in enumerate(EDGES) if delay_sec <= edge), len(EDGES))


async def note_items(redis_client: Any, items: Iterable[Item], now: Optional[datetime] = None) -> None:
    """Adds one batch to the day's counts. Never raises: it runs beside the write path."""
    counts = Counter(f"{i.source}|{i.basis}|{_bucket(i.delay_sec)}" for i in items)
    if not redis_client or not counts:
        return
    try:
        key = ITEMS_KEY.format(day=(now or datetime.now(timezone.utc)).date().isoformat())
        pipe = getattr(redis_client, "raw", redis_client).pipeline()
        for field, n in counts.items():
            pipe.hincrby(key, field, n)
        pipe.expire(key, ITEMS_TTL_SEC)
        await pipe.execute()
    except Exception as e:
        swallowed("source_report.note_items", e, logger)


def _text(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


def _median(buckets: Mapping[int, int]) -> Optional[float]:
    """The median delay, read inside its bucket by proportion; in the open last bucket, its lower edge."""
    half, seen = sum(buckets.values()) / 2, 0
    for k in sorted(buckets):
        n = buckets[k]
        if n and seen + n >= half:
            low = EDGES[k - 1] if k else 0
            return float(low) if k >= len(EDGES) else round(low + (EDGES[k] - low) * (half - seen) / n, 1)
        seen += n
    return None


def event_rows(counts: Mapping[Any, Any]) -> List[Dict[str, Any]]:
    """One row a source from the day's hash. No delay for a source that gives no time of day: it is not known, which is not zero."""
    by: Dict[str, Counter] = {}
    for field, n in counts.items():
        source, basis, bucket = _text(field).rsplit("|", 2)
        by.setdefault(source, Counter())[(basis, int(bucket))] += int(n)
    out = []
    for source, seen in sorted(by.items()):
        items = sum(seen.values())
        timed = {k: n for (basis, k), n in seen.items() if basis == SOURCE}
        n_timed = sum(timed.values())
        live = sum(n for k, n in timed.items() if k < len(EDGES) and EDGES[k] <= LIVE_SEC)
        out.append({"source": source, "kind": "event", "items": items, "median_delay_sec": _median(timed),
                    "within_15m_share": round(live / n_timed, 4) if n_timed else None, "own_time_share": round(n_timed / items, 4)})
    return out


def api_rows(meter: Mapping[Any, Any]) -> List[Dict[str, Any]]:
    """Calls to each outside host by each service, from the API meter's day hash ("service|host|status" -> calls). `refused` is HTTP 429, the
    provider's limit; `failed` is a server error or no answer."""
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for field, n in meter.items():
        service, host, status = _text(field).rsplit("|", 2)
        row = out.setdefault((service, host), {"service": service, "host": host, "calls": 0, "refused": 0, "failed": 0})
        row["calls"] += int(n)
        row["refused"] += int(n) if status == "429" else 0
        row["failed"] += int(n) if status in ("5xx", "error") else 0
    return [out[k] for k in sorted(out)]


class TableFeed(NamedTuple):
    """A feed that is written straight to its table and never passes through enrichment. `at` is the column that dates a row."""
    table: str
    at: str


TABLE_FEEDS: Tuple[TableFeed, ...] = (
    TableFeed("daily_bars", "day"), TableFeed("stock_news", "created_at"), TableFeed("option_daily", "day"), TableFeed("option_iv_history", "day"),
    TableFeed("short_interest", "settlement_date"), TableFeed("earnings_estimates", "snap_day"), TableFeed("earnings_surprises", "first_seen"),
    TableFeed("insider_transactions", "filed"), TableFeed("form144_notices", "created_at"), TableFeed("wiki_pageviews_daily", "day"),
    TableFeed("eight_k_filings", "first_seen_at"), TableFeed("congress_trades", "ingested_at"),
    TableFeed("sec_accounting_red_flags", "ingested_at"), TableFeed("cfpb_complaints_daily", "ingested_at"),
)

# Section of the stock page -> the feeds behind it, a table above or an event source. "The numbers" is computed from the first two and SEC filings.
STOCK_SECTIONS: Dict[str, Tuple[str, ...]] = {
    "What happened around each move": ("daily_bars", "earnings_estimates", "earnings_surprises", "sec_edgar", "sec_form4"),
    "News": ("stock_news",),
    "What the company filed": ("eight_k_filings",),
    "The numbers": ("daily_bars", "earnings_estimates"),
    "What changed": ("daily_bars", "option_iv_history", "short_interest", "sec_edgar"),
    "Options & Short Positioning": ("option_daily", "short_interest", "daily_bars"),
    "On record": ("earnings_surprises", "option_daily"),
    "Alternative data": ("wiki_pageviews_daily",),
    "Public data": ("congress_trades", "sec_accounting_red_flags", "cfpb_complaints_daily"),
}


def table_sql(feed: TableFeed) -> str:
    """Rows dated on the day ($1) and the newest date up to its end, over the last 60 days. The names are the constants above, never input."""
    return (f"SELECT count(*) FILTER (WHERE {feed.at} >= $1::date) AS items, max({feed.at})::timestamptz AS newest_at FROM {feed.table} "
            f"WHERE {feed.at} >= $1::date - 60 AND {feed.at} < $1::date + 1")


def days_due(done: Iterable[date], today: date, back: int = 3) -> List[date]:
    """The finished days not reported yet, oldest first."""
    have = set(done)
    return [d for k in range(back, 0, -1) if (d := today - timedelta(days=k)) not in have]


__all__ = ["ITEMS_KEY", "Item", "STOCK_SECTIONS", "TABLE_FEEDS", "TableFeed", "api_rows", "basis_of", "days_due", "event_rows", "item_of", "note_items",
           "table_sql"]
