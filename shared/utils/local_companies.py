"""
shared/utils/local_companies.py

Companies near the reader (17 December 2026, expansions N3 and N8): the home city and state of every stock with a numbers card, from
the business address on EDGAR's submissions file, and each one's recent filings, insider trades and next report date.

The address is attached when the data is read, never written into stored events: the correlator links events by place, and two
unrelated companies sharing a city would read as linked. Pure: rows in, rows out. services/agents/everyday_job.py reads the
addresses (through the same cache and SEC rate limit as the stakes panel); services/api_gateway/routes/everyday.py joins them.
Display only: nothing here feeds an alert, a score or the trader.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

HQ_KEY = "sentinel:everyday:hq"          # hash: ticker -> {"cik","name","city","state","zip"}, US addresses only
HQ_PER_RUN = 300                         # address look-ups per run, each through sec_slot(); ~1,945 companies fill in about a day
HQ_TTL = 40 * 86400
ACTIVITY_DAYS = 30
COMPANIES_MAX = 300                      # companies a state's panel reads events for
ROWS_PER_COMPANY = 3

# The card's companies with their SEC filer numbers. One CIK per ticker: the most recently filing one.
CARD_COMPANIES_SQL = """
    SELECT DISTINCT ON (n.ticker) n.ticker, i.cik
    FROM stock_numbers_daily n JOIN issuer_ticker i ON i.ticker = n.ticker
    WHERE n.day = (SELECT max(day) FROM stock_numbers_daily)
    ORDER BY n.ticker, i.last_filed DESC NULLS LAST
"""
# A state's companies' last 30 days of filings and insider trades, through the (primary_entity_id, occurred_at) index.
ACTIVITY_SQL = """
    SELECT primary_entity_id AS ticker, type, occurred_at, headline, filing_data->>'form_type' AS form,
           filing_data->>'primary_doc_url' AS url
    FROM events
    WHERE primary_entity_id = ANY($1::text[]) AND occurred_at > now() - make_interval(days => $2)
      AND type IN ('filing', 'insider_trade', 'insider_cluster')
    ORDER BY occurred_at DESC LIMIT 3000
"""
# The next listed report date per company, as the latest calendar snapshot shows it.
NEXT_REPORT_SQL = """
    SELECT DISTINCT ON (ticker) ticker, report_date, hour FROM earnings_estimates
    WHERE ticker = ANY($1::text[]) AND report_date >= $2::date AND snap_day >= $2::date - 7
    ORDER BY ticker, report_date, snap_day DESC
"""


def hq_entry(cik: str, address: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """The hash value for one company, or None when the address is unknown or outside the US (never placed in a state)."""
    if not address or address.get("unknown") or not address.get("us") or not address.get("state"):
        return None
    return {"cik": cik, "name": address.get("name"), "city": address.get("city"), "state": address.get("state"),
            "zip": address.get("zip")}


def due_ciks(pairs: Sequence[Tuple[str, str]], have: Iterable[str], limit: int = HQ_PER_RUN) -> List[str]:
    """Filer numbers with no stored address, in ticker order, at most `limit`."""
    known = set(have)
    out: List[str] = []
    for _, cik in pairs:
        if cik not in known and cik not in out:
            out.append(cik)
            if len(out) >= limit:
                break
    return out


def companies_in(hq: Mapping[str, Mapping[str, Any]], state: str, city: Optional[str] = None) -> List[Dict[str, Any]]:
    """The state's companies (optionally one city's), by city then ticker."""
    want = city.strip().lower() if city else None
    rows = [{"ticker": t, **dict(v)} for t, v in hq.items()
            if v.get("state") == state and (want is None or str(v.get("city") or "").lower() == want)]
    return sorted(rows, key=lambda r: (str(r.get("city") or ""), r["ticker"]))


def by_city(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    counts: Dict[str, int] = {}
    for r in rows:
        counts[str(r.get("city") or "Unknown")] = counts.get(str(r.get("city") or "Unknown"), 0) + 1
    return [{"city": c, "companies": n} for c, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]


def _iso(value: Any) -> Optional[str]:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value) if value else None


def with_activity(companies: Sequence[Mapping[str, Any]], events: Sequence[Mapping[str, Any]],
                  reports: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Each company with its newest filings and insider trades (at most three of each) and its next report date. Companies with
    something recent come first; the rest keep their order."""
    filings: Dict[str, List[Dict[str, Any]]] = {}
    trades: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        t = str(e.get("ticker") or "")
        item = {"at": _iso(e.get("occurred_at")), "headline": e.get("headline"), "form": e.get("form"), "url": e.get("url")}
        bucket = filings if e.get("type") == "filing" else trades
        if len(bucket.setdefault(t, [])) < ROWS_PER_COMPANY:
            bucket[t].append(item)
    nxt = {str(r["ticker"]): {"date": _iso(r.get("report_date")), "hour": r.get("hour")} for r in reports}
    out = [{**dict(c), "filings": filings.get(c["ticker"], []), "insider_trades": trades.get(c["ticker"], []),
            "next_report": nxt.get(c["ticker"])} for c in companies]
    return sorted(out, key=lambda r: 0 if (r["filings"] or r["insider_trades"]) else 1)


__all__ = ["ACTIVITY_DAYS", "ACTIVITY_SQL", "CARD_COMPANIES_SQL", "COMPANIES_MAX", "HQ_KEY", "HQ_PER_RUN", "HQ_TTL",
           "NEXT_REPORT_SQL", "by_city", "companies_in", "due_ciks", "hq_entry", "with_activity"]
