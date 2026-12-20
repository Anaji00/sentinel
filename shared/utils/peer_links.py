"""A stock's stored peers as tags on its price moves, and whether two stocks are peers. Pure.

Finnhub's peer list is stored for about 960 stocks (services/enrichment/ref_data.py, `sentinel:peers:<T>`, a week's TTL), and no
event carried it, so nothing could say that First Republic's fall followed SVB's (17 Dec 2026; reports/Horizon crisis replays
pre-registration - 17 Dec.md). A `peer:` tag never equals an identity token, so it joins nothing under `shared_tags`; only a clause
that asks with `peer_of` reads it.
"""
from __future__ import annotations

import json
from typing import Any, Iterable, List, Mapping, Optional, Set

PREFIX = "peer:"
KEY = "sentinel:peers:{ticker}"          # the same key services/enrichment/ref_data.py writes (PEERS_PREFIX + ticker)
MAX_TAGS = 10
CACHE_TTL_SEC = 6 * 3600
EQUITY = "equity"


def parse(raw: Any) -> Optional[List[str]]:
    """The stored JSON list as upper-case tickers; None when it is missing or not a list (unknown, not 'no peers')."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "replace")
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(value, list):
        return None
    return [str(v).strip().upper() for v in value if isinstance(v, str) and v.strip()]


def tags(own: str, peers: Iterable[str]) -> List[str]:
    """Up to MAX_TAGS `peer:<ticker>` tags, in stored order, without the stock itself or repeats."""
    me = str(own or "").strip().upper()
    out: List[str] = []
    for p in peers:
        t = str(p or "").strip().upper()
        tag = f"{PREFIX}{t}"
        if t and t != me and tag not in out:
            out.append(tag)
        if len(out) >= MAX_TAGS:
            break
    return out


def peers_in(tag_list: Optional[Iterable[str]]) -> Set[str]:
    """The tickers an event's `peer:` tags name."""
    return {str(t)[len(PREFIX):].upper() for t in (tag_list or []) if str(t).startswith(PREFIX) and len(str(t)) > len(PREFIX)}


def linked(entity: Optional[str], tag_list: Optional[Iterable[str]], hit: Mapping[str, Any]) -> bool:
    """Whether a hit is a different stock on the trigger's peer list, or names the trigger on its own (Finnhub's lists are not
    symmetric: SVB may list First Republic while First Republic's list stops before SVB)."""
    me = str(entity or "").strip().upper()
    other = str(hit.get("entity_id") or "").strip().upper()
    if not me or not other or me == other or me == "UNKNOWN":
        return False
    return other in peers_in(tag_list) or me in peers_in(hit.get("tags"))


def query_tags(entity: Optional[str], tag_list: Optional[Iterable[str]]) -> List[str]:
    """Tags any one of which marks a candidate for `linked`: a stock move carries its own ticker in lower case, and a peer that
    lists this stock carries `peer:<THIS>`. Pushed into the store query, so a busy day's other sharp moves cannot crowd the peers out
    of the top fifty the store returns."""
    me = str(entity or "").strip().upper()
    out = [f"{PREFIX}{me}"] if me else []
    return out + sorted(p.lower() for p in peers_in(tag_list) if p != me)


def wants_tags(event_type: str, instrument_type: Optional[str], move_pct: Optional[float], ticker: Optional[str]) -> bool:
    """A single stock's price move: the events the contagion rule can trigger on or use."""
    return event_type == "market_anomaly" and instrument_type == EQUITY and move_pct is not None and bool(ticker)


__all__ = ["CACHE_TTL_SEC", "EQUITY", "KEY", "MAX_TAGS", "PREFIX", "linked", "parse", "peers_in", "query_tags", "tags", "wants_tags"]
