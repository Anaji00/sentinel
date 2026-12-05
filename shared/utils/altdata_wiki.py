"""
shared/utils/altdata_wiki.py

Wikipedia page views (CC0) as a measure of attention to a company: the ticker-to-article mapping from Wikidata (CC0) and the registered signal. Pure.
"""
from __future__ import annotations

import math
import re
import statistics
import urllib.parse
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Tuple

# NYSE (Q13677) and Nasdaq (Q82059) listings with a ticker and an English article.
SPARQL = """SELECT ?ticker ?article ?end WHERE {
  VALUES ?ex { wd:Q13677 wd:Q82059 }
  ?item p:P414 ?listing . ?listing ps:P414 ?ex ; pq:P249 ?ticker . OPTIONAL { ?listing pq:P582 ?end }
  ?article schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> .
}"""
_ARTICLE = "https://en.wikipedia.org/wiki/"
_TICKER = re.compile(r"[A-Z]{1,5}(\.[A-Z])?")
RECENT_DAYS, BASE_DAYS, MIN_BASE_VIEWS, MIN_DAYS_SHARE = 7, 56, 20, 0.85


def parse_mapping(payload: Mapping[str, Any]) -> Dict[str, str]:
    """ticker -> article title. A listing that ended is left out, and so is a ticker that points at two articles."""
    seen: Dict[str, set] = {}
    for b in payload["results"]["bindings"]:
        if "end" in b:
            continue
        ticker = b["ticker"]["value"].strip().upper().replace("-", ".")
        url = b["article"]["value"]
        if _TICKER.fullmatch(ticker) and url.startswith(_ARTICLE):
            seen.setdefault(ticker, set()).add(urllib.parse.unquote(url[len(_ARTICLE):]))
    return {t: next(iter(a)) for t, a in seen.items() if len(a) == 1}


def parse_views(payload: Mapping[str, Any]) -> List[Tuple[date, int]]:
    return [(datetime.strptime(i["timestamp"][:8], "%Y%m%d").date(), int(i["views"])) for i in payload["items"]]


def last_wednesday(d: date) -> date:
    """The latest Wednesday on or before d."""
    return d - timedelta(days=(d.weekday() - 2) % 7)


def attention(views: Mapping[date, int], end: date) -> Optional[float]:
    """log((mean daily views, the 7 days ending `end`) + 1) - log((median of the 56 days before those) + 1); None where thin."""
    recent = [views[d] for d in (end - timedelta(days=i) for i in range(RECENT_DAYS)) if d in views]
    base = [views[d] for d in (end - timedelta(days=i) for i in range(RECENT_DAYS, RECENT_DAYS + BASE_DAYS)) if d in views]
    if len(recent) < RECENT_DAYS * MIN_DAYS_SHARE or len(base) < BASE_DAYS * MIN_DAYS_SHARE:
        return None
    median = statistics.median(base)
    if median < MIN_BASE_VIEWS:
        return None
    return math.log(statistics.fmean(recent) + 1) - math.log(median + 1)


__all__ = ["BASE_DAYS", "MIN_BASE_VIEWS", "RECENT_DAYS", "SPARQL", "attention", "last_wednesday", "parse_mapping", "parse_views"]
