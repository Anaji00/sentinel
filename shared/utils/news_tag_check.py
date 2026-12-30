"""Alpaca's stock tags against the live headline feeds: which stories about ranked stocks the live feeds missed or carried later, and where our own
company tags disagree. Pure; services/agents/collection_checks_job.py reads and stores.

Alpaca's news names the stocks each article is about, by the publisher; the live feeds carry a headline and enrichment works the company out. The same
story in both is a free check on that work. Two headlines are taken for one story by their words, so "not found" means that no live headline was worded
like it: an upper bound on what the live feeds missed, not a count of misses. The platform itself has every one of these articles, in stock_news.
28 Dec 2026, read by eye: of 159 not found, about 135 were stories no live feed ran (conference dates, insider sales, holding notices, settlements).
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.corroboration import similarity, tokenize
from shared.utils.instrument_reach import exposed_symbols

MAX_SYMBOLS = 2                     # an article about one or two stocks, not a roundup of twenty
WINDOW = timedelta(hours=24)        # how far apart two reports of one story may be
SAME_COMPANY = 0.20                 # word overlap that makes two headlines one story when both name the company (28 Dec 2026: all 5 pairs from 0.20 to 0.33
                                    # were one story, and below 0.20 it was mixed)
ANY_COMPANY = 0.55                  # and when ours does not: nearly the same wording, since the missing company is what is being tested
NOT_FOUND, AGREES, NO_TAG, OTHER_TAG = "not_found", "agrees", "no_tag", "other_tag"


@dataclass(frozen=True)
class Live:
    event_id: str
    source: str
    headline: str
    at: datetime                    # when the platform had it
    tickers: frozenset              # our tags, the side under test
    words: frozenset
    named: frozenset = frozenset()  # companies read from the wording by the name table: they find the story and say nothing about our tags


def share_class(symbol: str) -> str:
    """BRK-B, BRK/B and BRK.B are one stock."""
    return symbol.strip().upper().replace("-", ".").replace("/", ".")


def live_headline(row: Mapping[str, Any], named: Iterable[str] = ()) -> Live:
    """An events row as the check needs it. The company tags and a company as the main subject are both ours."""
    tickers: Set[str] = {share_class(t) for t in exposed_symbols(row.get("tags"))}
    if str(row.get("primary_entity_type") or "").lower() in ("company", "instrument") and row.get("primary_entity_id"):
        tickers.add(share_class(str(row["primary_entity_id"])))
    text = str(row.get("headline") or "")
    return Live(str(row["event_id"]), str(row.get("source") or ""), text, row["collected_at"], frozenset(tickers), tokenize(text),
                frozenset(share_class(t) for t in named))


def _match(words: frozenset, symbols: frozenset, at: datetime, live: Sequence[Live], by_word: Mapping[str, List[int]]) -> Optional[Live]:
    """The earliest live report of the story. The word index keeps this from comparing every pair."""
    shared = Counter(i for w in words for i in by_word.get(w, ()))
    same = [live[i] for i, n in shared.items() if n >= 2 and abs(live[i].at - at) <= WINDOW
            and similarity(words, live[i].words) >= (SAME_COMPANY if symbols & (live[i].tickers | live[i].named) else ANY_COMPANY)]
    return min(same, key=lambda x: (x.at, x.event_id)) if same else None


def compare(news: Iterable[Mapping[str, Any]], live: Sequence[Live], ranked: Iterable[str]) -> List[Dict[str, Any]]:
    """One row for each article and ranked stock it names."""
    wanted = {share_class(t): t for t in ranked}
    by_word: Dict[str, List[int]] = defaultdict(list)
    for i, item in enumerate(live):
        for w in item.words:
            by_word[w].append(i)
    out: List[Dict[str, Any]] = []
    for n in news:
        symbols = frozenset(share_class(str(s)) for s in n.get("symbols") or ())
        about = sorted(symbols & wanted.keys())
        words = tokenize(str(n.get("headline") or ""))
        if not about or len(symbols) > MAX_SYMBOLS or not words:
            continue
        hit = _match(words, symbols, n["created_at"], live, by_word)
        for symbol in about:
            tag = (NOT_FOUND if hit is None else AGREES if symbol in hit.tickers else OTHER_TAG if hit.tickers - symbols else NO_TAG)
            out.append({"news_id": int(n["id"]), "ticker": wanted[symbol], "news_at": n["created_at"], "headline": str(n["headline"]), "result": tag,
                        "live_event_id": hit.event_id if hit else None, "live_source": hit.source if hit else None,
                        "live_headline": hit.headline if hit else None, "live_tickers": sorted(hit.tickers) if hit else [],
                        "live_minutes_later": round((hit.at - n["created_at"]).total_seconds() / 60, 1) if hit else None})
    return out


def summary(rows: Sequence[Mapping[str, Any]]) -> Tuple[Dict[str, int], Optional[float]]:
    """(rows by result, the median minutes the live feeds were later; negative is earlier)."""
    late = sorted(float(r["live_minutes_later"]) for r in rows if r["live_minutes_later"] is not None)
    mid = len(late) // 2
    median = None if not late else late[mid] if len(late) % 2 else (late[mid - 1] + late[mid]) / 2
    return dict(Counter(str(r["result"]) for r in rows)), median


__all__ = ["AGREES", "Live", "MAX_SYMBOLS", "NOT_FOUND", "NO_TAG", "OTHER_TAG", "WINDOW", "compare", "live_headline", "share_class", "summary"]
