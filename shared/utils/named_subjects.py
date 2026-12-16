"""The other listed companies a story names, for the stock-shock rules. Pure.

"Morgan Stanley downgrades Tesla" is filed under Morgan Stanley, the first company it names, so the rules that join a story to
the same stock's sharp move never met Tesla's fall (stress test, 16 Dec 2026). A ticker counts here only when the news enricher
both named it and tagged the story as exposing it, so a sector or index exposure added by the headline map is not a company
the story named.
"""
from __future__ import annotations

from typing import Iterable, List, Optional

from shared.utils.equities import instrument_identity

EXPOSES = "exposes:"
STOCK_SUBJECT = "subject:stock:"
MAX_NAMED = 3


def named_tickers(named_entities: Optional[Iterable[str]], tags: Optional[Iterable[str]], primary: Optional[str]) -> List[str]:
    """Tickers the story named and exposes, then its other stock subjects, other than its primary subject; at most MAX_NAMED."""
    tags = list(tags or [])
    exposed = {str(t)[len(EXPOSES):].upper() for t in tags if str(t).startswith(EXPOSES)}
    # A stock subject tag counts as well (16 Dec 2026): "First Majestic Silver to buy Endeavour Silver" tagged both companies
    # as subjects but named Endeavour only in words, so the target's 16% rise met no story. Subjects come from the news
    # enricher's own ticker tags, not from an index or sector exposure.
    subjects = [str(t)[len(STOCK_SUBJECT):].upper() for t in tags if str(t).startswith(STOCK_SUBJECT)]
    own = instrument_identity(str(primary or "").upper())
    named = [str(n or "").strip().upper() for n in named_entities or []]
    out: List[str] = []
    for ticker in [n for n in named if n in exposed] + subjects:
        if ticker and instrument_identity(ticker) != own and ticker not in out:
            out.append(ticker)
        if len(out) == MAX_NAMED:
            break
    return out


def names(hit_named_entities: Optional[Iterable[str]], ticker: str) -> bool:
    """Whether a stored story named this ticker among its entities."""
    want = str(ticker or "").upper()
    return bool(want) and any(str(n or "").strip().upper() == want for n in hit_named_entities or [])
