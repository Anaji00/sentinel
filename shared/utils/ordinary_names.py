"""Listed companies whose name is an everyday word in the news. Pure; no I/O.

On 31 December 2026 an alert joining an Iran headline to the tanker owner Frontline (FRO) quoted "Frontline Report delivers fast, verified war and
geopolitics updates. Join now", a channel's advert, as a headline naming the stock. Two readers took the word for the company: the subject tags
(subject_links.py) and the context added to alerts (discovery.py), and the second reads any case, so "a frontline village" named it too.

War news writes the word far more often than shipping news does, so here the headline has to show that it means the company. Only names seen to
go wrong are listed. Off unless ORDINARY_NAMES_NEED_CONTEXT=1.
"""
from __future__ import annotations

import re
from typing import Dict, Optional, Tuple

from shared.utils import switches

# ticker: (the word, what shows that the company is meant)
_NAMES: Dict[str, Tuple["re.Pattern[str]", "re.Pattern[str]"]] = {
    "FRO": (re.compile(r"\bfrontline\b", re.IGNORECASE),
            re.compile(r"\bFRO\b|\b(?i:frontline(?:'s|\u2019s)? (?:plc|ltd|stock|shares?|q[1-4])|shares (?:of|in) frontline|tankers?|vlccs?|suezmax(?:es)?|"
                       r"aframax(?:es)?|shipping|ship-?owners?|fredriksen|euronav|freight|dividends?|earnings|profits?|quarterly|"
                       r"(?:first|second|third|fourth)[- ]quarter|(?:strongest|weakest|best|worst) quarter|price target)\b")),
}


def is_only_a_word(ticker: str, text: Optional[str]) -> bool:
    """Whether `text` was read as naming this company only because it holds an everyday word."""
    entry = _NAMES.get(ticker)
    if entry is None or not switches.set_on(switches.ORDINARY_NAMES_NEED_CONTEXT):
        return False
    word, company = entry
    return bool(word.search(text or "")) and not company.search(text or "")


__all__ = ["is_only_a_word"]
