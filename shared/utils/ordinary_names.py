"""Listed companies whose name is an everyday word in the news. Pure; no I/O.

On 31 December 2026 an alert joining an Iran headline to the tanker owner Frontline (FRO) quoted "Frontline Report delivers fast, verified war and
geopolitics updates. Join now", a channel's advert, as a headline naming the stock. Two readers took the word for the company: the subject tags
(subject_links.py) and the context added to alerts (discovery.py), and the second reads any case, so "a frontline village" named it too.

War news writes the word far more often than shipping news does, so here the headline has to show that it means the company. Only names seen to
go wrong are listed. Off unless ORDINARY_NAMES_NEED_CONTEXT=1. Nasdaq (the index, or another firm's listing) and Visa (a travel permit) were added
the same day and have a switch of their own, INDEX_AND_VISA_NEED_CONTEXT=1, because the first was approved for Frontline alone.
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

_RESULTS = r"(?:reports?|posts?|beats?|misses|tops) (?:[\w-]+ ){0,3}(?:profits?|revenues?|earnings|results|quarter)"
_OWN = r"(?:inc\b|(?:first|second|third|fourth)[- ]quarter|quarterly|q[1-4]\b|profits?\b|revenues?\b|earnings (?!season)|ceo\b|cfo\b|dividend|buyback|board\b)"
_LATER: Dict[str, Tuple["re.Pattern[str]", "re.Pattern[str]"]] = {
    "NDAQ": (re.compile(r"\bnasdaq\b", re.IGNORECASE),
             re.compile(r"\bNDAQ\b|(?i:\bnasdaq(?:'s|\u2019s)?,? (?:" + _OWN + r"|" + _RESULTS + r"|stock (?!market|exchange|index|futures|listing)|"
                        r"(?:agrees|plans|seeks|wins|proposes|files|appoints|names|sues|launches|acquires|to (?:acquire|buy|sell|launch|offer|cut))\b)|"
                        r"\bshares (?:of|in) nasdaq (?:inc|rise|fall|gain|drop|climb|slip)|\badena friedman\b|\badenza\b|\bverafin\b)")),
    "V": (re.compile(r"\bvisa\b", re.IGNORECASE),
          re.compile(r"\$V\b|\(V\)|\bNYSE: ?V\b|(?i:\bvisa(?:'s|\u2019s)?,? (?:" + _OWN + r"|" + _RESULTS + r"|stock\b|shares\b|network\b|"
                     r"(?:credit|debit|gift) cards?|cardholders?|to (?:acquire|buy))|\bshares (?:of|in) visa\b|\bmastercard\b|\bamerican express\b|"
                     r"\b(?:interchange|swipe) fees?\b|\b(?:credit|debit) cards?\b|\bcard networks?\b|\bstablecoins?\b|"
                     r"\bpayments? (?:network|giant|firm|company|processor|volume)s?\b)")),
}


def reads_as_a_word(ticker: str, text: Optional[str]) -> bool:
    """`is_only_a_word` whatever the switches say, for the daily alert check (alert_check.py), which changes nothing."""
    entry = _NAMES.get(ticker) or _LATER.get(ticker)
    if entry is None:
        return False
    word, company = entry
    return bool(word.search(text or "")) and not company.search(text or "")


def is_only_a_word(ticker: str, text: Optional[str]) -> bool:
    """Whether `text` was read as naming this company only because it holds an everyday word."""
    switch = switches.ORDINARY_NAMES_NEED_CONTEXT if ticker in _NAMES else switches.INDEX_AND_VISA_NEED_CONTEXT
    return switches.set_on(switch) and reads_as_a_word(ticker, text)


__all__ = ["is_only_a_word", "reads_as_a_word"]
