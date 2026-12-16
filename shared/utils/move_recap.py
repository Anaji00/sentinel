"""Headlines that describe a price move rather than explain it. Pure.

On 16 Dec 2026 five of the first twelve stock-shock alerts that matched a story matched one like "Seagate climbs 9% as technology
and storage peers rise", "Why Sandisk stock fell today" or "Biggest stock movers Wednesday: STM, WOR, and more". Such a story is
written because the stock moved, so it cannot be the reason it moved. It is tagged, kept as confirmation, and not counted as a cause.

"Stellantis sinks 9% as suppliers reportedly face delayed payments" has the same shape and does state a cause, so a "moves N% as
..." headline is a recap only when what follows names the market or a group of stocks.
"""
from __future__ import annotations

import re

TAG = "move_recap"

_VERB = (r"(?:climb|climbs|climbed|jump|jumps|jumped|surge|surges|surged|soar|soars|soared|rise|rises|rose|gain|gains|gained|"
         r"rall(?:y|ies|ied)|advance|advances|advanced|spike|spikes|spiked|pop|pops|popped|"
         r"fall|falls|fell|drop|drops|dropped|slide|slides|slid|sink|sinks|sank|tumble|tumbles|tumbled|plunge|plunges|plunged|"
         r"slump|slumps|slumped|dive|dives|dived|lose|loses|lost|decline|declines|declined|retreat|retreats|retreated)")
_PCT = r"(?:about\s+|nearly\s+|over\s+|more than\s+|almost\s+)?\d+(?:\.\d+)?\s*%"

# Shapes that are recaps whatever follows.
_ALWAYS = (
    # "Why Sandisk stock fell today", "Here's why Tesla shares are sliding"
    re.compile(r"^\s*(?:here'?s\s+)?why\b.*\b(?:stock|shares?)\b", re.I),
    # "Biggest stock movers Wednesday", "Stocks making the biggest moves midday", "Top gainers and losers"
    re.compile(r"\b(?:biggest|top|notable)\s+(?:stock\s+)?(?:movers|moves|gainers|losers)\b", re.I),
    re.compile(r"\bstocks?\s+(?:making|on)\s+the\s+(?:biggest\s+)?move", re.I),
    # "Jumia Technologies loses 14% after a four-day gain of just over 4%"
    re.compile(rf"\b{_VERB}\s+{_PCT}\s+after\s+(?:a|an|its)\s+[\w-]+[- ]day\b", re.I),
)

# Shapes that are recaps unless the headline also states a cause.
_UNLESS_CAUSE = (
    re.compile(r"\b(?:stock|shares?)\s+(?:is|are)\s+(?:trading\s+)?(?:up|down|higher|lower)\b.*\btoday\b", re.I),
    re.compile(r"\b(?:stock|shares?)\s+(?:is|are)\s+(?:soaring|surging|sinking|tanking|plunging|jumping|sliding|rallying)\b", re.I),
)

# "climbs 8% as chip stocks rally": a move followed by the market or a group, not a cause.
_MOVE_WITH_GROUP = re.compile(
    rf"\b{_VERB}\s+{_PCT}\s+(?:as|amid|with|alongside|in line with)\s+(?:the\s+)?(?:broader\s+|other\s+|fellow\s+)?"
    r"(?:market|stocks|peers|sector|chip|tech|semiconductor|bank|energy|oil|crypto|ai\b|storage|memory|software|biotech|retail|"
    r"industry|index|nasdaq|s&p|dow|rivals|shares of peers)",
    re.I)

_CAUSE = re.compile(
    r"\b(?:fda|approv|trial|data|results?|earnings|revenue|guidance|outlook|forecast|beat|miss|deal|acquir|acquisition|merger|"
    r"buyout|to buy|takeover|offer|contract|award|loan|downgrad|upgrad|initiat|price target|lawsuit|probe|investigat|"
    r"subpoena|recall|halt|bankrupt|dividend|buyback|offering|ceo|cfo|resign|appoint|stake|activist|short seller|launch|"
    r"partnership|tariff|sanction)", re.I)


def is_recap(headline: object) -> bool:
    """Whether the headline recaps a price move without stating why it happened."""
    text = str(headline or "").strip()
    if not text:
        return False
    if any(p.search(text) for p in _ALWAYS) or _MOVE_WITH_GROUP.search(text):
        return True
    return any(p.search(text) for p in _UNLESS_CAUSE) and not _CAUSE.search(text)


__all__ = ["TAG", "is_recap"]
