"""Whether a scenario's headline says a cited move went the wrong way. Pure.

On 15 Dec 2026 the South Korea fund fell about 10% and the only scenario about it read "FRO shipping index falls while EWY energy
fund rises amid Strait of Hormuz tension" (reports/Everyday coverage pre-registration - 16 Dec.md, X3). The alert it cited said
"South Korea -14.1% on the day (EWY)". The moves are read from the alert's own headlines; a headline that names one of those
symbols with only words of the opposite direction near it contradicts its evidence.
"""
from __future__ import annotations

import re
from typing import Dict, Iterable, List

# "South Korea -14.1% on the day (EWY)", "ALKS up 27.1% on the day", "MU up 9.5% after hours"
_FUND_MOVE = re.compile(r"([+-]\d+(?:\.\d+)?)% on the day \(([A-Z][A-Z0-9.]{0,9})\)")
_STOCK_MOVE = re.compile(r"\b([A-Z][A-Z0-9.]{0,9}) (up|down) (\d+(?:\.\d+)?)% (?:on the day|after hours)")

UP_WORDS = frozenset({"rise", "rises", "rising", "rose", "gain", "gains", "gained", "jump", "jumps", "jumped", "surge", "surges",
                      "surged", "rally", "rallies", "rallied", "climb", "climbs", "climbed", "soar", "soars", "soared",
                      "higher", "up", "advance", "advances", "rebound", "rebounds"})
DOWN_WORDS = frozenset({"fall", "falls", "falling", "fell", "drop", "drops", "dropped", "slump", "slumps", "slumped", "plunge",
                        "plunges", "plunged", "slide", "slides", "slid", "sink", "sinks", "sank", "tumble", "tumbles",
                        "tumbled", "decline", "declines", "declined", "lower", "down", "selloff", "sell-off", "crash", "crashes"})
WINDOW = 5                     # words after the symbol that speak for it


def moves_in(texts: Iterable[str]) -> Dict[str, float]:
    """{symbol: percent move} stated in the alert's own headlines."""
    out: Dict[str, float] = {}
    for text in texts:
        t = str(text or "")
        for pct, sym in _FUND_MOVE.findall(t):
            out[sym] = float(pct)
        for sym, side, pct in _STOCK_MOVE.findall(t):
            out[sym] = float(pct) if side == "up" else -float(pct)
    return out


def contradicted(headline: str, moves: Dict[str, float]) -> List[str]:
    """Symbols the headline names with only words of the other direction in the few words after them."""
    words = re.findall(r"[A-Za-z0-9.\-]+", str(headline or ""))
    found: List[str] = []
    for i, word in enumerate(words):
        sym = word.strip(".") if word.isupper() else None
        if not sym or sym not in moves or moves[sym] == 0:
            continue
        after = []
        for w in words[i + 1:i + 1 + WINDOW]:
            if w.isupper() and w.strip(".").upper() in moves:
                break                          # the next cited symbol speaks for itself
            after.append(w.lower())
        ups, downs = any(w in UP_WORDS for w in after), any(w in DOWN_WORDS for w in after)
        if ups == downs:
            continue
        if (moves[sym] > 0 and downs) or (moves[sym] < 0 and ups):
            if sym not in found:
                found.append(sym)
    return found


__all__ = ["DOWN_WORDS", "UP_WORDS", "contradicted", "moves_in"]
