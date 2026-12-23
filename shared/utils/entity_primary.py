"""P7 (owner-approved 21 Nov 2026): choose the primary entity of a news headline, and type it honestly.

The old rule took the first token and typed it `company` whenever it was upper-case, ended in a corporate word or held two words. That put Gaza, the NSA, "FINANCIAL STOCKS"
and a first word that is also a ticker (III, RIP, LNG) on the correlation join as companies, and missed Lowe's, Home Depot and Kraft Heinz. The golden set
(tests/data/entity_golden.py) scored it 9 of 41. The rule here: a name is typed `company` only when it maps to a listed issuer; a place or agency is typed `country`;
anything else is `unknown`. Pure: no I/O.
"""
from __future__ import annotations

import re
from typing import Dict, Iterable, List, Sequence, Tuple

from shared.utils.subjects import is_non_company_subject

# Curated headline spellings that map to one listed issuer, beyond the SEC alias registry (which needs Redis). Keys are upper-case, apostrophes dropped.
HEADLINE_COMPANIES: Dict[str, str] = {
    "NVIDIA": "NVDA", "HOME DEPOT": "HD", "LOWE": "LOW", "KRAFT HEINZ": "KHC", "VODAFONE": "VOD", "SERVICENOW": "NOW",
    "FREEPORT INDONESIA": "FCX", "FREEPORT MCMORAN": "FCX", "FREEPORT": "FCX",
    "AMAZON": "AMZN", "GOOGLE": "GOOGL", "ALPHABET": "GOOGL", "MICROSOFT": "MSFT", "APPLE": "AAPL", "TESLA": "TSLA", "NETFLIX": "NFLX",
    "JPMORGAN": "JPM", "JPMORGAN CHASE": "JPM", "GOLDMAN SACHS": "GS", "MORGAN STANLEY": "MS", "WELLS FARGO": "WFC", "BANK OF AMERICA": "BAC",
    "EXXON MOBIL": "XOM", "CHEVRON": "CVX", "BOEING": "BA", "WALMART": "WMT", "COSTCO": "COST", "TARGET": "TGT", "STARBUCKS": "SBUX",
    "GENERAL MOTORS": "GM", "FORD MOTOR": "F", "INTEL": "INTC", "BROADCOM": "AVGO", "QUALCOMM": "QCOM", "MICRON": "MU", "SALESFORCE": "CRM",
    "PALANTIR": "PLTR", "COINBASE": "COIN", "BERKSHIRE HATHAWAY": "BRK.B", "ELI LILLY": "LLY", "PHILIP MORRIS": "PM", "PFIZER": "PFE", "MODERNA": "MRNA",
}

# Names that are also ordinary words, places or people: a match is refused when the headline carries one of these contexts ("Apple cider", "Target date funds",
# "price target", "Rob Lowe", "Amazon rainforest", "Freeport, Texas"). Deny contexts, not required finance words: "Apple unveils new iPhone" must still map (review R6, 22 Nov).
# A research house named before a speech verb is reporting on something else: "Morgan Stanley Reportedly Says 2027 Will Be
# Increasingly About Returns For AI Adopters" is a story about the AI trade, and "Goldman Sachs downgrades Tesla" is a story
# about Tesla, which rule_trial_story_then_move then joins to Tesla's move. The bank is the subject again the moment the verb
# takes it as its own object ("Morgan Stanley says it will cut 2,000 jobs"), so the reflexive run-on is excluded. Same shape as
# the LOWE rule below, which has read "lowe, said" as the person since 22 Nov 2026.
# Speech and analyst verbs only. "Cuts", "raises" and "lifts" were here and had to
# go: they are what a bank does to its own dividend, buyback, pay and headcount, so
# they read "Wells Fargo raises dividend" and "JPMorgan cuts 500 jobs" as commentary
# and returned no company at all.
_SPEECH = (r"(?:reportedly\s+|also\s+|now\s+)?(?:says?|said|sees|saw|expects?|expected|forecasts?|predicts?|"
           r"estimates?|warns?|warned|notes?|noted|reiterates?|maintains?|initiates?|upgrades?|downgrades?)")
# Unless the verb takes the bank itself: "Morgan Stanley says it will cut 2,000 jobs".
_NOT_ITSELF = r"(?!\s+(?:it|its|he|she|they|their|the bank|the firm|the lender|ceo|cfo|chief))"


def _commentator(name: str) -> "re.Pattern[str]":
    """`name` (a lower-case regex fragment) read as the speaker rather than the subject."""
    return re.compile(r"\b" + name + r"\s+" + _SPEECH + r"\b" + _NOT_ITSELF)


DENY_CONTEXT: Dict[str, "re.Pattern[str]"] = {
    "MORGAN": _commentator("morgan stanley"),
    "GOLDMAN": _commentator("goldman sachs"),
    "JPMORGAN": _commentator(r"jpmorgan(?:\s+chase)?"),
    "BANK": _commentator("bank of america"),
    "WELLS": _commentator("wells fargo"),
    "APPLE": re.compile(r"\bapple (cider|pie|juice|tree|trees|orchard|sauce|crisp|fritter|picking)\b"),
    "TARGET": re.compile(r"\b(price target|target price|target date|target audience|target range|target rate|target market|target zone)\b"),
    "INTEL": re.compile(r"\b(us|u\.s\.|western|military|foreign|british|russian|chinese|israeli) intel\b|\bintel (agency|agencies|chief|report|reports|officials|community|sources|assessment)\b"),
    "AMAZON": re.compile(r"\bamazon (rainforest|river|basin|jungle|forest|region|tribe|tribes|indigenous|fires|deforestation)\b"),
    "ORACLE": re.compile(r"\boracle (bone|bones|of delphi)\b"),
    "ALPHABET": re.compile(r"\balphabet soup\b"),
    "FREEPORT": re.compile(r"\bfreeport,? (texas|tx|bahamas|ny|new york|illinois|il|maine|lng)\b|\bfreeport lng\b"),
    "LOWE": re.compile(r"\b(rob|chad|nick|peter|david|adam|andy|daniel|zane|jude) lowe\b|\blowe,? (said|says|told)\b"),
}

# Places, blocs, central banks and agencies: legitimate subjects of macro and geopolitical stories, never a company. Upper-case.
PLACES_AND_AGENCIES = frozenset({
    "US", "USA", "UK", "EU", "UN", "NATO", "FED", "SEC", "ECB", "IMF", "OPEC", "NSA", "CIA", "FBI", "ITF", "WHO", "WTO", "CISA", "FOMC", "PENTAGON",
    "KREMLIN", "WHITE HOUSE", "TREASURY", "UNITED STATES", "UNITED KINGDOM", "CHINA", "RUSSIA", "UKRAINE", "IRAN", "ISRAEL", "TAIWAN", "GAZA",
    "SAUDI ARABIA", "YEMEN", "INDIA", "JAPAN", "KOREA", "NORTH KOREA", "SOUTH KOREA", "GERMANY", "FRANCE", "INDONESIA", "SINGAPORE", "MALAYSIA",
})

# Real ticker symbols that headlines use as ordinary words or acronyms (World War III, RIP, LNG, MRO, GAAP): never a subject on their own.
# A longer run of words is a clause the name finder picked up, not a name (65 subjects in three days were whole sentences).
MAX_NAME_WORDS = 6
NON_SUBJECT_TOKENS = frozenset({"PM", "PLA", "III", "II", "RIP", "LNG", "MRO", "GAAP", "JKM", "ISF"})

_PLACE_LABELS = frozenset({"GPE", "LOC", "NORP"})
_WORD = re.compile(r"[A-Z0-9][A-Z0-9&.\-]*")


def _fold(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[’'`]s?\b", "", str(text or "")).replace("&", " ").upper()).strip()


def headline_company_tickers(title: str) -> List[str]:
    """Tickers of curated companies named in a headline, in order of first appearance. A name must appear capitalised in the original text
    ("Target" the retailer, not "target" the verb), as a whole word or phrase."""
    text = re.sub(r"[’'`]", "", re.sub(r"[’'`]s\b", "", str(title or "")))
    hits: List[Tuple[int, str]] = []
    for name, ticker in sorted(HEADLINE_COMPANIES.items(), key=lambda kv: -len(kv[0])):
        pattern = r"(?<![A-Za-z0-9])" + r"\s+".join(re.escape(w) for w in name.split(" ")) + r"(?![A-Za-z0-9])"
        deny = DENY_CONTEXT.get(name.split(" ")[0])
        spans = [d.span() for d in deny.finditer(text.lower())] if deny is not None else []
        # the first capitalised occurrence that is not inside a deny context ("price target on Target Corp" must find the second one)
        m = next((x for x in re.finditer(pattern, text, flags=re.IGNORECASE)
                  if x.group(0)[0].isupper() and not any(a <= x.start() and x.end() <= b for a, b in spans)), None)
        if m is None:
            continue
        if not any(t == ticker for _, t in hits):
            hits.append((m.start(), ticker))
    return [t for _, t in sorted(hits)]


def is_place_or_agency(name: str) -> bool:
    return _fold(name) in PLACES_AND_AGENCIES


def pick_primary(resolved: Sequence[str], company_tickers: Sequence[str], extracted_tickers: Sequence[str],
                 spacy_entities: Iterable[Tuple[str, str]], source: str) -> Tuple[str, str]:
    """The primary entity's id and its type value ("company", "country", "unknown" or "media_source").

    Order: tickers the collector resolved; companies mapped to a listed issuer; tickers read from the text that are not ordinary words or places; then the first
    named entity, typed by what it is (a place or agency is `country`, never `company`); the source last."""
    for t in resolved:
        if t:
            return str(t).strip().upper(), "company"
    for t in company_tickers:
        if t:
            return str(t).strip().upper(), "company"
    for t in extracted_tickers:
        up = str(t).strip().upper()
        if up and up not in NON_SUBJECT_TOKENS and not is_place_or_agency(up):
            return up, "company"
    for text, label in spacy_entities:
        name = str(text or "").strip()
        if not name or not any(ch.isalnum() for ch in name) or name.replace(".", "").replace(",", "").isdigit() or is_non_company_subject(name) \
                or len(name.split()) > MAX_NAME_WORDS:
            continue                         # an emoji or punctuation run is not an entity (spaCy tagged a money-bag emoji as a place on 21 Nov)
        if label in _PLACE_LABELS or is_place_or_agency(name):
            return name, "country"
        return name.upper(), "unknown"      # upper-cased as the old company typing did, so subject joins on the id string still match
    for t in extracted_tickers:
        if is_place_or_agency(t):
            return str(t).strip().upper(), "country"
    return str(source or "").strip(), "media_source"
